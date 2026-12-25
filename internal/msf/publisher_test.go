package msf

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/media"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// fakeClock jumps to each deadline at once, up to limit; a wait past limit
// never fires, and closes parked.
type fakeClock struct {
	mu       sync.Mutex
	now      time.Time
	limit    time.Time
	parked   chan struct{}
	parkOnce sync.Once
}

func newFakeClock(now, limit time.Time) *fakeClock {
	return &fakeClock{now: now, limit: limit, parked: make(chan struct{})}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.now.Add(d).After(c.limit) {
		c.parkOnce.Do(func() { close(c.parked) })
		return nil
	}
	c.now = c.now.Add(d)
	fired := make(chan time.Time, 1)
	fired <- c.now
	return fired
}

// t0 is mid-way through catalog group 29967754 (one-minute intervals).
var t0 = time.Unix(1_798_065_255, 0)

const t0Group = 1_798_065_255 / 60

// A new catalog group at each interval boundary, from the one t0 is in:
// object 0 the catalog (priority 0, first in its subgroup) with
// generatedAt the group's start, then End of Group.
func TestCatalogGroups(t *testing.T) {
	clock := newFakeClock(t0, t0.Add(3*time.Minute+time.Second))
	// Retention longer than the run, so every group is still cached.
	publisher, err := NewPublisher(tinyMedia(), track.NewCache(), Config{Clock: clock, Track: track.Config{Retention: time.Hour}})
	require.NoError(t, err)
	first, err := publisher.publishCatalog(clock.Now())
	require.NoError(t, err)
	require.Equal(t, uint64(t0Group), first)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- publisher.runCatalog(ctx, first) }()
	<-clock.parked
	cancel()
	require.NoError(t, <-done)

	largest, ok := publisher.Catalog().Largest()
	require.True(t, ok)
	assert.Equal(t, wire.Location{Group: t0Group + 3, Object: 1}, largest)
	for group := uint64(t0Group); group <= t0Group+3; group++ {
		obj, state := publisher.Catalog().Lookup(wire.Location{Group: group})
		require.Equal(t, track.StateExists, state, "group %d", group)
		assert.Equal(t, uint8(0), obj.Priority)
		assert.True(t, obj.FirstInSubgroup)
		var published Catalog
		require.NoError(t, json.Unmarshal(obj.Payload, &published))
		assert.Equal(t, int64(group)*60_000, published.GeneratedAt, "group %d", group)
		require.NoError(t, published.Validate())
		published.GeneratedAt = 0
		assert.Equal(t, *publisher.Contents(), published)

		endOfGroup, state := publisher.Catalog().Lookup(wire.Location{Group: group, Object: 1})
		require.Equal(t, track.StateExists, state)
		assert.Equal(t, track.StatusEndOfGroup, endOfGroup.Status)
	}
}

// Two publishers (a restart, or a replica) agree: the same group at any
// time within an interval, with the same bytes; a second publish in the
// same interval adds nothing.
func TestCatalogReplicasAgree(t *testing.T) {
	publish := func(at time.Time) (*Publisher, uint64) {
		publisher, err := NewPublisher(tinyMedia(), track.NewCache(), Config{Clock: newFakeClock(at, at)})
		require.NoError(t, err)
		group, err := publisher.publishCatalog(at)
		require.NoError(t, err)
		return publisher, group
	}
	first, firstGroup := publish(t0)
	second, secondGroup := publish(t0.Add(30 * time.Second))
	require.Equal(t, firstGroup, secondGroup)
	firstObj, _ := first.Catalog().Lookup(wire.Location{Group: firstGroup})
	secondObj, _ := second.Catalog().Lookup(wire.Location{Group: secondGroup})
	assert.Equal(t, firstObj.Payload, secondObj.Payload)

	again, err := first.publishCatalog(t0.Add(10 * time.Second))
	require.NoError(t, err)
	assert.Equal(t, firstGroup, again)
	largest, _ := first.Catalog().Largest()
	assert.Equal(t, wire.Location{Group: firstGroup, Object: 1}, largest)
}

func TestPublisherTracks(t *testing.T) {
	cache := track.NewCache()
	publisher, err := NewPublisher(tinyMedia(), cache, Config{})
	require.NoError(t, err)
	for _, name := range []string{"catalog", "video", "audio"} {
		_, ok := cache.Get(wire.FullTrackName{Namespace: media.DefaultNamespace, Name: []byte(name)})
		assert.True(t, ok, name)
	}
	assert.Equal(t, "video", publisher.Contents().Tracks[0].Name)
	assert.Equal(t, "audio", publisher.Contents().Tracks[1].Name)
}

// Run publishes the catalog before any media object (M§11.3), then both,
// and stops cleanly when its context ends.
func TestPublisherRun(t *testing.T) {
	publisher, err := NewPublisher(tinyMedia(), track.NewCache(), Config{})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- publisher.Run(ctx) }()
	require.Eventually(t, func() bool {
		_, hasVideo := publisher.Video().Largest()
		_, hasAudio := publisher.Audio().Largest()
		return hasVideo && hasAudio
	}, 2*time.Second, time.Millisecond)
	cancel()
	require.NoError(t, <-done)

	catalogLargest, ok := publisher.Catalog().Largest()
	require.True(t, ok)
	catalogObj, _ := publisher.Catalog().Lookup(wire.Location{Group: catalogLargest.Group})
	for _, mediaTrack := range []*track.Track{publisher.Video(), publisher.Audio()} {
		cursor := mediaTrack.Cursor(wire.Location{})
		firstMedia, err := cursor.Next(t.Context())
		require.NoError(t, err)
		assert.False(t, firstMedia.Arrived.Before(catalogObj.Arrived), "%v published before the catalog", mediaTrack.Name())
	}
}
