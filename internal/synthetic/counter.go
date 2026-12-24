// Package synthetic publishes made-up tracks into the cache, for testing
// the relay before the media publisher exists (Phase 7).
package synthetic

import (
	"context"
	"strconv"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// CounterTrack is the counter track's name: moqt-relay/counter.
var CounterTrack = wire.FullTrackName{Namespace: wire.Namespace{[]byte("moqt-relay")}, Name: []byte("counter")}

// CounterConfig is how the counter publishes. Zero fields mean defaults.
type CounterConfig struct {
	Interval        time.Duration // between objects; default 100 ms
	ObjectsPerGroup int           // default 10: one group per second
	// StartGroup is the first Group ID. Default: the Unix time in seconds,
	// so Group IDs keep increasing across restarts (M§6.1, the plan's
	// Phase 7 rule).
	StartGroup uint64
	// Track is the cache config; default retention track.DefaultRetention.
	Track track.Config
	// Count stops after this many objects with an End of Track object;
	// 0 never stops.
	Count int
}

// Counter is a running counter track.
type Counter struct {
	cfg    CounterConfig
	cached *track.Track
}

// NewCounter creates the counter track and adds it to cache.
func NewCounter(cache *track.Cache, cfg CounterConfig) (*Counter, error) {
	if cfg.Interval <= 0 {
		cfg.Interval = 100 * time.Millisecond
	}
	if cfg.ObjectsPerGroup <= 0 {
		cfg.ObjectsPerGroup = 10
	}
	if cfg.StartGroup == 0 {
		cfg.StartGroup = uint64(time.Now().Unix())
	}
	if cfg.Track.Retention == 0 {
		cfg.Track.Retention = track.DefaultRetention
	}
	cached, err := track.New(CounterTrack, nil, cfg.Track)
	if err != nil {
		return nil, err
	}
	if err := cache.Add(cached); err != nil {
		return nil, err
	}
	return &Counter{cfg: cfg, cached: cached}, nil
}

// Track returns the counter's track.
func (c *Counter) Track() *track.Track { return c.cached }

// Run appends one object per Interval until ctx ends (or Count is reached):
// object n is at {StartGroup + n/ObjectsPerGroup, n%ObjectsPerGroup}, on
// subgroup 0, with the count in decimal as its payload. The first object of
// each group is the first in its subgroup.
func (c *Counter) Run(ctx context.Context) error {
	ticker := time.NewTicker(c.cfg.Interval)
	defer ticker.Stop()
	for count := 0; ; count++ {
		if c.cfg.Count > 0 && count == c.cfg.Count {
			return c.cached.Append(c.object(count, track.StatusEndOfTrack))
		}
		if err := c.cached.Append(c.object(count, track.StatusNormal)); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// object returns the counter's object number count.
func (c *Counter) object(count int, status track.Status) *track.Object {
	perGroup := uint64(c.cfg.ObjectsPerGroup)
	location := wire.Location{Group: c.cfg.StartGroup + uint64(count)/perGroup, Object: uint64(count) % perGroup}
	obj := &track.Object{
		Location:        location,
		Priority:        128,
		Status:          status,
		FirstInSubgroup: location.Object == 0,
	}
	if status == track.StatusNormal {
		obj.Payload = []byte(strconv.Itoa(count))
	}
	return obj
}
