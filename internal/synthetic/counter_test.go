package synthetic

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

func TestCounter(t *testing.T) {
	cache := track.NewCache()
	counter, err := NewCounter(cache, CounterConfig{Interval: time.Millisecond, ObjectsPerGroup: 3, StartGroup: 100, Count: 7})
	require.NoError(t, err)
	cached, ok := cache.Get(CounterTrack)
	require.True(t, ok)
	assert.Same(t, counter.Track(), cached)

	require.NoError(t, counter.Run(t.Context()))
	cursor := cached.Cursor(wire.Location{})
	for count := range 7 {
		obj, err := cursor.Next(t.Context())
		require.NoError(t, err)
		assert.Equal(t, wire.Location{Group: 100 + uint64(count/3), Object: uint64(count % 3)}, obj.Location)
		assert.Equal(t, []byte(string(rune('0'+count))), obj.Payload)
		assert.Equal(t, count%3 == 0, obj.FirstInSubgroup)
	}
	end, err := cursor.Next(t.Context())
	require.NoError(t, err)
	assert.Equal(t, track.StatusEndOfTrack, end.Status)
	assert.Equal(t, wire.Location{Group: 102, Object: 1}, end.Location)
}

func TestCounterDefaults(t *testing.T) {
	before := uint64(time.Now().Unix())
	counter, err := NewCounter(track.NewCache(), CounterConfig{})
	require.NoError(t, err)
	assert.Equal(t, 100*time.Millisecond, counter.cfg.Interval)
	assert.Equal(t, 10, counter.cfg.ObjectsPerGroup)
	assert.GreaterOrEqual(t, counter.cfg.StartGroup, before, "wallclock-based Group IDs")

	_, err = NewCounter(track.NewCache(), CounterConfig{})
	assert.NoError(t, err, "each cache holds its own counter")
}
