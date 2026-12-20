package track

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

func TestCacheAddGetRemove(t *testing.T) {
	cache := NewCache()
	_, found := cache.Get(testName)
	assert.False(t, found)

	video := newTestTrack(t, Config{})
	require.NoError(t, cache.Add(video))
	got, found := cache.Get(testName)
	require.True(t, found)
	assert.Same(t, video, got)

	assert.ErrorIs(t, cache.Add(newTestTrack(t, Config{})), ErrTrackExists)

	cache.Remove(testName)
	_, found = cache.Get(testName)
	assert.False(t, found)
	cache.Remove(testName) // removing a missing track is fine
}

func TestCacheGetUsesValueEquality(t *testing.T) {
	cache := NewCache()
	require.NoError(t, cache.Add(newTestTrack(t, Config{})))

	// A separately built name with the same bytes finds the same track.
	sameName := wire.FullTrackName{Namespace: wire.Namespace{[]byte("bbb")}, Name: []byte("video")}
	_, found := cache.Get(sameName)
	assert.True(t, found)
}

func TestCacheFieldBoundariesMatter(t *testing.T) {
	// Same bytes, split into namespace fields differently: different tracks,
	// because the key encodes each field's length.
	split1 := wire.FullTrackName{Namespace: wire.Namespace{[]byte("a"), []byte("bc")}, Name: []byte("x")}
	split2 := wire.FullTrackName{Namespace: wire.Namespace{[]byte("ab"), []byte("c")}, Name: []byte("x")}

	cache := NewCache()
	require.NoError(t, cache.Add(newNamedTrack(t, split1)))
	require.NoError(t, cache.Add(newNamedTrack(t, split2)), "not a duplicate")

	got1, _ := cache.Get(split1)
	got2, _ := cache.Get(split2)
	assert.NotSame(t, got1, got2)
}
