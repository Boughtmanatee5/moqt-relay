package track

import (
	"context"
	"strings"
	"testing"
	"time"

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

// namedTrack returns an empty track namespace/name.
func namedTrack(t *testing.T, namespace, name string) *Track {
	t.Helper()
	var fields wire.Namespace
	for _, field := range strings.Split(namespace, "/") {
		fields = append(fields, []byte(field))
	}
	created, err := New(wire.FullTrackName{Namespace: fields, Name: []byte(name)}, nil, Config{})
	require.NoError(t, err)
	return created
}

// nextEvent returns the watch's next event, failing if none comes.
func nextEvent(t *testing.T, watch *NamespaceWatch) NamespaceEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	event, err := watch.Next(ctx)
	require.NoError(t, err)
	return event
}

// A namespace appears with its first track and goes with its last; the
// initial set is sorted; every watch sees every change.
func TestCacheWatchNamespaces(t *testing.T) {
	cache := NewCache()
	require.NoError(t, cache.Add(namedTrack(t, "bbb", "video")))
	require.NoError(t, cache.Add(namedTrack(t, "bbb", "audio")))
	require.NoError(t, cache.Add(namedTrack(t, "a/b", "x")))

	current, watch := cache.WatchNamespaces()
	defer watch.Close()
	var names []string
	for _, namespace := range current {
		names = append(names, namespace.String())
	}
	assert.Equal(t, []string{"a/b", "bbb"}, names, "sorted field by field")
	_, second := cache.WatchNamespaces()

	require.NoError(t, cache.Add(namedTrack(t, "bbb", "catalog"))) // bbb already known: no event
	require.NoError(t, cache.Add(namedTrack(t, "ccc", "x")))
	cache.Remove(wire.FullTrackName{Namespace: wire.Namespace{[]byte("bbb")}, Name: []byte("video")})
	cache.Remove(wire.FullTrackName{Namespace: wire.Namespace{[]byte("nope")}, Name: []byte("x")}) // not cached: nothing
	cache.Remove(wire.FullTrackName{Namespace: wire.Namespace{[]byte("a"), []byte("b")}, Name: []byte("x")})

	for _, w := range []*NamespaceWatch{watch, second} {
		appeared := nextEvent(t, w)
		assert.Equal(t, "ccc", appeared.Namespace.String())
		assert.False(t, appeared.Gone)
		gone := nextEvent(t, w)
		assert.Equal(t, "a/b", gone.Namespace.String())
		assert.True(t, gone.Gone)
	}

	// Closing ends Next; a closed watch hears nothing more, and closing again is fine.
	second.Close()
	_, err := second.Next(t.Context())
	assert.ErrorIs(t, err, ErrWatchClosed)
	require.NoError(t, cache.Add(namedTrack(t, "ddd", "x")))
	second.Close()
	assert.Equal(t, "ddd", nextEvent(t, watch).Namespace.String())

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	_, err = watch.Next(ctx)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}
