package track

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// readLocations reads count objects from cursor and returns their locations.
func readLocations(t *testing.T, cursor *Cursor, count int) []wire.Location {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	var locations []wire.Location
	for range count {
		obj, err := cursor.Next(ctx)
		require.NoError(t, err)
		locations = append(locations, obj.Location)
	}
	return locations
}

func TestCursorReadsInOrder(t *testing.T) {
	track := newTestTrack(t, Config{})
	appendAll(t, track, loc(0, 0), loc(0, 1), loc(0, 5), loc(2, 0), loc(2, 1))

	fromStart := track.Cursor(loc(0, 0))
	assert.Equal(t, []wire.Location{loc(0, 0), loc(0, 1), loc(0, 5), loc(2, 0), loc(2, 1)},
		readLocations(t, fromStart, 5), "crosses gaps and group boundaries")

	fromMiddle := track.Cursor(loc(0, 2))
	assert.Equal(t, []wire.Location{loc(0, 5), loc(2, 0)}, readLocations(t, fromMiddle, 2))

	fromMissingGroup := track.Cursor(loc(1, 0))
	assert.Equal(t, []wire.Location{loc(2, 0)}, readLocations(t, fromMissingGroup, 1))
}

func TestCursorWaitsForAppend(t *testing.T) {
	track := newTestTrack(t, Config{})
	appendAll(t, track, loc(0, 0))
	cursor := track.Cursor(loc(0, 1)) // starts in the future

	result := make(chan *Object, 1)
	go func() {
		obj, err := cursor.Next(t.Context())
		if err == nil {
			result <- obj
		}
	}()
	select {
	case <-result:
		t.Fatal("Next returned before anything was appended")
	case <-time.After(20 * time.Millisecond):
	}

	appendAll(t, track, loc(1, 0))
	select {
	case obj := <-result:
		assert.Equal(t, loc(1, 0), obj.Location)
	case <-time.After(time.Second):
		t.Fatal("Next did not wake on Append")
	}
}

func TestCursorEndOfTrack(t *testing.T) {
	track := newTestTrack(t, Config{})
	appendAll(t, track, loc(0, 0))
	end := newObject(0, 1)
	end.Status = StatusEndOfTrack
	require.NoError(t, track.Append(end))

	cursor := track.Cursor(loc(0, 0))
	assert.Equal(t, []wire.Location{loc(0, 0), loc(0, 1)}, readLocations(t, cursor, 2),
		"the End of Track object itself is delivered")
	_, err := cursor.Next(t.Context())
	assert.ErrorIs(t, err, ErrTrackEnded)

	// A cursor waiting when the track ends is woken with ErrTrackEnded.
	waiting := newTestTrack(t, Config{})
	waitingCursor := waiting.Cursor(loc(0, 0))
	result := make(chan error, 1)
	go func() {
		_, err := waitingCursor.Next(t.Context())
		if err == nil {
			_, err = waitingCursor.Next(t.Context())
		}
		result <- err
	}()
	endOnly := newObject(0, 0)
	endOnly.Status = StatusEndOfTrack
	require.NoError(t, waiting.Append(endOnly))
	assert.ErrorIs(t, <-result, ErrTrackEnded)
}

func TestCursorContextCancel(t *testing.T) {
	track := newTestTrack(t, Config{})
	cursor := track.Cursor(loc(0, 0))
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() {
		_, err := cursor.Next(ctx)
		result <- err
	}()
	cancel()
	assert.ErrorIs(t, <-result, context.Canceled)
}

// TestManyCursorsOneWriter: every cursor sees every object exactly once and
// in order while the publisher appends concurrently (run with -race).
func TestManyCursorsOneWriter(t *testing.T) {
	const groups, objectsPerGroup, cursors = 5, 40, 10
	track := newTestTrack(t, Config{})

	var expected []wire.Location
	for groupID := range uint64(groups) {
		for objectID := range uint64(objectsPerGroup) {
			expected = append(expected, loc(groupID, objectID))
		}
	}

	var readers sync.WaitGroup
	results := make([][]wire.Location, cursors)
	for i := range cursors {
		cursor := track.Cursor(loc(0, 0))
		readers.Go(func() {
			for {
				obj, err := cursor.Next(t.Context())
				if err != nil {
					// ErrTrackEnded is the expected end; anything else shows up
					// as a missing object in the comparison below.
					return
				}
				if obj.Status == StatusNormal {
					results[i] = append(results[i], obj.Location)
				}
			}
		})
	}

	for _, location := range expected {
		require.NoError(t, track.Append(newObject(location.Group, location.Object)))
	}
	end := newObject(groups, 0)
	end.Status = StatusEndOfTrack
	require.NoError(t, track.Append(end))

	readers.Wait()
	for i, got := range results {
		assert.Equal(t, expected, got, "cursor %d", i)
	}
}

// TestStuckCursorDoesNotBlockAppend: a cursor nobody reads from never
// slows the publisher.
func TestStuckCursorDoesNotBlockAppend(t *testing.T) {
	track := newTestTrack(t, Config{})
	_ = track.Cursor(loc(0, 0)) // never read

	done := make(chan struct{})
	go func() {
		for objectID := range uint64(1000) {
			_ = track.Append(newObject(0, objectID))
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Append blocked")
	}
}

// --- eviction (step 3) ---

func TestCursorFallsBehind(t *testing.T) {
	clock := newFakeClock()
	track := newTestTrack(t, Config{Retention: 10 * time.Second, Now: clock.Now})
	cursor := track.Cursor(loc(0, 0))

	appendAll(t, track, loc(0, 0), loc(0, 1))
	clock.Advance(10 * time.Second)
	appendAll(t, track, loc(1, 0)) // evicts group 0 before the cursor read it

	_, err := cursor.Next(t.Context())
	assert.ErrorIs(t, err, ErrTooFarBehind)
}

func TestCursorAtNewestIsNotBehind(t *testing.T) {
	clock := newFakeClock()
	track := newTestTrack(t, Config{Retention: 10 * time.Second, Now: clock.Now})
	cursor := track.Cursor(loc(0, 0))
	for groupID := range uint64(20) {
		appendAll(t, track, loc(groupID, 0))
		assert.Equal(t, []wire.Location{loc(groupID, 0)}, readLocations(t, cursor, 1))
		clock.Advance(5 * time.Second) // older groups keep being evicted
	}
}

func TestNewCursorBelowFloorMovesUp(t *testing.T) {
	clock := newFakeClock()
	track := newTestTrack(t, Config{Retention: 10 * time.Second, Now: clock.Now})
	appendAll(t, track, loc(0, 0))
	clock.Advance(10 * time.Second)
	appendAll(t, track, loc(1, 0)) // group 0 evicted

	cursor := track.Cursor(loc(0, 0))
	assert.Equal(t, []wire.Location{loc(1, 0)}, readLocations(t, cursor, 1),
		"starts at the oldest object still cached")
}

func TestCursorFinishedEvictedGroupIsNotBehind(t *testing.T) {
	clock := newFakeClock()
	track := newTestTrack(t, Config{Retention: 10 * time.Second, Now: clock.Now})
	appendAll(t, track, loc(5, 0), loc(5, 1))
	require.NoError(t, track.Append(objectWith(5, 2, nil, StatusEndOfGroup)))

	cursor := track.Cursor(loc(5, 0))
	readLocations(t, cursor, 3) // read all of group 5; the cursor is at (5,3)

	clock.Advance(10 * time.Second)
	appendAll(t, track, loc(6, 0)) // group 5 evicted: floor is (5,3), not (6,0)
	assert.Equal(t, []wire.Location{loc(6, 0)}, readLocations(t, cursor, 1))
}

// TestEvictionWithCursors: appends, lazy eviction and fast and slow cursors
// together (run with -race). Each cursor reads in order until it either
// reaches End of Track or falls behind.
func TestEvictionWithCursors(t *testing.T) {
	clock := newFakeClock()
	track := newTestTrack(t, Config{Retention: 3 * time.Second, Now: clock.Now})

	var readers sync.WaitGroup
	for i := range 6 {
		cursor := track.Cursor(loc(0, 0))
		slow := i%2 == 1
		readers.Go(func() {
			var previous *wire.Location
			for {
				obj, err := cursor.Next(t.Context())
				if err != nil {
					assert.True(t, errors.Is(err, ErrTrackEnded) || errors.Is(err, ErrTooFarBehind), "%v", err)
					return
				}
				if previous != nil {
					assert.True(t, previous.Less(obj.Location), "in order")
				}
				location := obj.Location
				previous = &location
				if slow {
					time.Sleep(time.Millisecond)
				}
			}
		})
	}
	for groupID := range uint64(50) {
		for objectID := range uint64(5) {
			require.NoError(t, track.Append(newObject(groupID, objectID)))
		}
		clock.Advance(time.Second)
	}
	require.NoError(t, track.Append(objectWith(50, 0, nil, StatusEndOfTrack)))
	readers.Wait()
}

// --- malformed tracks (step 4) ---

func TestCursorMalformedTrack(t *testing.T) {
	track := newTestTrack(t, Config{})
	appendAll(t, track, loc(0, 0), loc(0, 1))

	midRead := track.Cursor(loc(0, 0))
	readLocations(t, midRead, 1)

	waiting := track.Cursor(loc(0, 2))
	result := make(chan error, 1)
	go func() {
		_, err := waiting.Next(t.Context())
		result <- err
	}()
	time.Sleep(10 * time.Millisecond) // let it start waiting

	bad := newObject(0, 0)
	bad.Payload = []byte("changed")
	require.ErrorIs(t, track.Append(bad), ErrMalformedTrack)

	select {
	case err := <-result:
		assert.ErrorIs(t, err, ErrMalformedTrack, "a waiting cursor wakes with the error")
	case <-time.After(time.Second):
		t.Fatal("waiting cursor not woken")
	}
	_, err := midRead.Next(t.Context())
	assert.ErrorIs(t, err, ErrMalformedTrack, "a cursor mid-read gets it on its next call, though (0,1) is cached")
}
