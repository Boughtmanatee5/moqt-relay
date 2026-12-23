package track

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// testName is bbb/video.
var testName = wire.FullTrackName{Namespace: wire.Namespace{[]byte("bbb")}, Name: []byte("video")}

// newTestTrack returns an empty bbb/video track with no Track Properties.
func newTestTrack(t *testing.T, cfg Config) *Track {
	t.Helper()
	track, err := New(testName, nil, cfg)
	require.NoError(t, err)
	return track
}

// newNamedTrack returns an empty track with the given name and defaults.
func newNamedTrack(t *testing.T, name wire.FullTrackName) *Track {
	t.Helper()
	track, err := New(name, nil, Config{})
	require.NoError(t, err)
	return track
}

// newObject returns a normal object at {groupID, objectID} whose payload
// names its location, so tests can tell objects apart.
func newObject(groupID, objectID uint64) *Object {
	location := wire.Location{Group: groupID, Object: objectID}
	return &Object{Location: location, Priority: 128, Payload: []byte(location.String())}
}

// appendAll appends objects at the given {group, object} pairs.
func appendAll(t *testing.T, track *Track, locations ...wire.Location) {
	t.Helper()
	for _, location := range locations {
		require.NoError(t, track.Append(newObject(location.Group, location.Object)))
	}
}

func loc(groupID, objectID uint64) wire.Location {
	return wire.Location{Group: groupID, Object: objectID}
}

func TestNewTrack(t *testing.T) {
	properties := []byte{0x10, 0x40} // opaque to the cache
	track, err := New(testName, properties, Config{})
	require.NoError(t, err)
	assert.True(t, track.Name().Equal(testName))
	assert.Equal(t, properties, track.Properties())

	_, hasLargest := track.Largest()
	assert.False(t, hasLargest, "nothing appended yet")
}

func TestAppendUpdatesLargest(t *testing.T) {
	track := newTestTrack(t, Config{})
	before := time.Now()
	obj := newObject(0, 0)
	require.NoError(t, track.Append(obj))
	assert.False(t, obj.Arrived.Before(before), "Arrived is set by Append")

	appendAll(t, track, loc(0, 1), loc(1, 0))
	largest, hasLargest := track.Largest()
	require.True(t, hasLargest)
	assert.Equal(t, loc(1, 0), largest)
}

func TestAppendRejectsOutOfOrder(t *testing.T) {
	tests := []struct {
		name     string
		existing []wire.Location
		next     wire.Location
	}{
		// An identical duplicate is accepted: see TestDuplicates.
		{"earlier object", []wire.Location{loc(0, 5)}, loc(0, 4)},
		{"earlier group", []wire.Location{loc(3, 0)}, loc(2, 9)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			track := newTestTrack(t, Config{})
			appendAll(t, track, tc.existing...)
			assert.ErrorIs(t, track.Append(newObject(tc.next.Group, tc.next.Object)), ErrOutOfOrder)
		})
	}
}

func TestAppendAllowsSkippedIDs(t *testing.T) {
	track := newTestTrack(t, Config{})
	appendAll(t, track, loc(0, 0), loc(0, 3), loc(5, 2)) // skips are allowed; they mean Unknown
	largest, _ := track.Largest()
	assert.Equal(t, loc(5, 2), largest)
}

func TestAppendAfterEndOfTrack(t *testing.T) {
	track := newTestTrack(t, Config{})
	end := newObject(0, 1)
	end.Status = StatusEndOfTrack
	appendAll(t, track, loc(0, 0))
	require.NoError(t, track.Append(end))
	assert.ErrorIs(t, track.Append(newObject(1, 0)), ErrTrackEnded)
}

func TestLookup(t *testing.T) {
	track := newTestTrack(t, Config{})
	appendAll(t, track, loc(0, 0), loc(0, 1), loc(2, 0), loc(2, 2))

	for _, location := range []wire.Location{loc(0, 0), loc(0, 1), loc(2, 0), loc(2, 2)} {
		obj, state := track.Lookup(location)
		assert.Equal(t, StateExists, state, "%v", location)
		require.NotNil(t, obj)
		assert.Equal(t, location, obj.Location)
	}
	unknown := map[string]wire.Location{
		"skipped group":       loc(1, 0),
		"skipped object":      loc(2, 1),
		"after last in group": loc(0, 2),
		"past Largest Object": loc(3, 0),
	}
	for name, location := range unknown {
		obj, state := track.Lookup(location)
		assert.Equal(t, StateUnknown, state, name)
		assert.Nil(t, obj, name)
	}
}

func TestFirstAtOrAfter(t *testing.T) {
	track := newTestTrack(t, Config{})
	appendAll(t, track, loc(0, 0), loc(0, 4), loc(3, 1))

	tests := []struct {
		from wire.Location
		want *wire.Location // nil: nothing yet
	}{
		{loc(0, 0), &wire.Location{Group: 0, Object: 0}},
		{loc(0, 1), &wire.Location{Group: 0, Object: 4}}, // skips a gap within the group
		{loc(0, 5), &wire.Location{Group: 3, Object: 1}}, // moves to the next group
		{loc(1, 0), &wire.Location{Group: 3, Object: 1}}, // from a group that isn't cached
		{loc(3, 2), nil},
		{loc(9, 0), nil},
	}
	for _, tc := range tests {
		obj := track.firstAtOrAfter(tc.from)
		if tc.want == nil {
			assert.Nil(t, obj, "from %v", tc.from)
			continue
		}
		require.NotNil(t, obj, "from %v", tc.from)
		assert.Equal(t, *tc.want, obj.Location, "from %v", tc.from)
	}
}

func TestAfter(t *testing.T) {
	assert.Equal(t, loc(2, 6), after(loc(2, 5)))
	assert.Equal(t, loc(3, 0), after(loc(2, ^uint64(0))), "the last Object ID moves to the next group")
}

// --- object states (step 2) ---

// gapProperties encodes Prior Group ID Gap and/or Prior Object ID Gap
// properties; a negative value leaves that property out.
func gapProperties(t *testing.T, groupGap, objectGap int) []byte {
	t.Helper()
	var pairs wire.KeyValues
	if groupGap >= 0 {
		pairs = append(pairs, wire.KeyValue{Type: wire.PropPriorGroupIDGap, Value: uint64(groupGap)})
	}
	if objectGap >= 0 {
		pairs = append(pairs, wire.KeyValue{Type: wire.PropPriorObjectIDGap, Value: uint64(objectGap)})
	}
	encoded, err := wire.AppendKeyValues(nil, pairs)
	require.NoError(t, err)
	return encoded
}

func objectWith(groupID, objectID uint64, properties []byte, status Status) *Object {
	obj := newObject(groupID, objectID)
	obj.Properties = properties
	obj.Status = status
	return obj
}

func requireState(t *testing.T, track *Track, location wire.Location, want State) {
	t.Helper()
	_, state := track.Lookup(location)
	assert.Equal(t, want, state, "at %v", location)
}

const maxID = ^uint64(0)

func TestPriorGroupIDGap(t *testing.T) {
	track := newTestTrack(t, Config{})
	appendAll(t, track, loc(7, 0))
	require.NoError(t, track.Append(objectWith(10, 0, gapProperties(t, 2, -1), StatusNormal)))

	requireState(t, track, loc(7, 0), StateExists)
	requireState(t, track, loc(7, 1), StateUnknown) // group 7 isn't covered
	requireState(t, track, loc(8, 0), StateDoesNotExist)
	requireState(t, track, loc(9, maxID), StateDoesNotExist)
	requireState(t, track, loc(10, 0), StateExists)

	// More objects in group 10 may carry the same gap.
	require.NoError(t, track.Append(objectWith(10, 1, gapProperties(t, 2, -1), StatusNormal)))
	assert.Len(t, track.ranges, 1, "the same gap isn't recorded twice")
}

func TestPriorObjectIDGap(t *testing.T) {
	track := newTestTrack(t, Config{})
	appendAll(t, track, loc(3, 7))
	require.NoError(t, track.Append(objectWith(3, 10, gapProperties(t, -1, 2), StatusNormal)))

	requireState(t, track, loc(3, 7), StateExists)
	requireState(t, track, loc(3, 8), StateDoesNotExist)
	requireState(t, track, loc(3, 9), StateDoesNotExist)
	requireState(t, track, loc(3, 10), StateExists)

	// A gap of 0 declares nothing.
	require.NoError(t, track.Append(objectWith(3, 12, gapProperties(t, 0, 0), StatusNormal)))
	requireState(t, track, loc(3, 11), StateUnknown)
}

func TestEndOfGroup(t *testing.T) {
	track := newTestTrack(t, Config{})
	appendAll(t, track, loc(4, 0))
	require.NoError(t, track.Append(objectWith(4, 5, nil, StatusEndOfGroup)))

	requireState(t, track, loc(4, 3), StateUnknown) // before it: no information
	requireState(t, track, loc(4, 5), StateExists)  // the status object itself
	requireState(t, track, loc(4, 6), StateDoesNotExist)
	requireState(t, track, loc(4, maxID), StateDoesNotExist)
	requireState(t, track, loc(5, 0), StateUnknown)

	appendAll(t, track, loc(5, 0)) // the next group is fine

	malformed := newTestTrack(t, Config{})
	require.NoError(t, malformed.Append(objectWith(4, 5, nil, StatusEndOfGroup)))
	assert.ErrorIs(t, malformed.Append(newObject(4, 6)), ErrMalformedTrack, "nothing after End of Group in its group")
}

func TestEndOfTrackDeclaresTheRest(t *testing.T) {
	track := newTestTrack(t, Config{})
	require.NoError(t, track.Append(objectWith(2, 3, nil, StatusEndOfTrack)))
	requireState(t, track, loc(2, 3), StateExists)
	requireState(t, track, loc(2, 4), StateDoesNotExist)
	requireState(t, track, loc(9, 0), StateDoesNotExist)
	requireState(t, track, loc(maxID, maxID), StateDoesNotExist)
}

func TestMarkRange(t *testing.T) {
	track := newTestTrack(t, Config{})
	appendAll(t, track, loc(1, 0), loc(1, 5))

	require.NoError(t, track.MarkRange(StateDoesNotExist, loc(1, 1), loc(1, 3)))
	require.NoError(t, track.MarkRange(StateGone, loc(0, 0), loc(1, 2))) // overlaps both
	requireState(t, track, loc(0, 4), StateGone)
	requireState(t, track, loc(1, 0), StateExists)       // a cached object wins over Gone
	requireState(t, track, loc(1, 2), StateDoesNotExist) // Does Not Exist wins over Gone
	requireState(t, track, loc(1, 4), StateUnknown)

	assert.ErrorIs(t, track.MarkRange(StateDoesNotExist, loc(1, 4), loc(1, 6)), ErrMalformedTrack,
		"a cached object can't be declared Does Not Exist")
	assert.Error(t, track.MarkRange(StateExists, loc(2, 0), loc(2, 1)), "only Does Not Exist or Gone")
	assert.Error(t, track.MarkRange(StateGone, loc(2, 1), loc(2, 0)), "from after to")
}

func TestAppendMalformed(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, track *Track)
		next  func(t *testing.T) *Object
	}{
		{"object inside a Does Not Exist range",
			func(t *testing.T, track *Track) {
				require.NoError(t, track.MarkRange(StateDoesNotExist, loc(5, 0), loc(5, 9)))
			},
			func(t *testing.T) *Object { return newObject(5, 3) }},
		{"group gap larger than Group ID", nil,
			func(t *testing.T) *Object { return objectWith(1, 0, gapProperties(t, 2, -1), StatusNormal) }},
		{"object gap larger than Object ID", nil,
			func(t *testing.T) *Object { return objectWith(0, 1, gapProperties(t, -1, 2), StatusNormal) }},
		{"group gap covers a cached object",
			func(t *testing.T, track *Track) { appendAll(t, track, loc(8, 4)) },
			func(t *testing.T) *Object { return objectWith(10, 0, gapProperties(t, 2, -1), StatusNormal) }},
		{"object gap covers a cached object",
			func(t *testing.T, track *Track) { appendAll(t, track, loc(3, 9)) },
			func(t *testing.T) *Object { return objectWith(3, 10, gapProperties(t, -1, 2), StatusNormal) }},
		{"different group gaps in one group",
			func(t *testing.T, track *Track) {
				require.NoError(t, track.Append(objectWith(10, 0, gapProperties(t, 2, -1), StatusNormal)))
			},
			func(t *testing.T) *Object { return objectWith(10, 1, gapProperties(t, 3, -1), StatusNormal) }},
		{"group gap repeated in one object", nil,
			func(t *testing.T) *Object {
				// Type 0x3C value 2, then delta 0 (0x3C again) value 2.
				return objectWith(10, 0, []byte{0x3C, 0x02, 0x00, 0x02}, StatusNormal)
			}},
		{"undecodable properties", nil,
			func(t *testing.T) *Object { return objectWith(0, 0, []byte{0x3C}, StatusNormal) }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			track := newTestTrack(t, Config{})
			if tc.setup != nil {
				tc.setup(t, track)
			}
			largestBefore, hadLargest := track.Largest()
			spansBefore := track.Range(loc(0, 0), loc(20, 0))

			assert.ErrorIs(t, track.Append(tc.next(t)), ErrMalformedTrack)

			largestAfter, hasLargest := track.Largest()
			assert.Equal(t, hadLargest, hasLargest, "track unchanged")
			assert.Equal(t, largestBefore, largestAfter, "track unchanged")
			assert.Equal(t, spansBefore, track.Range(loc(0, 0), loc(20, 0)), "track unchanged")
		})
	}
}

// --- Range ---

// spanSummary is a Span without the object pointer, for comparisons.
type spanSummary struct {
	State State
	End   wire.Location
}

func summarize(spans []Span) []spanSummary {
	summaries := make([]spanSummary, len(spans))
	for i, span := range spans {
		summaries[i] = spanSummary{span.State, span.End}
		if span.State == StateExists && (span.Object == nil || span.Object.Location != span.End) {
			summaries[i].State = 255 // flag a broken Exists span
		}
	}
	return summaries
}

func TestRangeMixedStates(t *testing.T) {
	track := newTestTrack(t, Config{})
	appendAll(t, track, loc(0, 0), loc(0, 1))
	require.NoError(t, track.Append(objectWith(0, 2, nil, StatusEndOfGroup)))                // (0,3)+ Does Not Exist
	require.NoError(t, track.Append(objectWith(3, 4, gapProperties(t, 1, 2), StatusNormal))) // group 2 and (3,2)-(3,3)
	require.NoError(t, track.MarkRange(StateGone, loc(4, 0), loc(4, 9)))

	got := summarize(track.Range(loc(0, 0), loc(5, 0)))
	want := []spanSummary{
		{StateExists, loc(0, 0)},
		{StateExists, loc(0, 1)},
		{StateExists, loc(0, 2)},
		{StateDoesNotExist, loc(0, maxID)}, // after End of Group
		{StateUnknown, loc(1, maxID)},      // group 1: no information
		{StateDoesNotExist, loc(2, maxID)}, // Prior Group ID Gap
		{StateUnknown, loc(3, 1)},
		{StateDoesNotExist, loc(3, 3)}, // Prior Object ID Gap
		{StateExists, loc(3, 4)},
		{StateUnknown, loc(3, maxID)},
		{StateGone, loc(4, 9)},
		{StateUnknown, loc(5, 0)}, // past Largest Object: clamping is the caller's job
	}
	assert.Equal(t, want, got)
}

func TestRangeEdges(t *testing.T) {
	empty := newTestTrack(t, Config{})
	assert.Equal(t, []spanSummary{{StateUnknown, loc(3, 7)}}, summarize(empty.Range(loc(1, 0), loc(3, 7))))
	assert.Nil(t, empty.Range(loc(2, 0), loc(1, 0)), "from after to")

	track := newTestTrack(t, Config{})
	require.NoError(t, track.MarkRange(StateDoesNotExist, loc(1, 0), loc(1, 9)))
	assert.Equal(t, []spanSummary{{StateDoesNotExist, loc(1, 6)}}, summarize(track.Range(loc(1, 2), loc(1, 6))),
		"a range entirely inside one gap")

	// Adjacent and overlapping ranges of one state form a single run.
	require.NoError(t, track.MarkRange(StateDoesNotExist, loc(1, 10), loc(1, 12)))
	require.NoError(t, track.MarkRange(StateDoesNotExist, loc(1, 11), loc(1, 20)))
	assert.Equal(t, []spanSummary{{StateDoesNotExist, loc(1, 20)}, {StateUnknown, loc(1, 30)}},
		summarize(track.Range(loc(1, 0), loc(1, 30))))

	// Up to the very last Location.
	ended := newTestTrack(t, Config{})
	require.NoError(t, ended.Append(objectWith(0, 0, nil, StatusEndOfTrack)))
	assert.Equal(t, []spanSummary{{StateExists, loc(0, 0)}, {StateDoesNotExist, lastLocation}},
		summarize(ended.Range(loc(0, 0), lastLocation)))
}

func TestRangeGoneStopsAtDoesNotExist(t *testing.T) {
	track := newTestTrack(t, Config{})
	require.NoError(t, track.MarkRange(StateGone, loc(0, 0), loc(0, 9)))
	require.NoError(t, track.MarkRange(StateDoesNotExist, loc(0, 4), loc(0, 5)))
	assert.Equal(t, []spanSummary{
		{StateGone, loc(0, 3)},
		{StateDoesNotExist, loc(0, 5)},
		{StateGone, loc(0, 9)},
	}, summarize(track.Range(loc(0, 0), loc(0, 9))))
}

// TestRangeIsASnapshot: Range while the publisher appends (run with -race).
func TestRangeIsASnapshot(t *testing.T) {
	track := newTestTrack(t, Config{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for objectID := range uint64(500) {
			_ = track.Append(newObject(0, objectID))
		}
	}()
	for range 50 {
		spans := track.Range(loc(0, 0), loc(0, 499))
		require.NotEmpty(t, spans)
		assert.Equal(t, loc(0, 499), spans[len(spans)-1].End)
	}
	<-done
	assert.Len(t, track.Range(loc(0, 0), loc(0, 499)), 500)
}

func TestBefore(t *testing.T) {
	assert.Equal(t, loc(2, 4), before(loc(2, 5)))
	assert.Equal(t, loc(1, maxID), before(loc(2, 0)))
}

// --- eviction (step 3) ---

// fakeClock is a manually advanced clock, safe for concurrent use.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// maxCacheProperties encodes a MAX_CACHE_DURATION Track Property.
func maxCacheProperties(t *testing.T, milliseconds uint64) []byte {
	t.Helper()
	encoded, err := wire.AppendKeyValues(nil, wire.KeyValues{{Type: wire.PropMaxCacheDuration, Value: milliseconds}})
	require.NoError(t, err)
	return encoded
}

func TestRetentionEvictsWholeGroups(t *testing.T) {
	clock := newFakeClock()
	track := newTestTrack(t, Config{Retention: 10 * time.Second, Now: clock.Now})

	appendAll(t, track, loc(0, 0))
	clock.Advance(time.Second)
	appendAll(t, track, loc(0, 1)) // group 0's newest object arrives at +1s
	clock.Advance(4 * time.Second)
	appendAll(t, track, loc(1, 0)) // +5s
	clock.Advance(4 * time.Second)
	appendAll(t, track, loc(1, 1)) // +9s

	clock.Advance(2 * time.Second) // +11s: group 0's newest is 10s old
	requireState(t, track, loc(0, 0), StateUnknown)
	requireState(t, track, loc(0, 1), StateUnknown)
	requireState(t, track, loc(1, 0), StateExists)
	assert.Equal(t, loc(0, 2), track.floor, "just after the last evicted object")

	clock.Advance(5 * time.Second)                 // +16s: group 1's first object is 11s old, its newest only 7s
	requireState(t, track, loc(1, 0), StateExists) // a group partly inside the window stays whole
}

func TestRetentionKeepsNewestGroup(t *testing.T) {
	clock := newFakeClock()
	track := newTestTrack(t, Config{Retention: 10 * time.Second, Now: clock.Now})
	appendAll(t, track, loc(0, 0), loc(3, 0))

	clock.Advance(time.Hour) // the publisher stalled
	requireState(t, track, loc(0, 0), StateUnknown)
	requireState(t, track, loc(3, 0), StateExists)
	largest, _ := track.Largest()
	assert.Equal(t, loc(3, 0), largest, "Largest Object is unaffected by eviction")
}

func TestMaxCacheDurationPerObject(t *testing.T) {
	clock := newFakeClock()
	track, err := New(testName, maxCacheProperties(t, 3000), Config{Retention: time.Hour, Now: clock.Now})
	require.NoError(t, err)

	appendAll(t, track, loc(0, 0)) // +0s
	clock.Advance(2 * time.Second)
	appendAll(t, track, loc(0, 1)) // +2s
	clock.Advance(2 * time.Second)
	appendAll(t, track, loc(1, 0)) // +4s

	clock.Advance(500 * time.Millisecond)           // +4.5s
	requireState(t, track, loc(0, 0), StateUnknown) // expired, though its group is still partly cached
	requireState(t, track, loc(0, 1), StateExists)

	clock.Advance(500 * time.Millisecond) // +5s: (0,1) is exactly 3s old, which counts as expired
	requireState(t, track, loc(0, 1), StateUnknown)

	clock.Advance(2 * time.Second) // +7s: everything is at least 3s old
	requireState(t, track, loc(0, 1), StateUnknown)
	requireState(t, track, loc(1, 0), StateUnknown) // even the newest group: the spec's MUST wins
}

func TestParseMaxCacheDuration(t *testing.T) {
	tests := []struct {
		name       string
		properties []byte
		want       time.Duration
		has        bool
	}{
		{"absent", nil, 0, false},
		{"other properties only", []byte{0x10, 0x40}, 0, false},
		{"2.5 s", maxCacheProperties(t, 2500), 2500 * time.Millisecond, true},
		{"too large for time.Duration", maxCacheProperties(t, ^uint64(0)>>1), 0, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			track, err := New(testName, tc.properties, Config{})
			require.NoError(t, err)
			assert.Equal(t, tc.has, track.hasMaxCacheDuration)
			assert.Equal(t, tc.want, track.maxCacheDuration)
		})
	}

	_, err := New(testName, []byte{0x04, 0x01, 0x00, 0x02}, Config{}) // 0x04 twice
	assert.ErrorIs(t, err, ErrMalformedTrack)
	_, err = New(testName, []byte{0x04}, Config{}) // a type with no value
	assert.ErrorIs(t, err, ErrMalformedTrack)
}

func TestDefaultPriority(t *testing.T) {
	priority := func(value uint64) wire.KeyValue {
		return wire.KeyValue{Type: wire.PropDefaultPublisherPriority, Value: value}
	}
	tests := []struct {
		name       string
		properties []byte
		want       uint8
	}{
		{"absent", nil, 128},
		{"present", encodeProperties(t, priority(3)), 3},
		{"zero", encodeProperties(t, priority(0)), 0},
		{"255", encodeProperties(t, priority(255)), 255},
		{"inside Immutable Properties", encodeProperties(t, immutableProperties(t, priority(9))), 9},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			track, err := New(testName, tc.properties, Config{})
			require.NoError(t, err)
			assert.Equal(t, tc.want, track.DefaultPriority())
		})
	}

	_, err := New(testName, encodeProperties(t, priority(256)), Config{})
	assert.ErrorIs(t, err, ErrMalformedTrack, "above 255")
	_, err = New(testName, encodeProperties(t, immutableProperties(t, priority(2)), priority(1)), Config{})
	assert.ErrorIs(t, err, ErrMalformedTrack, "twice, counting Immutable Properties")

	obj := newObject(0, 0)
	obj.Properties = encodeProperties(t, priority(1))
	assert.ErrorIs(t, newTestTrack(t, Config{}).Append(obj), ErrMalformedTrack, "a Track Property on an object")
}

func TestRangesExpire(t *testing.T) {
	clock := newFakeClock()
	track, err := New(testName, maxCacheProperties(t, 5000), Config{Now: clock.Now})
	require.NoError(t, err)
	require.NoError(t, track.MarkRange(StateGone, loc(2, 0), loc(2, 9)))
	clock.Advance(5 * time.Second)
	requireState(t, track, loc(2, 3), StateUnknown) // the same limit applies to states (T§10.3)

	// Below the floor: dropped once eviction passes it.
	clock = newFakeClock()
	track = newTestTrack(t, Config{Retention: 10 * time.Second, Now: clock.Now})
	appendAll(t, track, loc(0, 0))
	require.NoError(t, track.MarkRange(StateDoesNotExist, loc(0, 1), loc(0, 3)))
	appendAll(t, track, loc(0, 5))
	clock.Advance(10 * time.Second)
	appendAll(t, track, loc(1, 0)) // evicts group 0; floor (0,6)
	assert.Empty(t, track.ranges)

	// End of Track runs to the last Location, so it's never below the floor.
	clock = newFakeClock()
	ended := newTestTrack(t, Config{Retention: 10 * time.Second, Now: clock.Now})
	require.NoError(t, ended.Append(objectWith(0, 0, nil, StatusEndOfTrack)))
	clock.Advance(time.Hour)
	requireState(t, ended, loc(5, 0), StateDoesNotExist)
}

func TestLazyEviction(t *testing.T) {
	clock := newFakeClock()
	track := newTestTrack(t, Config{Retention: 10 * time.Second, Now: clock.Now})
	appendAll(t, track, loc(0, 0))
	assert.True(t, track.nextEviction.IsZero(), "a single group is never evicted by retention")

	clock.Advance(time.Second)
	appendAll(t, track, loc(1, 0))
	assert.Equal(t, clock.Now().Add(9*time.Second), track.nextEviction, "group 0's newest + 10s")

	clock.Advance(20 * time.Second) // no appends from here
	requireState(t, track, loc(0, 0), StateUnknown)
	assert.True(t, track.nextEviction.IsZero())

	mcdClock := newFakeClock()
	mcdTrack, err := New(testName, maxCacheProperties(t, 3000), Config{Now: mcdClock.Now})
	require.NoError(t, err)
	appendAll(t, mcdTrack, loc(0, 0))
	assert.Equal(t, mcdClock.Now().Add(3*time.Second), mcdTrack.nextEviction)
	require.NoError(t, mcdTrack.MarkRange(StateGone, loc(1, 0), loc(1, 1)))
	assert.Equal(t, mcdClock.Now().Add(3*time.Second), mcdTrack.nextEviction, "the earliest of object and range")
}

// --- malformed tracks (step 4) ---

// objectIn returns a normal object in the given subgroup with the given
// Publisher Priority.
func objectIn(groupID, objectID, subgroupID uint64, priority uint8) *Object {
	obj := newObject(groupID, objectID)
	obj.Subgroup, obj.Priority = subgroupID, priority
	return obj
}

// TestMalformedConditions has one case per T§12.1 condition. In every case
// the track becomes malformed and the object that triggered it isn't cached.
func TestMalformedConditions(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(t *testing.T, track *Track)
		trigger func(t *testing.T, track *Track) (*Object, error)
	}{
		{"1: Publisher Priority changes within a subgroup",
			func(t *testing.T, track *Track) { require.NoError(t, track.Append(objectIn(0, 0, 0, 128))) },
			func(t *testing.T, track *Track) (*Object, error) {
				obj := objectIn(0, 1, 0, 7)
				return obj, track.Append(obj)
			}},
		{"2: object after the subgroup's final object",
			func(t *testing.T, track *Track) {
				require.NoError(t, track.Append(objectIn(0, 0, 0, 128)))
				require.NoError(t, track.EndSubgroup(0, 0, 0, false))
			},
			func(t *testing.T, track *Track) (*Object, error) {
				obj := objectIn(0, 1, 0, 128)
				return obj, track.Append(obj)
			}},
		{"3: subgroup ends with two different final objects",
			func(t *testing.T, track *Track) {
				require.NoError(t, track.Append(objectIn(0, 0, 0, 128)))
				require.NoError(t, track.EndSubgroup(0, 0, 0, false))
			},
			func(t *testing.T, track *Track) (*Object, error) { return nil, track.EndSubgroup(0, 0, 5, false) }},
		{"4: object after End of Group",
			func(t *testing.T, track *Track) {
				require.NoError(t, track.Append(objectWith(0, 0, nil, StatusEndOfGroup)))
			},
			func(t *testing.T, track *Track) (*Object, error) {
				obj := newObject(0, 1)
				return obj, track.Append(obj)
			}},
		{"5: object after End of Track",
			func(t *testing.T, track *Track) {
				require.NoError(t, track.Append(objectWith(0, 0, nil, StatusEndOfTrack)))
			},
			func(t *testing.T, track *Track) (*Object, error) {
				obj := newObject(1, 0)
				err := track.Append(obj)
				assert.ErrorIs(t, err, ErrTrackEnded, "matches both errors")
				return obj, err
			}},
		{"6: duplicate with a different payload",
			func(t *testing.T, track *Track) { appendAll(t, track, loc(0, 0)) },
			func(t *testing.T, track *Track) (*Object, error) {
				obj := newObject(0, 0)
				obj.Payload = []byte("different")
				return obj, track.Append(obj)
			}},
		{"6: duplicate with different Immutable Properties",
			func(t *testing.T, track *Track) {
				obj := newObject(0, 0)
				obj.Properties = encodeProperties(t, immutableProperties(t, wire.KeyValue{Type: 0x10, Value: 1}))
				require.NoError(t, track.Append(obj))
			},
			func(t *testing.T, track *Track) (*Object, error) {
				obj := newObject(0, 0)
				obj.Properties = encodeProperties(t, immutableProperties(t, wire.KeyValue{Type: 0x10, Value: 2}))
				return obj, track.Append(obj)
			}},
		{"7: duplicate with a different Delivery Mode",
			func(t *testing.T, track *Track) { appendAll(t, track, loc(0, 0)) },
			func(t *testing.T, track *Track) (*Object, error) {
				obj := newObject(0, 0)
				obj.Mode = ModeDatagram
				return obj, track.Append(obj)
			}},
		{"8: Track-only property on an object", nil,
			func(t *testing.T, track *Track) (*Object, error) {
				obj := objectWith(0, 0, encodeProperties(t, wire.KeyValue{Type: wire.PropMaxCacheDuration, Value: 1}), StatusNormal)
				return obj, track.Append(obj)
			}},
		{"9: property repeated", nil,
			func(t *testing.T, track *Track) (*Object, error) {
				obj := objectWith(5, 0, []byte{0x3C, 0x01, 0x00, 0x01}, StatusNormal)
				return obj, track.Append(obj)
			}},
		{"10: object after it was declared Does Not Exist",
			func(t *testing.T, track *Track) {
				require.NoError(t, track.MarkRange(StateDoesNotExist, loc(0, 0), loc(0, 9)))
			},
			func(t *testing.T, track *Track) (*Object, error) {
				obj := newObject(0, 3)
				return obj, track.Append(obj)
			}},
		{"10: declared Does Not Exist after it was received",
			func(t *testing.T, track *Track) { appendAll(t, track, loc(0, 3)) },
			func(t *testing.T, track *Track) (*Object, error) {
				return nil, track.MarkRange(StateDoesNotExist, loc(0, 0), loc(0, 9))
			}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			track := newTestTrack(t, Config{})
			if tc.setup != nil {
				tc.setup(t, track)
			}
			trigger, err := tc.trigger(t, track)
			assert.ErrorIs(t, err, ErrMalformedTrack)
			assert.ErrorIs(t, track.Malformed(), ErrMalformedTrack, "the track is now malformed")
			if trigger != nil {
				cached, _ := track.Lookup(trigger.Location)
				assert.NotSame(t, trigger, cached, "the triggering object is never cached (T§12.1)")
			}
		})
	}
}

func TestMalformedIsSticky(t *testing.T) {
	track := newTestTrack(t, Config{})
	require.NoError(t, track.Append(objectIn(0, 0, 0, 128)))
	firstErr := track.Append(objectIn(0, 1, 0, 7)) // priority change
	require.ErrorIs(t, firstErr, ErrMalformedTrack)

	assert.Equal(t, firstErr, track.Append(newObject(1, 0)), "a valid object is refused too")
	assert.Equal(t, firstErr, track.MarkRange(StateGone, loc(5, 0), loc(5, 1)))
	assert.Equal(t, firstErr, track.EndSubgroup(0, 0, 0, false))
	assert.Equal(t, firstErr, track.Malformed(), "the first error is kept")

	obj, state := track.Lookup(loc(0, 0))
	assert.Equal(t, StateExists, state, "lookups still answer")
	assert.NotNil(t, obj)
}

func TestOutOfOrderIsNotMalformed(t *testing.T) {
	track := newTestTrack(t, Config{})
	appendAll(t, track, loc(0, 5))
	assert.ErrorIs(t, track.Append(newObject(0, 4)), ErrOutOfOrder)
	assert.NoError(t, track.Malformed(), "a limitation of the cache, not a fault in the track")
	appendAll(t, track, loc(0, 6))
}

func TestSubgroupsAreIndependent(t *testing.T) {
	track := newTestTrack(t, Config{})
	require.NoError(t, track.Append(objectIn(0, 0, 0, 128)))
	require.NoError(t, track.Append(objectIn(0, 1, 1, 7)), "another subgroup may use another priority")
	require.NoError(t, track.EndSubgroup(0, 0, 0, false))
	require.NoError(t, track.Append(objectIn(0, 2, 1, 7)), "another subgroup's final doesn't apply")
	require.NoError(t, track.Append(objectIn(1, 0, 0, 7)), "a new group starts its subgroups afresh")
	require.NoError(t, track.EndSubgroup(0, 0, 0, false), "the same final again is fine")
}

func TestDuplicates(t *testing.T) {
	t.Run("identical: accepted, cursors not woken", func(t *testing.T) {
		track := newTestTrack(t, Config{})
		appendAll(t, track, loc(0, 0), loc(0, 1))
		cursor := track.Cursor(loc(0, 2)) // waiting for the next new object
		woken := make(chan struct{})
		go func() {
			if _, err := cursor.Next(t.Context()); err == nil {
				close(woken)
			}
		}()

		require.NoError(t, track.Append(newObject(0, 0)))
		select {
		case <-woken:
			t.Fatal("a duplicate woke a cursor")
		case <-time.After(20 * time.Millisecond):
		}
		appendAll(t, track, loc(0, 2))
		<-woken
	})

	t.Run("mutable properties differ: replaced, Arrived kept", func(t *testing.T) {
		clock := newFakeClock()
		track := newTestTrack(t, Config{Now: clock.Now})
		original := objectWith(0, 0, encodeProperties(t, wire.KeyValue{Type: 0x10, Value: 1}), StatusNormal)
		require.NoError(t, track.Append(original))
		arrived := original.Arrived

		clock.Advance(time.Second)
		replacement := objectWith(0, 0, encodeProperties(t, wire.KeyValue{Type: 0x10, Value: 2}), StatusNormal)
		require.NoError(t, track.Append(replacement))

		cached, _ := track.Lookup(loc(0, 0))
		assert.Same(t, replacement, cached, "the most recent properties replace the cached ones (T§8.4)")
		assert.Equal(t, arrived, cached.Arrived, "MAX_CACHE_DURATION still counts from first arrival")
		assert.Equal(t, encodeProperties(t, wire.KeyValue{Type: 0x10, Value: 1}), original.Properties,
			"a reader holding the old object keeps it unchanged")
	})

	t.Run("after End of Track", func(t *testing.T) {
		track := newTestTrack(t, Config{})
		appendAll(t, track, loc(0, 0))
		require.NoError(t, track.Append(objectWith(0, 1, nil, StatusEndOfTrack)))
		assert.NoError(t, track.Append(newObject(0, 0)), "a duplicate isn't 'after' End of Track")
	})

	t.Run("different status is malformed", func(t *testing.T) {
		track := newTestTrack(t, Config{})
		require.NoError(t, track.Append(objectWith(0, 0, nil, StatusEndOfGroup)))
		assert.ErrorIs(t, track.Append(newObject(0, 0)), ErrMalformedTrack)
	})
}

func TestEndSubgroup(t *testing.T) {
	t.Run("END_OF_GROUP marks the rest of the group Does Not Exist", func(t *testing.T) {
		track := newTestTrack(t, Config{})
		appendAll(t, track, loc(2, 0), loc(2, 1))
		require.NoError(t, track.EndSubgroup(2, 0, 1, true))
		requireState(t, track, loc(2, 1), StateExists)
		requireState(t, track, loc(2, 2), StateDoesNotExist)
		requireState(t, track, loc(2, maxID), StateDoesNotExist)
		requireState(t, track, loc(3, 0), StateUnknown)
	})
	t.Run("final below an object already cached in the subgroup", func(t *testing.T) {
		track := newTestTrack(t, Config{})
		appendAll(t, track, loc(0, 0), loc(0, 3))
		assert.ErrorIs(t, track.EndSubgroup(0, 0, 2, false), ErrMalformedTrack)
	})
	t.Run("END_OF_GROUP covering another subgroup's cached object", func(t *testing.T) {
		track := newTestTrack(t, Config{})
		require.NoError(t, track.Append(objectIn(0, 0, 0, 128)))
		require.NoError(t, track.Append(objectIn(0, 5, 1, 128)))
		assert.ErrorIs(t, track.EndSubgroup(0, 0, 0, true), ErrMalformedTrack)
	})
	t.Run("a group that isn't cached records only END_OF_GROUP", func(t *testing.T) {
		track := newTestTrack(t, Config{})
		require.NoError(t, track.EndSubgroup(9, 0, 3, true))
		requireState(t, track, loc(9, 3), StateUnknown)
		requireState(t, track, loc(9, 4), StateDoesNotExist)
	})
}

// timeoutProperties encodes delivery timeout properties, in milliseconds;
// 0 leaves one out.
func timeoutProperties(t *testing.T, objectMilliseconds, subgroupMilliseconds uint64) []byte {
	t.Helper()
	var pairs wire.KeyValues
	if objectMilliseconds != 0 {
		pairs = append(pairs, wire.KeyValue{Type: wire.PropObjectDeliveryTimeout, Value: objectMilliseconds})
	}
	if subgroupMilliseconds != 0 {
		pairs = append(pairs, wire.KeyValue{Type: wire.PropSubgroupDeliveryTimeout, Value: subgroupMilliseconds})
	}
	return encodeProperties(t, pairs...)
}

func TestAppendStampsDeliveryTimeouts(t *testing.T) {
	trackTimeouts := DeliveryTimeouts{Object: 100 * time.Millisecond, Subgroup: 200 * time.Millisecond}
	newTimeoutTrack := func(t *testing.T) *Track {
		track, err := New(testName, timeoutProperties(t, 100, 200), Config{})
		require.NoError(t, err)
		return track
	}

	t.Run("the Track Properties by default", func(t *testing.T) {
		track := newTimeoutTrack(t)
		obj := newObject(0, 0)
		obj.Timeouts = DeliveryTimeouts{Object: time.Hour} // replaced
		require.NoError(t, track.Append(obj))
		assert.Equal(t, trackTimeouts, obj.Timeouts)
	})

	t.Run("the first object overrides them for its subgroup", func(t *testing.T) {
		track := newTimeoutTrack(t)
		first := objectWith(0, 0, timeoutProperties(t, 50, 0), StatusNormal)
		require.NoError(t, track.Append(first))
		second := objectWith(0, 1, timeoutProperties(t, 9, 9), StatusNormal) // ignored: not the first
		require.NoError(t, track.Append(second))
		otherSubgroup := objectIn(0, 2, 1, 128)
		require.NoError(t, track.Append(otherSubgroup))

		want := DeliveryTimeouts{Object: 50 * time.Millisecond, Subgroup: 200 * time.Millisecond}
		assert.Equal(t, want, first.Timeouts)
		assert.Equal(t, want, second.Timeouts)
		assert.Equal(t, trackTimeouts, otherSubgroup.Timeouts, "another subgroup keeps the Track values")
		next := newObject(1, 0)
		require.NoError(t, track.Append(next))
		assert.Equal(t, trackTimeouts, next.Timeouts, "and so does the next group")
	})

	t.Run("datagrams use the Track Properties only", func(t *testing.T) {
		track := newTimeoutTrack(t)
		datagram := objectWith(0, 0, timeoutProperties(t, 50, 0), StatusNormal)
		datagram.Mode = ModeDatagram
		require.NoError(t, track.Append(datagram))
		assert.Equal(t, trackTimeouts, datagram.Timeouts)
	})

	t.Run("a replacing duplicate keeps them", func(t *testing.T) {
		track := newTimeoutTrack(t)
		require.NoError(t, track.Append(objectWith(0, 0, timeoutProperties(t, 50, 0), StatusNormal)))
		replacement := objectWith(0, 0, encodeProperties(t, wire.KeyValue{Type: 0x10, Value: 1}), StatusNormal)
		require.NoError(t, track.Append(replacement))
		cached, _ := track.Lookup(loc(0, 0))
		assert.Same(t, replacement, cached)
		assert.Equal(t, 50*time.Millisecond, cached.Timeouts.Object)
	})
}

// Datagrams belong to no subgroup: their zero Subgroup field mustn't tie
// them to subgroup 0's priority or final object.
func TestDatagramsIgnoreSubgroupRules(t *testing.T) {
	datagram := func(groupID, objectID uint64, priority uint8) *Object {
		obj := objectIn(groupID, objectID, 0, priority)
		obj.Mode = ModeDatagram
		return obj
	}
	track := newTestTrack(t, Config{})
	require.NoError(t, track.Append(objectIn(0, 0, 0, 128)))
	require.NoError(t, track.Append(datagram(0, 1, 5)), "a different priority from subgroup 0")
	require.NoError(t, track.EndSubgroup(0, 0, 0, false), "subgroup 0 ends before the datagram")
	require.NoError(t, track.Append(datagram(0, 2, 7)), "after subgroup 0's final object")
	require.NoError(t, track.Append(objectIn(1, 0, 0, 3)), "subgroup 0 of the next group keeps its own priority")
}

// The step 2 and 3 signals also work when the property is inside Immutable
// Properties (T§10.7).
func TestSignalsInsideImmutableProperties(t *testing.T) {
	track := newTestTrack(t, Config{})
	properties := encodeProperties(t, immutableProperties(t, wire.KeyValue{Type: wire.PropPriorGroupIDGap, Value: 2}))
	require.NoError(t, track.Append(objectWith(10, 0, properties, StatusNormal)))
	requireState(t, track, loc(8, 0), StateDoesNotExist)
	requireState(t, track, loc(9, 0), StateDoesNotExist)

	clock := newFakeClock()
	trackProperties := encodeProperties(t, immutableProperties(t, wire.KeyValue{Type: wire.PropMaxCacheDuration, Value: 1000}))
	cached, err := New(testName, trackProperties, Config{Now: clock.Now})
	require.NoError(t, err)
	appendAll(t, cached, loc(0, 0))
	clock.Advance(time.Second)
	requireState(t, cached, loc(0, 0), StateUnknown)
}

func TestNewRejectsObjectOnlyTrackProperty(t *testing.T) {
	_, err := New(testName, encodeProperties(t, wire.KeyValue{Type: wire.PropPriorGroupIDGap, Value: 1}), Config{})
	assert.ErrorIs(t, err, ErrMalformedTrack)
}
