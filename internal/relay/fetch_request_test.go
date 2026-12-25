package relay

import (
	"context"
	"io"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport/moqtest"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

func TestResolveFetch(t *testing.T) {
	largest := loc(5, 3)
	for _, tc := range []struct {
		name           string
		filter         wire.LocationFilter
		hasLargest     bool
		from, to       wire.Location
		largestInRange bool
		err            error
	}{
		{name: "none: the whole track", filter: wire.LocationFilter{Type: wire.FilterNone}, hasLargest: true,
			from: loc(0, 0), to: largest, largestInRange: true},
		{name: "absolute start", filter: wire.LocationFilter{Type: wire.FilterAbsoluteStart, StartGroup: 4, StartObject: 2}, hasLargest: true,
			from: loc(4, 2), to: largest, largestInRange: true},
		{name: "start at Largest Object", filter: wire.LocationFilter{Type: wire.FilterAbsoluteStart, StartGroup: 5, StartObject: 3}, hasLargest: true,
			from: largest, to: largest, largestInRange: true},
		{name: "group end before Largest Object", filter: wire.LocationFilter{Type: wire.FilterAbsoluteStartGroupEnd, StartGroup: 2, EndGroupDelta: 1}, hasLargest: true,
			from: loc(2, 0), to: loc(3, math.MaxUint64)},
		{name: "group end in Largest Object's group", filter: wire.LocationFilter{Type: wire.FilterAbsoluteStartGroupEnd, StartGroup: 4, EndGroupDelta: 1}, hasLargest: true,
			from: loc(4, 0), to: largest, largestInRange: true},
		{name: "absolute range inside", filter: wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: 1, StartObject: 1, EndGroupDelta: 2, EndObject: 4}, hasLargest: true,
			from: loc(1, 1), to: loc(3, 4)},
		{name: "absolute range past Largest Object", filter: wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: 5, EndGroupDelta: 9, EndObject: 0}, hasLargest: true,
			from: loc(5, 0), to: largest, largestInRange: true},
		{name: "absolute range ending at Largest Object", filter: wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: 5, EndObject: 3}, hasLargest: true,
			from: loc(5, 0), to: largest, largestInRange: true},
		{name: "relative start", filter: wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 1}, hasLargest: true, err: errRelativeFetch},
		{name: "next object", filter: wire.LocationFilter{Type: wire.FilterNextObject}, hasLargest: true, err: errRelativeFetch},
		{name: "empty track", filter: wire.LocationFilter{Type: wire.FilterNone}, err: errEmptyTrack},
		{name: "start after Largest Object", filter: wire.LocationFilter{Type: wire.FilterAbsoluteStart, StartGroup: 5, StartObject: 4}, hasLargest: true, err: errFetchTooLate},
		{name: "range ends before it starts", filter: wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: 3, StartObject: 5, EndObject: 4}, hasLargest: true, err: errInvalidRange},
	} {
		t.Run(tc.name, func(t *testing.T) {
			from, to, largestInRange, err := resolveFetch(tc.filter, largest, tc.hasLargest)
			if tc.err != nil {
				assert.ErrorIs(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.from, from)
			assert.Equal(t, tc.to, to)
			assert.Equal(t, tc.largestInRange, largestInRange)
		})
	}
}

// fetchTrack adds bbb/video to the relay with group 0 (objects 0 and 1,
// then End of Group) and group 2 (objects 0 and 1); group 1 was never
// published, so it's Unknown. Largest Object is {2,1}.
func fetchTrack(t *testing.T, pp *peerPair, properties []byte) *track.Track {
	t.Helper()
	source := pp.addTrack(t, properties)
	appendObjects(t, source, object(0, 0, 0), object(0, 1, 0), status(0, 2, 0, track.StatusEndOfGroup), object(2, 0, 0), object(2, 1, 0))
	return source
}

func (pp *peerPair) fetch(t *testing.T, params wire.SubscriptionParams) (*FetchRequest, error) {
	t.Helper()
	return pp.client.Fetch(t.Context(), pp.clientSn, testName, params)
}

func absoluteRange(startGroup, startObject, endGroup, endObject uint64) wire.SubscriptionParams {
	return wire.SubscriptionParams{HasLocationFilter: true, LocationFilter: wire.LocationFilter{Type: wire.FilterAbsoluteRange,
		StartGroup: startGroup, StartObject: startObject, EndGroupDelta: endGroup - startGroup, EndObject: endObject}}
}

// waitUnregistered waits until the client has forgotten the FETCH's fill.
func waitUnregistered(t *testing.T, pp *peerPair, fetch *FetchRequest) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, registered := pp.client.fills.Lookup(fetch.RequestID())
		return !registered
	}, 5*time.Second, time.Millisecond)
}

// The whole track, the default: REQUEST_OK with LARGEST_OBJECT (it's in
// the range) and the Track Properties, then every cached object in order,
// End of Group after group 0, group 1 as Unknown, and FIN.
func TestFetchWholeTrack(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			pp := newPeerPair(t, tr.Pair, tr.WebTransport)
			properties := []byte{0x10, 0x05}
			fetchTrack(t, pp, properties)

			fetch, err := pp.fetch(t, wire.SubscriptionParams{})
			require.NoError(t, err)
			reply := fetch.Reply()
			assert.True(t, reply.HasLargestObject)
			assert.Equal(t, loc(2, 1), reply.LargestObject)
			assert.Equal(t, properties, reply.TrackProperties)

			entries, err := collectFill(t, fetch.Entries())
			require.ErrorIs(t, err, io.EOF, "the FETCH stream ends with FIN")
			assert.Equal(t, []wire.Location{loc(0, 0), loc(0, 1), loc(2, 0), loc(2, 1)}, fillLocations(entries))
			assert.Equal(t, []byte(loc(2, 0).String()), entries[len(entries)-2].Payload)
			var kinds []wire.FetchEntryKind
			for _, entry := range entries {
				kinds = append(kinds, entry.Kind)
			}
			assert.Equal(t, []wire.FetchEntryKind{wire.FetchObject, wire.FetchObject, wire.FetchEndOfGroup, wire.FetchEndOfRange,
				wire.FetchObject, wire.FetchObject}, kinds)
			assert.Equal(t, wire.RangeUnknown, entries[3].Range, "group 1 was never cached")
			waitUnregistered(t, pp, fetch)
		})
	}
}

// A range ending before Largest Object: no LARGEST_OBJECT, and the
// response stops at the requested end.
func TestFetchBoundedRange(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	fetchTrack(t, pp, nil)
	fetch, err := pp.fetch(t, absoluteRange(0, 1, 2, 0))
	require.NoError(t, err)
	assert.False(t, fetch.Reply().HasLargestObject)
	entries, err := collectFill(t, fetch.Entries())
	require.ErrorIs(t, err, io.EOF)
	assert.Equal(t, []wire.Location{loc(0, 1), loc(2, 0)}, fillLocations(entries))
}

// Descending group order: the newest group first, objects ascending in each.
func TestFetchDescending(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	fetchTrack(t, pp, nil)
	params := absoluteRange(0, 0, 2, 1)
	params.GroupOrder = wire.GroupOrderDescending
	fetch, err := pp.fetch(t, params)
	require.NoError(t, err)
	entries, err := collectFill(t, fetch.Entries())
	require.ErrorIs(t, err, io.EOF)
	assert.Equal(t, []wire.Location{loc(2, 0), loc(2, 1), loc(0, 0), loc(0, 1)}, fillLocations(entries))
}

// INCLUDE_PROPERTIES 0 leaves the Track Properties out of REQUEST_OK.
func TestFetchWithoutTrackProperties(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	fetchTrack(t, pp, []byte{0x10, 0x05})
	fetch, err := pp.fetch(t, wire.SubscriptionParams{IncludeProperties: false, HasIncludeProperties: true})
	require.NoError(t, err)
	assert.Empty(t, fetch.Reply().TrackProperties)
	_, err = collectFill(t, fetch.Entries())
	require.ErrorIs(t, err, io.EOF)
}

func TestFetchRejections(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)

	_, err := pp.fetch(t, wire.SubscriptionParams{})
	requireRejected(t, err, wire.ReqErrDoesNotExist)

	source := pp.addTrack(t, nil)
	_, err = pp.fetch(t, wire.SubscriptionParams{})
	requireRejected(t, err, wire.ReqErrInvalidRange) // nothing published yet

	appendObjects(t, source, object(3, 0, 0))
	for _, filter := range []wire.LocationFilter{
		{Type: wire.FilterRelativeStart, StartGroup: 1},
		{Type: wire.FilterNextObject},
		{Type: wire.FilterAbsoluteStart, StartGroup: 4},
		{Type: wire.FilterAbsoluteRange, StartGroup: 3, StartObject: 2, EndObject: 1},
	} {
		_, err = pp.fetch(t, wire.SubscriptionParams{LocationFilter: filter, HasLocationFilter: true})
		requireRejected(t, err, wire.ReqErrInvalidRange)
	}

	_, err = pp.fetch(t, wire.SubscriptionParams{RangeFilters: []wire.RangeFilter{{Type: wire.ParamSubgroupFilter, Value: []byte{0x00, 0x01, 0x00, 0x05}}}})
	requireRejected(t, err, wire.ReqErrInvalidFilter)

	// The session is still fine.
	fetch, err := pp.fetch(t, wire.SubscriptionParams{})
	require.NoError(t, err)
	_, err = collectFill(t, fetch.Entries())
	require.ErrorIs(t, err, io.EOF)
}

// A REQUEST_UPDATE changing the priority is accepted, and the response
// still completes.
func TestFetchUpdatePriority(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	source := fetchTrack(t, pp, nil)
	for group := uint64(3); group < 40; group++ { // enough that the update lands mid-response, usually
		for objectID := range uint64(10) {
			obj := object(group, objectID, 0)
			obj.Payload = make([]byte, 8<<10)
			appendObjects(t, source, obj)
		}
	}
	fetch, err := pp.fetch(t, wire.SubscriptionParams{})
	require.NoError(t, err)
	require.NoError(t, fetch.UpdatePriority(t.Context(), 3))
	entries, err := collectFill(t, fetch.Entries())
	require.ErrorIs(t, err, io.EOF)
	assert.Len(t, fillLocations(entries), 4+37*10)
}

// Cancel ends the request's entries at once and forgets its fill; the
// relay resets its streams, and the session carries on.
func TestFetchCancel(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	fetchTrack(t, pp, nil)
	fetch, err := pp.fetch(t, wire.SubscriptionParams{})
	require.NoError(t, err)
	fetch.Cancel()
	fetch.Cancel() // idempotent
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		_, err := fetch.Entries().Next(ctx)
		if err != nil {
			assert.ErrorIs(t, err, context.Canceled)
			break
		}
	}
	waitUnregistered(t, pp, fetch)
	assert.ErrorIs(t, fetch.UpdatePriority(t.Context(), 1), context.Canceled)

	next, err := pp.fetch(t, wire.SubscriptionParams{})
	require.NoError(t, err)
	_, err = collectFill(t, next.Entries())
	require.ErrorIs(t, err, io.EOF)
}

// A malformed track is refused with MALFORMED_TRACK (T§12.1).
func TestFetchMalformedTrack(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	source := fetchTrack(t, pp, nil)
	changed := object(2, 1, 0)
	changed.Payload = []byte("different")
	require.ErrorIs(t, source.Append(changed), track.ErrMalformedTrack)

	_, err := pp.fetch(t, wire.SubscriptionParams{})
	requireRejected(t, err, wire.ReqErrMalformedTrack)
}
