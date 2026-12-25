package relay

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/session"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

func TestResolveFilter(t *testing.T) {
	largest := wire.Location{Group: 10, Object: 4} // Next Object {10,5}, Next Group {11,0}
	endOf := func(group, object uint64) *wire.Location { return &wire.Location{Group: group, Object: object} }
	tests := []struct {
		name       string
		filter     wire.LocationFilter
		largest    wire.Location
		hasLargest bool
		start      wire.Location
		end        *wire.Location
	}{
		{"none: Next Object", wire.LocationFilter{Type: wire.FilterNone}, largest, true, loc(10, 5), nil},
		{"Next Object", wire.LocationFilter{Type: wire.FilterNextObject}, largest, true, loc(10, 5), nil},
		{"empty track: {0,0}", wire.LocationFilter{Type: wire.FilterNextObject}, wire.Location{}, false, loc(0, 0), nil},
		{"Relative Start 0: Next Group", wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 0}, largest, true, loc(11, 0), nil},
		{"Relative Start 1: the current group, so Next Object", wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 1}, largest, true, loc(10, 5), nil},
		{"Relative Start beyond group 0", wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 50}, largest, true, loc(10, 5), nil},
		{"Relative Start on an empty track", wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 0}, wire.Location{}, false, loc(0, 0), nil},
		{"Relative Start 0 at the last Group ID", wire.LocationFilter{Type: wire.FilterRelativeStart}, loc(math.MaxUint64, 0), true, loc(math.MaxUint64, 1), nil},
		{"Absolute Start in the past", wire.LocationFilter{Type: wire.FilterAbsoluteStart, StartGroup: 3, StartObject: 2}, largest, true, loc(10, 5), nil},
		{"Absolute Start in the future", wire.LocationFilter{Type: wire.FilterAbsoluteStart, StartGroup: 12, StartObject: 2}, largest, true, loc(12, 2), nil},
		{"Absolute Start, Group End", wire.LocationFilter{Type: wire.FilterAbsoluteStartGroupEnd, StartGroup: 12, EndGroupDelta: 3}, largest, true,
			loc(12, 0), endOf(15, math.MaxUint64)},
		{"Absolute Range", wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: 12, StartObject: 1, EndGroupDelta: 0, EndObject: 7}, largest, true,
			loc(12, 1), endOf(12, 7)},
		{"Absolute Range entirely in the past", wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: 1, EndGroupDelta: 1, EndObject: 0}, largest, true,
			loc(10, 5), endOf(2, 0)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			start, end, err := resolveFilter(tc.filter, tc.largest, tc.hasLargest)
			require.NoError(t, err)
			assert.Equal(t, tc.start, start)
			assert.Equal(t, tc.end, end)
		})
	}

	_, _, err := resolveFilter(wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: 5, StartObject: 9, EndObject: 3}, largest, true)
	assert.ErrorIs(t, err, errInvalidRange, "ends before it starts")
}

func TestNextObject(t *testing.T) {
	assert.Equal(t, loc(0, 0), nextObject(wire.Location{}, false))
	assert.Equal(t, loc(3, 5), nextObject(loc(3, 4), true))
	assert.Equal(t, loc(4, 0), nextObject(loc(3, math.MaxUint64), true))
}

func TestResolveFill(t *testing.T) {
	largest := loc(10, 4)
	tests := []struct {
		name     string
		filter   wire.LocationFilter
		from, to wire.Location
		ok       bool
	}{
		{"none: the whole track", wire.LocationFilter{Type: wire.FilterNone}, loc(0, 0), largest, true},
		{"Next Object: empty", wire.LocationFilter{Type: wire.FilterNextObject}, wire.Location{}, wire.Location{}, false},
		{"Relative Start 0: empty", wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 0}, wire.Location{}, wire.Location{}, false},
		{"Relative Start 1: the current group", wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 1}, loc(10, 0), largest, true},
		{"Relative Start 3", wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 3}, loc(8, 0), largest, true},
		{"Relative Start beyond group 0", wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 50}, loc(0, 0), largest, true},
		{"Absolute Start", wire.LocationFilter{Type: wire.FilterAbsoluteStart, StartGroup: 4, StartObject: 2}, loc(4, 2), largest, true},
		{"Absolute Start after Largest: empty", wire.LocationFilter{Type: wire.FilterAbsoluteStart, StartGroup: 11}, wire.Location{}, wire.Location{}, false},
		{"Group End before Largest", wire.LocationFilter{Type: wire.FilterAbsoluteStartGroupEnd, StartGroup: 4, EndGroupDelta: 2}, loc(4, 0), loc(6, math.MaxUint64), true},
		{"Group End clamped to Largest", wire.LocationFilter{Type: wire.FilterAbsoluteStartGroupEnd, StartGroup: 9, EndGroupDelta: 5}, loc(9, 0), largest, true},
		{"Absolute Range", wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: 4, EndGroupDelta: 1, EndObject: 3}, loc(4, 0), loc(5, 3), true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			from, to, ok := resolveFill(tc.filter, largest, true)
			assert.Equal(t, tc.ok, ok)
			if tc.ok {
				assert.Equal(t, tc.from, from)
				assert.Equal(t, tc.to, to)
			}
		})
	}
	_, _, ok := resolveFill(wire.LocationFilter{Type: wire.FilterNone}, wire.Location{}, false)
	assert.False(t, ok, "an empty track")
}

// --- applyUpdate, white-box over a fake transport ---

// testSubscription returns a running subscription to cached, delivering
// from start over a fake transport, without a request stream (applyUpdate
// doesn't use it).
func testSubscription(t *testing.T, cached *track.Track, scheduler *Scheduler, params wire.SubscriptionParams) (*subscription, *fakeTransport) {
	t.Helper()
	transport := newFakeTransport(t)
	peer := NewPeer(track.NewCache(), transport, PeerConfig{})
	if scheduler != nil {
		peer.scheduler = scheduler
	}
	end, err := filterEnd(params.LocationFilter)
	require.NoError(t, err)
	sub := newSubscription(peer, &session.Request{ID: 0}, cached, 0, params, end)
	sub.ctx = t.Context()
	largest, hasLargest := cached.Largest()
	if !sub.paused {
		start, _, err := resolveFilter(sub.filter, largest, hasLargest)
		require.NoError(t, err)
		sub.startSender(start)
	}
	t.Cleanup(func() { sub.stopAll(true) })
	return sub, transport
}

func applied(t *testing.T, sub *subscription, params wire.SubscriptionParams) {
	t.Helper()
	require.Nil(t, sub.applyUpdate(&wire.RequestUpdate{RequestID: 2, Params: params}))
}

func TestApplyUpdatePriorityAndTimeouts(t *testing.T) {
	sub, _ := testSubscription(t, newTrack(t, track.Config{}), nil, wire.SubscriptionParams{})
	applied(t, sub, wire.SubscriptionParams{SubscriberPriority: 7, HasSubscriberPriority: true,
		ObjectDeliveryTimeout: 500, HasObjectDeliveryTimeout: true})
	assert.Equal(t, uint32(7), sub.sender.subscriberPriority.Load())
	assert.Equal(t, track.DeliveryTimeouts{Object: 500 * time.Millisecond}, sub.sender.currentTimeouts())

	applied(t, sub, wire.SubscriptionParams{SubgroupDeliveryTimeout: 900, HasSubgroupDeliveryTimeout: true})
	assert.Equal(t, track.DeliveryTimeouts{Object: 500 * time.Millisecond, Subgroup: 900 * time.Millisecond}, sub.sender.currentTimeouts(),
		"sticky: the object timeout stays")

	// A later Sender (here after a filter change) starts with them.
	applied(t, sub, wire.SubscriptionParams{LocationFilter: wire.LocationFilter{Type: wire.FilterNextObject}, HasLocationFilter: true})
	assert.Equal(t, uint32(7), sub.sender.subscriberPriority.Load())
	assert.Equal(t, 900*time.Millisecond, sub.sender.currentTimeouts().Subgroup)
}

func TestApplyUpdatePauseResume(t *testing.T) {
	cached := newTrack(t, track.Config{})
	sub, transport := testSubscription(t, cached, nil, wire.SubscriptionParams{})
	appendObjects(t, cached, object(0, 0, 0))
	stream := waitStreams(t, transport, 1)[0]
	waitWritten(t, stream, 1)

	applied(t, sub, wire.SubscriptionParams{Paused: true, HasPaused: true})
	assert.Nil(t, sub.sender, "paused: no Sender")
	_, _, resets := stream.state()
	assert.Equal(t, []uint32{uint32(wire.StreamErrCancelled)}, resets)

	appendObjects(t, cached, object(0, 1, 0), object(0, 2, 0))
	applied(t, sub, wire.SubscriptionParams{Paused: false, HasPaused: true})
	require.NotNil(t, sub.sender)
	assert.Equal(t, loc(0, 3), sub.sender.cursor.Position(), "resumes at Next Object")
}

// A filter change restarts the Sender where the old one got to, unless the
// new filter starts later; a past start doesn't go back.
func TestApplyUpdateFilterRestart(t *testing.T) {
	cached := newTrack(t, track.Config{})
	scheduler := NewScheduler(SchedulerConfig{YieldAfter: time.Hour})
	sub, _ := testSubscription(t, cached, scheduler, wire.SubscriptionParams{})
	appendObjects(t, cached, object(0, 0, 0))
	waitWritten(t, waitStreams(t, sub.peer.transport.(*fakeTransport), 1)[0], 1)

	// The Sender lags: (0,1) and (0,2) are published but it is held up.
	release := holdSlot(t, scheduler, &writeLog{})
	appendObjects(t, cached, object(0, 1, 0), object(0, 2, 0))
	waitQueued(t, scheduler, 1) // it's waiting to write (0,1)
	applied(t, sub, wire.SubscriptionParams{LocationFilter: wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 1}, HasLocationFilter: true})
	assert.Equal(t, loc(0, 1), sub.resumeAt, "the old Sender was interrupted writing (0,1): it is still owed")
	release()
	stream := waitStreams(t, sub.peer.transport.(*fakeTransport), 2)[1]
	waitWritten(t, stream, 2)
	written, _, _ := stream.state()
	_, objects := decodeStream(t, written)
	assert.Equal(t, []uint64{1, 2}, objectIDs(objects), "the new Sender sends what the old one hadn't: nothing is lost")

	applied(t, sub, wire.SubscriptionParams{LocationFilter: wire.LocationFilter{Type: wire.FilterAbsoluteStartGroupEnd, StartGroup: 5, EndGroupDelta: 1}, HasLocationFilter: true})
	assert.Equal(t, loc(5, 0), sub.sender.cursor.Position(), "a later start skips ahead")
	assert.Equal(t, &wire.Location{Group: 6, Object: math.MaxUint64}, sub.sender.end)
}

func TestApplyUpdateFills(t *testing.T) {
	cached := newTrack(t, track.Config{})
	appendObjects(t, cached, object(0, 0, 0))
	scheduler := NewScheduler(SchedulerConfig{YieldAfter: time.Hour})
	sub, _ := testSubscription(t, cached, scheduler, wire.SubscriptionParams{})
	release := holdSlot(t, scheduler, &writeLog{}) // fills can't finish

	fill := &wire.SubscriptionParams{}
	for range maxConcurrentFills {
		applied(t, sub, wire.SubscriptionParams{Fill: fill})
	}
	assert.Len(t, sub.fills, maxConcurrentFills)
	failure := sub.applyUpdate(&wire.RequestUpdate{RequestID: 2, Params: wire.SubscriptionParams{Fill: fill}})
	require.NotNil(t, failure)
	assert.Equal(t, wire.ReqErrExcessiveLoad, failure.Code)

	release()
	sub.waitFills()
	assert.Equal(t, uint64(maxConcurrentFills), sub.fillsOpened)
	applied(t, sub, wire.SubscriptionParams{Paused: true, HasPaused: true, Fill: fill})
	assert.Empty(t, sub.fills, "no fill while paused (T§3.4.1)")
}

// A refused update changes nothing.
func TestApplyUpdateRefusals(t *testing.T) {
	sub, _ := testSubscription(t, newTrack(t, track.Config{}), nil, wire.SubscriptionParams{})
	tests := []struct {
		name   string
		params wire.SubscriptionParams
		code   wire.RequestErrorCode
	}{
		{"range filter", wire.SubscriptionParams{RangeFilters: []wire.RangeFilter{{Type: wire.ParamSubgroupFilter, Value: []byte{0x00}}}}, wire.ReqErrInvalidFilter},
		{"range filter in the fill", wire.SubscriptionParams{Fill: &wire.SubscriptionParams{RangeFilters: []wire.RangeFilter{{Type: wire.ParamObjectIDFilter, Value: []byte{0x00}}}}}, wire.ReqErrInvalidFilter},
		{"backwards range", wire.SubscriptionParams{LocationFilter: wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: 5, StartObject: 9, EndObject: 3}, HasLocationFilter: true}, wire.ReqErrInvalidFilter},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			params := tc.params
			params.SubscriberPriority, params.HasSubscriberPriority = 1, true
			failure := sub.applyUpdate(&wire.RequestUpdate{RequestID: 2, Params: params})
			require.NotNil(t, failure)
			assert.Equal(t, tc.code, failure.Code)
			assert.Equal(t, uint8(defaultSubscriberPriority), sub.priority, "nothing applied")
		})
	}
	applied(t, sub, wire.SubscriptionParams{RangeFilters: []wire.RangeFilter{{Type: wire.ParamSubgroupFilter}}})
}
