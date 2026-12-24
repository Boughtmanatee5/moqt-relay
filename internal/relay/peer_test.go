package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport/moqtest"
	"github.com/Boughtmanatee5/moqt-relay/internal/session"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// peerPair is a relay (server) and a subscriber (client), each a session
// with a Peer, over a real transport.
type peerPair struct {
	cache    *track.Cache // the relay's
	relay    *Peer
	client   *Peer
	clientSn *session.Session
	cancel   context.CancelFunc
	logs     *logRecorder
}

type logRecorder struct {
	mu    sync.Mutex
	lines []string
}

func (l *logRecorder) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *logRecorder) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.lines...)
}

func newPeerPair(t *testing.T, pair moqtest.PairFunc, webTransport bool) *peerPair {
	t.Helper()
	srvT, cliT := pair(t)
	logs := &logRecorder{}
	pp := &peerPair{cache: track.NewCache(), logs: logs}
	pp.relay = NewPeer(pp.cache, srvT, PeerConfig{Logf: logs.logf})
	pp.client = NewPeer(track.NewCache(), cliT, PeerConfig{})
	ctx, cancel := context.WithCancel(t.Context())
	pp.cancel = cancel
	srv := session.New(ctx, srvT, session.Config{Role: session.RoleServer, WebTransport: webTransport}, pp.relay)
	pp.clientSn = session.New(ctx, cliT, session.Config{Role: session.RoleClient, WebTransport: webTransport}, pp.client)
	for _, sess := range []*session.Session{srv, pp.clientSn} {
		done := make(chan error, 1)
		go func() { done <- sess.Run() }()
		t.Cleanup(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("session Run did not return")
			}
		})
	}
	return pp
}

// addTrack adds bbb/video to the relay's cache with the given properties.
func (pp *peerPair) addTrack(t *testing.T, properties []byte) *track.Track {
	t.Helper()
	cached, err := track.New(testName, properties, track.Config{})
	require.NoError(t, err)
	require.NoError(t, pp.cache.Add(cached))
	return cached
}

func (pp *peerPair) subscribe(t *testing.T, params wire.SubscriptionParams) (*Upstream, error) {
	t.Helper()
	return pp.client.Subscribe(t.Context(), pp.clientSn, testName, params)
}

// waitObject waits until the subscriber's track has location.
func waitObject(t *testing.T, upstream *Upstream, location wire.Location) *track.Object {
	t.Helper()
	var obj *track.Object
	require.Eventually(t, func() bool {
		var state track.State
		obj, state = upstream.Track().Lookup(location)
		return state == track.StateExists
	}, 5*time.Second, time.Millisecond, "waiting for %v", location)
	return obj
}

func waitDone(t *testing.T, upstream *Upstream) (*wire.PublishDone, error) {
	t.Helper()
	select {
	case <-upstream.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the subscription did not end")
	}
	return upstream.Result()
}

func requireRejected(t *testing.T, err error, want wire.RequestErrorCode) {
	t.Helper()
	rejected, ok := errors.AsType[*RejectedError](err)
	require.True(t, ok, "want *RejectedError, got %T: %v", err, err)
	assert.Equal(t, want, rejected.RequestError.Code)
}

// TestSubscribeLiveTrack is the whole path: SUBSCRIBE, SUBSCRIBE_OK with
// Largest Object and the Track Properties, only objects published after
// the subscription, End of Track, PUBLISH_DONE.
func TestSubscribeLiveTrack(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			pp := newPeerPair(t, tr.Pair, tr.WebTransport)
			properties := []byte{0x10, 0x05}
			source := pp.addTrack(t, properties)
			appendObjects(t, source, object(0, 0, 0), object(0, 1, 0)) // before the subscription

			upstream, err := pp.subscribe(t, wire.SubscriptionParams{})
			require.NoError(t, err)
			reply := upstream.Reply()
			assert.True(t, reply.HasLargestObject)
			assert.Equal(t, loc(0, 1), reply.LargestObject)
			assert.Equal(t, properties, reply.TrackProperties)
			assert.Equal(t, properties, upstream.Track().Properties())
			assert.Equal(t, 1, pp.relay.ActiveSubscriptions())

			// One group at a time: streams for different groups can be
			// handled in any order, and the cache accepts objects in order.
			appendObjects(t, source, object(0, 2, 0))
			waitObject(t, upstream, loc(0, 2))
			appendObjects(t, source, object(1, 0, 0), status(1, 1, 0, track.StatusEndOfTrack))
			assert.Equal(t, []byte(loc(1, 0).String()), waitObject(t, upstream, loc(1, 0)).Payload)

			done, err := waitDone(t, upstream)
			require.NoError(t, err)
			assert.Equal(t, wire.DoneTrackEnded, done.Status)
			assert.Equal(t, uint64(2), done.StreamCount)
			waitObject(t, upstream, loc(1, 1))
			_, state := upstream.Track().Lookup(loc(0, 1))
			assert.Equal(t, track.StateUnknown, state, "objects from before the subscription aren't sent")
			require.Eventually(t, func() bool { return pp.relay.ActiveSubscriptions() == 0 }, time.Second, time.Millisecond)
		})
	}
}

func TestSubscribeRejections(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	_, err := pp.subscribe(t, wire.SubscriptionParams{})
	requireRejected(t, err, wire.ReqErrDoesNotExist)

	pp.addTrack(t, nil)
	_, err = pp.subscribe(t, wire.SubscriptionParams{RangeFilters: []wire.RangeFilter{{Type: wire.ParamSubgroupFilter, Value: []byte{0x00}}}})
	requireRejected(t, err, wire.ReqErrInvalidFilter)

	backwards := wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: 5, StartObject: 9, EndObject: 3}
	_, err = pp.subscribe(t, wire.SubscriptionParams{LocationFilter: backwards, HasLocationFilter: true})
	requireRejected(t, err, wire.ReqErrInvalidRange)
	assert.Zero(t, pp.relay.ActiveSubscriptions())
}

func TestSubscribeFutureStart(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	source := pp.addTrack(t, nil)
	appendObjects(t, source, object(0, 0, 0))
	upstream, err := pp.subscribe(t, wire.SubscriptionParams{
		LocationFilter: wire.LocationFilter{Type: wire.FilterAbsoluteStart, StartGroup: 2}, HasLocationFilter: true})
	require.NoError(t, err)

	appendObjects(t, source, object(1, 0, 0))
	time.Sleep(50 * time.Millisecond)
	appendObjects(t, source, object(2, 0, 0))
	waitObject(t, upstream, loc(2, 0))
	_, state := upstream.Track().Lookup(loc(1, 0))
	assert.Equal(t, track.StateUnknown, state, "before the filter's start")
}

// A bounded filter stops delivery at its end, but the subscription stays
// established until it is cancelled (T§3.3.1).
func TestSubscribeFilterEnd(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	source := pp.addTrack(t, nil)
	upstream, err := pp.subscribe(t, wire.SubscriptionParams{
		LocationFilter: wire.LocationFilter{Type: wire.FilterAbsoluteStartGroupEnd, StartGroup: 1, EndGroupDelta: 0}, HasLocationFilter: true})
	require.NoError(t, err)

	appendObjects(t, source, object(1, 0, 0), object(1, 1, 0))
	waitObject(t, upstream, loc(1, 1))
	appendObjects(t, source, object(2, 0, 0))
	select {
	case <-upstream.Done():
		t.Fatal("no PUBLISH_DONE at the filter's end")
	case <-time.After(100 * time.Millisecond):
	}
	_, state := upstream.Track().Lookup(loc(2, 0))
	assert.Equal(t, track.StateUnknown, state, "after the filter's end")
	assert.Equal(t, 1, pp.relay.ActiveSubscriptions())

	upstream.Cancel()
	done, err := waitDone(t, upstream)
	assert.Nil(t, done)
	assert.Error(t, err)
	require.Eventually(t, func() bool { return pp.relay.ActiveSubscriptions() == 0 }, time.Second, time.Millisecond)
}

func TestSubscribePaused(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	source := pp.addTrack(t, nil)
	upstream, err := pp.subscribe(t, wire.SubscriptionParams{Paused: true, HasPaused: true})
	require.NoError(t, err)
	appendObjects(t, source, object(0, 0, 0))
	time.Sleep(100 * time.Millisecond)
	_, state := upstream.Track().Lookup(loc(0, 0))
	assert.Equal(t, track.StateUnknown, state, "a paused subscription sends nothing")
	assert.Equal(t, 1, pp.relay.ActiveSubscriptions())
}

func TestSubscribeWithoutTrackProperties(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	pp.addTrack(t, []byte{0x10, 0x05})
	upstream, err := pp.subscribe(t, wire.SubscriptionParams{IncludeProperties: false, HasIncludeProperties: true})
	require.NoError(t, err)
	assert.Empty(t, upstream.Reply().TrackProperties)
	assert.False(t, upstream.Reply().HasLargestObject, "an empty track has no Largest Object")
}

// The subscriber cancels: the relay stops the Sender and its streams.
func TestSubscribeCancelled(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			pp := newPeerPair(t, tr.Pair, tr.WebTransport)
			source := pp.addTrack(t, nil)
			upstream, err := pp.subscribe(t, wire.SubscriptionParams{})
			require.NoError(t, err)
			appendObjects(t, source, object(0, 0, 0))
			waitObject(t, upstream, loc(0, 0))

			upstream.Cancel()
			_, err = waitDone(t, upstream)
			assert.Error(t, err)
			require.Eventually(t, func() bool { return pp.relay.ActiveSubscriptions() == 0 }, 5*time.Second, time.Millisecond)
		})
	}
}

// REQUEST_UPDATE isn't supported yet: REQUEST_ERROR, then PUBLISH_DONE
// UPDATE_FAILED (T§9.5.1).
func TestSubscribeUpdateFails(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	pp.addTrack(t, nil)
	upstream, err := pp.subscribe(t, wire.SubscriptionParams{})
	require.NoError(t, err)

	update := &wire.RequestUpdate{RequestID: 2, Params: wire.SubscriptionParams{SubscriberPriority: 1, HasSubscriberPriority: true}}
	require.NoError(t, upstream.stream.Send(update))
	done, err := waitDone(t, upstream)
	require.NoError(t, err)
	assert.Equal(t, wire.DoneUpdateFailed, done.Status)
}

func TestSubscribeAliasesAndLogs(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	pp.addTrack(t, nil)
	first, err := pp.subscribe(t, wire.SubscriptionParams{})
	require.NoError(t, err)
	second, err := pp.subscribe(t, wire.SubscriptionParams{GroupOrder: wire.GroupOrderDescending})
	require.NoError(t, err)
	assert.NotEqual(t, first.Reply().TrackAlias, second.Reply().TrackAlias, "each subscription gets its own alias")
	require.Len(t, pp.logs.snapshot(), 1)
	assert.Contains(t, pp.logs.snapshot()[0], "Descending")
}

// When the session ends, so do its subscriptions.
func TestSubscriptionsEndWithSession(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	pp.addTrack(t, nil)
	_, err := pp.subscribe(t, wire.SubscriptionParams{})
	require.NoError(t, err)
	assert.Equal(t, 1, pp.relay.ActiveSubscriptions())
	pp.clientSn.CloseWithError(wire.ErrCodeNoError, "bye")
	require.Eventually(t, func() bool { return pp.relay.ActiveSubscriptions() == 0 }, 5*time.Second, time.Millisecond)
}

// A track that turns out malformed cancels the subscription (T§12.1).
func TestUpstreamCancelsMalformedTrack(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	pp.addTrack(t, nil)
	upstream, err := pp.subscribe(t, wire.SubscriptionParams{})
	require.NoError(t, err)

	received := upstream.Track()
	require.NoError(t, received.Append(object(5, 0, 0)))
	changed := object(5, 0, 0)
	changed.Payload = []byte("different")
	require.ErrorIs(t, received.Append(changed), track.ErrMalformedTrack)
	_, err = waitDone(t, upstream)
	assert.Error(t, err)
	require.Eventually(t, func() bool { return pp.relay.ActiveSubscriptions() == 0 }, 5*time.Second, time.Millisecond)
}

// --- fills ---

// collectFill reads a fill to its end.
func collectFill(t *testing.T, fill *Fill) ([]wire.FetchEntry, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var entries []wire.FetchEntry
	for {
		entry, err := fill.Next(ctx)
		if err != nil {
			return entries, err
		}
		entries = append(entries, entry.FetchEntry)
	}
}

func fillLocations(entries []wire.FetchEntry) []wire.Location {
	var locations []wire.Location
	for _, entry := range entries {
		if entry.Kind == wire.FetchObject {
			locations = append(locations, entry.Location)
		}
	}
	return locations
}

// TestSubscribeInstantJoin is the join-the-current-group recipe (T§3.5): a
// Next Object subscription plus a fill with Relative Start 1. The fill
// delivers the current group up to Largest Object, the subscription
// everything after: each object exactly once.
func TestSubscribeInstantJoin(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			pp := newPeerPair(t, tr.Pair, tr.WebTransport)
			source := pp.addTrack(t, nil)
			appendObjects(t, source, object(0, 0, 0), object(0, 1, 0), object(1, 0, 0), object(1, 1, 0), object(1, 2, 0))

			upstream, err := pp.subscribe(t, wire.SubscriptionParams{
				LocationFilter: wire.LocationFilter{Type: wire.FilterNextObject}, HasLocationFilter: true,
				Fill: &wire.SubscriptionParams{LocationFilter: wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 1}, HasLocationFilter: true},
			})
			require.NoError(t, err)
			require.NotNil(t, upstream.Fill())
			entries, err := collectFill(t, upstream.Fill())
			assert.ErrorIs(t, err, io.EOF, "the fill ends with FIN")
			assert.Equal(t, []wire.Location{loc(1, 0), loc(1, 1), loc(1, 2)}, fillLocations(entries))
			assert.Equal(t, []byte(loc(1, 0).String()), entries[0].Payload)

			appendObjects(t, source, object(1, 3, 0))
			waitObject(t, upstream, loc(1, 3))
			appendObjects(t, source, status(1, 4, 0, track.StatusEndOfTrack))
			done, err := waitDone(t, upstream)
			require.NoError(t, err)
			assert.Equal(t, uint64(2), done.StreamCount, "the subscription's stream and the fill stream")
			_, state := upstream.Track().Lookup(loc(1, 2))
			assert.Equal(t, track.StateUnknown, state, "fill objects aren't in the track (Phase 11)")
		})
	}
}

func TestSubscribeFillOptions(t *testing.T) {
	t.Run("an empty fill range opens nothing", func(t *testing.T) {
		pp := newPeerPair(t, moqtest.QUICPair, false)
		source := pp.addTrack(t, nil)
		appendObjects(t, source, object(0, 0, 0))
		upstream, err := pp.subscribe(t, wire.SubscriptionParams{
			Fill: &wire.SubscriptionParams{LocationFilter: wire.LocationFilter{Type: wire.FilterNextObject}, HasLocationFilter: true}})
		require.NoError(t, err)
		appendObjects(t, source, status(0, 1, 0, track.StatusEndOfTrack))
		done, err := waitDone(t, upstream)
		require.NoError(t, err)
		assert.Equal(t, uint64(1), done.StreamCount, "no fill stream")
		_, err = collectFill(t, upstream.Fill())
		assert.ErrorIs(t, err, ErrNoFillStream)
	})

	t.Run("paused: no fill", func(t *testing.T) {
		pp := newPeerPair(t, moqtest.QUICPair, false)
		source := pp.addTrack(t, nil)
		appendObjects(t, source, object(0, 0, 0))
		upstream, err := pp.subscribe(t, wire.SubscriptionParams{Paused: true, HasPaused: true,
			Fill: &wire.SubscriptionParams{}})
		require.NoError(t, err)
		upstream.Cancel()
		_, err = collectFill(t, upstream.Fill())
		assert.ErrorIs(t, err, ErrNoFillStream)
	})

	t.Run("descending, with an Unknown region", func(t *testing.T) {
		pp := newPeerPair(t, moqtest.QUICPair, false)
		source := pp.addTrack(t, nil)
		appendObjects(t, source, object(2, 0, 0), object(3, 0, 0), object(3, 1, 0)) // nothing in groups 0 and 1
		upstream, err := pp.subscribe(t, wire.SubscriptionParams{
			Fill: &wire.SubscriptionParams{GroupOrder: wire.GroupOrderDescending}}) // no filter: the whole track
		require.NoError(t, err)
		entries, err := collectFill(t, upstream.Fill())
		assert.ErrorIs(t, err, io.EOF)
		assert.Equal(t, []wire.Location{loc(3, 0), loc(3, 1), loc(2, 0)}, fillLocations(entries), "newest group first")
		last := entries[len(entries)-1]
		assert.Equal(t, wire.FetchEndOfRange, last.Kind)
		assert.Equal(t, wire.RangeUnknown, last.Range, "groups 0 and 1 aren't in the cache")
	})

	t.Run("range filters inside the fill are refused", func(t *testing.T) {
		pp := newPeerPair(t, moqtest.QUICPair, false)
		pp.addTrack(t, nil)
		_, err := pp.subscribe(t, wire.SubscriptionParams{
			Fill: &wire.SubscriptionParams{RangeFilters: []wire.RangeFilter{{Type: wire.ParamObjectIDFilter, Value: []byte{0x00}}}}})
		requireRejected(t, err, wire.ReqErrInvalidFilter)
	})
}
