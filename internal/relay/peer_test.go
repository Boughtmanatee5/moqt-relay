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

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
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
	return newPeerPairConfig(t, pair, webTransport, PeerConfig{})
}

// newPeerPairConfig is newPeerPair with the subscriber's PeerConfig.
func newPeerPairConfig(t *testing.T, pair moqtest.PairFunc, webTransport bool, clientConfig PeerConfig) *peerPair {
	t.Helper()
	srvT, cliT := pair(t)
	logs := &logRecorder{}
	pp := &peerPair{cache: track.NewCache(), logs: logs}
	pp.relay = NewPeer(pp.cache, srvT, PeerConfig{Logf: logs.logf})
	pp.client = NewPeer(track.NewCache(), cliT, clientConfig)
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

// --- REQUEST_UPDATE ---

func update(t *testing.T, upstream *Upstream, params wire.SubscriptionParams) *UpdateResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result, err := upstream.Update(ctx, params)
	require.NoError(t, err)
	return result
}

// Pausing resets the open stream with CANCELLED and sends nothing; resuming
// starts again at Next Object (what was published while paused isn't owed).
func TestUpdatePauseResume(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			events := &eventLog{}
			pp := newPeerPairConfig(t, tr.Pair, tr.WebTransport, PeerConfig{Receiver: ReceiverConfig{Events: events.record}})
			source := pp.addTrack(t, nil)
			upstream, err := pp.subscribe(t, wire.SubscriptionParams{})
			require.NoError(t, err)
			appendObjects(t, source, object(0, 0, 0))
			waitObject(t, upstream, loc(0, 0))

			result := update(t, upstream, wire.SubscriptionParams{Paused: true, HasPaused: true})
			assert.Equal(t, loc(0, 0), result.OK.LargestObject, "REQUEST_OK carries LARGEST_OBJECT")
			require.Eventually(t, func() bool { return len(events.ofKind(StreamEnded)) == 1 }, 5*time.Second, time.Millisecond)
			ended := events.ofKind(StreamEnded)[0]
			assert.Equal(t, EndReset, ended.End, "a paused subscription's open stream is reset (T§11.3.2)")
			assert.Equal(t, uint64(wire.StreamErrCancelled), ended.Code)

			appendObjects(t, source, object(0, 1, 0), object(0, 2, 0)) // while paused
			time.Sleep(50 * time.Millisecond)
			update(t, upstream, wire.SubscriptionParams{Paused: false, HasPaused: true})
			appendObjects(t, source, object(0, 3, 0))
			waitObject(t, upstream, loc(0, 3))
			for _, missed := range []wire.Location{loc(0, 1), loc(0, 2)} {
				_, state := upstream.Track().Lookup(missed)
				assert.Equal(t, track.StateUnknown, state, "%v was published while paused", missed)
			}

			appendObjects(t, source, status(0, 4, 0, track.StatusEndOfTrack))
			done, err := waitDone(t, upstream)
			require.NoError(t, err)
			assert.Equal(t, uint64(2), done.StreamCount, "a stream before the pause and one after")
		})
	}
}

// A fill asked for by an update carries the update's own Request ID
// (T§3.4), so the subscriber's routing finds it.
func TestUpdateFill(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	source := pp.addTrack(t, nil)
	appendObjects(t, source, object(4, 0, 0), object(4, 1, 0))
	upstream, err := pp.subscribe(t, wire.SubscriptionParams{})
	require.NoError(t, err)
	result := update(t, upstream, wire.SubscriptionParams{
		Fill: &wire.SubscriptionParams{LocationFilter: wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 1}, HasLocationFilter: true}})
	assert.NotEqual(t, upstream.RequestID(), result.RequestID, "an update takes its own Request ID")
	require.NotNil(t, result.Fill)
	entries, err := collectFill(t, result.Fill)
	assert.ErrorIs(t, err, io.EOF)
	assert.Equal(t, []wire.Location{loc(4, 0), loc(4, 1)}, fillLocations(entries))

	appendObjects(t, source, status(4, 2, 0, track.StatusEndOfTrack))
	done, err := waitDone(t, upstream)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), done.StreamCount, "the subscription's stream and the update's fill")
}

// Replies come back in order, one per update; NEW_GROUP_REQUEST and the
// other parameters we don't act on still get REQUEST_OK.
func TestUpdateRepliesInOrder(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	pp.addTrack(t, nil)
	upstream, err := pp.subscribe(t, wire.SubscriptionParams{})
	require.NoError(t, err)

	updates := []wire.SubscriptionParams{
		{SubscriberPriority: 3, HasSubscriberPriority: true},
		{NewGroupRequest: 1, HasNewGroupRequest: true},
		{ObjectDeliveryTimeout: 500, HasObjectDeliveryTimeout: true},
		{AuthTokens: [][]byte{{0x03}}},
	}
	results := make(chan *UpdateResult, len(updates))
	var wait sync.WaitGroup
	for _, params := range updates {
		wait.Go(func() { results <- update(t, upstream, params) })
	}
	wait.Wait()
	close(results)
	var ids []uint64
	for result := range results {
		ids = append(ids, result.RequestID)
	}
	assert.Len(t, ids, len(updates), "one REQUEST_OK each")
	assert.Equal(t, 1, pp.relay.ActiveSubscriptions(), "updates don't end the subscription")
}

// With MAX_REQUEST_UPDATES updates outstanding, Update waits (T§9.1.7).
func TestUpdateRespectsMaxRequestUpdates(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	pp.addTrack(t, nil)
	upstream, err := pp.subscribe(t, wire.SubscriptionParams{})
	require.NoError(t, err)
	upstream.credits = make(chan struct{}, 1) // as if the relay advertised 1
	upstream.credits <- struct{}{}            // and one update were outstanding

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err = upstream.Update(ctx, wire.SubscriptionParams{SubscriberPriority: 1, HasSubscriberPriority: true})
	assert.ErrorIs(t, err, context.DeadlineExceeded, "no credit: it waits")

	<-upstream.credits // the outstanding update's reply arrives
	update(t, upstream, wire.SubscriptionParams{SubscriberPriority: 1, HasSubscriberPriority: true})
	assert.Empty(t, upstream.credits, "its own credit came back with its reply")
}

// A refused update ends the subscription: REQUEST_ERROR, then PUBLISH_DONE
// UPDATE_FAILED (T§9.5.1).
func TestUpdateFailureEndsSubscription(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	pp.addTrack(t, nil)
	upstream, err := pp.subscribe(t, wire.SubscriptionParams{})
	require.NoError(t, err)

	_, err = upstream.Update(t.Context(), wire.SubscriptionParams{
		RangeFilters: []wire.RangeFilter{{Type: wire.ParamSubgroupFilter, Value: []byte{0x00}}}})
	requireRejected(t, err, wire.ReqErrInvalidFilter)
	done, err := waitDone(t, upstream)
	require.NoError(t, err)
	assert.Equal(t, wire.DoneUpdateFailed, done.Status)

	_, err = upstream.Update(t.Context(), wire.SubscriptionParams{SubscriberPriority: 1, HasSubscriberPriority: true})
	assert.ErrorIs(t, err, errSubscriptionEnded, "no updates after the end")
}

// --- GOAWAY on subscriptions ---

func waitGoaway(t *testing.T, upstream *Upstream) *wire.Goaway {
	t.Helper()
	select {
	case <-upstream.GoawayReceived():
		return upstream.Goaway()
	case <-time.After(5 * time.Second):
		t.Fatal("no GOAWAY on the subscription")
		return nil
	}
}

// A subscription that doesn't move in time is reset with GOING_AWAY (T§9.2).
func TestMoveSubscriptionsTimeout(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			events := &eventLog{}
			pp := newPeerPairConfig(t, tr.Pair, tr.WebTransport, PeerConfig{Receiver: ReceiverConfig{Events: events.record}})
			source := pp.addTrack(t, nil)
			upstream, err := pp.subscribe(t, wire.SubscriptionParams{})
			require.NoError(t, err)
			appendObjects(t, source, object(0, 0, 0))
			waitObject(t, upstream, loc(0, 0))

			pp.relay.MoveSubscriptions("https://other.example/moq", 200*time.Millisecond)
			goaway := waitGoaway(t, upstream)
			assert.Equal(t, "https://other.example/moq", goaway.NewSessionURI)
			assert.Equal(t, uint64(200), goaway.Timeout)
			appendObjects(t, source, object(0, 1, 0))
			waitObject(t, upstream, loc(0, 1)) // still delivering until the timeout

			_, err = waitDone(t, upstream)
			code, _, ok := moqtransport.StreamErrorCode(err)
			require.True(t, ok, "the request stream was reset: %v", err)
			assert.Equal(t, uint64(wire.StreamErrGoingAway), code)
			require.Eventually(t, func() bool { return len(events.ofKind(StreamEnded)) == 1 }, 5*time.Second, time.Millisecond)
			ended := events.ofKind(StreamEnded)[0]
			assert.Equal(t, EndReset, ended.End)
			assert.Equal(t, uint64(wire.StreamErrGoingAway), ended.Code, "and its data stream")
			require.Eventually(t, func() bool { return pp.relay.ActiveSubscriptions() == 0 }, 5*time.Second, time.Millisecond)
		})
	}
}

// The subscriber re-issues the SUBSCRIBE on the same session, then cancels
// the old one: make-before-break.
func TestMoveSubscriptionsResubscribe(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	source := pp.addTrack(t, nil)
	old, err := pp.subscribe(t, wire.SubscriptionParams{})
	require.NoError(t, err)
	pp.relay.MoveSubscriptions("", time.Hour)
	assert.Empty(t, waitGoaway(t, old).NewSessionURI)

	moved, err := pp.subscribe(t, wire.SubscriptionParams{})
	require.NoError(t, err, "a re-issued SUBSCRIBE on the same session is served")
	old.Cancel()
	_, err = waitDone(t, old)
	assert.Error(t, err)
	appendObjects(t, source, object(0, 0, 0))
	waitObject(t, moved, loc(0, 0))
	require.Eventually(t, func() bool { return pp.relay.ActiveSubscriptions() == 1 }, 5*time.Second, time.Millisecond)
}

// Timeout 0 means no deadline, and a subscription is moved only once (a
// second GOAWAY on a stream would close the session, T§9.2).
func TestMoveSubscriptionsNoDeadline(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	pp.addTrack(t, nil)
	upstream, err := pp.subscribe(t, wire.SubscriptionParams{})
	require.NoError(t, err)
	pp.relay.MoveSubscriptions("", 0)
	assert.Zero(t, waitGoaway(t, upstream).Timeout)
	pp.relay.MoveSubscriptions("", 0)
	time.Sleep(100 * time.Millisecond)
	select {
	case <-upstream.Done():
		t.Fatal("the subscription ended")
	default:
	}
	assert.NoError(t, pp.clientSn.Context().Err(), "no second GOAWAY: the session is still up")
	assert.Equal(t, 1, pp.relay.ActiveSubscriptions())
}

// --- TRACK_STATUS ---

// TRACK_STATUS answers as SUBSCRIBE would, without subscribing: Largest
// Object and the Track Properties; for an empty track no LARGEST_OBJECT;
// with INCLUDE_PROPERTIES 0 no properties.
func TestTrackStatus(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			pp := newPeerPair(t, tr.Pair, tr.WebTransport)
			properties := []byte{0x10, 0x05}
			source := pp.addTrack(t, properties)

			empty, err := pp.client.TrackStatus(t.Context(), pp.clientSn, testName, wire.SubscriptionParams{})
			require.NoError(t, err)
			assert.False(t, empty.HasLargestObject, "nothing published yet")
			assert.Equal(t, properties, empty.TrackProperties)

			appendObjects(t, source, object(4, 0, 0), object(4, 1, 0))
			status, err := pp.client.TrackStatus(t.Context(), pp.clientSn, testName, wire.SubscriptionParams{})
			require.NoError(t, err)
			assert.True(t, status.HasLargestObject)
			assert.Equal(t, loc(4, 1), status.LargestObject)
			assert.Equal(t, properties, status.TrackProperties)
			assert.False(t, status.HasExpires)

			bare, err := pp.client.TrackStatus(t.Context(), pp.clientSn, testName,
				wire.SubscriptionParams{IncludeProperties: false, HasIncludeProperties: true})
			require.NoError(t, err)
			assert.Empty(t, bare.TrackProperties)
			assert.Equal(t, loc(4, 1), bare.LargestObject)

			assert.Equal(t, 0, pp.relay.ActiveSubscriptions(), "no subscription is created")
		})
	}
}

func TestTrackStatusRejections(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	_, err := pp.client.TrackStatus(t.Context(), pp.clientSn, testName, wire.SubscriptionParams{})
	requireRejected(t, err, wire.ReqErrDoesNotExist)

	source := pp.addTrack(t, nil)
	appendObjects(t, source, object(1, 0, 0))
	changed := object(1, 0, 0)
	changed.Payload = []byte("different")
	require.ErrorIs(t, source.Append(changed), track.ErrMalformedTrack)
	_, err = pp.client.TrackStatus(t.Context(), pp.clientSn, testName, wire.SubscriptionParams{})
	requireRejected(t, err, wire.ReqErrMalformedTrack)

	// The session carries on: other requests still work.
	other, err := track.New(wire.FullTrackName{Namespace: testName.Namespace, Name: []byte("audio")}, nil, track.Config{})
	require.NoError(t, err)
	require.NoError(t, pp.cache.Add(other))
	_, err = pp.client.TrackStatus(t.Context(), pp.clientSn, other.Name(), wire.SubscriptionParams{})
	require.NoError(t, err)
}
