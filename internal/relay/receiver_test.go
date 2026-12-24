package relay

import (
	"bufio"
	"context"
	"errors"
	"io"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport/moqtest"
	"github.com/Boughtmanatee5/moqt-relay/internal/session"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// --- fakes ---

var (
	errFakeReset   = errors.New("fake: stream reset by peer")
	errFakeStopped = errors.New("fake: stream stopped")
)

// fakeRecvStream is an incoming stream the test feeds: send delivers bytes,
// fin ends the stream cleanly, reset ends it with an error. Stop records the
// code and makes a blocked Read fail, as STOP_SENDING does.
type fakeRecvStream struct {
	mu      sync.Mutex
	cond    *sync.Cond
	pending []byte
	end     error // returned once pending is drained: io.EOF or a reset
	stops   []uint32
}

func newRecvStream() *fakeRecvStream {
	stream := &fakeRecvStream{}
	stream.cond = sync.NewCond(&stream.mu)
	return stream
}

// streamOf returns a stream holding b, then FIN.
func streamOf(b []byte) *fakeRecvStream {
	stream := newRecvStream()
	stream.send(b)
	stream.fin()
	return stream
}

func (s *fakeRecvStream) Read(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(s.pending) == 0 && s.end == nil {
		s.cond.Wait()
	}
	if len(s.pending) > 0 {
		n := copy(p, s.pending)
		s.pending = s.pending[n:]
		return n, nil
	}
	return 0, s.end
}

func (s *fakeRecvStream) Stop(code uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stops = append(s.stops, code)
	s.pending, s.end = nil, errFakeStopped
	s.cond.Broadcast()
}

func (s *fakeRecvStream) StreamID() uint64 { return 0 }

func (s *fakeRecvStream) send(b []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending = append(s.pending, b...)
	s.cond.Broadcast()
}

func (s *fakeRecvStream) finish(end error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.end == nil {
		s.end = end
	}
	s.cond.Broadcast()
}

func (s *fakeRecvStream) fin()   { s.finish(io.EOF) }
func (s *fakeRecvStream) reset() { s.finish(errFakeReset) }

// resetWith ends the stream as a peer reset with code would, on quic-go.
func (s *fakeRecvStream) resetWith(code uint64) {
	s.finish(&quic.StreamError{ErrorCode: quic.StreamErrorCode(code), Remote: true})
}

func (s *fakeRecvStream) stopCodes() []uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]uint32(nil), s.stops...)
}

// --- helpers ---

// subgroupBytes encodes a subgroup stream's header and objects.
func subgroupBytes(t *testing.T, header wire.SubgroupHeader, objects ...wire.SubgroupObject) []byte {
	t.Helper()
	writer, err := wire.NewSubgroupWriter(header)
	require.NoError(t, err)
	encoded := writer.AppendHeader(nil)
	for _, obj := range objects {
		encoded, err = writer.AppendObject(encoded, obj)
		require.NoError(t, err)
	}
	return encoded
}

// objectBytes encodes more objects for a stream that already sent its header
// and the objects before them, in previous.
func objectBytes(t *testing.T, header wire.SubgroupHeader, previous []wire.SubgroupObject, objects ...wire.SubgroupObject) []byte {
	t.Helper()
	all := subgroupBytes(t, header, append(append([]wire.SubgroupObject(nil), previous...), objects...)...)
	return all[len(subgroupBytes(t, header, previous...)):]
}

func payloadObject(objectID uint64, payload string) wire.SubgroupObject {
	return wire.SubgroupObject{ObjectID: objectID, Payload: []byte(payload)}
}

// handleStream runs HandleDataStream on stream the way the session does:
// the stream type has already been read.
func handleStream(t *testing.T, receiver *Receiver, stream *fakeRecvStream) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		reader := bufio.NewReader(stream)
		streamType, err := wire.ReadVarint(reader)
		if err != nil {
			done <- err
			return
		}
		done <- receiver.HandleDataStream(t.Context(), streamType, reader, stream)
	}()
	return done
}

// receiveStream runs a whole stream and returns the handler's result.
func receiveStream(t *testing.T, receiver *Receiver, stream *fakeRecvStream) error {
	t.Helper()
	return waitRun(t, handleStream(t, receiver, stream))
}

// newReceiverFor returns a receiver whose table maps testAlias to cached.
func newReceiverFor(t *testing.T, cached *track.Track, cfg ReceiverConfig) *Receiver {
	t.Helper()
	aliases := NewAliases()
	require.NoError(t, aliases.Register(testAlias, cached))
	return NewReceiver(aliases, cfg)
}

func requireStreamError(t *testing.T, err error, want wire.StreamErrorCode) {
	t.Helper()
	streamErr, ok := errors.AsType[*session.StreamError](err)
	require.True(t, ok, "want *session.StreamError, got %T: %v", err, err)
	assert.Equal(t, want, streamErr.Code, "%v", streamErr)
}

func requireProtocolError(t *testing.T, err error, want wire.SessionErrorCode) {
	t.Helper()
	protocolErr, ok := errors.AsType[*wire.ProtocolError](err)
	require.True(t, ok, "want *wire.ProtocolError, got %T: %v", err, err)
	assert.Equal(t, want, protocolErr.Code, "%v", protocolErr)
}

func requireCached(t *testing.T, cached *track.Track, location wire.Location) *track.Object {
	t.Helper()
	obj, state := cached.Lookup(location)
	require.Equal(t, track.StateExists, state, "object %v", location)
	return obj
}

func requireState(t *testing.T, cached *track.Track, location wire.Location, want track.State) {
	t.Helper()
	_, state := cached.Lookup(location)
	assert.Equal(t, want, state, "state of %v", location)
}

func loc(group, object uint64) wire.Location { return wire.Location{Group: group, Object: object} }

// trackWithDefaultPriority returns a track whose DEFAULT_PUBLISHER_PRIORITY is priority.
func trackWithDefaultPriority(t *testing.T, priority uint64) *track.Track {
	t.Helper()
	properties, err := wire.AppendKeyValues(nil, wire.KeyValues{{Type: wire.PropDefaultPublisherPriority, Value: priority}})
	require.NoError(t, err)
	cached, err := track.New(testName, properties, track.Config{})
	require.NoError(t, err)
	return cached
}

// --- subgroup streams, known alias ---

func TestReceiverSubgroupFields(t *testing.T) {
	properties := []byte{0x10, 0x05} // an opaque property
	tests := []struct {
		name         string
		header       wire.SubgroupHeader
		firstID      uint64
		wantSubgroup uint64
		wantPriority uint8
		wantFirst    bool
	}{
		{"zero ID, explicit priority",
			wire.SubgroupHeader{IDMode: wire.SubgroupIDZero, Priority: 4, HasPriority: true}, 0, 0, 4, false},
		{"first-object ID, inherited priority",
			wire.SubgroupHeader{IDMode: wire.SubgroupIDFirstObject, SubgroupID: 3}, 3, 3, 9, false},
		{"explicit ID, FIRST_OBJECT",
			wire.SubgroupHeader{IDMode: wire.SubgroupIDExplicit, SubgroupID: 6, Priority: 1, HasPriority: true, FirstObject: true}, 2, 6, 1, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cached := trackWithDefaultPriority(t, 9)
			receiver := newReceiverFor(t, cached, ReceiverConfig{})
			header := tc.header
			header.TrackAlias, header.GroupID, header.HasProperties = testAlias, 5, true
			stream := streamOf(subgroupBytes(t, header,
				wire.SubgroupObject{ObjectID: tc.firstID, Properties: properties, Payload: []byte("first")},
				payloadObject(tc.firstID+2, "second"),
				wire.SubgroupObject{ObjectID: tc.firstID + 3, Status: wire.StatusEndOfGroup},
			))
			require.NoError(t, receiveStream(t, receiver, stream))

			first := requireCached(t, cached, loc(5, tc.firstID))
			assert.Equal(t, tc.wantSubgroup, first.Subgroup)
			assert.Equal(t, tc.wantPriority, first.Priority)
			assert.Equal(t, track.ModeSubgroup, first.Mode)
			assert.Equal(t, properties, first.Properties)
			assert.Equal(t, []byte("first"), first.Payload)
			assert.Equal(t, tc.wantFirst, first.FirstInSubgroup)

			second := requireCached(t, cached, loc(5, tc.firstID+2))
			assert.Equal(t, tc.wantSubgroup, second.Subgroup)
			assert.Equal(t, tc.wantPriority, second.Priority)
			assert.False(t, second.FirstInSubgroup, "only the stream's first object")
			assert.Equal(t, track.StatusEndOfGroup, requireCached(t, cached, loc(5, tc.firstID+3)).Status)
			assert.Zero(t, receiver.Dropped())
		})
	}
}

func TestReceiverFinRecordsFinal(t *testing.T) {
	cached := newTrack(t, track.Config{})
	receiver := newReceiverFor(t, cached, ReceiverConfig{})
	header := wire.SubgroupHeader{TrackAlias: testAlias, GroupID: 0, HasPriority: true, Priority: 10}
	require.NoError(t, receiveStream(t, receiver, streamOf(subgroupBytes(t, header, payloadObject(0, "a"), payloadObject(1, "b")))))

	later := object(0, 2, 0)
	assert.ErrorIs(t, cached.Append(later), track.ErrMalformedTrack, "the FIN made object 1 the subgroup's last")

	// END_OF_GROUP: after the FIN, the rest of the group Does Not Exist.
	cached = newTrack(t, track.Config{})
	receiver = newReceiverFor(t, cached, ReceiverConfig{})
	header.EndOfGroup = true
	require.NoError(t, receiveStream(t, receiver, streamOf(subgroupBytes(t, header, payloadObject(0, "a"), payloadObject(1, "b")))))
	requireState(t, cached, loc(0, 2), track.StateDoesNotExist)
	requireState(t, cached, loc(0, math.MaxUint64), track.StateDoesNotExist)
}

func TestReceiverResetRecordsNothing(t *testing.T) {
	cached := newTrack(t, track.Config{})
	receiver := newReceiverFor(t, cached, ReceiverConfig{})
	header := wire.SubgroupHeader{TrackAlias: testAlias, GroupID: 0, HasPriority: true, Priority: 10, EndOfGroup: true}
	stream := newRecvStream()
	stream.send(subgroupBytes(t, header, payloadObject(0, "a")))
	stream.reset()

	require.NoError(t, receiveStream(t, receiver, stream))
	requireCached(t, cached, loc(0, 0))
	requireState(t, cached, loc(0, 1), track.StateUnknown)
	assert.NoError(t, cached.Append(object(0, 1, 0)), "a reset subgroup has no final object")
}

func TestReceiverEmptyStream(t *testing.T) {
	cached := newTrack(t, track.Config{})
	receiver := newReceiverFor(t, cached, ReceiverConfig{})
	header := wire.SubgroupHeader{TrackAlias: testAlias, GroupID: 0, EndOfGroup: true}
	require.NoError(t, receiveStream(t, receiver, streamOf(subgroupBytes(t, header))))
	requireState(t, cached, loc(0, 0), track.StateUnknown)
}

func TestReceiverMalformedTrack(t *testing.T) {
	cached := newTrack(t, track.Config{})
	require.NoError(t, cached.Append(&track.Object{Location: loc(0, 0), Priority: 10, Payload: []byte("original")}))
	receiver := newReceiverFor(t, cached, ReceiverConfig{})

	header := wire.SubgroupHeader{TrackAlias: testAlias, GroupID: 0, HasPriority: true, Priority: 10}
	stream := newRecvStream()
	stream.send(subgroupBytes(t, header, payloadObject(0, "changed"))) // the same object, a different payload
	err := waitRun(t, handleStream(t, receiver, stream))
	requireStreamError(t, err, wire.StreamErrMalformedTrack)
	assert.ErrorIs(t, cached.Malformed(), track.ErrMalformedTrack)
}

func TestReceiverDropsOutOfOrder(t *testing.T) {
	cached := newTrack(t, track.Config{})
	require.NoError(t, cached.Append(object(5, 0, 0)))
	receiver := newReceiverFor(t, cached, ReceiverConfig{})

	header := wire.SubgroupHeader{TrackAlias: testAlias, GroupID: 1, HasPriority: true, Priority: 10}
	require.NoError(t, receiveStream(t, receiver, streamOf(subgroupBytes(t, header, payloadObject(0, "a"), payloadObject(1, "b")))))
	assert.Equal(t, uint64(2), receiver.Dropped())
	requireState(t, cached, loc(1, 0), track.StateUnknown)
	assert.NoError(t, cached.Malformed())
}

func TestReceiverObjectTooLarge(t *testing.T) {
	cached := newTrack(t, track.Config{})
	receiver := newReceiverFor(t, cached, ReceiverConfig{Limits: wire.ObjectLimits{MaxPayload: 4}})
	header := wire.SubgroupHeader{TrackAlias: testAlias, GroupID: 0, HasPriority: true, Priority: 10}
	stream := newRecvStream()
	stream.send(subgroupBytes(t, header, payloadObject(0, "ok"), payloadObject(1, "far too large")))
	requireStreamError(t, waitRun(t, handleStream(t, receiver, stream)), wire.StreamErrExcessiveLoad)
	requireCached(t, cached, loc(0, 0))
}

func TestReceiverProtocolErrors(t *testing.T) {
	cached := newTrack(t, track.Config{})
	receiver := newReceiverFor(t, cached, ReceiverConfig{})
	header := wire.SubgroupHeader{TrackAlias: testAlias, GroupID: 0, HasPriority: true, Priority: 10}

	invalidMode := wire.AppendVarint(nil, 0x16) // SUBGROUP_ID_MODE 3
	requireProtocolError(t, receiveStream(t, receiver, streamOf(append(invalidMode, testAlias, 0))), wire.ErrCodeInvalidStreamHeader)

	headerBytes := subgroupBytes(t, header)
	requireProtocolError(t, receiveStream(t, receiver, streamOf(headerBytes[:2])), wire.ErrCodeTruncatedObject)

	whole := subgroupBytes(t, header, payloadObject(0, "payload"))
	requireProtocolError(t, receiveStream(t, receiver, streamOf(whole[:len(whole)-2])), wire.ErrCodeTruncatedObject)
}

func TestReceiverStopsFetchStreams(t *testing.T) {
	receiver := NewReceiver(NewAliases(), ReceiverConfig{})
	stream := streamOf(append(wire.AppendVarint(nil, wire.StreamTypeFetchHeader), 0x01))
	requireStreamError(t, receiveStream(t, receiver, stream), wire.StreamErrCancelled)
}

// --- subgroup streams, unknown alias ---

func TestReceiverAliasRegisteredLate(t *testing.T) {
	aliases := NewAliases()
	receiver := NewReceiver(aliases, ReceiverConfig{AliasWait: 5 * time.Second})
	header := wire.SubgroupHeader{TrackAlias: testAlias, GroupID: 0, HasPriority: true, Priority: 10}
	early := []wire.SubgroupObject{payloadObject(0, "a"), payloadObject(1, "b")}
	stream := newRecvStream()
	stream.send(subgroupBytes(t, header, early...))
	done := handleStream(t, receiver, stream)

	require.Eventually(t, func() bool { return receiver.pending.Load() == 2 }, time.Second, time.Millisecond,
		"both objects are read and buffered while the alias is unknown")

	cached := newTrack(t, track.Config{})
	require.NoError(t, aliases.Register(testAlias, cached))
	require.Eventually(t, func() bool { _, state := cached.Lookup(loc(0, 1)); return state == track.StateExists },
		time.Second, time.Millisecond, "the buffer is appended as soon as the alias is registered")
	require.Eventually(t, func() bool { return receiver.pending.Load() == 0 }, time.Second, time.Millisecond,
		"and its bytes are released")

	stream.send(objectBytes(t, header, early, payloadObject(2, "c")))
	stream.fin()
	require.NoError(t, waitRun(t, done))
	for objectID, payload := range []string{"a", "b", "c"} {
		assert.Equal(t, []byte(payload), requireCached(t, cached, loc(0, uint64(objectID))).Payload)
	}
	assert.ErrorIs(t, cached.Append(object(0, 3, 0)), track.ErrMalformedTrack, "the FIN was recorded")
}

func TestReceiverAliasRegisteredAfterFin(t *testing.T) {
	aliases := NewAliases()
	receiver := NewReceiver(aliases, ReceiverConfig{AliasWait: 5 * time.Second})
	header := wire.SubgroupHeader{TrackAlias: testAlias, GroupID: 0, HasPriority: true, Priority: 10, EndOfGroup: true}
	done := handleStream(t, receiver, streamOf(subgroupBytes(t, header, payloadObject(0, "a"))))
	require.Eventually(t, func() bool { return receiver.pending.Load() == 1 }, time.Second, time.Millisecond)

	cached := newTrack(t, track.Config{})
	require.NoError(t, aliases.Register(testAlias, cached))
	require.NoError(t, waitRun(t, done))
	requireCached(t, cached, loc(0, 0))
	requireState(t, cached, loc(0, 1), track.StateDoesNotExist)
}

func TestReceiverAliasNeverRegistered(t *testing.T) {
	aliases := NewAliases()
	receiver := NewReceiver(aliases, ReceiverConfig{AliasWait: 20 * time.Millisecond})
	header := wire.SubgroupHeader{TrackAlias: testAlias, GroupID: 0, HasPriority: true, Priority: 10}
	stream := newRecvStream() // stays open: the stop must unblock the reader
	stream.send(subgroupBytes(t, header, payloadObject(0, "a")))

	requireStreamError(t, waitRun(t, handleStream(t, receiver, stream)), wire.StreamErrCancelled)
	assert.Equal(t, []uint32{uint32(wire.StreamErrCancelled)}, stream.stopCodes())
	assert.Zero(t, receiver.pending.Load())
	assert.Equal(t, uint64(1), receiver.Dropped())
	assert.Empty(t, aliases.waiters)
}

func TestReceiverPendingBudget(t *testing.T) {
	aliases := NewAliases()
	receiver := NewReceiver(aliases, ReceiverConfig{AliasWait: 5 * time.Second, PendingBytes: 10})
	header := wire.SubgroupHeader{TrackAlias: testAlias, GroupID: 0, HasPriority: true, Priority: 10}

	// One stream holds 8 of the session's 10 bytes; a second stream's 8
	// bytes don't fit.
	holder := newRecvStream()
	holder.send(subgroupBytes(t, header, payloadObject(0, "12345678")))
	holderDone := handleStream(t, receiver, holder)
	require.Eventually(t, func() bool { return receiver.pending.Load() == 8 }, time.Second, time.Millisecond)

	header2 := header
	header2.GroupID = 1
	over := newRecvStream()
	over.send(subgroupBytes(t, header2, payloadObject(0, "abcdefgh")))
	requireStreamError(t, waitRun(t, handleStream(t, receiver, over)), wire.StreamErrExcessiveLoad)
	assert.Equal(t, []uint32{uint32(wire.StreamErrExcessiveLoad)}, over.stopCodes())
	assert.Equal(t, int64(8), receiver.pending.Load(), "the refused stream releases what it reserved")

	holder.reset()
	require.NoError(t, waitRun(t, holderDone))
	assert.Zero(t, receiver.pending.Load())
}

// --- datagrams ---

func datagramBytes(t *testing.T, datagram wire.ObjectDatagram) []byte {
	t.Helper()
	encoded, err := wire.AppendObjectDatagram(nil, datagram)
	require.NoError(t, err)
	return encoded
}

func TestReceiverDatagrams(t *testing.T) {
	cached := trackWithDefaultPriority(t, 9)
	receiver := newReceiverFor(t, cached, ReceiverConfig{Limits: wire.ObjectLimits{MaxPayload: 16}})
	ctx := t.Context()

	explicit := datagramBytes(t, wire.ObjectDatagram{TrackAlias: testAlias, GroupID: 0, ObjectID: 0,
		Priority: 3, HasPriority: true, Properties: []byte{0x10, 0x05}, Payload: []byte("explicit")})
	require.NoError(t, receiver.HandleDatagram(ctx, explicit))
	clear(explicit) // the cache must hold copies, not the datagram's bytes
	obj := requireCached(t, cached, loc(0, 0))
	assert.Equal(t, track.ModeDatagram, obj.Mode)
	assert.Equal(t, uint8(3), obj.Priority)
	assert.Equal(t, []byte{0x10, 0x05}, obj.Properties)
	assert.Equal(t, []byte("explicit"), obj.Payload)

	inherited := datagramBytes(t, wire.ObjectDatagram{TrackAlias: testAlias, GroupID: 0, ObjectID: 1, Payload: []byte("inherited"), EndOfGroup: true})
	require.NoError(t, receiver.HandleDatagram(ctx, inherited))
	assert.Equal(t, uint8(9), requireCached(t, cached, loc(0, 1)).Priority)
	requireState(t, cached, loc(0, 2), track.StateDoesNotExist) // END_OF_GROUP
	requireState(t, cached, loc(0, math.MaxUint64), track.StateDoesNotExist)

	// Dropped: an unknown alias, too large, out of order. Padding is ignored.
	require.NoError(t, receiver.HandleDatagram(ctx, datagramBytes(t, wire.ObjectDatagram{TrackAlias: testAlias + 1, GroupID: 1, Payload: []byte("x")})))
	require.NoError(t, receiver.HandleDatagram(ctx, datagramBytes(t, wire.ObjectDatagram{TrackAlias: testAlias, GroupID: 1, Payload: []byte("seventeen bytes!!")})))
	require.NoError(t, cached.Append(&track.Object{Location: loc(3, 0), Priority: 1, Mode: track.ModeDatagram, Payload: []byte("y")}))
	require.NoError(t, receiver.HandleDatagram(ctx, datagramBytes(t, wire.ObjectDatagram{TrackAlias: testAlias, GroupID: 2, Payload: []byte("z")})))
	require.NoError(t, receiver.HandleDatagram(ctx, wire.AppendVarint(nil, wire.DatagramTypePadding)))
	assert.Equal(t, uint64(3), receiver.Dropped())
	requireState(t, cached, loc(1, 0), track.StateUnknown)
	requireState(t, cached, loc(2, 0), track.StateUnknown)

	requireProtocolError(t, receiver.HandleDatagram(ctx, wire.AppendVarint(nil, 0x10)), wire.ErrCodeInvalidStreamHeader)
}

func TestReceiverMalformedDatagram(t *testing.T) {
	cached := newTrack(t, track.Config{})
	require.NoError(t, cached.Append(&track.Object{Location: loc(0, 0), Priority: 1, Mode: track.ModeDatagram, Payload: []byte("original")}))
	receiver := newReceiverFor(t, cached, ReceiverConfig{})
	changed := datagramBytes(t, wire.ObjectDatagram{TrackAlias: testAlias, Priority: 1, HasPriority: true, Payload: []byte("changed")})
	require.NoError(t, receiver.HandleDatagram(t.Context(), changed), "nothing to stop: the track records it")
	assert.ErrorIs(t, cached.Malformed(), track.ErrMalformedTrack)
}

// --- loopback: a track copied across a real connection ---

// TestCopyTrackAcrossConnection sends a track with a Sender on one side and
// receives it into a second cache through a session and Receiver on the
// other, over both transports. Each group is appended only once the previous
// one has arrived: streams for different groups may be handled in any
// order, and the cache only accepts objects in order (Phase 11).
func TestCopyTrackAcrossConnection(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			srvT, cliT := tr.Pair(t)
			peer := NewPeer(track.NewCache(), cliT, PeerConfig{})
			copied := newTrack(t, track.Config{})
			require.NoError(t, peer.aliases.Register(testAlias, copied))
			receiver := peer.receiver

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			srv := session.New(ctx, srvT, session.Config{Role: session.RoleServer, WebTransport: tr.WebTransport}, nil)
			cli := session.New(ctx, cliT, session.Config{Role: session.RoleClient, WebTransport: tr.WebTransport}, peer)
			for _, sess := range []*session.Session{srv, cli} {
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

			source := newTrack(t, track.Config{})
			_, senderDone, _ := startSender(t, srvT, source, wire.Location{})

			withProperties := object(0, 0, 0)
			withProperties.Properties = []byte{0x10, 0x05}
			withProperties.FirstInSubgroup = true
			datagram := object(2, 0, 0)
			datagram.Mode, datagram.Priority = track.ModeDatagram, 3
			groups := [][]*track.Object{
				{withProperties, object(0, 1, 0), status(0, 2, 0, track.StatusEndOfGroup)},
				{object(1, 0, 0), object(1, 3, 0)},
				{datagram},
				{object(3, 0, 0), status(3, 1, 0, track.StatusEndOfTrack)},
			}
			for _, group := range groups {
				appendObjects(t, source, group...)
				last := group[len(group)-1].Location
				require.Eventually(t, func() bool { _, state := copied.Lookup(last); return state == track.StateExists },
					5*time.Second, time.Millisecond, "waiting for %v", last)
			}
			require.NoError(t, waitRun(t, senderDone))

			for _, group := range groups {
				for _, want := range group {
					got := requireCached(t, copied, want.Location)
					assert.Equal(t, want.Subgroup, got.Subgroup, "%v", want.Location)
					assert.Equal(t, want.Priority, got.Priority, "%v", want.Location)
					assert.Equal(t, want.Mode, got.Mode, "%v", want.Location)
					assert.Equal(t, want.Status, got.Status, "%v", want.Location)
					assert.Equal(t, want.Properties, got.Properties, "%v", want.Location)
					assert.Equal(t, want.Payload, got.Payload, "%v", want.Location)
					assert.Equal(t, want.FirstInSubgroup, got.FirstInSubgroup, "%v", want.Location)
				}
			}
			requireState(t, copied, loc(0, 3), track.StateDoesNotExist) // after End of Group
			requireState(t, copied, loc(1, 1), track.StateUnknown)      // a gap stays Unknown
			requireState(t, copied, loc(4, 0), track.StateDoesNotExist) // after End of Track
			assert.NoError(t, copied.Malformed())
			assert.Zero(t, receiver.Dropped())
		})
	}
}

// --- events ---

// eventLog records ReceiveEvents.
type eventLog struct {
	mu     sync.Mutex
	events []ReceiveEvent
}

func (l *eventLog) record(event ReceiveEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, event)
}

func (l *eventLog) snapshot() []ReceiveEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]ReceiveEvent(nil), l.events...)
}

// ofKind returns the recorded events of kind.
func (l *eventLog) ofKind(kind ReceiveEventKind) []ReceiveEvent {
	var matching []ReceiveEvent
	for _, event := range l.snapshot() {
		if event.Kind == kind {
			matching = append(matching, event)
		}
	}
	return matching
}

// ended returns the one StreamEnded event.
func (l *eventLog) ended(t *testing.T) ReceiveEvent {
	t.Helper()
	ended := l.ofKind(StreamEnded)
	require.Len(t, ended, 1)
	return ended[0]
}

func TestReceiverStreamEvents(t *testing.T) {
	header := wire.SubgroupHeader{TrackAlias: testAlias, GroupID: 3, HasPriority: true, Priority: 10, FirstObject: true}
	objects := []wire.SubgroupObject{payloadObject(0, "a"), payloadObject(1, "b")}

	t.Run("FIN", func(t *testing.T) {
		log := &eventLog{}
		receiver := newReceiverFor(t, newTrack(t, track.Config{}), ReceiverConfig{Events: log.record})
		require.NoError(t, receiveStream(t, receiver, streamOf(subgroupBytes(t, header, objects...))))

		opened := log.ofKind(StreamOpened)
		require.Len(t, opened, 1)
		assert.True(t, opened[0].FromStream)
		assert.Equal(t, uint64(testAlias), opened[0].TrackAlias)
		assert.Equal(t, uint64(3), opened[0].Header.GroupID)
		assert.True(t, opened[0].Header.FirstObject)
		assert.Equal(t, header.Type(), opened[0].StreamType)
		assert.False(t, opened[0].Time.IsZero())

		ended := log.ended(t)
		assert.Equal(t, EndFIN, ended.End)
		assert.Equal(t, 2, ended.Objects)
		assert.Equal(t, opened[0].StreamID, ended.StreamID)
	})

	t.Run("reset by the peer", func(t *testing.T) {
		log := &eventLog{}
		receiver := newReceiverFor(t, newTrack(t, track.Config{}), ReceiverConfig{Events: log.record})
		stream := newRecvStream()
		stream.send(subgroupBytes(t, header, objects[0]))
		stream.resetWith(uint64(wire.StreamErrDeliveryTimeout))
		require.NoError(t, receiveStream(t, receiver, stream))
		ended := log.ended(t)
		assert.Equal(t, EndReset, ended.End)
		assert.Equal(t, uint64(wire.StreamErrDeliveryTimeout), ended.Code)
		assert.Equal(t, 1, ended.Objects)
	})

	t.Run("session closed", func(t *testing.T) {
		log := &eventLog{}
		receiver := newReceiverFor(t, newTrack(t, track.Config{}), ReceiverConfig{Events: log.record})
		stream := newRecvStream()
		stream.send(subgroupBytes(t, header))
		stream.reset() // not a stream reset: the connection went away
		require.NoError(t, receiveStream(t, receiver, stream))
		assert.Equal(t, EndSessionClosed, log.ended(t).End)
	})

	t.Run("stopped: malformed track", func(t *testing.T) {
		log := &eventLog{}
		cached := newTrack(t, track.Config{})
		require.NoError(t, cached.Append(&track.Object{Location: loc(3, 0), Priority: 10, Payload: []byte("original")}))
		receiver := newReceiverFor(t, cached, ReceiverConfig{Events: log.record})
		stream := newRecvStream()
		stream.send(subgroupBytes(t, header, objects[0]))
		requireStreamError(t, waitRun(t, handleStream(t, receiver, stream)), wire.StreamErrMalformedTrack)
		ended := log.ended(t)
		assert.Equal(t, EndStopped, ended.End)
		assert.Equal(t, uint64(wire.StreamErrMalformedTrack), ended.Code)
	})

	t.Run("stopped: too large", func(t *testing.T) {
		log := &eventLog{}
		receiver := newReceiverFor(t, newTrack(t, track.Config{}), ReceiverConfig{Limits: wire.ObjectLimits{MaxPayload: 1}, Events: log.record})
		stream := newRecvStream()
		stream.send(subgroupBytes(t, header, payloadObject(0, "too large")))
		requireStreamError(t, waitRun(t, handleStream(t, receiver, stream)), wire.StreamErrExcessiveLoad)
		assert.Equal(t, uint64(wire.StreamErrExcessiveLoad), log.ended(t).Code)
	})

	t.Run("protocol error", func(t *testing.T) {
		log := &eventLog{}
		receiver := newReceiverFor(t, newTrack(t, track.Config{}), ReceiverConfig{Events: log.record})
		whole := subgroupBytes(t, header, objects[0])
		requireProtocolError(t, receiveStream(t, receiver, streamOf(whole[:len(whole)-1])), wire.ErrCodeTruncatedObject)
		ended := log.ended(t)
		assert.Equal(t, EndProtocolError, ended.End)
		assert.Error(t, ended.Err)
	})

	t.Run("FETCH stream refused", func(t *testing.T) {
		log := &eventLog{}
		receiver := NewReceiver(NewAliases(), ReceiverConfig{Events: log.record})
		requireStreamError(t, receiveStream(t, receiver, streamOf(append(wire.AppendVarint(nil, wire.StreamTypeFetchHeader), 0x01))), wire.StreamErrCancelled)
		opened := log.ofKind(StreamOpened)
		require.Len(t, opened, 1)
		assert.Equal(t, wire.StreamTypeFetchHeader, opened[0].StreamType)
		assert.Equal(t, EndStopped, log.ended(t).End)
	})
}

func TestReceiverDropEvents(t *testing.T) {
	t.Run("out of order", func(t *testing.T) {
		log := &eventLog{}
		cached := newTrack(t, track.Config{})
		require.NoError(t, cached.Append(object(5, 0, 0)))
		receiver := newReceiverFor(t, cached, ReceiverConfig{Events: log.record})
		header := wire.SubgroupHeader{TrackAlias: testAlias, GroupID: 1, HasPriority: true, Priority: 10}
		require.NoError(t, receiveStream(t, receiver, streamOf(subgroupBytes(t, header, payloadObject(0, "a"), payloadObject(1, "b")))))

		drops := log.ofKind(ObjectDropped)
		require.Len(t, drops, 2)
		assert.Equal(t, DropOutOfOrder, drops[0].Drop)
		assert.Equal(t, loc(1, 0), drops[0].Location)
		assert.Equal(t, loc(1, 1), drops[1].Location)
		assert.True(t, drops[0].FromStream)
		assert.Equal(t, 2, log.ended(t).Objects, "dropped objects were still read")
	})

	t.Run("alias never registered", func(t *testing.T) {
		log := &eventLog{}
		receiver := NewReceiver(NewAliases(), ReceiverConfig{AliasWait: 20 * time.Millisecond, Events: log.record})
		header := wire.SubgroupHeader{TrackAlias: testAlias, GroupID: 2, HasPriority: true, Priority: 10}
		stream := newRecvStream()
		stream.send(subgroupBytes(t, header, payloadObject(0, "a"), payloadObject(4, "b")))
		requireStreamError(t, waitRun(t, handleStream(t, receiver, stream)), wire.StreamErrCancelled)

		drops := log.ofKind(ObjectDropped)
		require.Len(t, drops, 2)
		assert.Equal(t, DropAliasTimeout, drops[0].Drop)
		assert.Equal(t, []wire.Location{loc(2, 0), loc(2, 4)}, []wire.Location{drops[0].Location, drops[1].Location})
		ended := log.ended(t)
		assert.Equal(t, EndStopped, ended.End)
		assert.Equal(t, uint64(wire.StreamErrCancelled), ended.Code)
		assert.Equal(t, 2, ended.Objects)
	})

	t.Run("over the buffer budget", func(t *testing.T) {
		log := &eventLog{}
		receiver := NewReceiver(NewAliases(), ReceiverConfig{AliasWait: 5 * time.Second, PendingBytes: 3, Events: log.record})
		header := wire.SubgroupHeader{TrackAlias: testAlias, GroupID: 2, HasPriority: true, Priority: 10}
		stream := newRecvStream()
		stream.send(subgroupBytes(t, header, payloadObject(0, "ab"), payloadObject(1, "cd")))
		requireStreamError(t, waitRun(t, handleStream(t, receiver, stream)), wire.StreamErrExcessiveLoad)
		drops := log.ofKind(ObjectDropped)
		require.Len(t, drops, 2, "the buffered object and the one that didn't fit")
		assert.Equal(t, DropOverBudget, drops[1].Drop)
		assert.Equal(t, loc(2, 1), drops[1].Location)
	})

	t.Run("datagrams", func(t *testing.T) {
		log := &eventLog{}
		cached := newTrack(t, track.Config{})
		require.NoError(t, cached.Append(&track.Object{Location: loc(0, 0), Priority: 1, Mode: track.ModeDatagram, Payload: []byte("original")}))
		receiver := newReceiverFor(t, cached, ReceiverConfig{Limits: wire.ObjectLimits{MaxPayload: 16}, Events: log.record})
		ctx := t.Context()
		require.NoError(t, receiver.HandleDatagram(ctx, datagramBytes(t, wire.ObjectDatagram{TrackAlias: testAlias + 1, GroupID: 7, ObjectID: 2, Payload: []byte("x")})))
		require.NoError(t, receiver.HandleDatagram(ctx, datagramBytes(t, wire.ObjectDatagram{TrackAlias: testAlias, Payload: []byte("seventeen bytes!!")})))
		require.NoError(t, receiver.HandleDatagram(ctx, datagramBytes(t, wire.ObjectDatagram{TrackAlias: testAlias, Priority: 1, HasPriority: true, Payload: []byte("changed")})))

		drops := log.ofKind(ObjectDropped)
		require.Len(t, drops, 3)
		assert.Equal(t, DropUnknownAlias, drops[0].Drop)
		assert.Equal(t, uint64(testAlias+1), drops[0].TrackAlias)
		assert.Equal(t, loc(7, 2), drops[0].Location)
		assert.False(t, drops[0].FromStream)
		assert.Equal(t, DropTooLarge, drops[1].Drop)
		assert.Equal(t, DropMalformed, drops[2].Drop)
		assert.Equal(t, uint64(3), receiver.Dropped())
	})
}

// --- fill streams ---

// fetchStreamBytes encodes a FETCH stream (type included) with entries.
func fetchStreamBytes(t *testing.T, requestID uint64, order wire.GroupOrder, entries ...wire.FetchEntry) []byte {
	t.Helper()
	writer, err := wire.NewFetchWriter(requestID, order)
	require.NoError(t, err)
	encoded := writer.AppendHeader(nil)
	for _, entry := range entries {
		encoded, err = writer.AppendEntry(encoded, entry)
		require.NoError(t, err)
	}
	return encoded
}

// fillReceiver returns a receiver with a fill registered for requestID.
func fillReceiver(t *testing.T, requestID uint64, order wire.GroupOrder, events func(ReceiveEvent)) (*Receiver, *Fill) {
	t.Helper()
	receiver := NewReceiver(NewAliases(), ReceiverConfig{Events: events})
	receiver.fills = NewFills()
	fill := newFill(order)
	require.NoError(t, receiver.fills.Register(requestID, fill))
	return receiver, fill
}

func TestReceiverFillStream(t *testing.T) {
	log := &eventLog{}
	receiver, fill := fillReceiver(t, 6, wire.GroupOrderDescending, log.record)
	entries := []wire.FetchEntry{objectEntry(5, 0), objectEntry(5, 1), rangeEntry(wire.RangeUnknown, 4, math.MaxUint64), objectEntry(3, 2)}
	require.NoError(t, receiveStream(t, receiver, streamOf(fetchStreamBytes(t, 6, wire.GroupOrderDescending, entries...))))

	for _, want := range entries {
		got, err := fill.Next(t.Context())
		require.NoError(t, err)
		assert.Equal(t, want.Kind, got.Kind)
		assert.Equal(t, want.Location, got.Location, "decoded with the fill's group order")
		assert.False(t, got.Arrived.IsZero())
	}
	_, err := fill.Next(t.Context())
	assert.ErrorIs(t, err, io.EOF, "FIN")

	opened := log.ofKind(StreamOpened)
	require.Len(t, opened, 1)
	assert.Equal(t, uint64(6), opened[0].RequestID)
	ended := log.ended(t)
	assert.Equal(t, EndFIN, ended.End)
	assert.Equal(t, 4, ended.Objects, "entries")
	assert.Equal(t, uint64(6), ended.RequestID)
}

func TestReceiverFillStreamReset(t *testing.T) {
	receiver, fill := fillReceiver(t, 2, wire.GroupOrderAscending, nil)
	stream := newRecvStream()
	stream.send(fetchStreamBytes(t, 2, wire.GroupOrderAscending, objectEntry(1, 0)))
	stream.resetWith(uint64(wire.StreamErrCancelled))
	require.NoError(t, receiveStream(t, receiver, stream))
	_, err := fill.Next(t.Context())
	require.NoError(t, err)
	_, err = fill.Next(t.Context())
	code, remote, ok := moqtransport.StreamErrorCode(err)
	require.True(t, ok, "%v", err)
	assert.True(t, remote)
	assert.Equal(t, uint64(wire.StreamErrCancelled), code)
}

func TestReceiverRefusesUnknownFetchStreams(t *testing.T) {
	receiver, _ := fillReceiver(t, 2, wire.GroupOrderAscending, nil)
	unknown := streamOf(fetchStreamBytes(t, 8, wire.GroupOrderAscending, objectEntry(1, 0)))
	requireStreamError(t, receiveStream(t, receiver, unknown), wire.StreamErrCancelled)

	first := streamOf(fetchStreamBytes(t, 2, wire.GroupOrderAscending, objectEntry(1, 0)))
	require.NoError(t, receiveStream(t, receiver, first))
	second := streamOf(fetchStreamBytes(t, 2, wire.GroupOrderAscending, objectEntry(1, 0)))
	requireStreamError(t, receiveStream(t, receiver, second), wire.StreamErrCancelled)
}
