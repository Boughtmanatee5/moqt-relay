package relay

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport/moqtest"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// --- fakes ---

// fakeTransport records the streams and datagrams a Sender produces. The
// embedded nil Session makes any other method panic loudly.
type fakeTransport struct {
	moqtransport.Session
	ctx    context.Context
	cancel context.CancelFunc

	mu        sync.Mutex
	streams   []*fakeStream
	datagrams [][]byte
}

func newFakeTransport(t *testing.T) *fakeTransport {
	ctx, cancel := context.WithCancel(t.Context())
	return &fakeTransport{ctx: ctx, cancel: cancel}
}

func (f *fakeTransport) Context() context.Context { return f.ctx }

func (f *fakeTransport) OpenUniStreamSync(ctx context.Context) (moqtransport.SendStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	stream := &fakeStream{id: uint64(len(f.streams))}
	f.streams = append(f.streams, stream)
	return stream, nil
}

func (f *fakeTransport) SendDatagram(datagram []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.datagrams = append(f.datagrams, bytes.Clone(datagram))
	return nil
}

func (f *fakeTransport) openedStreams() []*fakeStream {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*fakeStream(nil), f.streams...)
}

func (f *fakeTransport) sentDatagrams() [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]byte(nil), f.datagrams...)
}

// fakeStream records what is written to it, and can be made to fail writes
// (as after STOP_SENDING) or block them (a stream stuck on flow control).
type fakeStream struct {
	id uint64

	mu          sync.Mutex
	written     bytes.Buffer
	closed      bool
	resets      []uint32
	urgency     int8
	incremental bool
	writeErr    error
	gate        chan struct{} // if set, Write waits for it to close
	deadline    time.Time     // the last write deadline set
}

func (s *fakeStream) Write(p []byte) (int, error) {
	s.mu.Lock()
	gate := s.gate
	s.mu.Unlock()
	if gate != nil {
		<-gate
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.writeErr != nil {
		return 0, s.writeErr
	}
	return s.written.Write(p)
}

func (s *fakeStream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func (s *fakeStream) Reset(code uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resets = append(s.resets, code)
}

func (s *fakeStream) StreamID() uint64 { return s.id }

func (s *fakeStream) Context() context.Context { return context.Background() }

func (s *fakeStream) SetWriteDeadline(deadline time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deadline = deadline
	return nil
}

func (s *fakeStream) SetPriority(urgency int8, incremental bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.urgency, s.incremental = urgency, incremental
}

// state returns a snapshot of the stream.
func (s *fakeStream) state() (written []byte, closed bool, resets []uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Clone(s.written.Bytes()), s.closed, append([]uint32(nil), s.resets...)
}

func (s *fakeStream) failWrites(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writeErr = err
}

// --- helpers ---

var testName = wire.FullTrackName{Namespace: wire.Namespace{[]byte("bbb")}, Name: []byte("video")}

const testAlias = 7

func newTrack(t *testing.T, cfg track.Config) *track.Track {
	t.Helper()
	tr, err := track.New(testName, nil, cfg)
	require.NoError(t, err)
	return tr
}

// object returns a subgroup-mode object whose payload names its location.
func object(group, objectID, subgroup uint64) *track.Object {
	location := wire.Location{Group: group, Object: objectID}
	return &track.Object{Location: location, Subgroup: subgroup, Priority: 10, Payload: []byte(location.String())}
}

func status(group, objectID, subgroup uint64, s track.Status) *track.Object {
	return &track.Object{Location: wire.Location{Group: group, Object: objectID}, Subgroup: subgroup, Priority: 10, Status: s}
}

func appendObjects(t *testing.T, tr *track.Track, objects ...*track.Object) {
	t.Helper()
	for _, obj := range objects {
		require.NoError(t, tr.Append(obj))
	}
}

// startSender runs a Sender from start, with its own scheduler, and returns
// it, the error channel Run returns into, and a cancel for its context.
func startSender(t *testing.T, transport moqtransport.Session, tr *track.Track, start wire.Location) (*Sender, <-chan error, context.CancelFunc) {
	t.Helper()
	return startSenderWith(t, transport, NewScheduler(SchedulerConfig{}), tr, start, testAlias, 128)
}

// startSenderWith is startSender with a given scheduler, alias and
// subscriber priority.
func startSenderWith(t *testing.T, transport moqtransport.Session, scheduler *Scheduler, tr *track.Track, start wire.Location,
	alias uint64, subscriberPriority uint8) (*Sender, <-chan error, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	sender := NewSender(transport, scheduler, tr.Cursor(start), SenderConfig{TrackAlias: alias, SubscriberPriority: subscriberPriority})
	done := make(chan error, 1)
	go func() { done <- sender.Run(ctx) }()
	t.Cleanup(cancel)
	return sender, done, cancel
}

func waitRun(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
		return nil
	}
}

// decodeStream decodes everything written to a subgroup stream.
func decodeStream(t *testing.T, written []byte) (wire.SubgroupHeader, []wire.SubgroupObject) {
	t.Helper()
	r := bufio.NewReader(bytes.NewReader(written))
	streamType, err := wire.ReadVarint(r)
	require.NoError(t, err)
	reader, err := wire.NewSubgroupReader(r, streamType, wire.ObjectLimits{})
	require.NoError(t, err)
	var objects []wire.SubgroupObject
	for {
		obj, err := reader.Next()
		if err == io.EOF {
			return reader.Header(), objects
		}
		require.NoError(t, err)
		objects = append(objects, obj)
	}
}

func objectIDs(objects []wire.SubgroupObject) []uint64 {
	ids := make([]uint64, len(objects))
	for i, obj := range objects {
		ids[i] = obj.ObjectID
	}
	return ids
}

// waitStreams waits until the transport has opened n streams.
func waitStreams(t *testing.T, transport *fakeTransport, n int) []*fakeStream {
	t.Helper()
	require.Eventually(t, func() bool { return len(transport.openedStreams()) >= n }, time.Second, time.Millisecond)
	return transport.openedStreams()
}

// waitWritten waits until stream holds at least n objects.
func waitWritten(t *testing.T, stream *fakeStream, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		written, _, _ := stream.state()
		return countObjects(written) >= n
	}, time.Second, time.Millisecond)
}

// countObjects counts the whole objects written to a subgroup stream so
// far: 0 while nothing has been written, and never failing the test, so it
// can be polled while the sender is still writing.
func countObjects(written []byte) int {
	r := bufio.NewReader(bytes.NewReader(written))
	streamType, err := wire.ReadVarint(r)
	if err != nil {
		return 0
	}
	reader, err := wire.NewSubgroupReader(r, streamType, wire.ObjectLimits{})
	if err != nil {
		return 0
	}
	count := 0
	for {
		if _, err := reader.Next(); err != nil {
			return count
		}
		count++
	}
}

// --- tests ---

// TestSenderOneSubgroupPerGroup is the MSF shape: one subgroup per group.
func TestSenderOneSubgroupPerGroup(t *testing.T) {
	tr := newTrack(t, track.Config{})
	for group := range uint64(3) {
		first := object(group, 0, 0)
		first.FirstInSubgroup = true
		appendObjects(t, tr, first, object(group, 1, 0), object(group, 2, 0))
	}
	withProperties := object(3, 0, 0)
	withProperties.Properties = []byte{0x10, 0x40}
	appendObjects(t, tr, withProperties, status(3, 1, 0, track.StatusEndOfTrack))

	transport := newFakeTransport(t)
	sender, done, _ := startSender(t, transport, tr, wire.Location{})
	require.NoError(t, waitRun(t, done))
	assert.Equal(t, uint64(4), sender.StreamCount())

	streams := transport.openedStreams()
	require.Len(t, streams, 4)
	for group, stream := range streams {
		written, closed, resets := stream.state()
		assert.True(t, closed, "group %d: FIN", group)
		assert.Empty(t, resets)
		assert.Equal(t, dataStreamUrgency, stream.urgency)

		header, objects := decodeStream(t, written)
		assert.Equal(t, wire.SubgroupHeader{
			TrackAlias: testAlias, GroupID: uint64(group), IDMode: wire.SubgroupIDZero,
			HasProperties: true, Priority: 10, HasPriority: true, FirstObject: group < 3,
		}, header)
		if group < 3 {
			assert.Equal(t, []uint64{0, 1, 2}, objectIDs(objects))
			assert.Equal(t, []byte(wire.Location{Group: uint64(group), Object: 2}.String()), objects[2].Payload)
		}
	}
	_, last := decodeStream(t, mustWritten(streams[3]))
	require.Len(t, last, 2)
	assert.Equal(t, []byte{0x10, 0x40}, last[0].Properties)
	assert.Equal(t, wire.StatusEndOfTrack, last[1].Status)
}

func mustWritten(stream *fakeStream) []byte {
	written, _, _ := stream.state()
	return written
}

func TestSenderSeveralSubgroups(t *testing.T) {
	tr := newTrack(t, track.Config{})
	appendObjects(t, tr,
		object(0, 0, 0),
		object(0, 1, 1), // subgroup 1 starts at object 1: first-object ID mode
		object(0, 2, 0),
		object(0, 3, 5), // subgroup 5 starts at object 3: explicit ID
		object(0, 4, 1),
		status(0, 5, 0, track.StatusEndOfGroup),
	)
	transport := newFakeTransport(t)
	_, done, cancel := startSender(t, transport, tr, wire.Location{})
	streams := waitStreams(t, transport, 3)
	require.Eventually(t, func() bool {
		for _, stream := range streams {
			if _, closed, _ := stream.state(); !closed {
				return false
			}
		}
		return true
	}, time.Second, time.Millisecond, "End of Group FINs every stream of the group")
	cancel()
	assert.ErrorIs(t, waitRun(t, done), context.Canceled)

	want := map[uint64]struct {
		mode wire.SubgroupIDMode
		ids  []uint64
	}{
		0: {wire.SubgroupIDZero, []uint64{0, 2, 5}},
		1: {wire.SubgroupIDFirstObject, []uint64{1, 4}},
		5: {wire.SubgroupIDExplicit, []uint64{3}},
	}
	for _, stream := range streams {
		written, _, resets := stream.state()
		assert.Empty(t, resets, "completed streams aren't reset")
		header, objects := decodeStream(t, written)
		expected, ok := want[header.SubgroupID]
		require.True(t, ok, "unexpected subgroup %d", header.SubgroupID)
		assert.Equal(t, expected.mode, header.IDMode, "subgroup %d", header.SubgroupID)
		assert.Equal(t, expected.ids, objectIDs(objects), "subgroup %d", header.SubgroupID)
	}
}

func TestSenderLive(t *testing.T) {
	tr := newTrack(t, track.Config{})
	transport := newFakeTransport(t)
	_, done, cancel := startSender(t, transport, tr, wire.Location{})

	appendObjects(t, tr, object(0, 0, 0))
	first := waitStreams(t, transport, 1)[0]
	waitWritten(t, first, 1)
	appendObjects(t, tr, object(0, 1, 0))
	waitWritten(t, first, 2)
	_, closed, _ := first.state()
	assert.False(t, closed, "the stream stays open while the group may continue")

	appendObjects(t, tr, object(1, 0, 0)) // the next group completes group 0
	second := waitStreams(t, transport, 2)[1]
	waitWritten(t, second, 1)
	_, closed, _ = first.state()
	assert.True(t, closed)

	cancel()
	assert.ErrorIs(t, waitRun(t, done), context.Canceled)
	_, _, resets := second.state()
	assert.Equal(t, []uint32{uint32(wire.StreamErrCancelled)}, resets, "an incomplete stream is reset (T§11.3.2)")
}

func TestSenderFirstObjectFlag(t *testing.T) {
	tr := newTrack(t, track.Config{})
	first := object(0, 0, 0)
	first.FirstInSubgroup = true
	appendObjects(t, tr, first, object(0, 1, 0), status(0, 2, 0, track.StatusEndOfTrack))

	transport := newFakeTransport(t)
	_, done, _ := startSender(t, transport, tr, wire.Location{Group: 0, Object: 1}) // part-way through
	require.NoError(t, waitRun(t, done))
	header, objects := decodeStream(t, mustWritten(transport.openedStreams()[0]))
	assert.False(t, header.FirstObject, "the stream doesn't start at the subgroup's first object")
	assert.Equal(t, []uint64{1, 2}, objectIDs(objects))
}

func TestSenderDatagrams(t *testing.T) {
	tr := newTrack(t, track.Config{})
	datagram := func(obj *track.Object) *track.Object { obj.Mode = track.ModeDatagram; return obj }
	withProperties := datagram(object(0, 1, 0))
	withProperties.Properties = []byte{0x10, 0x40}
	appendObjects(t, tr,
		datagram(object(0, 0, 0)),
		withProperties,
		datagram(status(0, 2, 0, track.StatusEndOfGroup)),
		object(1, 0, 0), // a mixed track: subgroup mode too
		status(1, 1, 0, track.StatusEndOfTrack),
	)
	transport := newFakeTransport(t)
	sender, done, _ := startSender(t, transport, tr, wire.Location{})
	require.NoError(t, waitRun(t, done))
	assert.Equal(t, uint64(1), sender.StreamCount(), "datagrams open no streams")

	datagrams := transport.sentDatagrams()
	require.Len(t, datagrams, 3)
	var decoded []wire.ObjectDatagram
	for _, raw := range datagrams {
		d, err := wire.DecodeObjectDatagram(raw, wire.ObjectLimits{})
		require.NoError(t, err)
		decoded = append(decoded, d)
	}
	assert.Equal(t, wire.ObjectDatagram{TrackAlias: testAlias, GroupID: 0, ObjectID: 0, Priority: 10, HasPriority: true,
		Payload: []byte("{0,0}")}, decoded[0])
	assert.Equal(t, []byte{0x10, 0x40}, decoded[1].Properties)
	assert.Equal(t, wire.StatusEndOfGroup, decoded[2].Status)

	header, objects := decodeStream(t, mustWritten(transport.openedStreams()[0]))
	assert.Equal(t, uint64(1), header.GroupID)
	assert.Equal(t, []uint64{0, 1}, objectIDs(objects))
}

func TestSenderAbandonsStoppedSubgroup(t *testing.T) {
	tr := newTrack(t, track.Config{})
	transport := newFakeTransport(t)
	sender, done, cancel := startSender(t, transport, tr, wire.Location{})

	appendObjects(t, tr, object(0, 0, 0))
	stopped := waitStreams(t, transport, 1)[0]
	waitWritten(t, stopped, 1)
	stopped.failWrites(errors.New("stopped by peer")) // the subscriber sent STOP_SENDING

	appendObjects(t, tr, object(0, 1, 0)) // the write fails: reset, abandon the subgroup
	require.Eventually(t, func() bool {
		_, _, resets := stopped.state()
		return len(resets) == 1
	}, time.Second, time.Millisecond)
	_, _, resets := stopped.state()
	assert.Equal(t, []uint32{uint32(wire.StreamErrCancelled)}, resets)

	appendObjects(t, tr, object(0, 2, 0), object(0, 3, 1)) // subgroup 0 is skipped; subgroup 1 opens
	other := waitStreams(t, transport, 2)[1]
	waitWritten(t, other, 1)
	header, _ := decodeStream(t, mustWritten(other))
	assert.Equal(t, uint64(1), header.SubgroupID)

	cancel()
	waitRun(t, done)
	assert.Len(t, transport.openedStreams(), 2, "subgroup 0 isn't reopened")
	assert.Equal(t, uint64(2), sender.StreamCount())
}

func TestSenderStops(t *testing.T) {
	t.Run("too far behind", func(t *testing.T) {
		clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
		tr := newTrack(t, track.Config{Retention: 10 * time.Second, Now: clock.Now})
		transport := newFakeTransport(t)
		_, done, _ := startSender(t, transport, tr, wire.Location{})

		appendObjects(t, tr, object(0, 0, 0))
		stuck := waitStreams(t, transport, 1)[0]
		waitWritten(t, stuck, 1)
		gate := make(chan struct{})
		stuck.mu.Lock()
		stuck.gate = gate // the next write blocks, as if stuck on flow control
		stuck.mu.Unlock()

		appendObjects(t, tr, object(0, 1, 0), object(0, 2, 0))
		time.Sleep(20 * time.Millisecond) // the sender is now blocked writing (0,1)
		clock.Advance(10 * time.Second)
		appendObjects(t, tr, object(1, 0, 0)) // evicts group 0 before (0,2) was read
		close(gate)

		assert.ErrorIs(t, waitRun(t, done), track.ErrTooFarBehind)
		_, _, resets := stuck.state()
		assert.Equal(t, []uint32{uint32(wire.StreamErrTooFarBehind)}, resets)
	})

	t.Run("malformed track", func(t *testing.T) {
		tr := newTrack(t, track.Config{})
		transport := newFakeTransport(t)
		_, done, _ := startSender(t, transport, tr, wire.Location{})
		appendObjects(t, tr, object(0, 0, 0))
		stream := waitStreams(t, transport, 1)[0]
		waitWritten(t, stream, 1)

		changed := object(0, 0, 0)
		changed.Payload = []byte("different")
		require.ErrorIs(t, tr.Append(changed), track.ErrMalformedTrack)

		assert.ErrorIs(t, waitRun(t, done), track.ErrMalformedTrack)
		_, _, resets := stream.state()
		assert.Equal(t, []uint32{uint32(wire.StreamErrMalformedTrack)}, resets)
	})

	t.Run("session closing: no resets", func(t *testing.T) {
		tr := newTrack(t, track.Config{})
		transport := newFakeTransport(t)
		_, done, cancel := startSender(t, transport, tr, wire.Location{})
		appendObjects(t, tr, object(0, 0, 0))
		stream := waitStreams(t, transport, 1)[0]
		waitWritten(t, stream, 1)

		transport.cancel() // the session closes, then its subscriptions
		cancel()
		assert.Error(t, waitRun(t, done))
		_, _, resets := stream.state()
		assert.Empty(t, resets, "the session's streams go with it")
	})

	t.Run("cursor after End of Track", func(t *testing.T) {
		tr := newTrack(t, track.Config{})
		appendObjects(t, tr, status(0, 0, 0, track.StatusEndOfTrack))
		transport := newFakeTransport(t)
		sender, done, _ := startSender(t, transport, tr, wire.Location{Group: 1})
		assert.NoError(t, waitRun(t, done))
		assert.Zero(t, sender.StreamCount())
	})
}

// TestSenderSchedulesWrites checks the priority each stream write is
// scheduled with, and that SetSubscriberPriority applies from the next object.
func TestSenderSchedulesWrites(t *testing.T) {
	scheduler := NewScheduler(SchedulerConfig{YieldAfter: time.Hour})
	tr := newTrack(t, track.Config{})
	transport := newFakeTransport(t)
	sender, _, _ := startSenderWith(t, transport, scheduler, tr, wire.Location{}, testAlias, 40)

	release := holdSlot(t, scheduler, &writeLog{})
	appendObjects(t, tr, object(0, 0, 0)) // publisher priority 10
	waitQueued(t, scheduler, 1)
	assert.Equal(t, []Priority{{Subscriber: 40, Publisher: 10}}, queuedPriorities(scheduler))
	release()
	stream := waitStreams(t, transport, 1)[0]
	waitWritten(t, stream, 1)

	sender.SetSubscriberPriority(3)
	release = holdSlot(t, scheduler, &writeLog{})
	appendObjects(t, tr, object(0, 1, 0))
	waitQueued(t, scheduler, 1)
	assert.Equal(t, []Priority{{Subscriber: 3, Publisher: 10}}, queuedPriorities(scheduler))
	release()
	waitWritten(t, stream, 2)
}

// TestSenderCancelledWhileWaiting: a subscription that ends while its write
// waits for a turn stops with CANCELLED, not as if the subscriber had
// stopped the stream.
func TestSenderCancelledWhileWaiting(t *testing.T) {
	scheduler := NewScheduler(SchedulerConfig{YieldAfter: time.Hour})
	tr := newTrack(t, track.Config{})
	transport := newFakeTransport(t)
	release := holdSlot(t, scheduler, &writeLog{})
	defer release()
	_, done, cancel := startSenderWith(t, transport, scheduler, tr, wire.Location{}, testAlias, 128)

	appendObjects(t, tr, object(0, 0, 0))
	waitQueued(t, scheduler, 1)
	cancel()
	assert.ErrorIs(t, waitRun(t, done), context.Canceled)
	_, _, resets := waitStreams(t, transport, 1)[0].state()
	assert.Equal(t, []uint32{uint32(wire.StreamErrCancelled)}, resets)
}

func TestSenderPosition(t *testing.T) {
	tr := newTrack(t, track.Config{})
	transport := newFakeTransport(t)
	sender, done, cancel := startSender(t, transport, tr, loc(0, 0))
	appendObjects(t, tr, object(0, 0, 0), object(0, 1, 0))
	waitWritten(t, waitStreams(t, transport, 1)[0], 2)
	cancel()
	waitRun(t, done)
	assert.Equal(t, loc(0, 2), sender.Position(), "after the last object handled")

	// At a filter's end, the object past it wasn't sent: it is the position.
	end := loc(0, 0)
	bounded := NewSender(transport, NewScheduler(SchedulerConfig{}), tr.Cursor(loc(0, 0)), SenderConfig{TrackAlias: testAlias, End: &end})
	assert.ErrorIs(t, bounded.Run(t.Context()), ErrFilterEnded)
	assert.Equal(t, loc(0, 1), bounded.Position())
}

// A subscription moved away (T§9.2) resets its streams with GOING_AWAY.
func TestSenderResetsWithGoingAway(t *testing.T) {
	tr := newTrack(t, track.Config{})
	transport := newFakeTransport(t)
	ctx, cancel := context.WithCancelCause(t.Context())
	sender := NewSender(transport, NewScheduler(SchedulerConfig{}), tr.Cursor(loc(0, 0)), SenderConfig{TrackAlias: testAlias})
	done := make(chan error, 1)
	go func() { done <- sender.Run(ctx) }()
	appendObjects(t, tr, object(0, 0, 0))
	stream := waitStreams(t, transport, 1)[0]
	waitWritten(t, stream, 1)
	cancel(ErrGoingAway)
	waitRun(t, done)
	_, _, resets := stream.state()
	assert.Equal(t, []uint32{uint32(wire.StreamErrGoingAway)}, resets)
}

// --- delivery timeouts ---

// timedSender is a Sender whose track, scheduler and timeouts share a fake clock.
type timedSender struct {
	sender    *Sender
	scheduler *Scheduler
	done      chan error
}

// newClock returns a fake clock at a fixed time.
func newClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

// startTimedSender runs a Sender from the start of tr with the subscriber's
// timeouts, on clock. before runs between NewSender and Run.
func startTimedSender(t *testing.T, transport moqtransport.Session, tr *track.Track, clock *fakeClock,
	timeouts track.DeliveryTimeouts, before func(*Sender)) *timedSender {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	scheduler := NewScheduler(SchedulerConfig{YieldAfter: time.Hour, Now: clock.Now})
	sender := NewSender(transport, scheduler, tr.Cursor(wire.Location{}),
		SenderConfig{TrackAlias: testAlias, SubscriberPriority: 128, Timeouts: timeouts, Now: clock.Now})
	t.Cleanup(sender.Stop)
	if before != nil {
		before(sender)
	}
	done := make(chan error, 1)
	go func() { done <- sender.Run(ctx) }()
	return &timedSender{sender: sender, scheduler: scheduler, done: done}
}

// pendingTimeouts returns how many subgroup delivery timeouts are pending.
func pendingTimeouts(sender *Sender) int {
	sender.timersMu.Lock()
	defer sender.timersMu.Unlock()
	return len(sender.timers)
}

func TestSenderObjectTimeout(t *testing.T) {
	clock := newClock()
	tr := newTrack(t, track.Config{Now: clock.Now})
	transport := newFakeTransport(t)
	timed := startTimedSender(t, transport, tr, clock, track.DeliveryTimeouts{Object: time.Second}, nil)

	appendObjects(t, tr, object(0, 0, 0))
	first := waitStreams(t, transport, 1)[0]
	waitWritten(t, first, 1)

	// (0,1) waits for a turn until after its timeout.
	release := holdSlot(t, timed.scheduler, &writeLog{})
	appendObjects(t, tr, object(0, 1, 0))
	waitQueued(t, timed.scheduler, 1)
	clock.Advance(2 * time.Second)
	release()
	require.Eventually(t, func() bool { _, _, resets := first.state(); return len(resets) > 0 }, time.Second, time.Millisecond)
	_, closed, resets := first.state()
	assert.Equal(t, []uint32{uint32(wire.StreamErrDeliveryTimeout)}, resets)
	assert.False(t, closed)

	appendObjects(t, tr, object(0, 2, 0)) // the rest of the subgroup is skipped
	appendObjects(t, tr, object(1, 0, 0)) // but the next group gets a stream
	streams := waitStreams(t, transport, 2)
	waitWritten(t, streams[1], 1)
	assert.Len(t, transport.openedStreams(), 2, "subgroup (0,0) isn't reopened")
	assert.Equal(t, 1, countObjects(func() []byte { written, _, _ := first.state(); return written }()))
	header, _ := decodeStream(t, func() []byte { written, _, _ := streams[1].state(); return written }())
	assert.Equal(t, uint64(1), header.GroupID)
}

// An object that has already timed out when the sender reaches it doesn't
// open its subgroup's stream. The subscriber's and publisher's timeouts
// combine: the smaller wins.
func TestSenderExpiredBeforeOpening(t *testing.T) {
	tests := []struct {
		name            string
		trackProperties []byte
		subscriber      track.DeliveryTimeouts
		setter          *track.DeliveryTimeouts // applied with SetDeliveryTimeouts before Run
	}{
		{"subscriber's timeout", nil, track.DeliveryTimeouts{Object: time.Second}, nil},
		{"track's smaller timeout", objectTimeoutProperty(t, 1000), track.DeliveryTimeouts{Object: time.Hour}, nil},
		{"SetDeliveryTimeouts", nil, track.DeliveryTimeouts{}, &track.DeliveryTimeouts{Object: time.Second}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clock := newClock()
			tr, err := track.New(testName, tc.trackProperties, track.Config{Now: clock.Now})
			require.NoError(t, err)
			appendObjects(t, tr, object(0, 0, 0), object(0, 1, 0))
			clock.Advance(2 * time.Second) // both are 2 s old
			transport := newFakeTransport(t)
			startTimedSender(t, transport, tr, clock, tc.subscriber, func(sender *Sender) {
				if tc.setter != nil {
					sender.SetDeliveryTimeouts(*tc.setter)
				}
			})

			appendObjects(t, tr, object(1, 0, 0)) // fresh
			stream := waitStreams(t, transport, 1)[0]
			waitWritten(t, stream, 1)
			assert.Len(t, transport.openedStreams(), 1, "group 0's stream was never opened")
			header, _ := decodeStream(t, func() []byte { written, _, _ := stream.state(); return written }())
			assert.Equal(t, uint64(1), header.GroupID)
		})
	}
}

// objectTimeoutProperty encodes an OBJECT_DELIVERY_TIMEOUT property.
func objectTimeoutProperty(t *testing.T, milliseconds uint64) []byte {
	t.Helper()
	encoded, err := wire.AppendKeyValues(nil, wire.KeyValues{{Type: wire.PropObjectDeliveryTimeout, Value: milliseconds}})
	require.NoError(t, err)
	return encoded
}

func TestSenderDropsExpiredDatagrams(t *testing.T) {
	clock := newClock()
	tr := newTrack(t, track.Config{Now: clock.Now})
	old := object(0, 0, 0)
	old.Mode = track.ModeDatagram
	appendObjects(t, tr, old)
	clock.Advance(2 * time.Second)
	transport := newFakeTransport(t)
	// For datagrams the subgroup timeout acts like the object timeout.
	startTimedSender(t, transport, tr, clock, track.DeliveryTimeouts{Subgroup: time.Second}, nil)

	fresh := object(1, 0, 0)
	fresh.Mode = track.ModeDatagram
	appendObjects(t, tr, fresh)
	require.Eventually(t, func() bool { return len(transport.sentDatagrams()) == 1 }, time.Second, time.Millisecond)
	decoded, err := wire.DecodeObjectDatagram(transport.sentDatagrams()[0], wire.ObjectLimits{})
	require.NoError(t, err)
	assert.Equal(t, uint64(1), decoded.GroupID, "only the fresh datagram is sent")
}

func TestSenderSubgroupTimeout(t *testing.T) {
	t.Run("resets a finished stream once the timeout passes", func(t *testing.T) {
		clock := newClock() // stays still: the timer waits real time
		tr := newTrack(t, track.Config{Now: clock.Now})
		transport := newFakeTransport(t)
		timed := startTimedSender(t, transport, tr, clock, track.DeliveryTimeouts{Subgroup: 50 * time.Millisecond}, nil)

		appendObjects(t, tr, object(0, 0, 0), object(1, 0, 0)) // group 1 completes group 0
		streams := waitStreams(t, transport, 2)
		require.Eventually(t, func() bool { _, closed, _ := streams[0].state(); return closed }, time.Second, time.Millisecond)
		require.Eventually(t, func() bool { _, _, resets := streams[0].state(); return len(resets) > 0 }, time.Second, time.Millisecond)
		_, _, resets := streams[0].state()
		assert.Equal(t, []uint32{uint32(wire.StreamErrDeliveryTimeout)}, resets)
		_, _, resets = streams[1].state()
		assert.Empty(t, resets, "group 1's stream is still open")
		assert.Zero(t, pendingTimeouts(timed.sender))
	})

	t.Run("resets at once if the subgroup completed long ago", func(t *testing.T) {
		clock := newClock()
		tr := newTrack(t, track.Config{Now: clock.Now})
		appendObjects(t, tr, object(0, 0, 0), object(1, 0, 0))
		clock.Advance(2 * time.Second)
		transport := newFakeTransport(t)
		timed := startTimedSender(t, transport, tr, clock, track.DeliveryTimeouts{Subgroup: time.Second}, nil)

		streams := waitStreams(t, transport, 2)
		require.Eventually(t, func() bool { _, _, resets := streams[0].state(); return len(resets) > 0 }, time.Second, time.Millisecond)
		_, closed, resets := streams[0].state()
		assert.True(t, closed, "the objects were still sent: only the object timeout drops them")
		assert.Equal(t, []uint32{uint32(wire.StreamErrDeliveryTimeout)}, resets)
		assert.Zero(t, pendingTimeouts(timed.sender))
	})

	t.Run("no timeout starts no timer", func(t *testing.T) {
		clock := newClock()
		tr := newTrack(t, track.Config{Now: clock.Now})
		transport := newFakeTransport(t)
		timed := startTimedSender(t, transport, tr, clock, track.DeliveryTimeouts{}, nil)
		appendObjects(t, tr, object(0, 0, 0), status(0, 1, 0, track.StatusEndOfTrack))
		require.NoError(t, waitRun(t, timed.done))
		assert.Zero(t, pendingTimeouts(timed.sender))
	})

	t.Run("Stop cancels pending timers", func(t *testing.T) {
		clock := newClock()
		tr := newTrack(t, track.Config{Now: clock.Now})
		transport := newFakeTransport(t)
		timed := startTimedSender(t, transport, tr, clock, track.DeliveryTimeouts{Subgroup: time.Hour}, nil)
		appendObjects(t, tr, object(0, 0, 0), status(0, 1, 0, track.StatusEndOfTrack))
		require.NoError(t, waitRun(t, timed.done))
		assert.Equal(t, 1, pendingTimeouts(timed.sender), "the timer outlives Run")

		timed.sender.Stop()
		assert.Zero(t, pendingTimeouts(timed.sender))
		_, _, resets := waitStreams(t, transport, 1)[0].state()
		assert.Empty(t, resets)
	})
}

// fakeClock is a manually advanced clock, safe for concurrent use.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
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

// --- loopback: real transports ---

// TestSenderLoopback sends the MSF shape plus datagrams over real QUIC and
// WebTransport pairs and reads it back with the wire codecs.
func TestSenderLoopback(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			srv, cli := tr.Pair(t)
			cached := newTrack(t, track.Config{})
			for group := range uint64(3) {
				appendObjects(t, cached, object(group, 0, 0), object(group, 1, 0))
			}
			dg := object(3, 0, 0)
			dg.Mode = track.ModeDatagram
			appendObjects(t, cached, dg, status(3, 1, 0, track.StatusEndOfTrack))

			sender, done, _ := startSender(t, srv, cached, wire.Location{})
			require.NoError(t, waitRun(t, done))
			assert.Equal(t, uint64(4), sender.StreamCount())

			groups := map[uint64][]uint64{}
			for range 4 {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				stream, err := cli.AcceptUniStream(ctx)
				cancel()
				require.NoError(t, err)
				header, objects := readStream(t, stream)
				groups[header.GroupID] = objectIDs(objects)
			}
			assert.Equal(t, map[uint64][]uint64{0: {0, 1}, 1: {0, 1}, 2: {0, 1}, 3: {1}}, groups)

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			raw, err := cli.ReceiveDatagram(ctx)
			require.NoError(t, err)
			d, err := wire.DecodeObjectDatagram(raw, wire.ObjectLimits{})
			require.NoError(t, err)
			assert.Equal(t, wire.Location{Group: 3, Object: 0}, wire.Location{Group: d.GroupID, Object: d.ObjectID})
		})
	}
}

// TestSenderLoopbackPriority runs two subscriptions on one session over real
// transports, sharing a scheduler, and records the order writes complete on
// the sending side. With one slot, and Writes that return only once the data
// is packed, that is the order the data goes on the wire. The low priority
// track starts first, but only gets turns while the high priority sender
// isn't asking (between its objects), so the high priority track finishes
// first, with little low priority data sent before it.
func TestSenderLoopbackPriority(t *testing.T) {
	const (
		highAlias = 1
		lowAlias  = 2
		groups    = 4
	)
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			srv, cli := tr.Pair(t)
			bigTrack := func() *track.Track {
				cached := newTrack(t, track.Config{})
				for group := range uint64(groups) {
					obj := object(group, 0, 0)
					obj.Payload = bytes.Repeat([]byte{byte(group)}, 256<<10)
					appendObjects(t, cached, obj)
				}
				appendObjects(t, cached, status(groups-1, 1, 0, track.StatusEndOfTrack))
				return cached
			}
			high, low := bigTrack(), bigTrack()

			go func() { // the subscriber reads everything
				for {
					stream, err := cli.AcceptUniStream(t.Context())
					if err != nil {
						return
					}
					go func() { _, _ = io.Copy(io.Discard, stream) }()
				}
			}()

			recorder := &recordingTransport{Session: srv}
			scheduler := NewScheduler(SchedulerConfig{})
			_, lowDone, _ := startSenderWith(t, recorder, scheduler, low, wire.Location{}, lowAlias, 200)
			waitWrote(t, recorder, lowAlias)
			_, highDone, _ := startSenderWith(t, recorder, scheduler, high, wire.Location{}, highAlias, 1)
			require.NoError(t, waitRun(t, highDone))
			require.NoError(t, waitRun(t, lowDone))

			writes := recorder.snapshot()
			lastHigh, lastLow := -1, -1
			for index, write := range writes {
				if write.alias == highAlias {
					lastHigh = index
				} else {
					lastLow = index
				}
			}
			require.Positive(t, lastHigh)
			assert.Less(t, lastHigh, lastLow, "the priority-1 track finished first")
			lowBefore, lowTotal := 0, 0
			for index, write := range writes {
				if write.alias == lowAlias {
					lowTotal += write.bytes
					if index < lastHigh {
						lowBefore += write.bytes
					}
				}
			}
			assert.Less(t, lowBefore, lowTotal/2,
				"%d of the priority-200 track's %d bytes went before the priority-1 track finished", lowBefore, lowTotal)
		})
	}
}

// waitWrote waits until a stream for alias has completed a write.
func waitWrote(t *testing.T, recorder *recordingTransport, alias uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		for _, write := range recorder.snapshot() {
			if write.alias == alias {
				return true
			}
		}
		return false
	}, 5*time.Second, time.Millisecond)
}

// recordingTransport records every completed data stream write, with the
// Track Alias from the stream's header.
type recordingTransport struct {
	moqtransport.Session
	mu     sync.Mutex
	writes []recordedWrite
}

type recordedWrite struct {
	alias uint64
	bytes int
}

func (r *recordingTransport) OpenUniStreamSync(ctx context.Context) (moqtransport.SendStream, error) {
	stream, err := r.Session.OpenUniStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	return &recordingStream{SendStream: stream, recorder: r}, nil
}

func (r *recordingTransport) record(write recordedWrite) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.writes = append(r.writes, write)
}

func (r *recordingTransport) snapshot() []recordedWrite {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]recordedWrite(nil), r.writes...)
}

type recordingStream struct {
	moqtransport.SendStream
	recorder *recordingTransport
	alias    uint64
	started  bool
}

func (s *recordingStream) Write(p []byte) (int, error) {
	if !s.started { // the first write starts with the header: type, then Track Alias
		decoder := wire.NewDecoder(p)
		decoder.Varint()
		s.alias, s.started = decoder.Varint(), true
	}
	written, err := s.SendStream.Write(p)
	if written > 0 {
		s.recorder.record(recordedWrite{alias: s.alias, bytes: written})
	}
	return written, err
}

// TestSenderLoopbackDeliveryTimeout: a subscriber that stops reading leaves
// the stream stuck on flow control; once the object's delivery timeout
// passes, the stream is reset with DELIVERY_TIMEOUT and the peer sees it.
func TestSenderLoopbackDeliveryTimeout(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			srv, cli := tr.Pair(t)
			cached := newTrack(t, track.Config{})
			big := object(0, 0, 0)
			big.Payload = make([]byte, 4<<20) // far beyond the stream's flow-control window
			appendObjects(t, cached, big)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			sender := NewSender(srv, NewScheduler(SchedulerConfig{}), cached.Cursor(wire.Location{}),
				SenderConfig{TrackAlias: testAlias, Timeouts: track.DeliveryTimeouts{Object: 200 * time.Millisecond}})
			go func() { _ = sender.Run(ctx) }()

			acceptCtx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			stream, err := cli.AcceptUniStream(acceptCtx)
			require.NoError(t, err)
			time.Sleep(500 * time.Millisecond) // not reading, past the timeout
			_, err = io.ReadAll(stream)
			code, ok := moqtest.StreamCode(err)
			require.True(t, ok, "want a stream reset, got %v", err)
			assert.Equal(t, uint64(wire.StreamErrDeliveryTimeout), code)
		})
	}
}

// TestSenderLoopbackReset checks the reset code reaches the peer.
func TestSenderLoopbackReset(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			srv, cli := tr.Pair(t)
			cached := newTrack(t, track.Config{})
			appendObjects(t, cached, object(0, 0, 0))
			_, done, cancel := startSender(t, srv, cached, wire.Location{})

			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			stream, err := cli.AcceptUniStream(ctx)
			require.NoError(t, err)
			r := bufio.NewReader(stream)
			streamType, err := wire.ReadVarint(r)
			require.NoError(t, err)
			reader, err := wire.NewSubgroupReader(r, streamType, wire.ObjectLimits{})
			require.NoError(t, err)
			_, err = reader.Next()
			require.NoError(t, err)

			cancel() // the subscription ends mid-group
			assert.ErrorIs(t, waitRun(t, done), context.Canceled)
			_, err = reader.Next()
			code, ok := moqtest.StreamCode(err)
			require.True(t, ok, "want a stream reset, got %v", err)
			assert.Equal(t, uint64(wire.StreamErrCancelled), code)
		})
	}
}

// readStream reads a whole subgroup stream from a real transport.
func readStream(t *testing.T, stream moqtransport.ReceiveStream) (wire.SubgroupHeader, []wire.SubgroupObject) {
	t.Helper()
	data, err := io.ReadAll(stream)
	require.NoError(t, err)
	return decodeStream(t, data)
}
