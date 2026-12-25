package session

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"os"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport/moqtest"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// --- fakes ---

// fakeTransport records CloseWithError calls. The embedded nil Session makes
// any method the session starts calling unexpectedly panic loudly.
type fakeTransport struct {
	moqtransport.Session
	ctx     context.Context
	cancel  context.CancelFunc
	maxCode uint64
	mu      sync.Mutex
	closes  []uint64
	ctrl    *fakeBidi // the control stream sendSetup opened
}

func newFake(maxCode uint64) *fakeTransport {
	ctx, cancel := context.WithCancel(context.Background())
	return &fakeTransport{ctx: ctx, cancel: cancel, maxCode: maxCode}
}

func (f *fakeTransport) Context() context.Context { return f.ctx }
func (f *fakeTransport) RemoteAddr() net.Addr     { return &net.UDPAddr{} }
func (f *fakeTransport) CloseWithError(code uint64, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes = append(f.closes, code)
	if code > f.maxCode {
		return &moqtransport.CodeRangeError{Code: code, Max: f.maxCode}
	}
	f.cancel()
	return nil
}

// OpenUniStreamSync returns a recorded fake, for sendSetup.
func (f *fakeTransport) OpenUniStreamSync(context.Context) (moqtransport.SendStream, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ctrl = newBidi(nil)
	return f.ctrl, nil
}

func (f *fakeTransport) closeCodes() []uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]uint64(nil), f.closes...)
}

// fakeRecv is a receive stream over fixed bytes that records Stop calls.
type fakeRecv struct {
	r       io.Reader
	mu      sync.Mutex
	stopped []uint32
}

func newRecv(b []byte) *fakeRecv               { return &fakeRecv{r: bytes.NewReader(b)} }
func (f *fakeRecv) Read(p []byte) (int, error) { return f.r.Read(p) }
func (f *fakeRecv) StreamID() uint64           { return 0 }
func (f *fakeRecv) Stop(code uint32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stopped = append(f.stopped, code)
}

type priority struct {
	urgency     int8
	incremental bool
}

// fakeBidi adds a recorded send side to fakeRecv.
type fakeBidi struct {
	*fakeRecv
	out        bytes.Buffer
	resets     []uint32
	closed     bool
	priorities []priority
}

func newBidi(b []byte) *fakeBidi                     { return &fakeBidi{fakeRecv: newRecv(b)} }
func (f *fakeBidi) Write(p []byte) (int, error)      { return f.out.Write(p) }
func (f *fakeBidi) Close() error                     { f.closed = true; return nil }
func (f *fakeBidi) Reset(code uint32)                { f.resets = append(f.resets, code) }
func (f *fakeBidi) SetWriteDeadline(time.Time) error { return nil }
func (f *fakeBidi) Context() context.Context         { return context.Background() }
func (f *fakeBidi) SetPriority(u int8, inc bool) {
	f.priorities = append(f.priorities, priority{u, inc})
}

// pipeBidi is a fakeBidi whose incoming bytes the test writes through w.
// A write returns only once the handler has read the bytes.
func pipeBidi() (*fakeBidi, *io.PipeWriter) {
	r, w := io.Pipe()
	return &fakeBidi{fakeRecv: &fakeRecv{r: r}}, w
}

func newSession(t *testing.T, cfg Config) (*Session, *fakeTransport) {
	ft := newFake(math.MaxUint32)
	return New(t.Context(), ft, cfg, nil), ft
}

func requireCode(t *testing.T, err error, want wire.SessionErrorCode) {
	t.Helper()
	pe, ok := errors.AsType[*wire.ProtocolError](err)
	require.True(t, ok, "want *wire.ProtocolError, got %T: %v", err, err)
	assert.Equal(t, want, pe.Code, "%v", pe)
}

func requireStreamCode(t *testing.T, err error, want wire.StreamErrorCode) {
	t.Helper()
	se, ok := errors.AsType[*StreamError](err)
	require.True(t, ok, "want *StreamError, got %T: %v", err, err)
	assert.Equal(t, want, se.Code)
}

// setupMsg encodes a SETUP control message.
func setupMsg(t *testing.T, s *wire.Setup) []byte {
	t.Helper()
	body, err := s.AppendBody(nil)
	require.NoError(t, err)
	return wire.AppendMessage(nil, wire.MsgSetup, body)
}

// subscribeMsg encodes a SUBSCRIBE for bbb/video with the given Request ID:
// the walkthrough example from the wire tests.
func subscribeMsg(id uint64) []byte {
	body := wire.AppendVarint(nil, id)
	body = append(body,
		0x01, 0x03, 'b', 'b', 'b', // Track Namespace: 1 field, "bbb"
		0x05, 'v', 'i', 'd', 'e', 'o', // Track Name
		0x02, 0x20, 0x40, 0x01, 0x05, // SUBSCRIBER_PRIORITY 64, LOCATION_FILTER Next Object
	)
	return wire.AppendMessage(nil, wire.MsgSubscribe, body)
}

// requireRequestError reads one REQUEST_ERROR from r and checks its code.
func requireRequestError(t *testing.T, r io.Reader, want wire.RequestErrorCode) *wire.RequestError {
	t.Helper()
	typ, body, err := wire.ReadMessage(bufio.NewReader(r), wire.DefaultMaxControlMessageSize)
	require.NoError(t, err)
	require.Equal(t, wire.MsgRequestError, typ, "want REQUEST_ERROR, got %#x", typ)
	m, err := wire.DecodeRequestError(body)
	require.NoError(t, err)
	assert.Equal(t, want, m.Code)
	return m
}

// goawayMsg encodes a GOAWAY control message.
func goawayMsg(t *testing.T, uri string, timeout uint64) []byte {
	t.Helper()
	body, err := (&wire.Goaway{NewSessionURI: uri, Timeout: timeout}).AppendBody(nil)
	require.NoError(t, err)
	return wire.AppendMessage(nil, wire.MsgGoaway, body)
}

func requireCloseCode(t *testing.T, err error, want wire.SessionErrorCode) {
	t.Helper()
	ce, ok := errors.AsType[*CloseError](err)
	require.True(t, ok, "want *CloseError, got %T: %v", err, err)
	assert.Equal(t, want, ce.Code, "%v", ce)
}

// readySession returns a session whose SETUP exchange has completed.
func readySession(t *testing.T, cfg Config) *Session {
	s, _ := newSession(t, cfg)
	s.peer = &wire.Setup{MaxControlMessageSize: wire.DefaultMaxControlMessageSize}
	close(s.setupDone)
	return s
}

// --- lifecycle (watcher) ---

func TestSessionContext(t *testing.T) {
	s := readySession(t, Config{})
	require.NoError(t, s.Context().Err(), "live after SETUP")
	s.CloseWithError(wire.ErrCodeProtocolViolation, "bye")
	require.Error(t, s.Context().Err())
	closeErr, ok := errors.AsType[*CloseError](context.Cause(s.Context()))
	require.True(t, ok, "the cause says why: %v", context.Cause(s.Context()))
	assert.Equal(t, wire.ErrCodeProtocolViolation, closeErr.Code)
	assert.Equal(t, "bye", closeErr.Reason)
}

func TestCloseFallsBackToInternalError(t *testing.T) {
	s, ft := newSession(t, Config{})
	s.CloseWithError(1<<40, "huge") // blocks until the watcher has finished
	assert.Equal(t, []uint64{1 << 40, uint64(wire.ErrCodeInternalError)}, ft.closeCodes())
}

func TestCloseWithErrorSendsCode(t *testing.T) {
	s, ft := newSession(t, Config{})
	s.CloseWithError(0x3, "protocol violation")
	assert.Equal(t, []uint64{0x3}, ft.closeCodes())
}

func TestShutdownClosesWithNoError(t *testing.T) {
	ft := newFake(math.MaxUint32)
	parent, cancel := context.WithCancel(t.Context())
	New(parent, ft, Config{}, nil)

	cancel()        // relay shutdown
	<-ft.ctx.Done() // the watcher has closed the transport

	assert.Equal(t, []uint64{uint64(wire.ErrCodeNoError)}, ft.closeCodes())
}

func TestPeerCloseDoesNotCloseAgain(t *testing.T) {
	s, ft := newSession(t, Config{})
	ft.cancel() // the peer closed the transport
	<-s.done

	assert.Empty(t, ft.closeCodes())
	assert.Error(t, s.ctx.Err(), "session context should be cancelled")
}

func TestProtocolErrorClosesWithItsCode(t *testing.T) {
	s, ft := newSession(t, Config{})
	s.cancel(&wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: "x"})
	<-s.done
	assert.Equal(t, []uint64{uint64(wire.ErrCodeUnexpectedMessage)}, ft.closeCodes())
}

// --- error policy at the goroutine entry points ---

func TestFinishRecv(t *testing.T) {
	s, ft := newSession(t, Config{})

	str := newRecv(nil)
	s.finishRecv(str, nil)
	s.finishRecv(str, &StreamError{Code: wire.StreamErrCancelled})
	assert.Equal(t, []uint32{uint32(wire.StreamErrCancelled)}, str.stopped, "stream error: stop just this stream")
	assert.NoError(t, s.ctx.Err(), "session still open")

	s.finishRecv(str, &wire.ProtocolError{Code: wire.ErrCodeInvalidStreamHeader})
	<-s.done
	assert.Equal(t, []uint64{uint64(wire.ErrCodeInvalidStreamHeader)}, ft.closeCodes(), "other errors end the session")
}

func TestFinishBidi(t *testing.T) {
	s, ft := newSession(t, Config{})

	str := newBidi(nil)
	s.finishBidi(str, &StreamError{Code: wire.StreamErrExcessiveLoad})
	assert.Equal(t, []uint32{uint32(wire.StreamErrExcessiveLoad)}, str.resets)
	assert.Equal(t, []uint32{uint32(wire.StreamErrExcessiveLoad)}, str.stopped)

	s.finishBidi(str, errors.New("boom"))
	<-s.done
	assert.Equal(t, []uint64{uint64(wire.ErrCodeInternalError)}, ft.closeCodes())
}

// --- unidirectional streams ---

func TestHandleUniStreamTypes(t *testing.T) {
	s, _ := newSession(t, Config{})

	requireStreamCode(t, s.handleUni(newRecv(nil)), wire.StreamErrInternalError) // empty
	requireCode(t, s.handleUni(newRecv(wire.AppendVarint(nil, 0x7FFF))), wire.ErrCodeInvalidStreamHeader)

	for _, typ := range []uint64{0x05, 0x10, 0x1F, 0x7F, 0x132B3E28} { // FETCH_HEADER, SUBGROUP_HEADERs, PADDING
		in := append(wire.AppendVarint(nil, typ), "payload"...)
		assert.NoError(t, s.handleUni(newRecv(in)), "without a data handler, data stream type %#x is discarded", typ)
	}
	requireCode(t, s.handleUni(newRecv(wire.AppendVarint(nil, 0x80))), wire.ErrCodeInvalidStreamHeader)
}

// fakeData is a Handler that records what it is given and returns err.
type fakeData struct {
	err       error
	mu        sync.Mutex
	streams   []dataStream
	datagrams [][]byte
}

type dataStream struct {
	streamType uint64
	rest       []byte // what the handler could read after the type
}

func (f *fakeData) HandleDataStream(_ context.Context, streamType uint64, r *bufio.Reader, _ moqtransport.ReceiveStream) error {
	rest, _ := io.ReadAll(r)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.streams = append(f.streams, dataStream{streamType, rest})
	return f.err
}

func (f *fakeData) HandleDatagram(_ context.Context, datagram []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.datagrams = append(f.datagrams, datagram)
	return f.err
}

// HandleRequest refuses every request, as a handler without request
// support would.
func (f *fakeData) HandleRequest(_ context.Context, req *Request) error {
	return req.Stream.Reject(wire.ReqErrNotSupported, "fake")
}

func (f *fakeData) received() ([]dataStream, [][]byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]dataStream(nil), f.streams...), append([][]byte(nil), f.datagrams...)
}

func TestDataStreamsGoToHandler(t *testing.T) {
	data := &fakeData{}
	s := New(t.Context(), newFake(math.MaxUint32), Config{}, data)

	for _, typ := range []uint64{0x05, 0x10, 0x7F} { // FETCH_HEADER, SUBGROUP_HEADERs
		require.NoError(t, s.handleUni(newRecv(append(wire.AppendVarint(nil, typ), "payload"...))))
	}
	require.NoError(t, s.handleUni(newRecv(append(wire.AppendVarint(nil, wire.StreamTypePadding), 0, 0, 0))))

	streams, _ := data.received()
	assert.Equal(t, []dataStream{{0x05, []byte("payload")}, {0x10, []byte("payload")}, {0x7F, []byte("payload")}}, streams,
		"the handler gets the type and the rest of the stream; padding never reaches it")

	data.err = &StreamError{Code: wire.StreamErrCancelled}
	recv := newRecv(append(wire.AppendVarint(nil, 0x10), "payload"...))
	s.finishRecv(recv, s.handleUni(recv))
	assert.Equal(t, []uint32{uint32(wire.StreamErrCancelled)}, recv.stopped, "the handler's stream error stops the stream")
}

// datagramTransport feeds datagrams to receiveDatagrams.
type datagramTransport struct {
	*fakeTransport
	incoming chan []byte
}

func (d *datagramTransport) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	select {
	case datagram := <-d.incoming:
		return datagram, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestReceiveDatagrams(t *testing.T) {
	transport := &datagramTransport{fakeTransport: newFake(math.MaxUint32), incoming: make(chan []byte, 2)}
	data := &fakeData{}
	s := New(t.Context(), transport, Config{}, data)
	done := make(chan error, 1)
	go func() { done <- s.receiveDatagrams() }()

	transport.incoming <- []byte("one")
	transport.incoming <- []byte("two")
	require.Eventually(t, func() bool { _, datagrams := data.received(); return len(datagrams) == 2 }, time.Second, time.Millisecond)
	_, datagrams := data.received()
	assert.Equal(t, [][]byte{[]byte("one"), []byte("two")}, datagrams)

	data.mu.Lock()
	data.err = &wire.ProtocolError{Code: wire.ErrCodeMalformedObject, Reason: "bad"}
	data.mu.Unlock()
	transport.incoming <- []byte("three")
	requireCode(t, <-done, wire.ErrCodeMalformedObject)
}

// --- control stream ---

func TestControlStreamSetup(t *testing.T) {
	s, _ := newSession(t, Config{})
	in := setupMsg(t, &wire.Setup{Implementation: "peer", MaxControlMessageSize: 1 << 20})

	err := s.handleUni(newRecv(in)) // SETUP, then the stream ends
	requireCode(t, err, wire.ErrCodeClosedControlStream)

	select {
	case <-s.SetupDone():
	default:
		t.Fatal("setupDone not closed")
	}
	require.NotNil(t, s.PeerSetup())
	assert.Equal(t, "peer", s.PeerSetup().Implementation)
	assert.Equal(t, uint64(1<<20), s.PeerSetup().MaxControlMessageSize)
}

func TestControlStreamErrors(t *testing.T) {
	goaway := wire.AppendMessage(nil, wire.MsgGoaway, []byte{0x00, 0x00})
	tests := []struct {
		name string
		cfg  Config
		in   func(t *testing.T) []byte
		code wire.SessionErrorCode
	}{
		{"second SETUP", Config{}, func(t *testing.T) []byte {
			return append(setupMsg(t, &wire.Setup{}), setupMsg(t, &wire.Setup{})...)
		}, wire.ErrCodeUnexpectedMessage},
		{"GOAWAY accepted, then stream ends", Config{}, func(t *testing.T) []byte {
			return append(setupMsg(t, &wire.Setup{}), goaway...)
		}, wire.ErrCodeClosedControlStream},
		{"other message after SETUP", Config{}, func(t *testing.T) []byte {
			return append(setupMsg(t, &wire.Setup{}), wire.AppendMessage(nil, wire.MsgSubscribe, nil)...)
		}, wire.ErrCodeUnexpectedMessage},
		{"PATH over WebTransport", Config{WebTransport: true}, func(t *testing.T) []byte {
			return setupMsg(t, &wire.Setup{Path: []byte("/moq"), HasPath: true})
		}, wire.ErrCodeInvalidPath},
		{"AUTHORITY over WebTransport", Config{WebTransport: true}, func(t *testing.T) []byte {
			return setupMsg(t, &wire.Setup{Authority: []byte("a"), HasAuthority: true})
		}, wire.ErrCodeInvalidAuthority},
		{"PATH sent to a client", Config{Role: RoleClient}, func(t *testing.T) []byte {
			return setupMsg(t, &wire.Setup{Path: []byte("/moq"), HasPath: true})
		}, wire.ErrCodeInvalidPath},
		{"PATH to a native QUIC server is allowed", Config{}, func(t *testing.T) []byte {
			return setupMsg(t, &wire.Setup{Path: []byte("/moq"), HasPath: true})
		}, wire.ErrCodeClosedControlStream}, // accepted; then the stream ends
		{"GOAWAY with a URI from a client", Config{}, func(t *testing.T) []byte {
			return append(setupMsg(t, &wire.Setup{}), goawayMsg(t, "https://elsewhere/moq", 0)...)
		}, wire.ErrCodeRoleViolation},
		{"GOAWAY with a URI to a client", Config{Role: RoleClient}, func(t *testing.T) []byte {
			return append(setupMsg(t, &wire.Setup{}), goawayMsg(t, "https://elsewhere/moq", 0)...)
		}, wire.ErrCodeClosedControlStream}, // accepted; then the stream ends
		{"second GOAWAY", Config{}, func(t *testing.T) []byte {
			return append(append(setupMsg(t, &wire.Setup{}), goaway...), goaway...)
		}, wire.ErrCodeUnexpectedMessage},
		{"GOAWAY URI too long", Config{Role: RoleClient}, func(t *testing.T) []byte {
			body := wire.AppendVarint(nil, wire.MaxNewSessionURIBytes+1)
			return append(setupMsg(t, &wire.Setup{}), wire.AppendMessage(nil, wire.MsgGoaway, body)...)
		}, wire.ErrCodeFieldLengthExceeded},
		{"truncated GOAWAY", Config{}, func(t *testing.T) []byte {
			return append(setupMsg(t, &wire.Setup{}), wire.AppendMessage(nil, wire.MsgGoaway, []byte{0x00})...)
		}, wire.ErrCodeMalformedMessage},
		{"truncated SETUP", Config{}, func(t *testing.T) []byte {
			return setupMsg(t, &wire.Setup{Implementation: "peer"})[:5]
		}, wire.ErrCodeMalformedMessage},
		{"MAX_CONTROL_MESSAGE_SIZE below minimum", Config{}, func(t *testing.T) []byte {
			body, err := wire.AppendKeyValues(nil, wire.KeyValues{{Type: wire.OptMaxControlMessageSize, Bytes: wire.AppendVarint(nil, 100)}})
			require.NoError(t, err)
			return wire.AppendMessage(nil, wire.MsgSetup, body)
		}, wire.ErrCodeProtocolViolation},
		{"SETUP over our max", Config{MaxControlMessageSize: 65535}, func(t *testing.T) []byte {
			return wire.AppendMessage(nil, wire.MsgSetup, make([]byte, 70000))
		}, wire.ErrCodeFieldLengthExceeded},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := newSession(t, tc.cfg)
			requireCode(t, s.handleUni(newRecv(tc.in(t))), tc.code)
		})
	}
}

func TestControlStreamGoaway(t *testing.T) {
	s, _ := newSession(t, Config{})
	assert.Nil(t, s.PeerGoaway())

	in := append(setupMsg(t, &wire.Setup{}), goawayMsg(t, "", 5000)...)
	requireCode(t, s.handleUni(newRecv(in)), wire.ErrCodeClosedControlStream) // GOAWAY, then the stream ends

	select {
	case <-s.PeerGoawayDone():
	default:
		t.Fatal("PeerGoawayDone not closed")
	}
	assert.Equal(t, &wire.Goaway{Timeout: 5000}, s.PeerGoaway())
}

func TestSecondControlStream(t *testing.T) {
	s, _ := newSession(t, Config{})
	setupBody := setupMsg(t, &wire.Setup{})[2:] // without the 2-byte 0x2F00 type, already read as the stream type
	first := s.readControlStream(bufio.NewReader(bytes.NewReader(setupBody)))
	requireCode(t, first, wire.ErrCodeClosedControlStream) // complete SETUP, then the stream ends
	second := s.readControlStream(bufio.NewReader(bytes.NewReader(nil)))
	requireCode(t, second, wire.ErrCodeProtocolViolation)
}

func TestSetupTimer(t *testing.T) {
	s, _ := newSession(t, Config{SetupTimeout: 10 * time.Millisecond})
	requireCode(t, s.setupTimer(), wire.ErrCodeControlMessageTimeout)

	s, _ = newSession(t, Config{SetupTimeout: time.Hour})
	close(s.setupDone)
	assert.NoError(t, s.setupTimer(), "SETUP arrived in time")
}

// --- request streams before SETUP ---

func TestHandleBidiWaitsForSetup(t *testing.T) {
	s, _ := newSession(t, Config{MaxPendingRequests: 2})

	results := make(chan error, 2)
	streams := []*fakeBidi{newBidi(subscribeMsg(0)), newBidi(subscribeMsg(2))}
	for _, str := range streams {
		go func() { results <- s.handleBidi(str) }()
	}
	require.Eventually(t, func() bool { return s.pending.Load() == 2 }, time.Second, time.Millisecond)

	// A third request before SETUP is over the limit.
	requireStreamCode(t, s.handleBidi(newBidi(subscribeMsg(4))), wire.StreamErrExcessiveLoad)

	// SETUP completes: the held requests are handled (rejected, for now).
	s.peer = &wire.Setup{MaxControlMessageSize: wire.DefaultMaxControlMessageSize}
	close(s.setupDone)
	for range streams {
		require.NoError(t, <-results)
	}
	for _, str := range streams {
		requireRequestError(t, &str.out, wire.ReqErrNotSupported)
		assert.True(t, str.closed, "FIN after REQUEST_ERROR")
	}
	assert.Zero(t, s.pending.Load())
}

func TestHandleBidiReadsBeforeSetup(t *testing.T) {
	s, _ := newSession(t, Config{})
	str, w := pipeBidi()
	result := make(chan error, 1)
	go func() { result <- s.handleBidi(str) }()

	// The write completes only once handleBidi has read the whole message,
	// while SETUP is still outstanding: its flow-control credit is returned.
	written := make(chan error, 1)
	go func() { _, err := w.Write(subscribeMsg(0)); written <- err }()
	select {
	case err := <-written:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("request stream not read before SETUP")
	}
	assert.Equal(t, int32(1), s.pending.Load(), "held until SETUP")

	s.peer = &wire.Setup{MaxControlMessageSize: wire.DefaultMaxControlMessageSize}
	close(s.setupDone)
	require.NoError(t, <-result)
	requireRequestError(t, &str.out, wire.ReqErrNotSupported)
	assert.Zero(t, s.pending.Load())
}

func TestHandleBidiErrorsBeforeSetup(t *testing.T) {
	s, _ := newSession(t, Config{MaxControlMessageSize: 65535})
	oversized := newBidi(wire.AppendMessage(nil, wire.MsgSubscribe, make([]byte, 70000)))
	requireCode(t, s.handleBidi(oversized), wire.ErrCodeFieldLengthExceeded) // without waiting for SETUP
	requireStreamCode(t, s.handleBidi(newBidi(nil)), wire.StreamErrCancelled)
	assert.Zero(t, s.pending.Load())
}

func TestPendingLimitOnlyBeforeSetup(t *testing.T) {
	s := readySession(t, Config{MaxPendingRequests: 1})
	// Two request streams still sending their first message after SETUP:
	// neither counts against MaxPendingRequests.
	strs, ws := make([]*fakeBidi, 2), make([]*io.PipeWriter, 2)
	results := make(chan error, 2)
	for i := range strs {
		strs[i], ws[i] = pipeBidi()
		go func() { results <- s.handleBidi(strs[i]) }()
	}
	for i, w := range ws {
		_, err := w.Write(subscribeMsg(uint64(2 * i)))
		require.NoError(t, err)
	}
	for range strs {
		require.NoError(t, <-results)
	}
	for _, str := range strs {
		requireRequestError(t, &str.out, wire.ReqErrNotSupported)
	}
}

func TestHandleBidiSessionEnds(t *testing.T) {
	s, _ := newSession(t, Config{})
	str, w := pipeBidi()
	result := make(chan error, 1)
	go func() { result <- s.handleBidi(str) }()
	_, err := w.Write(subscribeMsg(0)) // read, then held for SETUP
	require.NoError(t, err)

	s.cancel(errors.New("closing"))
	assert.NoError(t, <-result, "a session ending isn't the stream's error")
	assert.Zero(t, s.pending.Load())
}

// --- send priorities (T§5.1.2) ---

func TestStreamPriorities(t *testing.T) {
	s, ft := newSession(t, Config{})
	require.NoError(t, s.sendSetup())
	assert.Equal(t, []priority{{priorityControl, false}}, ft.ctrl.priorities, "control stream first")

	s = readySession(t, Config{})
	str := newBidi(subscribeMsg(0))
	require.NoError(t, s.handleBidi(str))
	assert.Equal(t, []priority{{priorityRequest, true}}, str.priorities, "request streams next")
	assert.Less(t, priorityControl, priorityRequest)
}

// --- request streams after SETUP ---

func TestHandleRequestRejectsAsNotSupported(t *testing.T) {
	s := readySession(t, Config{})
	str := newBidi(subscribeMsg(0))
	require.NoError(t, s.handleBidi(str))

	m := requireRequestError(t, &str.out, wire.ReqErrNotSupported)
	assert.Zero(t, m.RetryInterval, "don't retry")
	assert.Equal(t, "not supported yet", m.Reason)
	assert.True(t, str.closed, "FIN after REQUEST_ERROR")
	assert.Empty(t, str.resets)
}

// requestHandler is a Handler whose HandleRequest runs serve.
type requestHandler struct {
	fakeData
	serve func(ctx context.Context, req *Request) error
}

func (h *requestHandler) HandleRequest(ctx context.Context, req *Request) error {
	return h.serve(ctx, req)
}

// handlerSession returns a ready session whose handler serves requests with serve.
func handlerSession(t *testing.T, serve func(ctx context.Context, req *Request) error) *Session {
	t.Helper()
	s := New(t.Context(), newFake(math.MaxUint32), Config{}, &requestHandler{serve: serve})
	s.peer = &wire.Setup{MaxControlMessageSize: wire.DefaultMaxControlMessageSize}
	close(s.setupDone)
	return s
}

// requestUpdateMsg encodes a REQUEST_UPDATE with the given Request ID.
func requestUpdateMsg(t *testing.T, id uint64) []byte {
	t.Helper()
	body, err := (&wire.RequestUpdate{RequestID: id}).AppendBody(nil)
	require.NoError(t, err)
	return wire.AppendMessage(nil, wire.MsgRequestUpdate, body)
}

func TestHandleRequestDispatch(t *testing.T) {
	var got *Request
	var s *Session
	s = handlerSession(t, func(_ context.Context, req *Request) error {
		got = req
		assert.Equal(t, int32(1), s.open.Load(), "the request counts as open while it's served")
		require.NoError(t, req.Stream.Send(&wire.RequestOK{}))
		return req.Stream.Close()
	})
	str := newBidi(subscribeMsg(4))
	require.NoError(t, s.handleBidi(str))

	require.NotNil(t, got)
	assert.Equal(t, uint64(4), got.ID)
	assert.Equal(t, uint64(4), got.Stream.ID())
	assert.Equal(t, wire.MsgSubscribe, got.Type)
	assert.Equal(t, subscribeMsg(4)[2:], got.Body, "the body after Type and Length")
	assert.Zero(t, s.open.Load())

	typ, _, err := wire.ReadMessage(bufio.NewReader(&str.out), wire.DefaultMaxControlMessageSize)
	require.NoError(t, err)
	assert.Equal(t, wire.MsgRequestOK, typ)
	assert.True(t, str.closed)
}

func TestHandleRequestStreamErrors(t *testing.T) {
	s := handlerSession(t, func(_ context.Context, req *Request) error {
		return &StreamError{Code: wire.StreamErrExcessiveLoad, Reason: "busy"}
	})
	str := newBidi(subscribeMsg(0))
	s.finishBidi(str, s.handleBidi(str))
	assert.Equal(t, []uint32{uint32(wire.StreamErrExcessiveLoad)}, str.resets)
	assert.Equal(t, []uint32{uint32(wire.StreamErrExcessiveLoad)}, str.stopped)
}

func TestRequestStreamReadMessage(t *testing.T) {
	read := func(t *testing.T, later []byte) error {
		var readErr error
		s := handlerSession(t, func(_ context.Context, req *Request) error {
			typ, _, err := req.Stream.ReadMessage()
			if err == nil {
				assert.Equal(t, wire.MsgRequestUpdate, typ)
			}
			readErr = err
			_, _, err = req.Stream.ReadMessage()
			assert.ErrorIs(t, err, io.EOF, "the peer's FIN")
			return nil
		})
		require.NoError(t, s.handleBidi(newBidi(append(subscribeMsg(0), later...))))
		return readErr
	}
	assert.NoError(t, read(t, requestUpdateMsg(t, 2)), "a REQUEST_UPDATE takes a new Request ID")
	requireCode(t, read(t, requestUpdateMsg(t, 0)), wire.ErrCodeInvalidRequestID) // reused
	requireCode(t, read(t, requestUpdateMsg(t, 3)), wire.ErrCodeInvalidRequestID) // wrong parity
}

// T§9.2: only a request's receiver may send GOAWAY on its stream.
func TestRequestStreamGoawayRules(t *testing.T) {
	t.Run("on the peer's request: PROTOCOL_VIOLATION", func(t *testing.T) {
		var readErr error
		s := handlerSession(t, func(_ context.Context, req *Request) error {
			_, _, readErr = req.Stream.ReadMessage()
			return nil
		})
		require.NoError(t, s.handleBidi(newBidi(append(subscribeMsg(0), goawayMsg(t, "", 0)...))))
		requireCode(t, readErr, wire.ErrCodeProtocolViolation)
	})

	ourStream := func(s *Session, b []byte) *RequestStream {
		bidi := newBidi(b)
		return &RequestStream{session: s, stream: bidi, reader: bufio.NewReader(bidi), ours: true}
	}
	t.Run("on ours: returned once, a second is UNEXPECTED_MESSAGE", func(t *testing.T) {
		s := readySession(t, Config{Role: RoleClient})
		stream := ourStream(s, append(goawayMsg(t, "https://other.example/moq", 500), goawayMsg(t, "", 0)...))
		typ, body, err := stream.ReadMessage()
		require.NoError(t, err)
		require.Equal(t, wire.MsgGoaway, typ)
		goaway, err := wire.DecodeGoaway(body)
		require.NoError(t, err)
		assert.Equal(t, "https://other.example/moq", goaway.NewSessionURI)
		_, _, err = stream.ReadMessage()
		requireCode(t, err, wire.ErrCodeUnexpectedMessage)
	})
	t.Run("a URI sent to a server: ROLE_VIOLATION", func(t *testing.T) {
		s := readySession(t, Config{Role: RoleServer})
		_, _, err := ourStream(s, goawayMsg(t, "https://other.example/moq", 0)).ReadMessage()
		requireCode(t, err, wire.ErrCodeRoleViolation)
		_, _, err = ourStream(s, goawayMsg(t, "", 0)).ReadMessage()
		assert.NoError(t, err, "an empty URI is fine")
	})
}

func TestHandleRequestGoingAwayBeforeHandler(t *testing.T) {
	s := handlerSession(t, func(context.Context, *Request) error {
		t.Error("the handler isn't called once our GOAWAY is out")
		return nil
	})
	s.goingAway.Store(true)
	str := newBidi(subscribeMsg(0))
	require.NoError(t, s.handleBidi(str))
	requireRequestError(t, &str.out, wire.ReqErrGoingAway)
}

func TestOpenRequest(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			srv, cli, _, _ := readyPair(t, tr.Pair, tr.WebTransport)
			var ids []uint64
			for _, sess := range []*Session{cli, cli, srv, srv} {
				stream, err := sess.OpenRequest(t.Context())
				require.NoError(t, err)
				ids = append(ids, stream.ID())
			}
			assert.Equal(t, []uint64{0, 2, 1, 3}, ids, "clients use even IDs, servers odd ones, each once")
		})
	}
}

func TestNextRequestID(t *testing.T) {
	_, cli, _, _ := readyPair(t, moqtest.QUICPair, false)
	stream, err := cli.OpenRequest(t.Context())
	require.NoError(t, err)
	assert.Equal(t, uint64(0), stream.ID())
	assert.Equal(t, uint64(2), stream.NextRequestID(), "a REQUEST_UPDATE consumes the next ID")
	next, err := cli.OpenRequest(t.Context())
	require.NoError(t, err)
	assert.Equal(t, uint64(4), next.ID(), "the same counter as OpenRequest")
}

func TestOpenRequestWaitsForSetup(t *testing.T) {
	s, _ := newSession(t, Config{})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err := s.OpenRequest(ctx)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestHandleRequestErrors(t *testing.T) {
	stream := func(b []byte) *fakeBidi { return newBidi(b) }
	tests := []struct {
		name   string
		cfg    Config
		str    *fakeBidi
		code   wire.SessionErrorCode // session error, or
		stream wire.StreamErrorCode  // stream error when code is 0
	}{
		{name: "empty stream", str: stream(nil), stream: wire.StreamErrCancelled},
		{name: "peer reset", str: &fakeBidi{fakeRecv: &fakeRecv{r: iotest.ErrReader(errors.New("reset"))}},
			stream: wire.StreamErrCancelled},
		{name: "truncated message", str: stream(subscribeMsg(0)[:5]), code: wire.ErrCodeMalformedMessage},
		{name: "over our max", cfg: Config{MaxControlMessageSize: 65535},
			str: stream(wire.AppendMessage(nil, wire.MsgSubscribe, make([]byte, 70000))), code: wire.ErrCodeFieldLengthExceeded},
		{name: "not a request", str: stream(wire.AppendMessage(nil, wire.MsgRequestOK, []byte{0x00})),
			code: wire.ErrCodeUnexpectedMessage},
		{name: "SETUP on a request stream", str: stream(setupMsg(t, &wire.Setup{})), code: wire.ErrCodeUnexpectedMessage},
		{name: "no Request ID", str: stream(wire.AppendMessage(nil, wire.MsgSubscribe, nil)), code: wire.ErrCodeMalformedMessage},
		{name: "server's parity from a client", str: stream(subscribeMsg(1)), code: wire.ErrCodeInvalidRequestID},
		{name: "client's parity from a server", cfg: Config{Role: RoleClient}, str: stream(subscribeMsg(0)),
			code: wire.ErrCodeInvalidRequestID},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := readySession(t, tc.cfg)
			err := s.handleBidi(tc.str)
			if tc.code != 0 {
				requireCode(t, err, tc.code)
			} else {
				requireStreamCode(t, err, tc.stream)
			}
			assert.Zero(t, tc.str.out.Len(), "no REQUEST_ERROR for an invalid request")
		})
	}
}

func TestHandleRequestReusedID(t *testing.T) {
	s := readySession(t, Config{})
	require.NoError(t, s.handleBidi(newBidi(subscribeMsg(0))))
	requireCode(t, s.handleBidi(newBidi(subscribeMsg(0))), wire.ErrCodeInvalidRequestID)
}

// --- GOAWAY and draining ---

// drainingSession returns a ready session whose control stream is a fake.
func drainingSession(t *testing.T) (*Session, *fakeBidi) {
	s := readySession(t, Config{})
	ctrl := newBidi(nil)
	s.ctrlOut = ctrl
	return s, ctrl
}

func TestDrainSendsGoaway(t *testing.T) {
	s, ctrl := drainingSession(t)
	s.Goaway("", 20*time.Millisecond)
	s.Goaway("https://ignored/moq", time.Hour) // only the first call counts

	requireCloseCode(t, s.drainLoop(), wire.ErrCodeNoError) // nothing open at the timeout
	assert.True(t, s.goingAway.Load())

	typ, body, err := wire.ReadMessage(bufio.NewReader(&ctrl.out), wire.DefaultMaxControlMessageSize)
	require.NoError(t, err)
	require.Equal(t, wire.MsgGoaway, typ)
	g, err := wire.DecodeGoaway(body)
	require.NoError(t, err)
	assert.Equal(t, &wire.Goaway{Timeout: 20}, g, "empty URI, Timeout in ms")
}

func TestDrainTimeoutWithOpenRequests(t *testing.T) {
	s, _ := drainingSession(t)
	s.open.Add(1) // Phase 6: a live subscription
	s.Goaway("", 10*time.Millisecond)
	requireCloseCode(t, s.drainLoop(), wire.ErrCodeGoawayTimeout)
}

func TestDrainPeerClosesFirst(t *testing.T) {
	s, _ := drainingSession(t)
	s.Goaway("", time.Hour)
	result := make(chan error, 1)
	go func() { result <- s.drainLoop() }()
	require.Eventually(t, s.goingAway.Load, time.Second, time.Millisecond)

	s.cancel(errors.New("peer closed"))
	assert.NoError(t, <-result)
}

func TestDrainBeforeSetup(t *testing.T) {
	t.Run("peer SETUP not arrived", func(t *testing.T) {
		s, _ := newSession(t, Config{})
		s.Goaway("", time.Hour)
		requireCloseCode(t, s.drainLoop(), wire.ErrCodeNoError)
		assert.False(t, s.goingAway.Load())
	})
	t.Run("our SETUP not sent", func(t *testing.T) {
		s := readySession(t, Config{}) // ctrlOut still nil
		s.Goaway("", time.Hour)
		requireCloseCode(t, s.drainLoop(), wire.ErrCodeNoError)
	})
}

func TestDrainSessionEnds(t *testing.T) {
	s, _ := drainingSession(t)
	result := make(chan error, 1)
	go func() { result <- s.drainLoop() }()
	s.cancel(errors.New("closing"))
	assert.NoError(t, <-result, "no GOAWAY was asked for")
}

func TestRequestAfterGoaway(t *testing.T) {
	s := readySession(t, Config{})
	s.goingAway.Store(true)

	str := newBidi(subscribeMsg(0))
	require.NoError(t, s.handleBidi(str))
	m := requireRequestError(t, &str.out, wire.ReqErrGoingAway)
	assert.Zero(t, m.RetryInterval)
	assert.True(t, str.closed)

	requireCode(t, s.handleBidi(newBidi(subscribeMsg(0))), wire.ErrCodeInvalidRequestID) // IDs are still checked
}

// --- loopback: real transports ---

// run starts s.Run and checks at cleanup that it returns once the test's
// context is cancelled.
func run(t *testing.T, s *Session) {
	done := make(chan error, 1)
	go func() { done <- s.Run() }()
	t.Cleanup(func() {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("Run did not return")
		}
	})
}

func waitSetup(t *testing.T, s *Session) {
	t.Helper()
	select {
	case <-s.SetupDone():
	case <-time.After(5 * time.Second):
		t.Fatal("SETUP exchange did not complete")
	}
}

// waitClosed waits for a transport to close and returns its close code, if
// the transport exposes one. WebTransport doesn't yet
// (quic-go/webtransport-go#393).
func waitClosed(t *testing.T, tr moqtransport.Session) (code uint64, ok bool) {
	t.Helper()
	select {
	case <-tr.Context().Done():
	case <-time.After(5 * time.Second):
		t.Fatal("session did not close")
	}
	code, _, _, ok = moqtest.CloseInfo(context.Cause(tr.Context()))
	return code, ok
}

func TestSetupExchange(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			srvT, cliT := tr.Pair(t)
			srv := New(t.Context(), srvT, Config{Role: RoleServer, WebTransport: tr.WebTransport, Implementation: "relay"}, nil)
			cli := New(t.Context(), cliT, Config{Role: RoleClient, WebTransport: tr.WebTransport, Implementation: "client",
				MaxControlMessageSize: 1 << 20}, nil)
			run(t, srv)
			run(t, cli)

			waitSetup(t, srv)
			waitSetup(t, cli)
			assert.Equal(t, "client", srv.PeerSetup().Implementation)
			assert.Equal(t, uint64(1<<20), srv.PeerSetup().MaxControlMessageSize)
			assert.Equal(t, "relay", cli.PeerSetup().Implementation)
			assert.Equal(t, uint64(wire.DefaultMaxControlMessageSize), cli.PeerSetup().MaxControlMessageSize)
		})
	}
}

func TestRawClientNeverSendsSetup(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			srvT, cliT := tr.Pair(t)
			run(t, New(t.Context(), srvT, Config{WebTransport: tr.WebTransport, SetupTimeout: 100 * time.Millisecond}, nil))

			code, ok := waitClosed(t, cliT)
			if tr.WebTransport {
				t.Skip("close code not visible on WebTransport yet: quic-go/webtransport-go#393")
			}
			require.True(t, ok)
			assert.Equal(t, uint64(wire.ErrCodeControlMessageTimeout), code)
		})
	}
}

func TestRawClientClosesControlStream(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			srvT, cliT := tr.Pair(t)
			srv := New(t.Context(), srvT, Config{WebTransport: tr.WebTransport}, nil)
			run(t, srv)

			ctrl, err := cliT.OpenUniStreamSync(t.Context())
			require.NoError(t, err)
			_, err = ctrl.Write(setupMsg(t, &wire.Setup{}))
			require.NoError(t, err)
			waitSetup(t, srv)
			require.NoError(t, ctrl.Close()) // FIN on the control stream

			code, ok := waitClosed(t, cliT)
			if tr.WebTransport {
				t.Skip("close code not visible on WebTransport yet: quic-go/webtransport-go#393")
			}
			require.True(t, ok)
			assert.Equal(t, uint64(wire.ErrCodeClosedControlStream), code)
		})
	}
}

func TestRequestBeforeSetupIsHeld(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			srvT, cliT := tr.Pair(t)
			run(t, New(t.Context(), srvT, Config{WebTransport: tr.WebTransport}, nil))

			// A request stream first...
			req, err := cliT.OpenStreamSync(t.Context())
			require.NoError(t, err)
			_, err = req.Write(subscribeMsg(0))
			require.NoError(t, err)
			require.NoError(t, req.Close())
			time.Sleep(50 * time.Millisecond)

			// ...then SETUP. The held request is handled once SETUP completes.
			ctrl, err := cliT.OpenUniStreamSync(t.Context())
			require.NoError(t, err)
			_, err = ctrl.Write(setupMsg(t, &wire.Setup{}))
			require.NoError(t, err) // the control stream stays open

			reply, err := io.ReadAll(req) // REQUEST_ERROR, then FIN
			require.NoError(t, err)
			m := requireRequestError(t, bytes.NewReader(reply), wire.ReqErrNotSupported)
			assert.Equal(t, "not supported yet", m.Reason)
		})
	}
}

// readyPair runs a server and client session over tr and waits for SETUP.
func readyPair(t *testing.T, pair moqtest.PairFunc, webTransport bool) (srv, cli *Session, srvT, cliT moqtransport.Session) {
	srvT, cliT = pair(t)
	srv = New(t.Context(), srvT, Config{Role: RoleServer, WebTransport: webTransport}, nil)
	cli = New(t.Context(), cliT, Config{Role: RoleClient, WebTransport: webTransport}, nil)
	run(t, srv)
	run(t, cli)
	waitSetup(t, srv)
	waitSetup(t, cli)
	return srv, cli, srvT, cliT
}

// logRecorder collects Config.Logf lines.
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

func TestLifecycleLogs(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			srvT, cliT := tr.Pair(t)
			srvLog, cliLog := &logRecorder{}, &logRecorder{}
			srv := New(t.Context(), srvT, Config{Role: RoleServer, WebTransport: tr.WebTransport, Logf: srvLog.logf}, nil)
			cli := New(t.Context(), cliT, Config{Role: RoleClient, WebTransport: tr.WebTransport, Implementation: "the-client", Logf: cliLog.logf}, nil)
			run(t, srv)
			run(t, cli)
			waitSetup(t, srv)
			waitSetup(t, cli)
			srv.CloseWithError(wire.ErrCodeNoError, "bye")
			require.Eventually(t, func() bool { return len(cliLog.snapshot()) == 3 }, 5*time.Second, time.Millisecond)

			lines := srvLog.snapshot()
			require.Len(t, lines, 3)
			assert.Contains(t, lines[0], "connected over "+tr.Name)
			assert.Contains(t, lines[1], `SETUP: implementation="the-client" max_control_message_size=65535`)
			assert.Regexp(t, `closed locally after [0-9.]+m?s: .*NO_ERROR.*bye`, lines[2])
			lines = cliLog.snapshot()
			assert.Contains(t, lines[0], "opened to the server over "+tr.Name)
			// Over WebTransport the client may see its control stream close
			// first (no close codes yet, webtransport-go#393).
			assert.Regexp(t, `closed (by transport|locally) after [0-9.]+m?s`, lines[2])
		})
	}
}

func TestNoLogfLogsNothing(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	defer log.SetOutput(os.Stderr)
	s, _ := newSession(t, Config{})
	s.CloseWithError(wire.ErrCodeNoError, "bye")
	assert.Empty(t, buf.String())
}

func TestGoawayClientLeaves(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			srv, cli, srvT, _ := readyPair(t, tr.Pair, tr.WebTransport)

			srv.Goaway("https://elsewhere/moq", time.Minute)
			select {
			case <-cli.PeerGoawayDone():
			case <-time.After(5 * time.Second):
				t.Fatal("client did not see GOAWAY")
			}
			assert.Equal(t, &wire.Goaway{NewSessionURI: "https://elsewhere/moq", Timeout: 60000}, cli.PeerGoaway())

			cli.CloseWithError(wire.ErrCodeNoError, "moving") // the client leaves, well before the timeout
			code, ok := waitClosed(t, srvT)
			if tr.WebTransport {
				t.Skip("close code not visible on WebTransport yet: quic-go/webtransport-go#393")
			}
			require.True(t, ok)
			assert.Equal(t, uint64(wire.ErrCodeNoError), code)
		})
	}
}

func TestGoawayClientStays(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			srv, cli, _, cliT := readyPair(t, tr.Pair, tr.WebTransport)

			srv.Goaway("", 100*time.Millisecond)
			code, ok := waitClosed(t, cliT) // the server closes once the timeout passes
			assert.NotNil(t, cli.PeerGoaway(), "GOAWAY arrived before the close")
			if tr.WebTransport {
				t.Skip("close code not visible on WebTransport yet: quic-go/webtransport-go#393")
			}
			require.True(t, ok)
			assert.Equal(t, uint64(wire.ErrCodeNoError), code, "nothing was open")
		})
	}
}

// TestHeldRequestsDontBlockSetup: request streams held before SETUP are read
// at once, so their bytes don't use up the connection flow-control window
// and stop the SETUP behind them from arriving (T§3.1.3.1, T§15.5).
func TestHeldRequestsDontBlockSetup(t *testing.T) {
	const window = 256 << 10 // the server's whole connection window, never grown
	srvConf := moqtest.QUICConfig()
	srvConf.InitialConnectionReceiveWindow = window
	srvConf.MaxConnectionReceiveWindow = window
	srvT, cliT := moqtest.QUICPairConfig(t, srvConf)
	srv := New(t.Context(), srvT, Config{}, nil)
	run(t, srv)

	// 8 requests of ~60 KB each, together well over the window, before SETUP.
	const n = 8
	reqs := make([]moqtransport.Stream, n)
	for i := range reqs {
		str, err := cliT.OpenStreamSync(t.Context())
		require.NoError(t, err)
		reqs[i] = str
		body := append(wire.AppendVarint(nil, uint64(2*i)), make([]byte, 60_000)...) // only the ID is decoded
		go func() {                                                                  // blocks on flow control until the server reads
			_, _ = str.Write(wire.AppendMessage(nil, wire.MsgSubscribe, body))
			_ = str.Close()
		}()
	}
	require.Greater(t, n*60_000, window)
	time.Sleep(50 * time.Millisecond)

	ctrl, err := cliT.OpenUniStreamSync(t.Context())
	require.NoError(t, err)
	go func() { _, _ = ctrl.Write(setupMsg(t, &wire.Setup{})) }()
	waitSetup(t, srv)

	for _, str := range reqs {
		reply, err := io.ReadAll(str)
		require.NoError(t, err)
		requireRequestError(t, bytes.NewReader(reply), wire.ReqErrNotSupported)
	}
}
