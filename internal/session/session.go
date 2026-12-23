package session

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// Send priorities (T§5.1.2): control streams first, then request streams,
// then Objects. Lower urgency is sent first. Transports without priorities
// (WebTransport, for now) ignore them.
const (
	priorityControl int8 = 0 // our control stream
	priorityRequest int8 = 1 // request streams
	// Objects use urgency 2–7; Phase 5 maps Subscriber/Publisher Priority
	// onto them. quic-go's default for other streams is 3.
)

// Session is one MOQT session running over a transport session.
//
// Flow control: no stream the peer can fill is left unread. Each is read
// promptly into bounded memory or stopped, so connection flow-control credit
// keeps coming back and control messages can always arrive (T§3.1.3.1).
//
// Error handling: every handler returns an error. Only the goroutine entry
// points (goSession, finishRecv, finishBidi and the watcher) act on errors:
// a *StreamError fails just that stream; any other error ends the session,
// with a *wire.ProtocolError carrying its own close code.
type Session struct {
	cfg       Config
	transport moqtransport.Session
	data      DataHandler     // nil: data streams are discarded
	parent    context.Context // relay context: tells a shutdown apart from other closes
	ctx       context.Context
	cancel    context.CancelCauseFunc
	done      chan struct{}  // closed once the watcher has finished
	handlers  sync.WaitGroup // every goroutine the session starts

	ctrlMu    sync.Mutex              // serialises writes on our control stream
	ctrlOut   moqtransport.SendStream // set under ctrlMu by sendSetup
	ctrlIn    atomic.Bool             // the peer's control stream has been claimed
	peer      *wire.Setup             // written once, before setupDone is closed
	setupDone chan struct{}
	pending   atomic.Int32 // request streams waiting for setupDone
	peerIDs   *requestIDs  // Request IDs the peer has used

	peerGoaway     *wire.Goaway  // written once, before peerGoawayDone is closed
	peerGoawayDone chan struct{} // closed when the peer's GOAWAY arrives

	goawayReq     chan struct{} // closed by Goaway
	goawayOnce    sync.Once
	goawayURI     string        // written before goawayReq is closed
	goawayTimeout time.Duration // written before goawayReq is closed
	goingAway     atomic.Bool   // our GOAWAY is sent: new requests are refused
	open          atomic.Int32  // requests in progress (Phase 6: live subscriptions)
}

// DataHandler receives a session's data streams and datagrams (T§11). Its
// errors follow the session's policy: a *StreamError stops just that
// stream; any other error ends the session, a *wire.ProtocolError with its
// own code.
type DataHandler interface {
	// HandleDataStream takes over a subgroup or FETCH stream whose type was
	// already read; r is the stream's only reader. It runs on the stream's
	// own goroutine and must read the stream promptly or stop it
	// (T§3.1.3.1).
	HandleDataStream(ctx context.Context, streamType uint64, r *bufio.Reader, stream moqtransport.ReceiveStream) error
	// HandleDatagram handles one datagram, on the session's single datagram
	// goroutine. It should not block.
	HandleDatagram(ctx context.Context, datagram []byte) error
}

// New creates a session over t and starts its watcher. The watcher is the
// only caller of t.CloseWithError: it closes the transport when parent or the
// session is cancelled, and cancels the session when the transport closes.
//
// data receives the peer's data streams and datagrams. It holds this
// session's own state (its Track Aliases), so every session needs its own;
// that is why it isn't part of cfg, which may be shared. With nil, data
// streams are read and discarded, and datagrams aren't read.
func New(parent context.Context, t moqtransport.Session, cfg Config, data DataHandler) *Session {
	ctx, cancel := context.WithCancelCause(parent)
	s := &Session{
		cfg:       cfg.withDefaults(),
		transport: t,
		data:      data,
		parent:    parent,
		ctx:       ctx,
		cancel:    cancel,
		done:      make(chan struct{}),
		setupDone: make(chan struct{}),
		peerIDs:   newRequestIDs(cfg.Role == RoleServer), // a server's peer is a client

		peerGoawayDone: make(chan struct{}),
		goawayReq:      make(chan struct{}),
	}
	go s.watch()
	return s
}

// PeerSetup returns the peer's SETUP, or nil until it has arrived.
func (s *Session) PeerSetup() *wire.Setup {
	select {
	case <-s.setupDone:
		return s.peer // safe: written before setupDone was closed
	default:
		return nil
	}
}

// SetupDone is closed once the peer's SETUP has been accepted.
func (s *Session) SetupDone() <-chan struct{} { return s.setupDone }

// PeerGoaway returns the peer's GOAWAY, or nil if none has arrived.
func (s *Session) PeerGoaway() *wire.Goaway {
	select {
	case <-s.peerGoawayDone:
		return s.peerGoaway // safe: written before peerGoawayDone was closed
	default:
		return nil
	}
}

// PeerGoawayDone is closed when the peer's GOAWAY arrives.
func (s *Session) PeerGoawayDone() <-chan struct{} { return s.peerGoawayDone }

// --- lifecycle ---

func (s *Session) watch() {
	defer close(s.done)
	remote := s.transport.RemoteAddr()

	select {
	case <-s.ctx.Done():
		// Closed from our side: relay shutdown (through the parent), a protocol
		// error, or s.CloseWithError.
		ce := s.closeError()
		err := s.transport.CloseWithError(uint64(ce.Code), ce.Reason)
		if _, ok := errors.AsType[*moqtransport.CodeRangeError](err); ok {
			// The transport can't carry this code; nothing was sent yet.
			ce = &CloseError{Code: wire.ErrCodeInternalError, Reason: ce.Reason}
			_ = s.transport.CloseWithError(uint64(ce.Code), ce.Reason)
		}
		log.Printf("session %s closed locally: %v (transport err: %v)", remote, ce, err)
	case <-s.transport.Context().Done():
		// Closed by the peer or the network. Cancel so work under s.ctx stops.
		cause := context.Cause(s.transport.Context())
		s.cancel(cause)
		log.Printf("session %s closed by transport: %v", remote, cause)
	}
}

// closeError turns the session context's cause into what goes on the wire.
func (s *Session) closeError() *CloseError {
	cause := context.Cause(s.ctx)
	if ce, ok := errors.AsType[*CloseError](cause); ok {
		return ce
	}
	if pe, ok := errors.AsType[*wire.ProtocolError](cause); ok {
		return &CloseError{Code: pe.Code, Reason: pe.Reason}
	}
	if s.parent.Err() != nil {
		return &CloseError{Code: wire.ErrCodeNoError, Reason: "relay shutting down"}
	}
	return &CloseError{Code: wire.ErrCodeInternalError, Reason: "internal error"}
}

// CloseWithError asks the watcher to close the session and waits until it has.
// If the session is already closing, the first cause wins.
func (s *Session) CloseWithError(code wire.SessionErrorCode, reason string) {
	s.cancel(&CloseError{Code: code, Reason: reason})
	<-s.done
}

// Run starts the session's goroutines, then waits until the session has
// ended and every goroutine has returned. It returns the reason it ended.
func (s *Session) Run() error {
	s.goSession(s.acceptUniLoop) // started first so the peer's SETUP isn't missed
	s.goSession(s.acceptBidiLoop)
	s.goSession(s.sendSetup)
	s.goSession(s.setupTimer)
	s.goSession(s.drainLoop)
	if s.data != nil {
		s.goSession(s.receiveDatagrams)
	}

	<-s.done          // the watcher has closed the transport
	s.handlers.Wait() // every goroutine sees the closed transport and exits
	return context.Cause(s.ctx)
}

// --- goroutine entry points: the only places errors become actions ---

// goSession runs f on a tracked goroutine; an error ends the session.
func (s *Session) goSession(f func() error) {
	s.handlers.Go(func() {
		if err := f(); err != nil {
			s.cancel(err) // first cause wins; a no-op if already closing
		}
	})
}

// finishRecv applies the error policy to a receive stream's handler result.
func (s *Session) finishRecv(str moqtransport.ReceiveStream, err error) {
	if err == nil {
		return
	}
	if se, ok := errors.AsType[*StreamError](err); ok {
		str.Stop(uint32(se.Code))
		return
	}
	s.cancel(err)
}

// finishBidi applies the error policy to a bidirectional stream's handler
// result: a stream error fails both directions.
func (s *Session) finishBidi(str moqtransport.Stream, err error) {
	if err == nil {
		return
	}
	if se, ok := errors.AsType[*StreamError](err); ok {
		str.Reset(uint32(se.Code))
		str.Stop(uint32(se.Code))
		return
	}
	s.cancel(err)
}

// --- accept loops ---

// An accept error normally means the session is already closing, so the
// returned error is a no-op cause; otherwise the session ends with INTERNAL_ERROR.

func (s *Session) acceptUniLoop() error {
	for {
		str, err := s.transport.AcceptUniStream(s.ctx)
		if err != nil {
			return fmt.Errorf("accepting uni stream: %w", err)
		}
		s.handlers.Go(func() { s.finishRecv(str, s.handleUni(str)) })
	}
}

func (s *Session) acceptBidiLoop() error {
	for {
		str, err := s.transport.AcceptBidiStream(s.ctx)
		if err != nil {
			return fmt.Errorf("accepting bidi stream: %w", err)
		}
		s.handlers.Go(func() { s.finishBidi(str, s.handleBidi(str)) })
	}
}

// receiveDatagrams hands every datagram to the data handler.
func (s *Session) receiveDatagrams() error {
	for {
		datagram, err := s.transport.ReceiveDatagram(s.ctx)
		if err != nil {
			return fmt.Errorf("receiving datagram: %w", err)
		}
		if err := s.data.HandleDatagram(s.ctx, datagram); err != nil {
			return err
		}
	}
}

// --- SETUP exchange (T§6.3, T§9.1) ---

// sendSetup opens our control stream and sends SETUP without waiting for the
// peer's (T§6.3). Until the peer's SETUP arrives its limit is the default,
// including for our SETUP (T§9.1.8). The stream then stays open for the
// session's lifetime: closing it makes the peer close with
// CLOSED_CONTROL_STREAM.
func (s *Session) sendSetup() error {
	str, err := s.transport.OpenUniStreamSync(s.ctx)
	if err != nil {
		return fmt.Errorf("opening control stream: %w", err)
	}
	str.SetPriority(priorityControl, false)
	setup := &wire.Setup{
		Implementation:        s.cfg.Implementation,
		MaxControlMessageSize: s.cfg.MaxControlMessageSize,
	}
	s.ctrlMu.Lock()
	defer s.ctrlMu.Unlock()
	s.ctrlOut = str
	if err := wire.SendMessage(str, setup, wire.DefaultMaxControlMessageSize); err != nil {
		return fmt.Errorf("sending SETUP: %w", err)
	}
	return nil
}

// setupTimer ends the session if the peer's SETUP doesn't arrive in time.
func (s *Session) setupTimer() error {
	t := time.NewTimer(s.cfg.SetupTimeout)
	defer t.Stop()
	select {
	case <-s.setupDone:
		return nil
	case <-s.ctx.Done():
		return nil
	case <-t.C:
		return &wire.ProtocolError{Code: wire.ErrCodeControlMessageTimeout, Reason: "no SETUP from peer"}
	}
}

// --- GOAWAY and draining (T§6.6.1, T§9.2) ---

// Goaway asks the peer to move to a new session at uri (empty: reconnect to
// the current one). The peer is expected to close the session; if it is
// still connected after timeout, the session closes with GOAWAY_TIMEOUT if
// requests are still open, otherwise NO_ERROR. It doesn't block, and only
// the first call counts.
//
// It only signals: drainLoop, started by Run, does the work. Starting a
// tracked goroutine from here could race Run's handlers.Wait.
func (s *Session) Goaway(uri string, timeout time.Duration) {
	s.goawayOnce.Do(func() {
		s.goawayURI, s.goawayTimeout = uri, timeout
		close(s.goawayReq)
	})
}

// drainLoop sends our GOAWAY when Goaway is called, then enforces its timeout.
func (s *Session) drainLoop() error {
	select {
	case <-s.goawayReq:
	case <-s.ctx.Done():
		return nil
	}
	if err := s.sendGoaway(); err != nil {
		return err
	}
	s.goingAway.Store(true)

	t := time.NewTimer(s.goawayTimeout)
	defer t.Stop()
	select {
	case <-s.ctx.Done():
		return nil // the peer closed: the outcome we want
	case <-t.C:
	}
	if s.open.Load() > 0 {
		return &CloseError{Code: wire.ErrCodeGoawayTimeout, Reason: "requests still open after GOAWAY"}
	}
	return &CloseError{Code: wire.ErrCodeNoError, Reason: "going away"}
}

// sendGoaway writes GOAWAY on our control stream. Before the SETUP exchange
// is complete there is nothing to move, so the session closes instead.
func (s *Session) sendGoaway() error {
	beforeSetup := &CloseError{Code: wire.ErrCodeNoError, Reason: "going away before SETUP"}
	if s.PeerSetup() == nil {
		return beforeSetup
	}
	s.ctrlMu.Lock()
	defer s.ctrlMu.Unlock()
	if s.ctrlOut == nil { // our SETUP isn't out yet, and GOAWAY can't go before it
		return beforeSetup
	}
	g := &wire.Goaway{NewSessionURI: s.goawayURI, Timeout: uint64(s.goawayTimeout.Milliseconds())}
	if err := wire.SendMessage(s.ctrlOut, g, s.peer.MaxControlMessageSize); err != nil {
		return fmt.Errorf("sending GOAWAY: %w", err)
	}
	return nil
}

// --- stream handlers: they detect and return, never act ---

// handleUni decides what a unidirectional stream is from its first vi64 (T§6.4.1).
func (s *Session) handleUni(str moqtransport.ReceiveStream) error {
	r := bufio.NewReader(str) // the only reader for this stream from here on
	streamType, err := wire.ReadVarint(r)
	if err != nil {
		return &StreamError{Code: wire.StreamErrInternalError, Reason: "empty or broken stream"}
	}
	switch {
	case streamType == wire.MsgSetup:
		return s.readControlStream(r)
	case streamType == wire.StreamTypePadding || (wire.IsDataStreamType(streamType) && s.data == nil):
		// Padding is discarded (T§11.5.1), as is all data without a handler.
		if _, err := io.Copy(io.Discard, r); err != nil {
			return &StreamError{Code: wire.StreamErrInternalError, Reason: err.Error()}
		}
		return nil
	case wire.IsDataStreamType(streamType):
		return s.data.HandleDataStream(s.ctx, streamType, r, str)
	default:
		return &wire.ProtocolError{Code: wire.ErrCodeInvalidStreamHeader, Reason: fmt.Sprintf("stream type %#x", streamType)}
	}
}

// readControlStream reads the peer's SETUP (its type was already read as the
// stream type), then reads the control stream for the session's lifetime.
// Every error it returns ends the session.
func (s *Session) readControlStream(r *bufio.Reader) error {
	if !s.ctrlIn.CompareAndSwap(false, true) {
		return &wire.ProtocolError{Code: wire.ErrCodeProtocolViolation, Reason: "second control stream"}
	}
	body, err := wire.ReadMessageBody(r, s.cfg.MaxControlMessageSize)
	if err != nil {
		return controlStreamErr(err)
	}
	peer, err := wire.DecodeSetup(body)
	if err != nil {
		return err // already a *wire.ProtocolError
	}
	if err := s.checkPeerSetup(peer); err != nil {
		return err
	}
	s.peer = peer
	close(s.setupDone)

	// After SETUP, only one GOAWAY may appear on the control stream (T§9.2).
	seenGoaway := false
	for {
		typ, body, err := wire.ReadMessage(r, s.cfg.MaxControlMessageSize)
		if err != nil {
			return controlStreamErr(err) // includes a clean io.EOF
		}
		if typ != wire.MsgGoaway { // including a second SETUP
			return &wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: fmt.Sprintf("message %#x on control stream", typ)}
		}
		if seenGoaway {
			return &wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: "second GOAWAY"}
		}
		seenGoaway = true
		if err := s.handlePeerGoaway(body); err != nil {
			return err
		}
	}
}

// handlePeerGoaway decodes the peer's GOAWAY and applies the rules that
// depend on role (T§9.2). It is only recorded: the relay starts no requests
// of its own, and rejecting the peer's new requests is optional (a MAY), so
// it isn't done.
func (s *Session) handlePeerGoaway(body []byte) error {
	g, err := wire.DecodeGoaway(body) // MALFORMED_MESSAGE or FIELD_LENGTH_EXCEEDED
	if err != nil {
		return err
	}
	if g.NewSessionURI != "" && s.cfg.Role == RoleServer {
		return &wire.ProtocolError{Code: wire.ErrCodeRoleViolation, Reason: "client GOAWAY with a New Session URI"}
	}
	s.peerGoaway = g
	close(s.peerGoawayDone)
	return nil
}

// controlStreamErr maps a read error on the peer's control stream: a
// *wire.ProtocolError keeps its code; the stream ending any other way (FIN,
// reset) is CLOSED_CONTROL_STREAM (T§6.3). If the session itself is closing,
// the returned error is a no-op cause.
func controlStreamErr(err error) error {
	if _, ok := errors.AsType[*wire.ProtocolError](err); ok {
		return err
	}
	return &wire.ProtocolError{Code: wire.ErrCodeClosedControlStream, Reason: err.Error()}
}

// checkPeerSetup applies the SETUP rules that depend on role and transport,
// which the codec can't know.
func (s *Session) checkPeerSetup(p *wire.Setup) error {
	forbidden := s.cfg.Role == RoleClient || s.cfg.WebTransport
	if p.HasPath && forbidden {
		return &wire.ProtocolError{Code: wire.ErrCodeInvalidPath, Reason: "PATH not allowed here"}
	}
	if p.HasAuthority && forbidden {
		return &wire.ProtocolError{Code: wire.ErrCodeInvalidAuthority, Reason: "AUTHORITY not allowed here"}
	}
	return nil // native QUIC PATH/AUTHORITY values aren't checked yet: the relay serves one path
}

// handleBidi reads a request stream's first message, holds it until SETUP
// completes (T§6.3 says to buffer), then handles it. Before SETUP, at most
// MaxPendingRequests streams are held; beyond that they're refused.
func (s *Session) handleBidi(str moqtransport.Stream) error {
	str.SetPriority(priorityRequest, true)

	held := false
	select {
	case <-s.setupDone:
	default:
		if s.pending.Add(1) > int32(s.cfg.MaxPendingRequests) {
			s.pending.Add(-1)
			return &StreamError{Code: wire.StreamErrExcessiveLoad, Reason: "too many requests before SETUP"}
		}
		held = true
	}
	release := func() {
		if held {
			s.pending.Add(-1)
			held = false
		}
	}
	defer release()

	// Read the first message now, even before SETUP: bytes left unread hold
	// connection flow-control credit, and enough of them could stop the
	// peer's SETUP from arriving at all (T§3.1.3.1, T§15.5). Memory is
	// bounded by MaxPendingRequests × MaxControlMessageSize.
	typ, body, err := wire.ReadMessage(bufio.NewReader(str), s.cfg.MaxControlMessageSize)
	if err != nil {
		return firstMessageErr(err)
	}
	select {
	case <-s.setupDone: // this goroutine is the buffer
	case <-s.ctx.Done():
		return nil // the session is ending; nothing to do
	}
	release()
	return s.handleRequest(str, typ, body)
}

// firstMessageErr maps an error reading a request stream's first message.
func firstMessageErr(err error) error {
	if errors.Is(err, io.EOF) {
		// FIN before any message: the peer gave up on the request.
		return &StreamError{Code: wire.StreamErrCancelled, Reason: "request stream ended before a request"}
	}
	if _, ok := errors.AsType[*wire.ProtocolError](err); ok {
		return err // truncated or oversized message: ends the session
	}
	// The peer reset the stream, or the session is closing.
	return &StreamError{Code: wire.StreamErrCancelled, Reason: err.Error()}
}

// handleRequest checks that a request stream's first message can start a
// request and that its Request ID is valid (T§6.4.2). No request type is
// supported yet, so every valid request is rejected with NOT_SUPPORTED, or
// GOING_AWAY once our GOAWAY is sent. Phase 6 decodes the full message and
// dispatches it.
func (s *Session) handleRequest(str moqtransport.Stream, typ uint64, body []byte) error {
	if !wire.IsRequestStart(typ) {
		return &wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: fmt.Sprintf("message %#x can't start a request", typ)}
	}
	id, err := wire.RequestID(body)
	if err != nil {
		return err
	}
	if err := s.peerIDs.use(id); err != nil {
		return err
	}
	if s.goingAway.Load() {
		// Retry 0: the request belongs on the new session, not here (T§9.2).
		return s.reject(str, wire.ReqErrGoingAway, "going away")
	}
	return s.reject(str, wire.ReqErrNotSupported, "not supported yet")
}

// reject answers a request with REQUEST_ERROR and FIN (T§6.4.2.3). It must
// only be called after SETUP, since it uses the peer's MAX_CONTROL_MESSAGE_SIZE.
func (s *Session) reject(str moqtransport.Stream, code wire.RequestErrorCode, reason string) error {
	m := &wire.RequestError{Code: code, Reason: reason} // Retry Interval 0: don't retry
	if err := wire.SendMessage(str, m, s.peer.MaxControlMessageSize); err != nil {
		return &StreamError{Code: wire.StreamErrInternalError, Reason: err.Error()}
	}
	_ = str.Close() // best effort: if the FIN fails the stream is already gone
	return nil
}
