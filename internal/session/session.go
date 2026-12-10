package session

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"sync"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
)

// MOQT session error codes (T§12.2). Move to internal/wire in Phase 2.
const (
	codeNoError       uint64 = 0x0
	codeInternalError uint64 = 0x1
)

// CloseError is the cause used to cancel a session's context.
// The watcher sends Code and Reason to the peer.
type CloseError struct {
	Code   uint64
	Reason string
}

func (e *CloseError) Error() string {
	return fmt.Sprintf("session closed: code=%#x reason=%q", e.Code, e.Reason)
}

// Session is one MOQT session running over a transport session.
type Session struct {
	// Session will hold for handlers for SUBSCRIBE, FETCH, TRACK, ETC
	transport          moqtransport.Session
	parent             context.Context // relay context: tells a shutdown apart from other closes
	ctx                context.Context
	cancel             context.CancelCauseFunc
	done               chan struct{}  // closed once the watcher has finished
	handlers           sync.WaitGroup // accept loops and per-stream handlers
	NegotiatedProtocol string
}

// New creates a session over t and starts its watcher. The watcher is the
// only caller of t.CloseWithError: it closes the transport when parent or the
// session is cancelled, and cancels the session when the transport closes.
func New(parent context.Context, t moqtransport.Session) *Session {
	ctx, cancel := context.WithCancelCause(parent)
	s := &Session{
		transport: t,
		parent:    parent,
		ctx:       ctx,
		cancel:    cancel,
		done:      make(chan struct{}),
	}
	go s.watch()
	return s
}

func (s *Session) watch() {
	defer close(s.done)
	remote := s.transport.RemoteAddr()

	select {
	case <-s.ctx.Done():
		// Closed from our side: relay shutdown (through the parent) or s.CloseWithError.
		ce := s.closeError()
		err := s.transport.CloseWithError(ce.Code, ce.Reason)
		if _, ok := errors.AsType[*moqtransport.CodeRangeError](err); ok {
			// The transport can't carry this code; nothing was sent yet.
			ce = &CloseError{Code: codeInternalError, Reason: ce.Reason}
			_ = s.transport.CloseWithError(ce.Code, ce.Reason)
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
	if ce, ok := errors.AsType[*CloseError](context.Cause(s.ctx)); ok {
		return ce
	}
	if s.parent.Err() != nil {
		return &CloseError{Code: codeNoError, Reason: "relay shutting down"}
	}
	return &CloseError{Code: codeInternalError, Reason: "internal error"}
}

// Run accepts streams until the session ends, then waits for every handler to
// return. It returns the reason the session ended.
func (s *Session) Run() error {
	s.handlers.Go(s.acceptUniLoop)
	s.handlers.Go(s.acceptBidiLoop)

	<-s.done          // the watcher has closed the transport
	s.handlers.Wait() // loops and handlers see the closed transport and exit
	return context.Cause(s.ctx)
}

func (s *Session) acceptBidiLoop() {
	for {
		str, err := s.transport.AcceptBidiStream(s.ctx)
		if err != nil {
			// Normally the session or transport is already closing and this is a
			// no-op; otherwise the watcher closes with INTERNAL_ERROR.
			s.cancel(fmt.Errorf("accepting bidi stream: %w", err))
			return
		}
		s.handlers.Go(func() { s.handleBidi(str) })
	}
}

func (s *Session) acceptUniLoop() {
	for {
		str, err := s.transport.AcceptUniStream(s.ctx)
		if err != nil {
			s.cancel(fmt.Errorf("accepting uni stream: %w", err))
			return
		}
		s.handlers.Go(func() { s.handleUni(str) })
	}
}

// handleBidi echoes the stream back for the Phase 1 smoke test.
// Phase 3 replaces this with request dispatch (SUBSCRIBE, FETCH, ...).
func (s *Session) handleBidi(str moqtransport.Stream) {
	if _, err := io.Copy(str, str); err != nil {
		str.Reset(0) // placeholder until the T§12.5 stream codes exist
		return
	}
	_ = str.Close() // peer sent FIN, so we send FIN back
}

// handleUni reads and discards the stream so flow-control credit keeps flowing.
// Phase 3: the peer's first uni stream is its control stream; later ones are data.
func (s *Session) handleUni(str moqtransport.ReceiveStream) {
	n, err := io.Copy(io.Discard, str)
	log.Printf("uni stream %d: discarded %d bytes (err=%v)", str.StreamID(), n, err)
}

// CloseWithError asks the watcher to close the session and waits until it has.
// If the session is already closing, the first cause wins.
func (s *Session) CloseWithError(code uint64, reason string) {
	s.cancel(&CloseError{Code: code, Reason: reason})
	<-s.done
}
