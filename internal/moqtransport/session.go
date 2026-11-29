package moqtransport

import (
	"context"
	"fmt"
	"log"
)

type Session struct {
	// Session will hold for handlers for SUBSCRIBE, FETCH, TRACK, ETC
	conn               Connection
	ctx                context.Context
	cancel             context.CancelCauseFunc
	NegotiatedProtocol string
}

func (s *Session) Start(ctx context.Context, conn Connection) error {
	ctx, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	remote := conn.RemoteAddr()

	s.conn = conn
	s.ctx = ctx
	s.cancel = cancel

	go func() {
		select {
		// parent ctx
		case <-ctx.Done():
			_ = conn.CloseWithError(0x0, "relay shutting down") // MOQT NO_ERROR
			log.Printf("native quic session from %s closed by shutdown", remote)
		// session ctx
		case <-s.ctx.Done():
			log.Printf("session context closed: %v", context.Cause(s.ctx))
		// connection context
		case <-conn.Context().Done():
			log.Printf("native quic session from %s closed: %v", remote, context.Cause(conn.Context()))
		}
	}()

	go s.AcceptUniStream(ctx)
	go s.AcceptBidiStream(ctx)

	return nil
}

func (s *Session) CloseWithError(errorCode uint64, reason string) error {
	s.cancel(fmt.Errorf(""))
	return s.conn.CloseWithError(errorCode, reason)
}

func (s *Session) AcceptUniStream(ctx context.Context) (ReceiveStream, error) {
	return s.conn.AcceptUniStream(ctx)
}

func (s *Session) AcceptBidiStream(ctx context.Context) (Stream, error) {
	return s.conn.AcceptBidiStream(ctx)
}
