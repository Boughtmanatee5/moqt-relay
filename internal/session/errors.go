package session

import (
	"fmt"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// CloseError is the cause used to cancel a session's context.
// The watcher sends Code and Reason to the peer.
type CloseError struct {
	Code   wire.SessionErrorCode
	Reason string
}

func (e *CloseError) Error() string {
	return fmt.Sprintf("session closed: code=%v (%#x) reason=%q", e.Code, uint64(e.Code), e.Reason)
}

// StreamError fails one stream without ending the session: the stream is
// reset and/or stopped with Code (T§12.5). Any other error a handler returns
// ends the session; a *wire.ProtocolError carries its own close code.
type StreamError struct {
	Code   wire.StreamErrorCode
	Reason string
}

func (e *StreamError) Error() string {
	return fmt.Sprintf("stream error %v: %s", e.Code, e.Reason)
}
