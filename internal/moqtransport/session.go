package moqtransport

import (
	"context"
	"fmt"
	"io"
	"net"
	"time"
)

// CodeRangeError is returned by CloseWithError when the transport cannot carry
// the code. The session is NOT closed; the caller should close again with a
// code that fits.
type CodeRangeError struct {
	Code uint64
	Max  uint64
}

func (e *CodeRangeError) Error() string {
	return fmt.Sprintf("close code %#x exceeds transport maximum %#x", e.Code, e.Max)
}

type ReceiveStream interface {
	io.Reader
	Stop(uint32)
	StreamID() uint64
}

type SendStream interface {
	io.Writer
	io.Closer // FIN: clean end of the send side
	Reset(uint32)
	StreamID() uint64
	// SetPriority sets send scheduling, RFC 9218 style: urgency 0 (sent
	// first) to 7 (last); incremental streams at the same urgency share
	// bandwidth round-robin. A transport without priorities ignores it.
	SetPriority(urgency int8, incremental bool)
	// SetWriteDeadline makes Write calls, including one already blocked,
	// return at t: the bytes written so far and an error matching
	// os.ErrDeadlineExceeded. The stream stays usable. The zero time clears it.
	SetWriteDeadline(t time.Time) error
	// Context is cancelled once the send side is closed: by Close, by
	// Reset, or by the peer's STOP_SENDING.
	Context() context.Context
}

type Stream interface {
	ReceiveStream
	SendStream
}

type Session interface {
	AcceptUniStream(context.Context) (ReceiveStream, error)
	AcceptBidiStream(context.Context) (Stream, error)
	OpenStream() (Stream, error)
	OpenStreamSync(context.Context) (Stream, error)
	OpenUniStream() (SendStream, error)
	OpenUniStreamSync(context.Context) (SendStream, error)
	SendDatagram([]byte) error
	ReceiveDatagram(context.Context) ([]byte, error)

	NegotiatedALPN() string
	Context() context.Context
	RemoteAddr() net.Addr
	// CloseWithError closes the session with an application error code.
	// If the transport cannot represent code, it returns *CodeRangeError and
	// does not close.
	CloseWithError(code uint64, reason string) error
}
