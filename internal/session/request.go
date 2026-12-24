package session

import (
	"bufio"
	"sync"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// Request is a request from the peer, handed to Handler.HandleRequest.
type Request struct {
	ID     uint64 // already checked (T§6.4.2.1)
	Type   uint64 // the first message's type, e.g. wire.MsgSubscribe
	Body   []byte // the first message's body
	Stream *RequestStream
}

// RequestStream is one request's bidirectional stream (T§6.4.2): the peer's
// request, or our own from Session.OpenRequest. Send is safe for concurrent
// use; ReadMessage has one reader.
type RequestStream struct {
	session *Session
	stream  moqtransport.Stream
	reader  *bufio.Reader // the stream's only reader
	id      uint64

	sendMu sync.Mutex
}

// ID returns the request's Request ID.
func (r *RequestStream) ID() uint64 { return r.id }

// Send writes one message, within the peer's MAX_CONTROL_MESSAGE_SIZE.
// Request streams are only used after SETUP, so it is known.
func (r *RequestStream) Send(m wire.Message) error {
	r.sendMu.Lock()
	defer r.sendMu.Unlock()
	return wire.SendMessage(r.stream, m, r.session.peer.MaxControlMessageSize)
}

// ReadMessage reads the next message: io.EOF if the peer ended its side
// cleanly (a FIN, which isn't a cancellation, T§6.4.2.2), a
// *wire.ProtocolError for a malformed message, or the stream's error (a
// reset, the session closing). A REQUEST_UPDATE's Request ID is checked
// like any new request's (INVALID_REQUEST_ID, T§6.4.2.1).
func (r *RequestStream) ReadMessage() (typ uint64, body []byte, err error) {
	typ, body, err = wire.ReadMessage(r.reader, r.session.cfg.MaxControlMessageSize)
	if err != nil {
		return 0, nil, err
	}
	if typ == wire.MsgRequestUpdate {
		id, err := wire.RequestID(body)
		if err != nil {
			return 0, nil, err
		}
		if err := r.session.peerIDs.use(id); err != nil {
			return 0, nil, err
		}
	}
	return typ, body, nil
}

// Reject answers the request with REQUEST_ERROR and FIN (T§6.4.2.3), with
// Retry Interval 0 (don't retry).
func (r *RequestStream) Reject(code wire.RequestErrorCode, reason string) error {
	if err := r.Send(&wire.RequestError{Code: code, Reason: reason}); err != nil {
		return &StreamError{Code: wire.StreamErrInternalError, Reason: err.Error()}
	}
	_ = r.Close() // best effort: if the FIN fails the stream is already gone
	return nil
}

// Close ends our side of the stream with a FIN: nothing more will be sent.
func (r *RequestStream) Close() error {
	r.sendMu.Lock()
	defer r.sendMu.Unlock()
	return r.stream.Close()
}

// Reset abandons our side of the stream (RESET_STREAM).
func (r *RequestStream) Reset(code wire.StreamErrorCode) { r.stream.Reset(uint32(code)) }

// Stop tells the peer we won't read its side any more (STOP_SENDING).
func (r *RequestStream) Stop(code wire.StreamErrorCode) { r.stream.Stop(uint32(code)) }

// Cancelled is closed once our side of the stream is closed: by the peer's
// STOP_SENDING (a cancellation, T§6.4.2.3), or by our own Close or Reset.
func (r *RequestStream) Cancelled() <-chan struct{} { return r.stream.Context().Done() }
