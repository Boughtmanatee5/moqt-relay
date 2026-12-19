package wire

import (
	"bufio"
	"errors"
	"fmt"
	"io"
)

// Control message types (T§9, Table 5).
const (
	MsgSetup              uint64 = 0x2F00 // control stream; also its stream type (T§6.4.1)
	MsgGoaway             uint64 = 0x10   // control or request stream
	MsgSubscribe          uint64 = 0x3
	MsgSubscribeOK        uint64 = 0x4
	MsgPublishStateNotify uint64 = 0x22
	MsgPublish            uint64 = 0x1D
	MsgPublishDone        uint64 = 0xB
	MsgFetch              uint64 = 0x16
	MsgTrackStatus        uint64 = 0xD
	MsgPublishNamespace   uint64 = 0x6
	MsgSubscribeNamespace uint64 = 0x50
	MsgSubscribeTracks    uint64 = 0x51
	MsgNamespace          uint64 = 0x8
	MsgNamespaceDone      uint64 = 0xE
	MsgPublishSkipped     uint64 = 0xF
	MsgRequestUpdate      uint64 = 0x2
	MsgRequestOK          uint64 = 0x7
	MsgRequestError       uint64 = 0x5
)

// IsRequestStart reports whether typ may begin a bidirectional request stream
// (T§6.3). Any other first message is UNEXPECTED_MESSAGE.
func IsRequestStart(typ uint64) bool {
	switch typ {
	case MsgTrackStatus, MsgSubscribe, MsgPublish, MsgFetch,
		MsgPublishNamespace, MsgSubscribeNamespace, MsgSubscribeTracks:
		return true
	}
	return false
}

// RequestID reads the Request ID that begins every request-start message
// body (T§6.4.2.1), without decoding the rest. A body too short to hold it
// is MALFORMED_MESSAGE.
func RequestID(body []byte) (uint64, error) {
	d := NewDecoder(body)
	id := d.Varint()
	if err := d.Err(); err != nil {
		return 0, MessageError(err)
	}
	return id, nil
}

// DefaultMaxControlMessageSize is the MAX_CONTROL_MESSAGE_SIZE default and
// minimum (T§9.1.8).
const DefaultMaxControlMessageSize = 65535

// ReadMessage reads one control message (T§9): Type, Length, Body.
// It returns io.EOF only if the stream ended cleanly before a new message.
// maxSize is our own MAX_CONTROL_MESSAGE_SIZE.
//
// r must be the single buffered reader for this stream: bufio may read ahead,
// so every later read on the stream has to go through the same r.
func ReadMessage(r *bufio.Reader, maxSize uint64) (typ uint64, body []byte, err error) {
	typ, err = ReadVarint(r)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return 0, nil, io.EOF // clean end of stream between messages
		}
		return 0, nil, malformed(err)
	}
	body, err = ReadMessageBody(r, maxSize)
	if err != nil {
		return 0, nil, err
	}
	return typ, body, nil
}

// ReadMessageBody reads Length and Body when the Type has already been read,
// for example the 0x2F00 that both identifies a control stream and starts its
// SETUP (T§6.4.1).
func ReadMessageBody(r *bufio.Reader, maxSize uint64) ([]byte, error) {
	n, err := ReadVarint(r)
	if err != nil {
		return nil, malformed(err)
	}
	if n > maxSize { // checked before allocating
		return nil, &ProtocolError{ErrCodeFieldLengthExceeded, fmt.Sprintf("control message length %d exceeds %d", n, maxSize)}
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, malformed(err) // the stream ended inside the body
	}
	return body, nil
}

// AppendMessage appends Type, Length and body. The body is encoded first by
// the message's own encoder, because Length comes before it.
func AppendMessage(b []byte, typ uint64, body []byte) []byte {
	b = AppendVarint(b, typ)
	b = AppendVarint(b, uint64(len(body)))
	return append(b, body...)
}

// WriteMessage writes one control message in a single Write, refusing to
// exceed the peer's MAX_CONTROL_MESSAGE_SIZE (T§9).
func WriteMessage(w io.Writer, typ uint64, body []byte, peerMax uint64) error {
	if uint64(len(body)) > peerMax {
		return fmt.Errorf("wire: message %#x body %d bytes exceeds peer max %d", typ, len(body), peerMax)
	}
	_, err := w.Write(AppendMessage(nil, typ, body))
	return err
}

// MessageError converts an error from decoding a message body into the
// session error to close with. ProtocolErrors keep their own code; anything
// else (truncation, trailing bytes from Decoder.Finish) becomes
// MALFORMED_MESSAGE (T§9).
func MessageError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*ProtocolError](err); ok {
		return err
	}
	return &ProtocolError{ErrCodeMalformedMessage, err.Error()}
}

// malformed turns a stream read error inside a message into MALFORMED_MESSAGE.
// Other read errors (a reset stream, a closed session) are returned unchanged:
// they aren't the peer's encoding mistake.
func malformed(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return &ProtocolError{ErrCodeMalformedMessage, "truncated control message"}
	}
	return err
}

// Message is a control message that can encode its own body.
type Message interface {
	Type() uint64
	AppendBody(b []byte) ([]byte, error)
}

// SendMessage encodes m and writes it as one control message, enforcing the
// peer's MAX_CONTROL_MESSAGE_SIZE.
func SendMessage(w io.Writer, m Message, peerMax uint64) error {
	body, err := m.AppendBody(nil)
	if err != nil {
		return err
	}
	return WriteMessage(w, m.Type(), body, peerMax)
}
