package wire

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func reader(b []byte) *bufio.Reader { return bufio.NewReader(bytes.NewReader(b)) }

func TestAppendMessage(t *testing.T) {
	tests := []struct {
		name string
		typ  uint64
		body []byte
		want []byte
	}{
		{"subscribe example", MsgSubscribe, subscribeBody,
			append([]byte{0x03, 0x11}, subscribeBody...)}, // type 0x3, length 17
		{"setup type is a 2-byte vi64", MsgSetup, nil,
			[]byte{0xaf, 0x00, 0x00}}, // 0x2F00 = 10|101111 00000000, length 0
		{"long body needs 2-byte length", MsgRequestError, make([]byte, 200),
			append([]byte{0x05, 0x80, 0xc8}, make([]byte, 200)...)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := AppendMessage(nil, tc.typ, tc.body)
			assert.Equal(t, tc.want, got)

			typ, body, err := ReadMessage(reader(got), DefaultMaxControlMessageSize)
			require.NoError(t, err)
			assert.Equal(t, tc.typ, typ)
			assert.Equal(t, len(tc.body), len(body))
			assert.True(t, bytes.Equal(tc.body, body))
		})
	}
}

func TestReadMessageEndToEnd(t *testing.T) {
	// Envelope -> dispatch on type -> Decoder, as a request-stream handler would.
	r := reader(AppendMessage(nil, MsgSubscribe, subscribeBody))
	typ, body, err := ReadMessage(r, DefaultMaxControlMessageSize)
	require.NoError(t, err)
	require.True(t, IsRequestStart(typ))
	require.Equal(t, MsgSubscribe, typ)

	s, err := decodeSubscribe(body)
	require.NoError(t, MessageError(err))
	assert.Equal(t, "bbb#video", s.Track.String())
	assert.Equal(t, uint8(64), s.Priority)
}

func TestReadMessageSequence(t *testing.T) {
	var stream []byte
	stream = AppendMessage(stream, MsgSubscribe, subscribeBody)
	stream = AppendMessage(stream, MsgRequestUpdate, []byte{0x01, 0x02})
	stream = AppendMessage(stream, MsgGoaway, nil)
	r := reader(stream)

	for _, want := range []uint64{MsgSubscribe, MsgRequestUpdate, MsgGoaway} {
		typ, _, err := ReadMessage(r, DefaultMaxControlMessageSize)
		require.NoError(t, err)
		assert.Equal(t, want, typ)
	}
	_, _, err := ReadMessage(r, DefaultMaxControlMessageSize)
	assert.Equal(t, io.EOF, err, "clean end of stream between messages")
}

func TestReadMessageBodyAfterStreamType(t *testing.T) {
	// A unidirectional stream's first vi64 is its stream type; 0x2F00 means
	// control stream, and that same vi64 is the SETUP message type (T§6.4.1).
	setupBody := []byte{0x06, 0x00, 0x08, 0x05} // opaque here; e.g. two even-type options (0x06=0, 0x08=5)
	r := reader(AppendMessage(nil, MsgSetup, setupBody))

	streamType, err := ReadVarint(r)
	require.NoError(t, err)
	require.Equal(t, MsgSetup, streamType)

	body, err := ReadMessageBody(r, DefaultMaxControlMessageSize)
	require.NoError(t, err)
	assert.Equal(t, setupBody, body)
}

func TestReadMessageErrors(t *testing.T) {
	t.Run("length over our max", func(t *testing.T) {
		msg := AppendMessage(nil, MsgSubscribe, make([]byte, 101))
		_, _, err := ReadMessage(reader(msg), 100)
		requireCode(t, err, ErrCodeFieldLengthExceeded)
	})
	t.Run("length exactly our max", func(t *testing.T) {
		msg := AppendMessage(nil, MsgSubscribe, make([]byte, 100))
		_, body, err := ReadMessage(reader(msg), 100)
		require.NoError(t, err)
		assert.Len(t, body, 100)
	})
	t.Run("huge length rejected before allocating", func(t *testing.T) {
		msg := AppendVarint([]byte{0x03}, MaxVarint) // no body follows
		_, _, err := ReadMessage(reader(msg), DefaultMaxControlMessageSize)
		requireCode(t, err, ErrCodeFieldLengthExceeded) // not a truncation error
	})
	t.Run("truncated type", func(t *testing.T) {
		_, _, err := ReadMessage(reader([]byte{0xaf}), DefaultMaxControlMessageSize)
		requireCode(t, err, ErrCodeMalformedMessage)
	})
	t.Run("missing length", func(t *testing.T) {
		_, _, err := ReadMessage(reader([]byte{0x03}), DefaultMaxControlMessageSize)
		requireCode(t, err, ErrCodeMalformedMessage)
	})
	t.Run("truncated body", func(t *testing.T) {
		_, _, err := ReadMessage(reader([]byte{0x03, 0x05, 0x01, 0x02}), DefaultMaxControlMessageSize)
		requireCode(t, err, ErrCodeMalformedMessage)
	})
	t.Run("stream errors pass through", func(t *testing.T) {
		reset := errors.New("stream reset by peer")
		r := bufio.NewReader(io.MultiReader(bytes.NewReader([]byte{0x03, 0x05, 0x01}), errReader{reset}))
		_, _, err := ReadMessage(r, DefaultMaxControlMessageSize)
		assert.ErrorIs(t, err, reset)
		_, isProto := errors.AsType[*ProtocolError](err)
		assert.False(t, isProto, "a reset isn't the peer's encoding mistake")
	})
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

// countingWriter records how many Write calls it receives.
type countingWriter struct {
	bytes.Buffer
	writes int
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.writes++
	return w.Buffer.Write(p)
}

func TestWriteMessage(t *testing.T) {
	w := &countingWriter{}
	require.NoError(t, WriteMessage(w, MsgSubscribe, subscribeBody, DefaultMaxControlMessageSize))
	assert.Equal(t, 1, w.writes, "one Write per message")
	assert.Equal(t, AppendMessage(nil, MsgSubscribe, subscribeBody), w.Bytes())

	w = &countingWriter{}
	err := WriteMessage(w, MsgSubscribe, make([]byte, 101), 100)
	assert.Error(t, err, "body over the peer's max")
	assert.Zero(t, w.writes, "nothing written")
}

func TestMessageError(t *testing.T) {
	assert.NoError(t, MessageError(nil))

	keep := &ProtocolError{ErrCodeInvalidParameter, "unknown parameter"}
	assert.Equal(t, keep, MessageError(keep), "protocol errors keep their code")

	requireCode(t, MessageError(io.ErrUnexpectedEOF), ErrCodeMalformedMessage)

	d := NewDecoder([]byte{0x25, 0x00})
	d.Varint()
	requireCode(t, MessageError(d.Finish()), ErrCodeMalformedMessage) // trailing bytes

	// Through the example decoder: truncated, unknown parameter, trailing.
	_, err := decodeSubscribe(subscribeBody[:5])
	requireCode(t, MessageError(err), ErrCodeMalformedMessage)
	_, err = decodeSubscribe(append(append([]byte{}, subscribeBody[:12]...), 0x01, 0x30, 0x07))
	requireCode(t, MessageError(err), ErrCodeInvalidParameter)
	_, err = decodeSubscribe(append(append([]byte{}, subscribeBody...), 0xff))
	requireCode(t, MessageError(err), ErrCodeMalformedMessage)
}

func TestIsRequestStart(t *testing.T) {
	for _, typ := range []uint64{MsgTrackStatus, MsgSubscribe, MsgPublish, MsgFetch,
		MsgPublishNamespace, MsgSubscribeNamespace, MsgSubscribeTracks} {
		assert.True(t, IsRequestStart(typ), "%#x", typ)
	}
	for _, typ := range []uint64{MsgSetup, MsgGoaway, MsgSubscribeOK, MsgRequestOK,
		MsgRequestError, MsgRequestUpdate, MsgPublishDone, MsgNamespace, 0x1234} {
		assert.False(t, IsRequestStart(typ), "%#x", typ)
	}
}

func TestRequestID(t *testing.T) {
	id, err := RequestID(subscribeBody)
	require.NoError(t, err)
	assert.Equal(t, uint64(0), id)

	id, err = RequestID(AppendVarint(nil, 1<<40)) // only the ID; the rest isn't decoded
	require.NoError(t, err)
	assert.Equal(t, uint64(1<<40), id)

	_, err = RequestID(nil)
	requireCode(t, err, ErrCodeMalformedMessage)
	_, err = RequestID([]byte{0xc0}) // a 3-byte vi64 cut short
	requireCode(t, err, ErrCodeMalformedMessage)
}

func FuzzReadMessage(f *testing.F) {
	f.Add(AppendMessage(nil, MsgSubscribe, subscribeBody))
	f.Add([]byte{0xaf, 0x00, 0x00})
	f.Add(AppendVarint([]byte{0x03}, MaxVarint))
	f.Fuzz(func(t *testing.T, in []byte) {
		const max = 1024
		r := reader(in)
		for {
			typ, body, err := ReadMessage(r, max) // must never panic or over-allocate
			if err != nil {
				return
			}
			require.LessOrEqual(t, len(body), max)
			// Re-encoding and reading back gives the same message.
			typ2, body2, err := ReadMessage(reader(AppendMessage(nil, typ, body)), max)
			require.NoError(t, err)
			require.Equal(t, typ, typ2)
			require.True(t, bytes.Equal(body, body2))
		}
	})
}

func TestSendMessage(t *testing.T) {
	w := &countingWriter{}
	require.NoError(t, SendMessage(w, notSupported, DefaultMaxControlMessageSize))
	assert.Equal(t, 1, w.writes)

	typ, body, err := ReadMessage(reader(w.Bytes()), DefaultMaxControlMessageSize)
	require.NoError(t, err)
	assert.Equal(t, MsgRequestError, typ)
	m, err := DecodeRequestError(body)
	require.NoError(t, err)
	assert.Equal(t, notSupported, m)

	// The Message interface is satisfied by every codec.
	for _, m := range []Message{&Setup{}, &RequestOK{}, &RequestError{}, &Goaway{}} {
		_, err := m.AppendBody(nil)
		assert.NoError(t, err, "%T", m)
	}
	assert.Equal(t, MsgSetup, (&Setup{}).Type())
	assert.Equal(t, MsgRequestOK, (&RequestOK{}).Type())
	assert.Equal(t, MsgGoaway, (&Goaway{}).Type())

	w = &countingWriter{}
	big := &RequestOK{TrackProperties: append([]byte{0x01}, AppendVarint(nil, 200)...)}
	big.TrackProperties = append(big.TrackProperties, make([]byte, 200)...)
	assert.Error(t, SendMessage(w, big, 100), "over the peer's max")
	assert.Zero(t, w.writes)
}
