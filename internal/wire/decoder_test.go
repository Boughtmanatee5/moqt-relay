package wire

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecoder(t *testing.T) {
	in := []byte{0x25, 0x03, 'a', 'b', 'c', 0xbb, 0xbd}
	d := NewDecoder(in)
	assert.Equal(t, uint64(37), d.Varint())
	assert.Equal(t, []byte("abc"), d.LengthPrefixed())
	assert.Equal(t, uint64(15293), d.Varint())
	assert.Equal(t, 0, d.Remaining())
	assert.NoError(t, d.Finish())
}

func TestDecoderErrors(t *testing.T) {
	t.Run("truncated varint", func(t *testing.T) {
		d := NewDecoder([]byte{0xbb})
		assert.Zero(t, d.Varint())
		assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)
	})
	t.Run("empty body is truncation", func(t *testing.T) {
		d := NewDecoder(nil)
		d.Varint()
		assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)
	})
	t.Run("length exceeds remaining", func(t *testing.T) {
		d := NewDecoder([]byte{0x05, 'a', 'b'})
		assert.Nil(t, d.LengthPrefixed())
		assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)
	})
	t.Run("huge peer length doesn't overflow", func(t *testing.T) {
		d := NewDecoder(AppendVarint(nil, MaxVarint))
		assert.Nil(t, d.LengthPrefixed())
		assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)
	})
	t.Run("error is sticky", func(t *testing.T) {
		d := NewDecoder([]byte{0xbb})
		d.Varint()
		first := d.Err()
		assert.Zero(t, d.Varint())
		assert.Nil(t, d.Bytes(0))
		assert.Equal(t, first, d.Err())
	})
	t.Run("trailing bytes", func(t *testing.T) {
		d := NewDecoder([]byte{0x25, 0x00})
		d.Varint()
		assert.EqualError(t, d.Finish(), "wire: 1 trailing bytes")
	})
}

func TestDecoderUint8(t *testing.T) {
	d := NewDecoder([]byte{0x40, 0xff, 0x25})
	assert.Equal(t, uint8(0x40), d.Uint8(), "a raw byte, not a vi64 (0x40 isn't a prefix here)")
	assert.Equal(t, uint8(0xff), d.Uint8(), "0xff is just 255, not a 9-byte vi64 prefix")
	assert.Equal(t, uint64(37), d.Varint())
	require.NoError(t, d.Finish())

	t.Run("truncated", func(t *testing.T) {
		d := NewDecoder(nil)
		assert.Zero(t, d.Uint8())
		assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)
	})
	t.Run("sticky", func(t *testing.T) {
		d := NewDecoder([]byte{0xbb, 0x07}) // truncated 2-byte vi64 consumes nothing usable
		d.Varint()
		assert.Zero(t, d.Uint8(), "no reads after an error")
	})
}

func TestDecoderFail(t *testing.T) {
	first := errors.New("first")
	d := NewDecoder([]byte{0x25, 0x26})
	d.Fail(nil)
	assert.NoError(t, d.Err(), "nil is ignored")

	d.Fail(first)
	assert.Equal(t, first, d.Err())
	assert.Zero(t, d.Varint(), "no reads after Fail")

	d.Fail(errors.New("second"))
	assert.Equal(t, first, d.Err(), "the first error wins")
	assert.Equal(t, first, d.Finish())

	t.Run("doesn't replace a decode error", func(t *testing.T) {
		d := NewDecoder(nil)
		d.Varint()
		d.Fail(errors.New("later"))
		assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)
	})
}

func FuzzDecoder(f *testing.F) {
	f.Add([]byte{0x03, 'a', 'b', 'c'})
	f.Add(bytes.Repeat([]byte{0xff}, 9))
	f.Fuzz(func(t *testing.T, in []byte) {
		d := NewDecoder(in)
		for d.Err() == nil && d.Remaining() > 0 {
			before := d.Remaining()
			b := d.LengthPrefixed() // must never panic or over-read
			if d.Err() == nil {
				require.Less(t, d.Remaining(), before, "decoder must make progress")
				require.LessOrEqual(t, len(b), len(in))
			}
		}
	})
}

// --- Message Parameters ---

func TestParamType(t *testing.T) {
	// Deltas 0x09, 0x17, 0x01, 0x00: types 0x09, 0x20, 0x21, 0x21 (a repeat).
	d := NewDecoder([]byte{0x09, 0x17, 0x01, 0x00})
	var prev uint64
	var got []uint64
	for d.Remaining() > 0 {
		prev = d.ParamType(prev)
		got = append(got, prev)
	}
	require.NoError(t, d.Finish())
	assert.Equal(t, []uint64{0x09, 0x20, 0x21, 0x21}, got, "delta 0 returns prev: a duplicate")
}

func TestParamTypeErrors(t *testing.T) {
	t.Run("overflow", func(t *testing.T) {
		d := NewDecoder([]byte{0x02})
		assert.Zero(t, d.ParamType(math.MaxUint64-1))
		requireCode(t, d.Err(), ErrCodeDeltaEncodingOverflow)
	})
	t.Run("max type reachable", func(t *testing.T) {
		d := NewDecoder(AppendVarint(nil, math.MaxUint64))
		assert.Equal(t, uint64(math.MaxUint64), d.ParamType(0))
		require.NoError(t, d.Finish())
	})
	t.Run("truncated", func(t *testing.T) {
		d := NewDecoder(nil)
		assert.Zero(t, d.ParamType(5))
		assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)
	})
}

// subscribe mirrors the parts of a SUBSCRIBE (T§9.6) this test decodes, to
// show how a message-layer decoder uses the Decoder methods.
type subscribe struct {
	RequestID   uint64
	Track       FullTrackName
	Priority    uint8
	HasPriority bool
	FilterType  uint64
}

func decodeSubscribe(body []byte) (*subscribe, error) {
	d := NewDecoder(body)
	s := &subscribe{
		RequestID: d.Varint(),
		Track:     d.FullTrackName(),
	}
	n := d.Varint()
	var prev uint64
	seen := map[uint64]bool{}
	for i := uint64(0); i < n && d.Err() == nil; i++ {
		typ := d.ParamType(prev)
		if d.Err() != nil {
			break
		}
		if seen[typ] {
			d.Fail(&ProtocolError{ErrCodeInvalidParameter, fmt.Sprintf("duplicate parameter %#x", typ)})
			break
		}
		seen[typ] = true
		switch typ {
		case 0x20: // SUBSCRIBER_PRIORITY, uint8 (T§9.19.7)
			s.Priority, s.HasPriority = d.Uint8(), true
		case 0x21: // LOCATION_FILTER (T§9.19.9); only type 0x05 (no fields) here
			s.FilterType = d.Varint()
		default: // can't skip: the value's length is unknown
			d.Fail(&ProtocolError{ErrCodeInvalidParameter, fmt.Sprintf("unknown parameter %#x", typ)})
		}
		prev = typ
	}
	if err := d.Finish(); err != nil {
		return nil, err
	}
	return s, nil
}

// The SUBSCRIBE body from the walkthrough: request 0, bbb/video,
// SUBSCRIBER_PRIORITY=64, LOCATION_FILTER=Next Object (0x05).
var subscribeBody = []byte{
	0x00,                      // Request ID
	0x01, 0x03, 'b', 'b', 'b', // Track Namespace: 1 field, "bbb"
	0x05, 'v', 'i', 'd', 'e', 'o', // Track Name
	0x02,       // Number of Parameters
	0x20, 0x40, // delta 0x20 -> SUBSCRIBER_PRIORITY, uint8 64
	0x01, 0x05, // delta 1 -> 0x21 LOCATION_FILTER, type 0x05
}

func TestDecodeSubscribeExample(t *testing.T) {
	require.Len(t, subscribeBody, 17)
	s, err := decodeSubscribe(subscribeBody)
	require.NoError(t, err)
	assert.Equal(t, uint64(0), s.RequestID)
	assert.Equal(t, "bbb#video", s.Track.String())
	assert.True(t, s.HasPriority)
	assert.Equal(t, uint8(64), s.Priority)
	assert.Equal(t, uint64(0x05), s.FilterType)
}

func TestDecodeSubscribeErrors(t *testing.T) {
	body := func(params ...byte) []byte {
		b := append([]byte{}, subscribeBody[:12]...) // up to and including the track name
		return append(b, params...)
	}
	t.Run("unknown parameter", func(t *testing.T) {
		_, err := decodeSubscribe(body(0x01, 0x30, 0x07))
		requireCode(t, err, ErrCodeInvalidParameter)
	})
	t.Run("duplicate parameter", func(t *testing.T) {
		_, err := decodeSubscribe(body(0x02, 0x20, 0x40, 0x00, 0x41)) // 0x20 twice (delta 0)
		requireCode(t, err, ErrCodeInvalidParameter)
	})
	t.Run("missing uint8 value", func(t *testing.T) {
		_, err := decodeSubscribe(body(0x01, 0x20))
		assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})
	t.Run("trailing bytes", func(t *testing.T) {
		_, err := decodeSubscribe(append(append([]byte{}, subscribeBody...), 0xff))
		assert.EqualError(t, err, "wire: 1 trailing bytes")
	})
	t.Run("uint8 is not a vi64", func(t *testing.T) {
		// 0xff as SUBSCRIBER_PRIORITY is 255, one byte; read as a vi64 it
		// would be a 9-byte prefix and swallow the next parameter.
		s, err := decodeSubscribe(body(0x02, 0x20, 0xff, 0x01, 0x05))
		require.NoError(t, err)
		assert.Equal(t, uint8(255), s.Priority)
		assert.Equal(t, uint64(0x05), s.FilterType)
	})
}

func FuzzDecodeSubscribe(f *testing.F) {
	f.Add(subscribeBody)
	f.Fuzz(func(t *testing.T, in []byte) {
		s, err := decodeSubscribe(in) // must never panic
		if err != nil {
			return
		}
		require.NoError(t, s.Track.Validate())
	})
}

// --- Key-Value-Pairs ---

func TestKeyValuesRest(t *testing.T) {
	tests := []struct {
		name string
		in   []byte
		want KeyValues
	}{
		{"loc properties", locWire, locKVs},
		{"repeated type uses delta 0", repeatWire, repeatKVs},
		{"empty", nil, nil},
		{"non-minimal varints accepted", []byte{0x80, 0x0D, 0x80, 0x01, 0xAA}, // T§8.1 allows them
			KeyValues{{Type: 0x0D, Bytes: []byte{0xAA}}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := NewDecoder(tc.in)
			got := d.KeyValuesRest()
			require.NoError(t, d.Finish())
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestAbsoluteTypesMisdecode(t *testing.T) {
	// The easy mistake: writing actual types (0x0D, 0x10) instead of deltas.
	// A correct decoder reads the second as 0x0D+0x10 = 0x1D (odd), so it
	// treats 83 E8 (1000) as a length and runs out of bytes.
	wrong := []byte{0x0D, 0x03, 0x01, 0x64, 0x00, 0x10, 0x83, 0xE8}
	d := NewDecoder(wrong)
	d.KeyValuesRest()
	assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)
}

func TestKeyValueDecodeErrors(t *testing.T) {
	protocolCode := func(t *testing.T, err error) SessionErrorCode {
		t.Helper()
		pe, ok := err.(*ProtocolError)
		require.True(t, ok, "want *ProtocolError, got %T: %v", err, err)
		return pe.Code
	}

	t.Run("delta overflow", func(t *testing.T) {
		d := NewDecoder([]byte{0x02, 0x00})
		d.keyValue(math.MaxUint64 - 1) // prev + 2 > 2^64-1
		assert.Equal(t, ErrCodeDeltaEncodingOverflow, protocolCode(t, d.Err()))
	})
	t.Run("delta overflow across a list", func(t *testing.T) {
		// vi64 deltas cover all of uint64: the first pair reaches type 2^64-1
		// (odd, length 0), and any further non-zero delta overflows.
		b := AppendVarint(nil, MaxVarint) // delta to type 2^64-1
		b = append(b, 0x00)               // odd type: length 0
		b = append(b, 0x01, 0x00)         // delta 1: overflow
		d := NewDecoder(b)
		assert.Nil(t, d.KeyValuesRest())
		assert.Equal(t, ErrCodeDeltaEncodingOverflow, protocolCode(t, d.Err()))
	})
	t.Run("length exceeds 2^16-1", func(t *testing.T) {
		b := AppendVarint([]byte{0x01}, MaxKeyValueLength+1)
		d := NewDecoder(b)
		assert.Nil(t, d.KeyValuesRest())
		assert.Equal(t, ErrCodeFieldLengthExceeded, protocolCode(t, d.Err()))
	})
	t.Run("max length accepted", func(t *testing.T) {
		b := AppendVarint([]byte{0x01}, MaxKeyValueLength)
		b = append(b, make([]byte, MaxKeyValueLength)...)
		d := NewDecoder(b)
		kvs := d.KeyValuesRest()
		require.NoError(t, d.Finish())
		assert.Len(t, kvs[0].Bytes, MaxKeyValueLength)
	})
	t.Run("truncated value", func(t *testing.T) {
		d := NewDecoder([]byte{0x01, 0x05, 'a'})
		assert.Nil(t, d.KeyValuesRest())
		assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)
	})
	t.Run("missing even value", func(t *testing.T) {
		d := NewDecoder([]byte{0x02})
		assert.Nil(t, d.KeyValuesRest())
		assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)
	})
	t.Run("length framing with bad inner pair", func(t *testing.T) {
		d := NewDecoder([]byte{0x02, 0x01, 0x05}) // 2 bytes of properties: odd type, length 5
		assert.Nil(t, d.KeyValuesLength())
		assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)
	})
}

// --- Track Namespace and Track Name ---

func TestNamespaceDecodeErrors(t *testing.T) {
	t.Run("33 fields", func(t *testing.T) {
		b := []byte{33}
		for range 33 {
			b = append(b, 0x01, 'a')
		}
		d := NewDecoder(b)
		assert.Nil(t, d.Namespace())
		requireCode(t, d.Err(), ErrCodeInvalidTrackNamespace)
	})
	t.Run("32 fields accepted", func(t *testing.T) {
		b := []byte{32}
		for range 32 {
			b = append(b, 0x01, 'a')
		}
		d := NewDecoder(b)
		assert.Len(t, d.Namespace(), 32)
		require.NoError(t, d.Finish())
	})
	t.Run("empty field", func(t *testing.T) {
		d := NewDecoder([]byte{0x02, 0x01, 'a', 0x00})
		assert.Nil(t, d.Namespace())
		requireCode(t, d.Err(), ErrCodeInvalidTrackNamespace)
	})
	t.Run("4096 bytes accepted", func(t *testing.T) {
		b := AppendVarint([]byte{0x01}, MaxFullTrackNameBytes)
		b = append(b, bytes.Repeat([]byte{'a'}, MaxFullTrackNameBytes)...)
		d := NewDecoder(b)
		got := d.Namespace()
		require.NoError(t, d.Finish())
		assert.Len(t, got[0], MaxFullTrackNameBytes)
	})
	t.Run("over 4096 across fields", func(t *testing.T) {
		b := AppendVarint([]byte{0x02}, 4000)
		b = append(b, bytes.Repeat([]byte{'a'}, 4000)...)
		b = AppendVarint(b, 97)
		b = append(b, bytes.Repeat([]byte{'b'}, 97)...)
		d := NewDecoder(b)
		assert.Nil(t, d.Namespace())
		requireCode(t, d.Err(), ErrCodeFieldLengthExceeded)
	})
	t.Run("huge field length rejected before reading", func(t *testing.T) {
		b := AppendVarint([]byte{0x01}, MaxVarint) // no data follows
		d := NewDecoder(b)
		assert.Nil(t, d.Namespace())
		requireCode(t, d.Err(), ErrCodeFieldLengthExceeded) // not a truncation error
	})
	t.Run("truncated field", func(t *testing.T) {
		d := NewDecoder([]byte{0x01, 0x05, 'a', 'b'})
		assert.Nil(t, d.Namespace())
		assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)
	})
	t.Run("truncated count", func(t *testing.T) {
		d := NewDecoder(nil)
		assert.Nil(t, d.Namespace())
		assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)
	})
}

func TestFullTrackNameDecodeErrors(t *testing.T) {
	t.Run("empty name", func(t *testing.T) {
		d := NewDecoder([]byte{0x01, 0x01, 'a', 0x00})
		d.FullTrackName()
		requireCode(t, d.Err(), ErrCodeProtocolViolation)
	})
	t.Run("missing name", func(t *testing.T) {
		d := NewDecoder([]byte{0x01, 0x01, 'a'})
		d.FullTrackName()
		assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)
	})
	t.Run("namespace plus name exactly 4096", func(t *testing.T) {
		f := FullTrackName{Namespace: Namespace{bytes.Repeat([]byte{'a'}, 4095)}, Name: []byte{'n'}}
		b, err := AppendFullTrackName(nil, f)
		require.NoError(t, err)
		d := NewDecoder(b)
		assert.True(t, d.FullTrackName().Equal(f))
		require.NoError(t, d.Finish())
	})
	t.Run("namespace plus name over 4096", func(t *testing.T) {
		b := AppendVarint([]byte{0x01}, 4095)
		b = append(b, bytes.Repeat([]byte{'a'}, 4095)...)
		b = append(b, 0x02, 'n', 'm')
		d := NewDecoder(b)
		assert.Equal(t, FullTrackName{}, d.FullTrackName())
		requireCode(t, d.Err(), ErrCodeFieldLengthExceeded)
	})
	t.Run("namespace error stops before name", func(t *testing.T) {
		d := NewDecoder([]byte{0x01, 0x00, 0x01, 'n'})
		assert.Equal(t, FullTrackName{}, d.FullTrackName())
		requireCode(t, d.Err(), ErrCodeInvalidTrackNamespace)
	})
}

func TestDecodedNamesOwnTheirBytes(t *testing.T) {
	in := []byte{0x02, 0x01, 'a', 0x01, 'b', 0x01, 'n'}
	d := NewDecoder(in)
	f := d.FullTrackName()
	require.NoError(t, d.Finish())

	for i := range in {
		in[i] = 'X' // the message buffer is reused
	}
	assert.Equal(t, "a/b#n", f.String(), "decoded name must not alias the buffer")

	f.Namespace[0] = append(f.Namespace[0], 'Z') // must not overwrite field 1
	assert.Equal(t, []byte("b"), f.Namespace[1])
}

// --- Reason Phrase ---

func TestReasonPhraseDecodeLimits(t *testing.T) {
	t.Run("1024 bytes accepted", func(t *testing.T) {
		b := AppendVarint(nil, MaxReasonPhraseBytes)
		b = append(b, bytes.Repeat([]byte{'r'}, MaxReasonPhraseBytes)...)
		d := NewDecoder(b)
		assert.Len(t, d.ReasonPhrase(), MaxReasonPhraseBytes)
		require.NoError(t, d.Finish())
	})
	t.Run("1025 bytes rejected", func(t *testing.T) {
		b := AppendVarint(nil, MaxReasonPhraseBytes+1)
		b = append(b, bytes.Repeat([]byte{'r'}, MaxReasonPhraseBytes+1)...)
		d := NewDecoder(b)
		assert.Empty(t, d.ReasonPhrase())
		requireCode(t, d.Err(), ErrCodeFieldLengthExceeded)
	})
	t.Run("huge length rejected before reading", func(t *testing.T) {
		d := NewDecoder(AppendVarint(nil, MaxVarint)) // no data follows
		assert.Empty(t, d.ReasonPhrase())
		requireCode(t, d.Err(), ErrCodeFieldLengthExceeded) // not a truncation error
	})
	t.Run("truncated", func(t *testing.T) {
		d := NewDecoder([]byte{0x05, 'a', 'b'})
		assert.Empty(t, d.ReasonPhrase())
		assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)
	})
	t.Run("invalid utf-8 accepted as-is", func(t *testing.T) {
		d := NewDecoder([]byte{0x02, 0xff, 0xfe})
		assert.Equal(t, "\xff\xfe", d.ReasonPhrase())
		require.NoError(t, d.Finish())
	})
}

func TestReasonPhraseOwnsItsBytes(t *testing.T) {
	in := []byte{0x03, 'a', 'b', 'c'}
	d := NewDecoder(in)
	s := d.ReasonPhrase()
	in[1] = 'X' // the message buffer is reused
	assert.Equal(t, "abc", s)
}

// --- Location ---

func TestLocationDecodeErrors(t *testing.T) {
	d := NewDecoder([]byte{0x05}) // group only
	assert.Equal(t, Location{}, d.Location())
	assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)

	d = NewDecoder(nil)
	assert.Equal(t, Location{}, d.Location())
	assert.ErrorIs(t, d.Err(), io.ErrUnexpectedEOF)
}
