package wire

import (
	"bytes"
	"io"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseVarint(t *testing.T) {
	tests := []struct {
		name    string
		in      []byte
		want    uint64
		n       int
		minimal bool
	}{
		// T§8.1 Table 4 examples
		{"table4 0x25", []byte{0x25}, 37, 1, true},
		{"table4 0x8025 (non-minimal 37)", []byte{0x80, 0x25}, 37, 2, false},
		{"table4 0xbbbd", []byte{0xbb, 0xbd}, 15293, 2, true},
		{"table4 0xed7f3e7d", []byte{0xed, 0x7f, 0x3e, 0x7d}, 226442877, 4, true},
		{"table4 0xfaa1a0e403d8", []byte{0xfa, 0xa1, 0xa0, 0xe4, 0x03, 0xd8}, 2893212287960, 6, true},
		{"table4 0xfc8998abc66bc0", []byte{0xfc, 0x89, 0x98, 0xab, 0xc6, 0x6b, 0xc0}, 151288809941952, 7, true},
		{"table4 0xfefa318fa8e3ca11", []byte{0xfe, 0xfa, 0x31, 0x8f, 0xa8, 0xe3, 0xca, 0x11}, 70423237261249041, 8, true},
		{"table4 0xffffffffffffffffff", bytes.Repeat([]byte{0xff}, 9), math.MaxUint64, 9, true},
		// T§8.1: "0 can be encoded as 0x00, 0x8000, 0xc00000, or any longer form"
		{"zero", []byte{0x00}, 0, 1, true},
		{"zero 2 bytes", []byte{0x80, 0x00}, 0, 2, false},
		{"zero 3 bytes", []byte{0xc0, 0x00, 0x00}, 0, 3, false},
		{"zero 9 bytes", append([]byte{0xff}, make([]byte, 8)...), 0, 9, false},
		// Edges of each length (Table 3)
		{"max 1 byte", []byte{0x7f}, 127, 1, true},
		{"min 2 bytes", []byte{0x80, 0x80}, 128, 2, true},
		{"max 2 bytes", []byte{0xbf, 0xff}, 16383, 2, true},
		{"min 3 bytes", []byte{0xc0, 0x40, 0x00}, 16384, 3, true},
		{"max 8 bytes", append([]byte{0xfe}, bytes.Repeat([]byte{0xff}, 7)...), 1<<56 - 1, 8, true},
		{"min 9 bytes", []byte{0xff, 0x01, 0, 0, 0, 0, 0, 0, 0}, 1 << 56, 9, true},
		{"trailing bytes ignored", []byte{0x25, 0xaa}, 37, 1, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			v, n, err := ParseVarint(tc.in)
			require.NoError(t, err)
			assert.Equal(t, tc.want, v)
			assert.Equal(t, tc.n, n)
			assert.Equal(t, tc.minimal, IsMinimal(v, n))

			rv, err := ReadVarint(bytes.NewReader(tc.in))
			require.NoError(t, err)
			assert.Equal(t, tc.want, rv, "ReadVarint and ParseVarint must agree")

			if tc.minimal {
				assert.Equal(t, tc.in[:n], AppendVarint(nil, v), "minimal encodings round-trip byte for byte")
			}
		})
	}
}

func TestNotQUICVarint(t *testing.T) {
	// In QUIC (RFC 9000), 0x40 0x25 is a 2-byte 37. In MOQT-23 vi64, 0x40 is
	// a complete 1-byte value: 64.
	v, n, err := ParseVarint([]byte{0x40, 0x25})
	require.NoError(t, err)
	assert.Equal(t, uint64(64), v)
	assert.Equal(t, 1, n)
}

func TestVarintLen(t *testing.T) {
	tests := []struct {
		v uint64
		n int
	}{
		{0, 1}, {127, 1}, {128, 2}, {16383, 2}, {16384, 3},
		{1<<21 - 1, 3}, {1 << 21, 4}, {1<<28 - 1, 4}, {1 << 28, 5},
		{1<<35 - 1, 5}, {1 << 35, 6}, {1<<42 - 1, 6}, {1 << 42, 7},
		{1<<49 - 1, 7}, {1 << 49, 8}, {1<<56 - 1, 8}, {1 << 56, 9},
		{math.MaxUint64, 9},
	}
	for _, tc := range tests {
		assert.Equal(t, tc.n, VarintLen(tc.v), "VarintLen(%d)", tc.v)
		b := AppendVarint(nil, tc.v)
		assert.Len(t, b, tc.n, "AppendVarint(%d)", tc.v)
		got, n, err := ParseVarint(b)
		require.NoError(t, err)
		assert.Equal(t, tc.v, got)
		assert.Equal(t, tc.n, n)
	}
}

func TestAppendVarintAppends(t *testing.T) {
	b := AppendVarint([]byte{0xaa}, 15293)
	assert.Equal(t, []byte{0xaa, 0xbb, 0xbd}, b, "prefix must not touch earlier bytes")
}

func TestParseVarintErrors(t *testing.T) {
	_, _, err := ParseVarint(nil)
	assert.ErrorIs(t, err, io.EOF)

	_, _, err = ParseVarint([]byte{0xed, 0x7f}) // 4-byte vi64, 2 bytes present
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)

	_, _, err = ParseVarint(bytes.Repeat([]byte{0xff}, 8)) // 9-byte vi64, 8 present
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestReadVarintEOF(t *testing.T) {
	_, err := ReadVarint(bytes.NewReader(nil))
	assert.ErrorIs(t, err, io.EOF, "clean end of stream")

	_, err = ReadVarint(bytes.NewReader([]byte{0xbb})) // 2-byte vi64, 1 byte present
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF, "truncated varint")

	_, err = ReadVarint(bytes.NewReader([]byte{0xff, 0x01, 0x02})) // 9-byte vi64, 3 present
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF, "truncated varint")
}

func FuzzVarintRoundTrip(f *testing.F) {
	f.Add([]byte{0x25})
	f.Add([]byte{0x80, 0x25})
	f.Add([]byte{0xfe, 0xfa, 0x31, 0x8f, 0xa8, 0xe3, 0xca, 0x11})
	f.Add(bytes.Repeat([]byte{0xff}, 9))
	f.Fuzz(func(t *testing.T, in []byte) {
		v, n, err := ParseVarint(in)
		if err != nil {
			return
		}
		rv, rerr := ReadVarint(bytes.NewReader(in))
		require.NoError(t, rerr)
		require.Equal(t, v, rv, "ReadVarint and ParseVarint must agree")

		out := AppendVarint(nil, v)
		v2, n2, err := ParseVarint(out)
		require.NoError(t, err)
		assert.Equal(t, v, v2)
		assert.LessOrEqual(t, n2, n, "re-encoding is never longer")
		if IsMinimal(v, n) {
			assert.Equal(t, in[:n], out) // a minimal encoding round-trips byte for byte
		}
	})
}
