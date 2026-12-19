// Package wire encodes and decodes MOQT wire primitives (draft-ietf-moq-transport-23).
package wire

import (
	"encoding/binary"
	"io"
	"math"
	"math/bits"
)

// MOQT variable-length integers ("vi64", T§8.1) are NOT QUIC varints.
// The number of leading 1 bits in the first byte gives the length:
//
//	0xxxxxxx                       1 byte,   7 value bits
//	10xxxxxx +1 byte               2 bytes, 14 value bits
//	110xxxxx +2 bytes              3 bytes, 21 value bits
//	...
//	11111110 +7 bytes              8 bytes, 56 value bits
//	11111111 +8 bytes              9 bytes, 64 value bits
//
// Value bits are big-endian. Every uint64 fits, and non-minimal encodings
// are valid (T§8.1).

// MaxVarint is the largest value a vi64 can encode: every uint64 (T§8.1).
const MaxVarint = math.MaxUint64

// VarintLen returns the number of bytes AppendVarint will write for v.
func VarintLen(v uint64) int {
	for n := 1; n < 9; n++ {
		if v < 1<<(7*n) {
			return n
		}
	}
	return 9
}

// AppendVarint appends v as a minimal-length vi64.
func AppendVarint(b []byte, v uint64) []byte {
	n := VarintLen(v)
	if n == 9 {
		b = append(b, 0xFF)
		return binary.BigEndian.AppendUint64(b, v)
	}
	start := len(b)
	for i := n - 1; i >= 0; i-- {
		b = append(b, byte(v>>(8*i)))
	}
	// v fits in 7n bits, so the top n bits of the first byte are free for
	// the prefix: n-1 ones followed by a zero.
	b[start] |= byte(0xFF << (9 - n))
	return b
}

// varintLenFromFirst returns the encoded length given the first byte.
func varintLenFromFirst(first byte) int {
	return bits.LeadingZeros8(^first) + 1 // leading ones + 1; 0xFF gives 9
}

// ParseVarint decodes a vi64 from the start of b, returning the value and
// the number of bytes consumed. Errors: io.EOF if b is empty,
// io.ErrUnexpectedEOF if b is truncated.
func ParseVarint(b []byte) (v uint64, n int, err error) {
	if len(b) == 0 {
		return 0, 0, io.EOF
	}
	n = varintLenFromFirst(b[0])
	if len(b) < n {
		return 0, 0, io.ErrUnexpectedEOF
	}
	if n < 9 {
		v = uint64(b[0] & (0xFF >> n))
	}
	for _, c := range b[1:n] {
		v = v<<8 | uint64(c)
	}
	return v, n, nil
}

// ReadVarint reads one vi64 from a stream. It returns io.EOF only if the
// stream ended cleanly before the first byte, and io.ErrUnexpectedEOF if it
// ended partway through. Data streams use this to tell "no more objects"
// apart from "truncated object header".
func ReadVarint(r io.ByteReader) (uint64, error) {
	first, err := r.ReadByte()
	if err != nil {
		return 0, err
	}
	n := varintLenFromFirst(first)
	var v uint64
	if n < 9 {
		v = uint64(first & (0xFF >> n))
	}
	for i := 1; i < n; i++ {
		c, err := r.ReadByte()
		if err == io.EOF {
			return 0, io.ErrUnexpectedEOF
		}
		if err != nil {
			return 0, err
		}
		v = v<<8 | uint64(c)
	}
	return v, nil
}

// IsMinimal reports whether v was encoded in the fewest bytes possible.
// -23 allows longer encodings (T§8.1); this is for tests and diagnostics.
func IsMinimal(v uint64, n int) bool { return VarintLen(v) == n }
