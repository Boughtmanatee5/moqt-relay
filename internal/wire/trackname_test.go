package wire

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func ns(fields ...string) Namespace {
	out := make(Namespace, len(fields))
	for i, f := range fields {
		out[i] = []byte(f)
	}
	return out
}

func ftn(name string, fields ...string) FullTrackName {
	return FullTrackName{Namespace: ns(fields...), Name: []byte(name)}
}

func requireCode(t *testing.T, err error, want SessionErrorCode) {
	t.Helper()
	pe, ok := errors.AsType[*ProtocolError](err)
	require.True(t, ok, "want *ProtocolError, got %T: %v", err, err)
	assert.Equal(t, want, pe.Code)
}

func TestFullTrackNameEncoding(t *testing.T) {
	tests := []struct {
		name string
		f    FullTrackName
		wire []byte
	}{
		{"one field", ftn("video", "bbb"),
			[]byte{0x01, 0x03, 'b', 'b', 'b', 0x05, 'v', 'i', 'd', 'e', 'o'}},
		{"empty namespace", ftn("x"),
			[]byte{0x00, 0x01, 'x'}},
		{"two fields", ftn("catalog", "live", "bbb"),
			[]byte{0x02, 0x04, 'l', 'i', 'v', 'e', 0x03, 'b', 'b', 'b', 0x07, 'c', 'a', 't', 'a', 'l', 'o', 'g'}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := AppendFullTrackName(nil, tc.f)
			require.NoError(t, err)
			assert.Equal(t, tc.wire, got)

			d := NewDecoder(tc.wire)
			dec := d.FullTrackName()
			require.NoError(t, d.Finish())
			assert.True(t, dec.Equal(tc.f), "decoded %s, want %s", dec, tc.f)
			assert.Equal(t, Key(tc.wire), dec.Key(), "Key is the canonical encoding")
		})
	}
}

func TestNamespaceEncoding(t *testing.T) {
	got, err := AppendNamespace(nil, ns("live", "bbb"))
	require.NoError(t, err)
	assert.Equal(t, []byte{0x02, 0x04, 'l', 'i', 'v', 'e', 0x03, 'b', 'b', 'b'}, got)

	d := NewDecoder(got)
	assert.True(t, d.Namespace().Equal(ns("live", "bbb")))
	require.NoError(t, d.Finish())

	empty, err := AppendNamespace(nil, Namespace{})
	require.NoError(t, err)
	assert.Equal(t, []byte{0x00}, empty)
}

func TestKeyIsUnambiguous(t *testing.T) {
	// A "/"-joined string would make these equal.
	assert.NotEqual(t, ns("a/b").Key(), ns("a", "b").Key())
	// Splitting bytes differently between namespace and name.
	assert.NotEqual(t, ftn("bc", "a").Key(), ftn("c", "ab").Key())
	// Byte-exact: no case folding.
	assert.NotEqual(t, ftn("Video", "bbb").Key(), ftn("video", "bbb").Key())
	// Equal names, equal keys.
	assert.Equal(t, ftn("video", "live", "bbb").Key(), ftn("video", "live", "bbb").Key())

	m := map[Key]int{ftn("video", "bbb").Key(): 1}
	assert.Equal(t, 1, m[ftn("video", "bbb").Key()])
}

func TestHasPrefix(t *testing.T) {
	full := ns("foo", "bar", "x")
	tests := []struct {
		prefix Namespace
		want   bool
	}{
		{ns(), true}, // empty prefix matches everything (T§4.2)
		{ns("foo"), true},
		{ns("foo", "bar"), true},
		{ns("foo", "bar", "x"), true},
		{ns("foob"), false}, // whole fields only (T§2.4.2)
		{ns("fo"), false},
		{ns("bar"), false},
		{ns("foo", "bar", "x", "y"), false}, // longer than ns
	}
	for _, tc := range tests {
		assert.Equal(t, tc.want, full.HasPrefix(tc.prefix), "prefix %s", tc.prefix)
	}
	assert.True(t, ns().HasPrefix(ns()))
}

func TestEqual(t *testing.T) {
	assert.True(t, ns("a", "b").Equal(ns("a", "b")))
	assert.False(t, ns("a", "b").Equal(ns("a")))
	assert.False(t, ns("a").Equal(ns("a", "b")))
	assert.True(t, ftn("n", "a").Equal(ftn("n", "a")))
	assert.False(t, ftn("n", "a").Equal(ftn("m", "a")))
}

func TestReserved(t *testing.T) {
	assert.True(t, ns(".").Reserved())
	assert.True(t, ns(".", "x").Reserved())
	assert.False(t, ns(".session").Reserved(), "only a field that is exactly '.'")
	assert.False(t, ns("x", ".").Reserved(), "only the first field")
	assert.False(t, ns().Reserved())
}

func TestString(t *testing.T) {
	assert.Equal(t, "live/bbb#video", ftn("video", "live", "bbb").String())
	assert.Equal(t, `a\x2fb/c`, ns("a/b", "c").String(), "a slash inside a field is escaped")
	assert.Equal(t, `\x00\xff`, ns("\x00\xff").String())
	assert.Equal(t, "#x", ftn("x").String())
}

func TestValidateAndAppendErrors(t *testing.T) {
	prefix := []byte{0xAA}
	tests := []struct {
		name string
		f    FullTrackName
		code SessionErrorCode
	}{
		{"33 fields", FullTrackName{Namespace: make(Namespace, 33), Name: []byte("n")}, ErrCodeInvalidTrackNamespace},
		{"empty field", ftn("n", "a", ""), ErrCodeInvalidTrackNamespace},
		{"empty name", ftn("", "a"), ErrCodeProtocolViolation},
		{"namespace over 4096", FullTrackName{Namespace: Namespace{make([]byte, 4097)}, Name: []byte("n")}, ErrCodeFieldLengthExceeded},
		{"total over 4096", FullTrackName{Namespace: Namespace{make([]byte, 4000)}, Name: make([]byte, 97)}, ErrCodeFieldLengthExceeded},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			requireCode(t, tc.f.Validate(), tc.code)
			out, err := AppendFullTrackName(prefix, tc.f)
			requireCode(t, err, tc.code)
			assert.Equal(t, prefix, out, "buffer unchanged on error")
		})
	}

	out, err := AppendNamespace(prefix, ns("a", ""))
	requireCode(t, err, ErrCodeInvalidTrackNamespace)
	assert.Equal(t, prefix, out)
}

func FuzzFullTrackName(f *testing.F) {
	f.Add([]byte{0x01, 0x03, 'b', 'b', 'b', 0x05, 'v', 'i', 'd', 'e', 'o'})
	f.Add([]byte{0x00, 0x01, 'x'})
	f.Add([]byte{0x80, 0x01, 0x80, 0x01, 'a', 0x01, 'n'}) // non-minimal vi64s
	f.Fuzz(func(t *testing.T, in []byte) {
		d := NewDecoder(in)
		got := d.FullTrackName() // must never panic
		if d.Err() != nil {
			return
		}
		require.NoError(t, got.Validate(), "anything decoded must be valid")

		out, err := AppendFullTrackName(nil, got)
		require.NoError(t, err)
		d2 := NewDecoder(out)
		again := d2.FullTrackName()
		require.NoError(t, d2.Finish())
		assert.True(t, again.Equal(got))
		assert.Equal(t, got.Key(), again.Key())
		assert.Equal(t, Key(out), got.Key())
		assert.False(t, strings.Contains(got.String(), "\x00"), "String escapes control bytes")
	})
}
