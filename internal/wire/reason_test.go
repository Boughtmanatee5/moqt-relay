package wire

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReasonPhraseEncoding(t *testing.T) {
	tests := []struct {
		name string
		s    string
		wire []byte
	}{
		{"ascii", "bad filter", append([]byte{0x0a}, "bad filter"...)},
		{"empty", "", []byte{0x00}},
		{"utf-8", "café", append([]byte{0x05}, "café"...)}, // é is 2 bytes
		{"length needs 2-byte vi64", strings.Repeat("x", 200),
			append([]byte{0x80, 0xc8}, strings.Repeat("x", 200)...)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.wire, AppendReasonPhrase(nil, tc.s))
			d := NewDecoder(tc.wire)
			assert.Equal(t, tc.s, d.ReasonPhrase())
			require.NoError(t, d.Finish())
		})
	}
}

func TestAppendReasonPhraseTruncates(t *testing.T) {
	t.Run("ascii cut at 1024", func(t *testing.T) {
		b := AppendReasonPhrase(nil, strings.Repeat("a", 2000))
		d := NewDecoder(b)
		got := d.ReasonPhrase()
		require.NoError(t, d.Finish())
		assert.Len(t, got, MaxReasonPhraseBytes)
	})
	t.Run("never splits a rune", func(t *testing.T) {
		// 1023 ASCII bytes then a 3-byte rune straddling the limit.
		s := strings.Repeat("a", 1023) + "€" + "tail"
		b := AppendReasonPhrase(nil, s)
		d := NewDecoder(b)
		got := d.ReasonPhrase()
		require.NoError(t, d.Finish())
		assert.Equal(t, strings.Repeat("a", 1023), got, "the straddling rune is dropped whole")
		assert.True(t, utf8.ValidString(got))
	})
	t.Run("rune ending exactly at the limit is kept", func(t *testing.T) {
		s := strings.Repeat("a", 1021) + "€" + "tail" // € occupies bytes 1021..1023
		got := truncateUTF8(s, MaxReasonPhraseBytes)
		assert.Equal(t, strings.Repeat("a", 1021)+"€", got)
	})
}

func FuzzReasonPhrase(f *testing.F) {
	f.Add([]byte{0x0a, 'b', 'a', 'd', ' ', 'f', 'i', 'l', 't', 'e', 'r'})
	f.Add([]byte{0x00})
	f.Add([]byte{0x80, 0x02, 0xff, 0xfe}) // non-minimal length, invalid UTF-8
	f.Fuzz(func(t *testing.T, in []byte) {
		d := NewDecoder(in)
		s := d.ReasonPhrase() // must never panic
		if d.Err() != nil {
			return
		}
		require.LessOrEqual(t, len(s), MaxReasonPhraseBytes)
		d2 := NewDecoder(AppendReasonPhrase(nil, s))
		assert.Equal(t, s, d2.ReasonPhrase(), "anything decoded fits without truncation")
		require.NoError(t, d2.Finish())
	})
}
