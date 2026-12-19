package wire

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGoawayEncoding(t *testing.T) {
	tests := []struct {
		name string
		m    *Goaway
		body []byte
	}{
		{"reuse current URI, 5 s", &Goaway{Timeout: 5000}, []byte{0x00, 0x93, 0x88}}, // vi64 5000 = 0x1388
		{"new URI, no timeout", &Goaway{NewSessionURI: "https://b/moq"},
			append(append([]byte{0x0d}, "https://b/moq"...), 0x00)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.m.AppendBody(nil)
			require.NoError(t, err)
			assert.Equal(t, tc.body, got)

			m, err := DecodeGoaway(tc.body)
			require.NoError(t, err)
			assert.Equal(t, tc.m, m)
		})
	}
}

func TestGoawayURILimit(t *testing.T) {
	ok := &Goaway{NewSessionURI: strings.Repeat("u", MaxNewSessionURIBytes)}
	b, err := ok.AppendBody(nil)
	require.NoError(t, err)
	m, err := DecodeGoaway(b)
	require.NoError(t, err)
	assert.Len(t, m.NewSessionURI, MaxNewSessionURIBytes)

	tooLong := &Goaway{NewSessionURI: strings.Repeat("u", MaxNewSessionURIBytes+1)}
	_, err = tooLong.AppendBody(nil)
	assert.Error(t, err, "encoder refuses")

	b = AppendVarint(nil, MaxNewSessionURIBytes+1)
	b = append(b, strings.Repeat("u", MaxNewSessionURIBytes+1)...)
	b = append(b, 0x00)
	_, err = DecodeGoaway(b)
	requireCode(t, err, ErrCodeFieldLengthExceeded)

	_, err = DecodeGoaway(AppendVarint(nil, MaxVarint)) // huge length, no data
	requireCode(t, err, ErrCodeFieldLengthExceeded)
}

func TestGoawayMalformed(t *testing.T) {
	_, err := DecodeGoaway([]byte{0x00}) // missing Timeout
	requireCode(t, err, ErrCodeMalformedMessage)
	_, err = DecodeGoaway([]byte{0x00, 0x00, 0x00}) // trailing byte
	requireCode(t, err, ErrCodeMalformedMessage)
}

func FuzzGoaway(f *testing.F) {
	f.Add([]byte{0x00, 0x93, 0x88})
	f.Fuzz(func(t *testing.T, in []byte) {
		m, err := DecodeGoaway(in) // must never panic
		if err != nil {
			return
		}
		b, err := m.AppendBody(nil)
		require.NoError(t, err)
		again, err := DecodeGoaway(b)
		require.NoError(t, err)
		assert.Equal(t, m, again)
	})
}
