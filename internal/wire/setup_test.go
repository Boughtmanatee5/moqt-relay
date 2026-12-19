package wire

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The relay's SETUP: MOQT_IMPLEMENTATION "moqt-relay", MAX_CONTROL_MESSAGE_SIZE 65536.
var (
	relaySetup = &Setup{Implementation: "moqt-relay", MaxControlMessageSize: 65536}
	relayBody  = []byte{
		0x07, 0x0a, 'm', 'o', 'q', 't', '-', 'r', 'e', 'l', 'a', 'y', // delta 7 (0x07, odd), len 10
		0x02, 0x03, 0xc1, 0x00, 0x00, // delta 2 (0x09, odd), len 3, vi64 65536
	}
)

func TestSetupEncoding(t *testing.T) {
	got, err := relaySetup.AppendBody(nil)
	require.NoError(t, err)
	assert.Equal(t, relayBody, got)

	s, err := DecodeSetup(relayBody)
	require.NoError(t, err)
	assert.Equal(t, "moqt-relay", s.Implementation)
	assert.Equal(t, uint64(65536), s.MaxControlMessageSize)
	assert.False(t, s.HasPath)
	assert.Empty(t, s.Unknown)
}

func TestSetupDefaults(t *testing.T) {
	s, err := DecodeSetup(nil) // empty SETUP: every option at its default
	require.NoError(t, err)
	assert.Equal(t, uint64(DefaultMaxControlMessageSize), s.MaxControlMessageSize)
	assert.Zero(t, s.MaxFilterRanges)
	assert.Zero(t, s.MaxRequestUpdates)

	// Defaults are omitted on the wire.
	b, err := (&Setup{MaxControlMessageSize: DefaultMaxControlMessageSize}).AppendBody(nil)
	require.NoError(t, err)
	assert.Empty(t, b)
}

func TestSetupAllOptionsRoundTrip(t *testing.T) {
	in := &Setup{
		Path: []byte("/moq"), HasPath: true,
		Authority: []byte("relay.example:4443"), HasAuthority: true,
		AuthTokens:            [][]byte{{0x01, 0x02}, {0x03}},
		MaxAuthTokenCacheSize: 4096,
		MaxFilterRanges:       8,
		Implementation:        "moqt-relay/0.1",
		MaxRequestUpdates:     2,
		MaxControlMessageSize: 1 << 20,
	}
	b, err := in.AppendBody(nil)
	require.NoError(t, err)
	out, err := DecodeSetup(b)
	require.NoError(t, err)
	assert.Equal(t, in, out)
}

func TestSetupUnknownAndRepeats(t *testing.T) {
	kvs := KeyValues{
		{Type: OptImplementation, Bytes: []byte("first")},
		{Type: OptImplementation, Bytes: []byte("second")}, // repeat of a known option: ignored
		{Type: OptMaxRequestUpdates, Value: 3},
		{Type: OptMaxRequestUpdates, Value: 9}, // ignored
		{Type: 0x9D, Bytes: []byte("grease")},  // unknown (grease), kept
		{Type: 0x9D, Bytes: []byte("again")},   // unknown repeats are allowed
		{Type: 0x200, Value: 7},                // unknown even type
	}
	b, err := AppendKeyValues(nil, kvs)
	require.NoError(t, err)
	s, err := DecodeSetup(b)
	require.NoError(t, err)
	assert.Equal(t, "first", s.Implementation, "first value wins")
	assert.Equal(t, uint64(3), s.MaxRequestUpdates)
	require.Len(t, s.Unknown, 3)
	assert.Equal(t, []byte("again"), s.Unknown[1].Bytes)
}

func TestSetupAuthTokensRepeat(t *testing.T) {
	b, err := AppendKeyValues(nil, KeyValues{
		{Type: OptAuthorizationToken, Bytes: []byte{0xaa}},
		{Type: OptAuthorizationToken, Bytes: []byte{0xbb}},
	})
	require.NoError(t, err)
	s, err := DecodeSetup(b)
	require.NoError(t, err)
	assert.Equal(t, [][]byte{{0xaa}, {0xbb}}, s.AuthTokens, "AUTHORIZATION_TOKEN may repeat")
}

func TestSetupMaxControlMessageSize(t *testing.T) {
	setup := func(value []byte) []byte {
		b, err := AppendKeyValues(nil, KeyValues{{Type: OptMaxControlMessageSize, Bytes: value}})
		require.NoError(t, err)
		return b
	}
	t.Run("minimum accepted", func(t *testing.T) {
		s, err := DecodeSetup(setup(AppendVarint(nil, 65535)))
		require.NoError(t, err)
		assert.Equal(t, uint64(65535), s.MaxControlMessageSize)
	})
	t.Run("below minimum", func(t *testing.T) {
		_, err := DecodeSetup(setup(AppendVarint(nil, 65534)))
		requireCode(t, err, ErrCodeProtocolViolation)
	})
	t.Run("not a single varint", func(t *testing.T) {
		_, err := DecodeSetup(setup(append(AppendVarint(nil, 70000), 0x00)))
		requireCode(t, err, ErrCodeMalformedKeyValue)
	})
	t.Run("empty value", func(t *testing.T) {
		_, err := DecodeSetup(setup(nil))
		requireCode(t, err, ErrCodeMalformedKeyValue)
	})
	t.Run("encoder rejects below minimum", func(t *testing.T) {
		_, err := (&Setup{MaxControlMessageSize: 1000}).AppendBody(nil)
		assert.Error(t, err)
	})
}

func TestSetupMalformed(t *testing.T) {
	_, err := DecodeSetup([]byte{0x07, 0x05, 'a'}) // option value truncated
	requireCode(t, err, ErrCodeMalformedMessage)
}

func TestSetupOwnsItsBytes(t *testing.T) {
	body := append([]byte{}, relayBody...)
	s, err := DecodeSetup(body)
	require.NoError(t, err)
	for i := range body {
		body[i] = 0
	}
	assert.Equal(t, "moqt-relay", s.Implementation)
}

func FuzzSetup(f *testing.F) {
	f.Add(relayBody)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, in []byte) {
		s, err := DecodeSetup(in) // must never panic
		if err != nil {
			return
		}
		require.GreaterOrEqual(t, s.MaxControlMessageSize, uint64(DefaultMaxControlMessageSize))
		b, err := s.AppendBody(nil)
		require.NoError(t, err)
		again, err := DecodeSetup(b)
		require.NoError(t, err)
		assert.Equal(t, s.Implementation, again.Implementation)
		assert.Equal(t, s.MaxControlMessageSize, again.MaxControlMessageSize)
		assert.Equal(t, s.MaxRequestUpdates, again.MaxRequestUpdates)
		assert.Equal(t, s.HasPath, again.HasPath)
	})
}
