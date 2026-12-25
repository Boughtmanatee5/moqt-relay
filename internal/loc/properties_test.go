package loc

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// encodePairs encodes pairs, failing the test on error.
func encodePairs(t *testing.T, pairs wire.KeyValues) []byte {
	t.Helper()
	encoded, err := wire.AppendKeyValues(nil, pairs)
	require.NoError(t, err)
	return encoded
}

// The contents of IMMUTABLE_PROPERTIES are read along with the rest.
func TestDecodePairsFlattensImmutable(t *testing.T) {
	inner := encodePairs(t, wire.KeyValues{{Type: PropTimestamp, Value: 7}})
	encoded := encodePairs(t, wire.KeyValues{{Type: PropVideoFrameMarking, Bytes: []byte{0xC0}}, {Type: wire.PropImmutableProperties, Bytes: inner}})
	pairs, err := decodePairs(encoded)
	require.NoError(t, err)
	assert.Equal(t, wire.KeyValues{{Type: PropVideoFrameMarking, Bytes: []byte{0xC0}}, {Type: PropTimestamp, Value: 7}}, pairs)
}

func TestDecodePairsErrors(t *testing.T) {
	inner := encodePairs(t, wire.KeyValues{{Type: PropTimestamp, Value: 7}})
	for _, tc := range []struct {
		name    string
		encoded []byte
	}{
		{"truncated", []byte{0x10}},
		{"two containers", encodePairs(t, wire.KeyValues{{Type: wire.PropImmutableProperties, Bytes: inner}, {Type: wire.PropImmutableProperties, Bytes: inner}})},
		{"malformed container", encodePairs(t, wire.KeyValues{{Type: wire.PropImmutableProperties, Bytes: []byte{0x10}}})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := decodePairs(tc.encoded)
			assert.Error(t, err)
		})
	}
}
