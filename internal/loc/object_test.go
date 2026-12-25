package loc

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

func TestObjectPropertiesRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name  string
		props ObjectProperties
	}{
		{"none", ObjectProperties{}},
		{"timestamp", ObjectProperties{Timestamp: 1_798_065_255_123_456, HasTimestamp: true}},
		{"timestamp zero", ObjectProperties{HasTimestamp: true}},
		{"marking", ObjectProperties{FrameMarking: &FrameMarking{Start: true, End: true, Independent: true}}},
		{"both", ObjectProperties{Timestamp: 41_666, HasTimestamp: true, FrameMarking: &FrameMarking{Start: true, End: true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := AppendObjectProperties(nil, tc.props)
			require.NoError(t, err)
			parsed, err := ParseObjectProperties(encoded)
			require.NoError(t, err)
			assert.Equal(t, tc.props, parsed)
		})
	}
}

// The exact encoding: frame marking (0x09) first, then TIMESTAMP as a delta
// of 0x07 from it.
func TestAppendObjectPropertiesEncoding(t *testing.T) {
	encoded, err := AppendObjectProperties([]byte{0xAA}, ObjectProperties{Timestamp: 5, HasTimestamp: true,
		FrameMarking: &FrameMarking{Start: true, End: true, Independent: true}})
	require.NoError(t, err)
	assert.Equal(t, []byte{0xAA, 0x09, 0x01, 0xE0, 0x07, 0x05}, encoded)

	_, err = AppendObjectProperties(nil, ObjectProperties{FrameMarking: &FrameMarking{TemporalID: 9}})
	assert.Error(t, err)
}

// Other properties are ignored; LOC properties inside IMMUTABLE_PROPERTIES
// count.
func TestParseObjectPropertiesOthersAndImmutable(t *testing.T) {
	inner := encodePairs(t, wire.KeyValues{{Type: PropTimestamp, Value: 99}})
	encoded := encodePairs(t, wire.KeyValues{
		{Type: wire.PropObjectDeliveryTimeout, Value: 500},
		{Type: PropVideoFrameMarking, Bytes: []byte{0xC0}},
		{Type: wire.PropImmutableProperties, Bytes: inner},
		{Type: 0x7B, Bytes: []byte("msf")},
	})
	parsed, err := ParseObjectProperties(encoded)
	require.NoError(t, err)
	assert.Equal(t, ObjectProperties{Timestamp: 99, HasTimestamp: true, FrameMarking: &FrameMarking{Start: true, End: true}}, parsed)
}

func TestParseObjectPropertiesErrors(t *testing.T) {
	inner := encodePairs(t, wire.KeyValues{{Type: PropTimestamp, Value: 2}})
	for _, tc := range []struct {
		name    string
		encoded []byte
	}{
		{"repeated timestamp", encodePairs(t, wire.KeyValues{{Type: PropTimestamp, Value: 1}, {Type: PropTimestamp, Value: 2}})},
		{"timestamp also in the container", encodePairs(t, wire.KeyValues{{Type: wire.PropImmutableProperties, Bytes: inner}, {Type: PropTimestamp, Value: 1}})},
		{"repeated marking", encodePairs(t, wire.KeyValues{{Type: PropVideoFrameMarking, Bytes: []byte{0xC0}}, {Type: PropVideoFrameMarking, Bytes: []byte{0xC0}}})},
		{"long-form marking", encodePairs(t, wire.KeyValues{{Type: PropVideoFrameMarking, Bytes: []byte{0xC0, 0x01}}})},
		{"truncated", []byte{0x10}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseObjectProperties(tc.encoded)
			assert.Error(t, err)
		})
	}
}

func FuzzObjectPropertiesRoundTrip(f *testing.F) {
	f.Add(uint64(1_798_065_255_123_456), true, true, byte(0xE0))
	f.Add(uint64(0), false, false, byte(0))
	f.Fuzz(func(t *testing.T, timestamp uint64, hasTimestamp, hasMarking bool, marking byte) {
		props := ObjectProperties{HasTimestamp: hasTimestamp}
		if hasTimestamp {
			props.Timestamp = timestamp
		}
		if hasMarking {
			parsedMarking, err := parseFrameMarking([]byte{marking})
			require.NoError(t, err)
			props.FrameMarking = &parsedMarking
		}
		encoded, err := AppendObjectProperties(nil, props)
		require.NoError(t, err)
		parsed, err := ParseObjectProperties(encoded)
		require.NoError(t, err)
		assert.Equal(t, props, parsed)
		if hasMarking {
			reencoded, err := parsed.FrameMarking.encode()
			require.NoError(t, err)
			assert.Equal(t, []byte{marking}, reencoded)
		}
	})
}
