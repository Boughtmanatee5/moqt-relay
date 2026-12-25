package loc

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

func TestTrackPropertiesRoundTrip(t *testing.T) {
	avcC := []byte{0x01, 0x64, 0x00, 0x28, 0xFF, 0xE1}
	for _, tc := range []struct {
		name  string
		props TrackProperties
	}{
		{"none", TrackProperties{}},
		{"video", TrackProperties{VideoConfig: avcC}},
		{"audio", TrackProperties{AudioConfig: []byte{0x11, 0x90}}},
		{"timescale", TrackProperties{Timescale: 90_000, HasTimescale: true}},
		{"empty config", TrackProperties{VideoConfig: []byte{}}},
		{"all", TrackProperties{Timescale: 1_000_000, HasTimescale: true, VideoConfig: avcC, AudioConfig: []byte{0x11, 0x90}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := AppendTrackProperties(nil, tc.props)
			require.NoError(t, err)
			parsed, err := ParseTrackProperties(encoded)
			require.NoError(t, err)
			assert.Equal(t, tc.props, parsed)
		})
	}
}

// Parsed configs don't alias the encoded bytes.
func TestParseTrackPropertiesCopies(t *testing.T) {
	encoded, err := AppendTrackProperties(nil, TrackProperties{AudioConfig: []byte{0x11, 0x90}})
	require.NoError(t, err)
	parsed, err := ParseTrackProperties(encoded)
	require.NoError(t, err)
	encoded[len(encoded)-1] = 0
	assert.Equal(t, []byte{0x11, 0x90}, parsed.AudioConfig)
}

// MOQT's own Track Properties are ignored; a config inside
// IMMUTABLE_PROPERTIES counts; repeats are errors.
func TestParseTrackPropertiesOthersAndErrors(t *testing.T) {
	inner := encodePairs(t, wire.KeyValues{{Type: PropAudioConfig, Bytes: []byte{0x11, 0x90}}})
	parsed, err := ParseTrackProperties(encodePairs(t, wire.KeyValues{
		{Type: wire.PropMaxCacheDuration, Value: 1000},
		{Type: wire.PropImmutableProperties, Bytes: inner},
		{Type: wire.PropDefaultPublisherPriority, Value: 96},
	}))
	require.NoError(t, err)
	assert.Equal(t, TrackProperties{AudioConfig: []byte{0x11, 0x90}}, parsed)

	for _, pairs := range []wire.KeyValues{
		{{Type: PropVideoConfig, Bytes: []byte{1}}, {Type: PropVideoConfig, Bytes: []byte{2}}},
		{{Type: PropTimescale, Value: 1}, {Type: PropTimescale, Value: 2}},
	} {
		_, err := ParseTrackProperties(encodePairs(t, pairs))
		assert.Error(t, err, "%v", pairs)
	}

	_, err = AppendTrackProperties(nil, TrackProperties{VideoConfig: make([]byte, wire.MaxKeyValueLength+1)})
	assert.Error(t, err)
}
