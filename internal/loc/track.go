package loc

import (
	"bytes"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// TrackProperties are the LOC properties of a track, sent in SUBSCRIBE_OK.
// A config that never changes goes here rather than on objects, and the
// MSF catalog's initData points at it (M§12.2). Other properties are left
// out when encoding and ignored when parsing.
type TrackProperties struct {
	// Timescale is TIMESCALE: TIMESTAMP units per second. Without it,
	// timestamps are wall-clock microseconds.
	Timescale    uint64
	HasTimescale bool
	VideoConfig  []byte // VIDEO_CONFIG; nil: absent
	AudioConfig  []byte // AUDIO_CONFIG; nil: absent
}

// AppendTrackProperties appends props as encoded Track Properties.
func AppendTrackProperties(b []byte, props TrackProperties) ([]byte, error) {
	var pairs wire.KeyValues // ascending by type
	if props.HasTimescale {
		pairs = append(pairs, wire.KeyValue{Type: PropTimescale, Value: props.Timescale})
	}
	if props.VideoConfig != nil {
		pairs = append(pairs, wire.KeyValue{Type: PropVideoConfig, Bytes: props.VideoConfig})
	}
	if props.AudioConfig != nil {
		pairs = append(pairs, wire.KeyValue{Type: PropAudioConfig, Bytes: props.AudioConfig})
	}
	return wire.AppendKeyValues(b, pairs)
}

// ParseTrackProperties parses a track's encoded properties, including any
// inside IMMUTABLE_PROPERTIES. The configs are copies.
func ParseTrackProperties(encoded []byte) (TrackProperties, error) {
	var props TrackProperties
	pairs, err := decodePairs(encoded)
	if err != nil {
		return props, err
	}
	seen := make(map[uint64]bool)
	for _, pair := range pairs {
		var target *[]byte
		switch pair.Type {
		case PropTimescale:
			if err := seenOnce(seen, pair.Type); err != nil {
				return TrackProperties{}, err
			}
			props.Timescale, props.HasTimescale = pair.Value, true
			continue
		case PropVideoConfig:
			target = &props.VideoConfig
		case PropAudioConfig:
			target = &props.AudioConfig
		default:
			continue
		}
		if err := seenOnce(seen, pair.Type); err != nil {
			return TrackProperties{}, err
		}
		*target = bytes.Clone(pair.Bytes)
		if *target == nil {
			*target = []byte{} // present but empty
		}
	}
	return props, nil
}
