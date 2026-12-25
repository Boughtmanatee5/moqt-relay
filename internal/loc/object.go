package loc

import "github.com/Boughtmanatee5/moqt-relay/internal/wire"

// ObjectProperties are the LOC properties of one object. Other properties
// are left out when encoding and ignored when parsing.
type ObjectProperties struct {
	// Timestamp is the frame's timestamp: wall-clock microseconds since the
	// Unix epoch, unless the track sets TIMESCALE (LOC §2.3.1.1).
	Timestamp    uint64
	HasTimestamp bool
	// FrameMarking, if set, is the frame's VIDEO_FRAME_MARKING.
	FrameMarking *FrameMarking
}

// AppendObjectProperties appends props as encoded Object Properties (the
// form track.Object.Properties holds: pairs with no length prefix).
func AppendObjectProperties(b []byte, props ObjectProperties) ([]byte, error) {
	var pairs wire.KeyValues // ascending by type
	if props.FrameMarking != nil {
		marking, err := props.FrameMarking.encode()
		if err != nil {
			return b, err
		}
		pairs = append(pairs, wire.KeyValue{Type: PropVideoFrameMarking, Bytes: marking})
	}
	if props.HasTimestamp {
		pairs = append(pairs, wire.KeyValue{Type: PropTimestamp, Value: props.Timestamp})
	}
	return wire.AppendKeyValues(b, pairs)
}

// ParseObjectProperties parses an object's encoded properties, including
// any inside IMMUTABLE_PROPERTIES.
func ParseObjectProperties(encoded []byte) (ObjectProperties, error) {
	var props ObjectProperties
	pairs, err := decodePairs(encoded)
	if err != nil {
		return props, err
	}
	seen := make(map[uint64]bool)
	for _, pair := range pairs {
		switch pair.Type {
		case PropTimestamp:
			if err := seenOnce(seen, pair.Type); err != nil {
				return ObjectProperties{}, err
			}
			props.Timestamp, props.HasTimestamp = pair.Value, true
		case PropVideoFrameMarking:
			if err := seenOnce(seen, pair.Type); err != nil {
				return ObjectProperties{}, err
			}
			marking, err := parseFrameMarking(pair.Bytes)
			if err != nil {
				return ObjectProperties{}, err
			}
			props.FrameMarking = &marking
		}
	}
	return props, nil
}
