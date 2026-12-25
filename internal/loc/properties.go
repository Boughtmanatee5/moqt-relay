// Package loc encodes and parses the properties of the Low Overhead Media
// Container (draft-ietf-moq-loc-05): the MOQT Object and Track Properties
// LOC defines for WebCodecs media. Payloads are the codec's raw frames, so
// LOC adds nothing to them; everything is in properties (LOC §2.3).
//
// The relay treats these properties as opaque and forwards them unchanged
// (T§8.4): only publishers, players and diagnostic tools use this package.
package loc

import (
	"fmt"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// LOC property types (LOC §2.3, §6). None clash with the properties MOQT-23
// registers (0x02, 0x04, 0x06, 0x0B, 0x0E, 0x22, 0x30, 0x3C, 0x3E).
const (
	// PropTimescale is the number of TIMESTAMP units per second (Track or
	// Object scope). Absent, timestamps are wall-clock microseconds since
	// the Unix epoch (LOC §2.3.1.2). Even: a vi64.
	PropTimescale uint64 = 0x08
	// PropVideoFrameMarking carries RFC 9626 frame-marking flags (Object
	// scope, LOC §2.3.2.2). Odd: length-prefixed bytes.
	PropVideoFrameMarking uint64 = 0x09
	// PropAudioLevel is an RFC 6464 audio level and voice-activity flag in
	// the low 8 bits (Object scope, LOC §2.3.3.2). Even.
	PropAudioLevel uint64 = 0x0C
	// PropVideoConfig is the codec's extradata, WebCodecs'
	// VideoDecoderConfig.description: the avcC record for H.264 (Track or
	// Object scope, LOC §2.3.2.1). Odd.
	PropVideoConfig uint64 = 0x0D
	// PropAudioConfig is the codec configuration, WebCodecs'
	// AudioDecoderConfig.description: the AudioSpecificConfig for AAC
	// (Track or Object scope, LOC §2.3.3.1). Odd.
	PropAudioConfig uint64 = 0x0F
	// PropTimestamp is the encoded frame's timestamp in TIMESCALE units
	// (Object scope, LOC §2.3.1.1). Even.
	PropTimestamp uint64 = 0x10
	// PropCodecString is the WebCodecs codec string (Track or Object scope,
	// LOC §2.3.1.3). Odd: UTF-8.
	PropCodecString uint64 = 0x11
)

// decodePairs decodes encoded properties, with the contents of an
// IMMUTABLE_PROPERTIES container (T§10.7) flattened in: LOC says properties
// that need protection go there (LOC §5.2), so a reader looks in both.
// Pairs are in wire order, the container's after the properties before it.
func decodePairs(encoded []byte) (wire.KeyValues, error) {
	outer, err := decodeList(encoded)
	if err != nil {
		return nil, err
	}
	var pairs wire.KeyValues
	sawImmutable := false
	for _, pair := range outer {
		if pair.Type != wire.PropImmutableProperties {
			pairs = append(pairs, pair)
			continue
		}
		if sawImmutable {
			return nil, fmt.Errorf("loc: IMMUTABLE_PROPERTIES appears twice")
		}
		sawImmutable = true
		inner, err := decodeList(pair.Bytes)
		if err != nil {
			return nil, fmt.Errorf("loc: IMMUTABLE_PROPERTIES: %w", err)
		}
		pairs = append(pairs, inner...)
	}
	return pairs, nil
}

// decodeList decodes one list of properties.
func decodeList(encoded []byte) (wire.KeyValues, error) {
	decoder := wire.NewDecoder(encoded)
	pairs := decoder.KeyValuesRest()
	if err := decoder.Finish(); err != nil {
		return nil, fmt.Errorf("loc: %w", err)
	}
	return pairs, nil
}

// seenOnce reports an error if typ was already seen: LOC properties appear
// at most once.
func seenOnce(seen map[uint64]bool, typ uint64) error {
	if seen[typ] {
		return fmt.Errorf("loc: property %#x appears more than once", typ)
	}
	seen[typ] = true
	return nil
}
