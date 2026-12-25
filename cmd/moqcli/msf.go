package main

// -msf: showing MSF catalogs and LOC properties decoded. Only moqcli
// decodes them; the relay forwards both as opaque bytes.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/loc"
	"github.com/Boughtmanatee5/moqt-relay/internal/msf"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// locSummary is what -msf shows of one object's properties.
type locSummary struct {
	// text is appended to the object's line: " key latency=3.0ms", plus
	// any properties that aren't LOC's, listed as -msf's absence would.
	text       string
	latency    time.Duration // arrival − TIMESTAMP
	hasLatency bool
	key        bool // frame marking says Independent
}

// describeLOC decodes an object's LOC properties. label names the
// arrival − TIMESTAMP measure: "latency" for live objects, "age" for fill
// entries, which come from a cache and are behind on purpose. Across
// machines it includes the clocks' skew, so it can be negative.
func describeLOC(encoded []byte, arrived time.Time, label string) locSummary {
	var summary locSummary
	if len(encoded) == 0 {
		return summary
	}
	props, err := loc.ParseObjectProperties(encoded)
	if err != nil {
		summary.text = fmt.Sprintf(" props=[<LOC: %v>]", err)
		return summary
	}
	var text strings.Builder
	if props.FrameMarking != nil && props.FrameMarking.Independent {
		summary.key = true
		text.WriteString(" key")
	}
	if props.HasTimestamp {
		summary.latency = arrived.Sub(time.UnixMicro(int64(props.Timestamp)))
		summary.hasLatency = true
		fmt.Fprintf(&text, " %s=%s", label, formatLatency(summary.latency))
	}
	if others := otherPairs(encoded, loc.PropTimestamp, loc.PropVideoFrameMarking); len(others) > 0 {
		fmt.Fprintf(&text, " props=[%s]", formatPairs(others))
	}
	summary.text = text.String()
	return summary
}

// describeTrackProperties decodes a track's LOC properties: the codec
// configs (with what they say, to check against the catalog), TIMESCALE,
// and any others listed generically.
func describeTrackProperties(encoded []byte) string {
	if len(encoded) == 0 {
		return "none"
	}
	props, err := loc.ParseTrackProperties(encoded)
	if err != nil {
		return fmt.Sprintf("<LOC: %v>", err)
	}
	var parts []string
	if props.HasTimescale {
		parts = append(parts, fmt.Sprintf("TIMESCALE %d", props.Timescale))
	}
	if props.VideoConfig != nil {
		parts = append(parts, "VIDEO_CONFIG "+describeAVCC(props.VideoConfig))
	}
	if props.AudioConfig != nil {
		parts = append(parts, "AUDIO_CONFIG "+describeASC(props.AudioConfig))
	}
	if others := otherPairs(encoded, loc.PropTimescale, loc.PropVideoConfig, loc.PropAudioConfig); len(others) > 0 {
		parts = append(parts, formatPairs(others))
	}
	return strings.Join(parts, ", ")
}

// otherPairs returns encoded's properties other than the given types.
func otherPairs(encoded []byte, known ...uint64) wire.KeyValues {
	pairs, err := decodePairs(encoded)
	if err != nil {
		return nil // the LOC parse reported it
	}
	var others wire.KeyValues
	for _, pair := range pairs {
		isKnown := false
		for _, typ := range known {
			isKnown = isKnown || pair.Type == typ
		}
		if !isKnown {
			others = append(others, pair)
		}
	}
	return others
}

// describeAVCC summarises an AVCDecoderConfigurationRecord: the avc1 codec
// string its profile, compatibility and level bytes give (ISO 14496-15
// §5.3.3.1; RFC 6381 §3.3).
func describeAVCC(record []byte) string {
	if len(record) < 4 || record[0] != 1 {
		return fmt.Sprintf("<not an avcC record> (%s)", plural(len(record), "byte"))
	}
	return fmt.Sprintf("avcC avc1.%02x%02x%02x (%s)", record[1], record[2], record[3], plural(len(record), "byte"))
}

// AAC object types (ISO 14496-3 Table 1.1) and sampling frequencies by
// index (Table 1.18).
var (
	aacObjectTypes = map[uint]string{1: "AAC Main", 2: "AAC-LC", 3: "AAC SSR", 4: "AAC LTP", 5: "HE-AAC (SBR)", 29: "HE-AACv2 (PS)"}
	aacFrequencies = []uint{96000, 88200, 64000, 48000, 44100, 32000, 24000, 22050, 16000, 12000, 11025, 8000, 7350}
)

// describeASC summarises an AudioSpecificConfig's first fields: object
// type, sampling frequency and channel configuration (ISO 14496-3 §1.6.2.1).
// The codec string mp4a.40.N names the same object type N.
func describeASC(config []byte) string {
	bits := bitReader{data: config}
	objectType := bits.read(5)
	if objectType == 31 {
		objectType = 32 + bits.read(6)
	}
	frequencyIndex := bits.read(4)
	var frequency uint
	if frequencyIndex == 15 {
		frequency = bits.read(24)
	} else if int(frequencyIndex) < len(aacFrequencies) {
		frequency = aacFrequencies[frequencyIndex]
	}
	channels := bits.read(4)
	if bits.short {
		return fmt.Sprintf("<truncated AudioSpecificConfig> (%s)", plural(len(config), "byte"))
	}
	name, ok := aacObjectTypes[objectType]
	if !ok {
		name = fmt.Sprintf("audio object type %d", objectType)
	}
	return fmt.Sprintf("%s (mp4a.40.%d) %d Hz %d ch (%s)", name, objectType, frequency, channels, plural(len(config), "byte"))
}

// bitReader reads big-endian bit fields; past the end it reads zeros and
// sets short.
type bitReader struct {
	data  []byte
	pos   int // in bits
	short bool
}

func (r *bitReader) read(n int) uint {
	var value uint
	for range n {
		byteIndex := r.pos / 8
		if byteIndex >= len(r.data) {
			r.short = true
			value <<= 1
			continue
		}
		bit := (r.data[byteIndex] >> (7 - r.pos%8)) & 1
		value = value<<1 | uint(bit)
		r.pos++
	}
	return value
}

// describeCatalog formats a catalog track object: a header and the JSON,
// indented. Object 0 of a group is an independent catalog (M§5): the header
// gives its version and generatedAt and whether it's valid. Later objects
// are deltas, shown as they are (not applied).
func describeCatalog(location wire.Location, payload []byte) (header string, body []string) {
	var indented bytes.Buffer
	if err := json.Indent(&indented, payload, "", "  "); err != nil {
		return fmt.Sprintf("catalog: not JSON: %v%s", err, payloadText(payload)), nil
	}
	body = strings.Split(indented.String(), "\n")
	if location.Object > 0 {
		return "catalog delta", body
	}
	var catalog msf.Catalog
	if err := json.Unmarshal(payload, &catalog); err != nil {
		return fmt.Sprintf("catalog: %v", err), body
	}
	generated := "no generatedAt"
	if catalog.GeneratedAt != 0 {
		generated = "generated " + time.UnixMilli(catalog.GeneratedAt).UTC().Format("2006-01-02 15:04:05.000Z")
	}
	verdict := "valid"
	if err := catalog.Validate(); err != nil {
		verdict = "INVALID: " + strings.ReplaceAll(err.Error(), "\n", "; ")
	}
	version := catalog.Version
	if version == "" {
		version = "(no version)"
	}
	return fmt.Sprintf("catalog %s, %s, %s", version, generated, verdict), body
}

// formatLatency formats a latency to 0.1 ms.
func formatLatency(d time.Duration) string {
	return fmt.Sprintf("%.1fms", float64(d)/float64(time.Millisecond))
}
