package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/loc"
	"github.com/Boughtmanatee5/moqt-relay/internal/msf"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// objectProps encodes LOC object properties, failing the test on error.
func objectProps(t *testing.T, props loc.ObjectProperties) []byte {
	t.Helper()
	encoded, err := loc.AppendObjectProperties(nil, props)
	require.NoError(t, err)
	return encoded
}

func TestDescribeLOC(t *testing.T) {
	published := time.UnixMicro(1_798_065_255_000_000)
	arrived := published.Add(3250 * time.Microsecond)
	timestamp := uint64(published.UnixMicro())

	keyframe := describeLOC(objectProps(t, loc.ObjectProperties{Timestamp: timestamp, HasTimestamp: true,
		FrameMarking: &loc.FrameMarking{Start: true, End: true, Independent: true}}), arrived, "latency")
	assert.Equal(t, locSummary{text: " key latency=3.2ms", latency: 3250 * time.Microsecond, hasLatency: true, key: true}, keyframe)

	frame := describeLOC(objectProps(t, loc.ObjectProperties{Timestamp: timestamp, HasTimestamp: true,
		FrameMarking: &loc.FrameMarking{Start: true, End: true}}), arrived, "age")
	assert.Equal(t, " age=3.2ms", frame.text)
	assert.False(t, frame.key)

	// Behind the publisher's clock: negative, shown as it is.
	early := describeLOC(objectProps(t, loc.ObjectProperties{Timestamp: timestamp, HasTimestamp: true}), published.Add(-2*time.Millisecond), "latency")
	assert.Equal(t, " latency=-2.0ms", early.text)

	// Other properties are listed generically.
	mixed, err := wire.AppendKeyValues(nil, wire.KeyValues{{Type: wire.PropObjectDeliveryTimeout, Value: 500}, {Type: loc.PropTimestamp, Value: timestamp}})
	require.NoError(t, err)
	assert.Equal(t, " latency=3.2ms props=[0x2=500]", describeLOC(mixed, arrived, "latency").text)

	assert.Equal(t, locSummary{}, describeLOC(nil, arrived, "latency"))
	broken, err := wire.AppendKeyValues(nil, wire.KeyValues{{Type: loc.PropVideoFrameMarking, Bytes: []byte{1, 2}}})
	require.NoError(t, err)
	assert.Contains(t, describeLOC(broken, arrived, "latency").text, "props=[<LOC: ")
}

func TestDescribeTrackProperties(t *testing.T) {
	// The real file's configs.
	avcC := []byte{0x01, 0x64, 0x00, 0x28, 0xff, 0xe1, 0x00, 0x1e}
	asc := []byte{0x11, 0x90, 0x56, 0xe5, 0x00}
	video, err := loc.AppendTrackProperties(nil, loc.TrackProperties{VideoConfig: avcC})
	require.NoError(t, err)
	assert.Equal(t, "VIDEO_CONFIG avcC avc1.640028 (8 bytes)", describeTrackProperties(video))
	audio, err := loc.AppendTrackProperties(nil, loc.TrackProperties{AudioConfig: asc, Timescale: 48000, HasTimescale: true})
	require.NoError(t, err)
	assert.Equal(t, "TIMESCALE 48000, AUDIO_CONFIG AAC-LC (mp4a.40.2) 48000 Hz 2 ch (5 bytes)", describeTrackProperties(audio))
	assert.Equal(t, "none", describeTrackProperties(nil))

	other, err := wire.AppendKeyValues(nil, wire.KeyValues{{Type: wire.PropMaxCacheDuration, Value: 1000}, {Type: loc.PropVideoConfig, Bytes: avcC}})
	require.NoError(t, err)
	assert.Equal(t, "VIDEO_CONFIG avcC avc1.640028 (8 bytes), 0x4=1000", describeTrackProperties(other))
}

func TestDescribeConfigs(t *testing.T) {
	assert.Equal(t, "<not an avcC record> (2 bytes)", describeAVCC([]byte{0x01, 0x64}))
	assert.Equal(t, "<not an avcC record> (4 bytes)", describeAVCC([]byte{0x02, 0x64, 0x00, 0x28}))
	assert.Equal(t, "HE-AAC (SBR) (mp4a.40.5) 24000 Hz 1 ch (2 bytes)", describeASC([]byte{0x2B, 0x08}))
	// Frequency index 15: an explicit 24-bit frequency follows.
	assert.Equal(t, "AAC-LC (mp4a.40.2) 50000 Hz 2 ch (5 bytes)", describeASC([]byte{0x17, 0x80, 0x61, 0xA8, 0x10}))
	assert.Equal(t, "<truncated AudioSpecificConfig> (1 byte)", describeASC([]byte{0x11}))
}

func TestDescribeCatalog(t *testing.T) {
	catalog := msf.Catalog{Version: msf.CatalogVersion, GeneratedAt: 1_798_065_240_000, Tracks: []msf.Track{
		{Name: "video", Packaging: msf.PackagingLOC, Role: msf.RoleVideo, IsLive: true, Codec: "avc1.640028", Bitrate: 1, Framerate: 24},
	}}
	payload, err := json.Marshal(catalog)
	require.NoError(t, err)

	header, body := describeCatalog(wire.Location{Group: 7}, payload)
	assert.Equal(t, "catalog draft-02, generated 2026-12-23 22:34:00.000Z, valid", header)
	assert.Equal(t, "{", body[0])
	assert.Contains(t, body, `  "version": "draft-02",`)
	assert.Equal(t, "}", body[len(body)-1])

	catalog.Tracks[0].Codec = ""
	invalid, err := json.Marshal(catalog)
	require.NoError(t, err)
	header, _ = describeCatalog(wire.Location{Group: 7}, invalid)
	assert.True(t, strings.HasPrefix(header, "catalog draft-02, generated 2026-12-23 22:34:00.000Z, INVALID: "), header)
	assert.Contains(t, header, "loc video track needs codec")

	header, body = describeCatalog(wire.Location{Group: 7, Object: 1}, []byte(`{"deltaUpdate":[]}`))
	assert.Equal(t, "catalog delta", header)
	assert.Equal(t, []string{"{", `  "deltaUpdate": []`, "}"}, body)

	header, body = describeCatalog(wire.Location{Group: 7}, []byte("not json"))
	assert.True(t, strings.HasPrefix(header, "catalog: not JSON: "), header)
	assert.Contains(t, header, `payload="not json"`)
	assert.Nil(t, body)
}
