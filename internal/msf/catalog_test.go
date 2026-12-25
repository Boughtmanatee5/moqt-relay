package msf

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/media"
)

// The whole catalog for tinyMedia, as JSON: field names, values and order.
func TestNewCatalog(t *testing.T) {
	catalog, err := NewCatalog(tinyMedia(), "video", "audio")
	require.NoError(t, err)
	catalog.GeneratedAt = 1_798_065_240_000
	encoded, err := json.Marshal(catalog)
	require.NoError(t, err)
	var indented bytes.Buffer
	require.NoError(t, json.Indent(&indented, encoded, "", "  "))
	assert.Equal(t, `{
  "version": "draft-02",
  "generatedAt": 1798065240000,
  "tracks": [
    {
      "name": "video",
      "packaging": "loc",
      "role": "video",
      "isLive": true,
      "codec": "avc1.640028",
      "bitrate": 4000,
      "avgBitrate": 4000,
      "framerate": 100,
      "width": 1920,
      "height": 1080,
      "renderGroup": 1,
      "maxGopDuration": 30,
      "initRef": "video-config"
    },
    {
      "name": "audio",
      "packaging": "loc",
      "role": "audio",
      "isLive": true,
      "codec": "mp4a.40.2",
      "bitrate": 800,
      "avgBitrate": 800,
      "samplerate": 48000,
      "channelConfig": "2",
      "renderGroup": 1,
      "initRef": "audio-config"
    }
  ],
  "initDataList": [
    {
      "id": "video-config",
      "type": "track-property",
      "data": "0x0D"
    },
    {
      "id": "audio-config",
      "type": "track-property",
      "data": "0x0F"
    }
  ]
}`, indented.String())
}

// bitrate is the highest GOP's, avgBitrate the whole loop's.
func TestNewCatalogBitrates(t *testing.T) {
	loaded := tinyMedia()
	loaded.GOPs[1].Video[0].Data = make([]byte, 105) // GOP 1: 115 bytes in 30 ms
	catalog, err := NewCatalog(loaded, "video", "audio")
	require.NoError(t, err)
	video := catalog.Tracks[0]
	assert.Equal(t, 30667, video.Bitrate, "115 bytes in 30 ms, rounded up")
	assert.Equal(t, 17334, video.AvgBitrate, "130 bytes in 60 ms, rounded up")
}

func TestNewCatalogInvalid(t *testing.T) {
	loaded := tinyMedia()
	loaded.Manifest.Video.Codec = ""
	_, err := NewCatalog(loaded, "video", "audio")
	assert.ErrorContains(t, err, "needs codec")
}

// Each requirement Validate checks, one broken at a time.
func TestCatalogValidate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		breakIt func(*Catalog)
		want    string
	}{
		{"no version", func(c *Catalog) { c.Version = "" }, "no version"},
		{"no name", func(c *Catalog) { c.Tracks[0].Name = "" }, "no name"},
		{"duplicate name", func(c *Catalog) { c.Tracks[1].Name = c.Tracks[0].Name }, "name used twice"},
		{"no packaging", func(c *Catalog) { c.Tracks[0].Packaging = "" }, "no packaging"},
		{"video codec", func(c *Catalog) { c.Tracks[0].Codec = "" }, "loc video track needs codec"},
		{"video bitrate", func(c *Catalog) { c.Tracks[0].Bitrate = 0 }, "loc video track needs bitrate"},
		{"video framerate", func(c *Catalog) { c.Tracks[0].Framerate = 0 }, "loc video track needs framerate"},
		{"audio codec", func(c *Catalog) { c.Tracks[1].Codec = "" }, "loc audio track needs codec"},
		{"audio bitrate", func(c *Catalog) { c.Tracks[1].Bitrate = 0 }, "loc audio track needs bitrate"},
		{"audio samplerate", func(c *Catalog) { c.Tracks[1].Samplerate = 0 }, "loc audio track needs samplerate"},
		{"audio channelConfig", func(c *Catalog) { c.Tracks[1].ChannelConfig = "" }, "loc audio track needs channelConfig"},
		{"latency twice", func(c *Catalog) { c.Tracks[0].TargetLatency, c.Tracks[0].Buffers = 2000, &Buffers{Target: 2000} }, "both targetLatency and buffers"},
		{"dangling initRef", func(c *Catalog) { c.Tracks[0].InitRef = "nope" }, `initRef "nope" isn't in initDataList`},
		{"init data id", func(c *Catalog) { c.InitDataList[0].ID = "" }, "init data with no id"},
		{"init data id twice", func(c *Catalog) { c.InitDataList[1].ID = c.InitDataList[0].ID }, "used twice"},
		{"init data type", func(c *Catalog) { c.InitDataList[0].Type = "url" }, `unknown type "url"`},
		{"init data data", func(c *Catalog) { c.InitDataList[0].Data = "" }, "no data"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			catalog, err := NewCatalog(tinyMedia(), "video", "audio")
			require.NoError(t, err)
			tc.breakIt(catalog)
			assert.ErrorContains(t, catalog.Validate(), tc.want)
		})
	}

	// Roles Table 6 doesn't list need nothing beyond name, packaging, isLive.
	other := &Catalog{Version: CatalogVersion, Tracks: []Track{{Name: "timeline", Packaging: "mediatimeline", IsLive: true}}}
	assert.NoError(t, other.Validate())
}

// The real prepared file, if it's there: 24 fps 1080p H.264 in 2 s GOPs,
// AAC-LC stereo, at plausible bitrates.
func TestNewCatalogPreparedMedia(t *testing.T) {
	dir := filepath.Join("..", "..", "media")
	if _, err := os.Stat(filepath.Join(dir, media.ManifestFile)); err != nil {
		t.Skip("no prepared media")
	}
	loaded, err := media.Load(dir)
	require.NoError(t, err)
	catalog, err := NewCatalog(loaded, "video", "audio")
	require.NoError(t, err)
	video, audio := catalog.Tracks[0], catalog.Tracks[1]
	assert.Equal(t, "avc1.640028", video.Codec)
	assert.Equal(t, 24.0, video.Framerate)
	assert.Equal(t, 1920, video.Width)
	assert.Equal(t, 1080, video.Height)
	assert.Equal(t, 2000, video.MaxGopDuration)
	assert.Greater(t, video.Bitrate, video.AvgBitrate)
	assert.Greater(t, video.AvgBitrate, 1_000_000)
	assert.Equal(t, "mp4a.40.2", audio.Codec)
	assert.Equal(t, 48000, audio.Samplerate)
	assert.Equal(t, "2", audio.ChannelConfig)
	assert.Greater(t, audio.AvgBitrate, 64_000)
	t.Logf("video %d/%d bit/s (max/avg), audio %d/%d", video.Bitrate, video.AvgBitrate, audio.Bitrate, audio.AvgBitrate)
}
