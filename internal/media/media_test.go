package media

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Test media: 24 fps video (timescale 12288, 512 ticks per frame) in GOPs
// of 4 frames, AAC at 48 kHz (1024 samples per frame), with PTS in µs
// rounded down the way cmd/prepmedia writes them.
const (
	testTimescale     = 12288
	testFrameTicks    = 512
	testGOPFrames     = 4
	testSampleRate    = 48000
	testAudioSamples  = 1024
	testFrameDuration = 41666666 * time.Nanosecond
)

func testManifest(videoFrames, audioFrames int) Manifest {
	return Manifest{
		Video: VideoMeta{Codec: "avc1.640028", Width: 1920, Height: 1080, Timescale: testTimescale,
			FrameDurTicks: testFrameTicks, GOPFrames: testGOPFrames, SampleCount: uint32(videoFrames)},
		Audio: AudioMeta{Codec: "mp4a.40.2", SampleRate: testSampleRate, Channels: 2,
			SamplesPerFrame: testAudioSamples, SampleCount: uint32(audioFrames)},
	}
}

func videoPTS(frame int) uint64 { return uint64(frame) * testFrameTicks * 1_000_000 / testTimescale }
func audioPTS(frame int) uint64 { return uint64(frame) * testAudioSamples * 1_000_000 / testSampleRate }

// testMedia describes files to write.
type testMedia struct {
	manifest   Manifest
	video      []byte
	audio      []byte
	skipConfig string // a config file to leave out
}

// regularMedia has videoFrames frames with a keyframe every testGOPFrames,
// and enough audio to cover them.
func regularMedia(videoFrames int) testMedia {
	var video, audio []byte
	for frame := range videoFrames {
		video = AppendVideoRecord(video, videoPTS(frame), frame%testGOPFrames == 0, []byte{byte(frame)})
	}
	end := videoPTS(videoFrames-1) + videoPTS(1)
	audioFrames := 0
	for ; audioPTS(audioFrames) < end; audioFrames++ {
		audio = AppendAudioRecord(audio, audioPTS(audioFrames), []byte{byte(audioFrames)})
	}
	return testMedia{manifest: testManifest(videoFrames, audioFrames), video: video, audio: audio}
}

func (m testMedia) write(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	manifest, err := json.Marshal(m.manifest)
	require.NoError(t, err)
	files := map[string][]byte{
		ManifestFile: manifest, VideoSamplesFile: m.video, AudioSamplesFile: m.audio,
		VideoConfigFile: {0x01, 0x64, 0x00, 0x28}, AudioConfigFile: {0x11, 0x90},
	}
	for name, data := range files {
		if name != m.skipConfig {
			require.NoError(t, os.WriteFile(filepath.Join(dir, name), data, 0o644))
		}
	}
	return dir
}

// 3 GOPs of 4 frames and a short final GOP of 2: every frame is kept.
func TestLoad(t *testing.T) {
	loaded, err := Load(regularMedia(14).write(t))
	require.NoError(t, err)

	assert.Equal(t, []byte{0x01, 0x64, 0x00, 0x28}, loaded.VideoConfig)
	assert.Equal(t, []byte{0x11, 0x90}, loaded.AudioConfig)
	require.Len(t, loaded.GOPs, 4)
	frames := 0
	for index, gop := range loaded.GOPs {
		assert.Equal(t, index, gop.Index)
		assert.True(t, gop.Video[0].Keyframe, "GOP %d starts on a keyframe", index)
		assert.Equal(t, gop.Video[0].PTS, gop.Start)
		frames += len(gop.Video)
	}
	assert.Equal(t, 14, frames, "every frame is kept")
	assert.Len(t, loaded.GOPs[3].Video, 2, "the short last GOP")

	assert.Equal(t, time.Duration(videoPTS(4))*time.Microsecond, loaded.GOPs[0].Duration, "to the next GOP's start")
	lastEnd := time.Duration(videoPTS(13))*time.Microsecond + testFrameDuration
	assert.Equal(t, lastEnd-loaded.GOPs[3].Start, loaded.GOPs[3].Duration, "to the end of the last frame")
	assert.Equal(t, lastEnd, loaded.Duration)

	// Audio goes to the GOP it starts in.
	audioFrames := 0
	for _, gop := range loaded.GOPs {
		for _, frame := range gop.Audio {
			assert.GreaterOrEqual(t, frame.PTS, gop.Start)
			assert.Less(t, frame.PTS, gop.Start+gop.Duration)
		}
		audioFrames += len(gop.Audio)
	}
	assert.Equal(t, int(loaded.Manifest.Audio.SampleCount), audioFrames)
	assert.Len(t, loaded.GOPs[0].Audio, 8, "audio frames 0–7 start before 166.666ms")
}

// GOPs needn't be regular: they split at keyframes, whatever their length.
func TestLoadIrregularGOPs(t *testing.T) {
	media := regularMedia(10)
	media.video = nil
	for frame := range 10 {
		media.video = AppendVideoRecord(media.video, videoPTS(frame), frame == 0 || frame == 3 || frame == 4, []byte{byte(frame)})
	}
	loaded, err := Load(media.write(t))
	require.NoError(t, err)
	require.Len(t, loaded.GOPs, 3)
	assert.Equal(t, []int{3, 1, 6}, []int{len(loaded.GOPs[0].Video), len(loaded.GOPs[1].Video), len(loaded.GOPs[2].Video)})
}

func TestLoadErrors(t *testing.T) {
	tests := []struct {
		name  string
		media func() testMedia
		want  string
	}{
		{"missing config", func() testMedia { m := regularMedia(8); m.skipConfig = AudioConfigFile; return m }, AudioConfigFile},
		{"bad manifest", func() testMedia { m := regularMedia(8); m.manifest.Video.Timescale = 0; return m }, "timescale"},
		{"truncated video", func() testMedia { m := regularMedia(8); m.video = m.video[:len(m.video)-1]; return m }, "truncated payload"},
		{"video count", func() testMedia { m := regularMedia(8); m.manifest.Video.SampleCount = 9; return m }, "the manifest says 9"},
		{"audio count", func() testMedia { m := regularMedia(8); m.manifest.Audio.SampleCount++; return m }, AudioSamplesFile + " has"},
		{"first frame not a keyframe", func() testMedia {
			m := regularMedia(8)
			m.video[8] = 0 // frame 0's keyframe flag
			return m
		}, "isn't a keyframe"},
		{"PTS goes backwards", func() testMedia {
			m := regularMedia(2)
			m.video = AppendVideoRecord(AppendVideoRecord(nil, 50000, true, []byte{0}), 1000, false, []byte{1})
			return m
		}, "doesn't follow"},
		{"audio too short", func() testMedia {
			m := regularMedia(8)
			trimmed := m.manifest.Audio.SampleCount - 3
			m.audio = m.audio[:int(trimmed)*(audioRecordHeader+1)]
			m.manifest.Audio.SampleCount = trimmed
			return m
		}, "more than one audio frame"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(tc.media().write(t))
			assert.ErrorContains(t, err, tc.want)
		})
	}
}

// The real prepared file, if it's there (media/ is gitignored): 298 GOPs
// of 48 frames, a final GOP of 11, every frame kept.
func TestLoadPreparedMedia(t *testing.T) {
	dir := filepath.Join("..", "..", "media")
	if _, err := os.Stat(filepath.Join(dir, ManifestFile)); err != nil {
		t.Skip("no prepared media: run scripts/prepare-media.sh and cmd/prepmedia")
	}
	loaded, err := Load(dir)
	require.NoError(t, err)
	require.Len(t, loaded.GOPs, 299)
	for _, gop := range loaded.GOPs[:298] {
		require.Len(t, gop.Video, 48)
		require.Equal(t, 2*time.Second, gop.Duration.Round(time.Millisecond))
	}
	assert.Len(t, loaded.GOPs[298].Video, 11)
	assert.InDelta(t, 596.458, loaded.Duration.Seconds(), 0.001)
	frames := 0
	for _, gop := range loaded.GOPs {
		frames += len(gop.Video)
	}
	assert.Equal(t, int(loaded.Manifest.Video.SampleCount), frames)
}
