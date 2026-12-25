package media

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestFrameDurations(t *testing.T) {
	video := VideoMeta{Timescale: 12288, FrameDurTicks: 512} // 24 fps
	assert.Equal(t, 41666666*time.Nanosecond, video.FrameDuration())
	audio := AudioMeta{SampleRate: 48000, SamplesPerFrame: 1024}
	assert.Equal(t, 21333333*time.Nanosecond, audio.FrameDuration())
}

func TestManifestValidate(t *testing.T) {
	assert.NoError(t, testManifest(1, 1).validate())
	for name, breakIt := range map[string]func(*Manifest){
		"no video codec":  func(m *Manifest) { m.Video.Codec = "" },
		"no timescale":    func(m *Manifest) { m.Video.Timescale = 0 },
		"no frame length": func(m *Manifest) { m.Video.FrameDurTicks = 0 },
		"no audio frames": func(m *Manifest) { m.Audio.SampleCount = 0 },
		"no sample rate":  func(m *Manifest) { m.Audio.SampleRate = 0 },
	} {
		manifest := testManifest(1, 1)
		breakIt(&manifest)
		assert.Error(t, manifest.validate(), name)
	}
}
