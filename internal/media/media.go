package media

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// The files cmd/prepmedia writes into a media directory.
const (
	ManifestFile     = "manifest.json"
	VideoSamplesFile = "video.samples"
	AudioSamplesFile = "audio.samples"
	VideoConfigFile  = "video.avcc"
	AudioConfigFile  = "audio.asc"
)

// Media is the prepared file, loaded and checked: every frame, grouped into
// GOPs with the audio that plays during each, ready to loop.
type Media struct {
	Manifest    Manifest
	VideoConfig []byte // the avcC record: LOC's VIDEO_CONFIG (msf.TrackProperties)
	AudioConfig []byte // the AudioSpecificConfig: LOC's AUDIO_CONFIG
	GOPs        []GOP
	// Duration is one loop: from the first frame's PTS to the end of the
	// last frame. The next loop starts Duration after this one.
	Duration time.Duration
}

// GOP is one group of pictures: a keyframe and the frames up to the next
// one. GOPs may differ in length (the last usually does), and every frame
// is kept.
type GOP struct {
	Index    int
	Start    time.Duration // its keyframe's PTS
	Duration time.Duration // to the next GOP's start, or the end of the last frame
	Video    []VideoFrame  // keyframe first
	// Audio is the audio frames whose PTS falls in [Start, Start+Duration).
	// Audio starting before the first GOP belongs to it, and audio starting
	// after the last GOP ends belongs to the last one.
	Audio []AudioFrame
}

// Load reads and checks the media in dir. The samples files are read
// whole, and every frame's Data is a slice of them: no per-frame copies,
// and the loop publisher can share the same bytes on every loop.
//
// It fails, with a message saying which, if the manifest is missing or
// incomplete, a config file is missing or empty, a record is truncated, a
// file's record count differs from the manifest's, PTS doesn't strictly
// increase, the first video frame isn't a keyframe, or the audio doesn't
// cover the video's duration to within one audio frame. Checks
// cmd/prepmedia already makes (AVCC framing, no B-frames, the codec
// profile) aren't repeated.
func Load(dir string) (*Media, error) {
	var manifest Manifest
	manifestJSON, err := os.ReadFile(filepath.Join(dir, ManifestFile))
	if err != nil {
		return nil, fmt.Errorf("media: %w", err)
	}
	if err := json.Unmarshal(manifestJSON, &manifest); err != nil {
		return nil, fmt.Errorf("media: %s: %w", ManifestFile, err)
	}
	if err := manifest.validate(); err != nil {
		return nil, fmt.Errorf("media: %s: %w", ManifestFile, err)
	}

	loaded := &Media{Manifest: manifest}
	for _, config := range []struct {
		file   string
		target *[]byte
	}{{VideoConfigFile, &loaded.VideoConfig}, {AudioConfigFile, &loaded.AudioConfig}} {
		data, err := os.ReadFile(filepath.Join(dir, config.file))
		if err != nil {
			return nil, fmt.Errorf("media: %w", err)
		}
		if len(data) == 0 {
			return nil, fmt.Errorf("media: %s is empty", config.file)
		}
		*config.target = data
	}

	videoData, err := os.ReadFile(filepath.Join(dir, VideoSamplesFile))
	if err != nil {
		return nil, fmt.Errorf("media: %w", err)
	}
	video, err := parseVideoRecords(videoData)
	if err != nil {
		return nil, fmt.Errorf("media: %s: %w", VideoSamplesFile, err)
	}
	audioData, err := os.ReadFile(filepath.Join(dir, AudioSamplesFile))
	if err != nil {
		return nil, fmt.Errorf("media: %w", err)
	}
	audio, err := parseAudioRecords(audioData)
	if err != nil {
		return nil, fmt.Errorf("media: %s: %w", AudioSamplesFile, err)
	}
	if err := loaded.index(video, audio); err != nil {
		return nil, fmt.Errorf("media: %w", err)
	}
	return loaded, nil
}

// index checks the frames against the manifest and groups them into GOPs.
func (m *Media) index(video []VideoFrame, audio []AudioFrame) error {
	if uint32(len(video)) != m.Manifest.Video.SampleCount {
		return fmt.Errorf("%s has %d frames, the manifest says %d", VideoSamplesFile, len(video), m.Manifest.Video.SampleCount)
	}
	if uint32(len(audio)) != m.Manifest.Audio.SampleCount {
		return fmt.Errorf("%s has %d frames, the manifest says %d", AudioSamplesFile, len(audio), m.Manifest.Audio.SampleCount)
	}
	if !video[0].Keyframe {
		return fmt.Errorf("the first video frame isn't a keyframe")
	}
	for index := 1; index < len(video); index++ {
		if video[index].PTS <= video[index-1].PTS {
			return fmt.Errorf("video frame %d: PTS %v doesn't follow %v", index+1, video[index].PTS, video[index-1].PTS)
		}
	}
	for index := 1; index < len(audio); index++ {
		if audio[index].PTS <= audio[index-1].PTS {
			return fmt.Errorf("audio frame %d: PTS %v doesn't follow %v", index+1, audio[index].PTS, audio[index-1].PTS)
		}
	}

	// A new GOP at every keyframe; each GOP's frames are a slice of video.
	first := 0
	for index := 1; index <= len(video); index++ {
		if index == len(video) || video[index].Keyframe {
			m.GOPs = append(m.GOPs, GOP{Index: len(m.GOPs), Start: video[first].PTS, Video: video[first:index:index]})
			first = index
		}
	}
	start := video[0].PTS
	end := video[len(video)-1].PTS + m.Manifest.Video.FrameDuration()
	m.Duration = end - start
	for index := range m.GOPs {
		next := end
		if index+1 < len(m.GOPs) {
			next = m.GOPs[index+1].Start
		}
		m.GOPs[index].Duration = next - m.GOPs[index].Start
	}

	// The audio must cover the video, to within one audio frame (cmd/prepmedia
	// trims it to match).
	audioFrame := m.Manifest.Audio.FrameDuration()
	audioEnd := audio[len(audio)-1].PTS + audioFrame
	if gap := audioEnd - end; gap > audioFrame || gap < -audioFrame {
		return fmt.Errorf("the audio ends at %v and the video at %v: more than one audio frame (%v) apart", audioEnd, end, audioFrame)
	}

	// Each audio frame goes to the GOP it starts in; each GOP's frames are a
	// slice of audio.
	first = 0
	for group := range m.GOPs {
		last := len(audio)
		if group+1 < len(m.GOPs) {
			last = first
			for last < len(audio) && audio[last].PTS < m.GOPs[group+1].Start {
				last++
			}
		}
		m.GOPs[group].Audio = audio[first:last:last]
		first = last
	}
	return nil
}
