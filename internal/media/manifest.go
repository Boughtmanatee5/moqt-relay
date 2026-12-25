// Package media loads the media cmd/prepmedia prepared (Phase 0): flat
// sample files the server reads without parsing MP4, indexed into GOPs for
// the loop publisher (Phase 7). The file format and manifest schema are
// defined here and used by both.
package media

import (
	"errors"
	"time"
)

// Manifest is manifest.json: what cmd/prepmedia found in the source file.
type Manifest struct {
	DurationUs uint64    `json:"durationUs"`
	Video      VideoMeta `json:"video"`
	Audio      AudioMeta `json:"audio"`
}

// VideoMeta describes the video track.
type VideoMeta struct {
	Codec         string `json:"codec"` // WebCodecs codec string, e.g. avc1.640028
	Width         uint16 `json:"width"`
	Height        uint16 `json:"height"`
	Timescale     uint32 `json:"timescale"`
	FrameDurTicks uint32 `json:"frameDurTicks"` // fps = timescale / frameDurTicks (12288/512 = 24)
	GOPFrames     uint32 `json:"gopFrames"`     // the regular GOP length; the last may be shorter
	GOPDurationUs uint64 `json:"gopDurationUs"`
	SampleCount   uint32 `json:"sampleCount"`
}

// AudioMeta describes the audio track.
type AudioMeta struct {
	Codec           string `json:"codec"` // e.g. mp4a.40.2
	SampleRate      int    `json:"sampleRate"`
	Channels        int    `json:"channels"`
	SamplesPerFrame int    `json:"samplesPerFrame"` // 1024 for AAC-LC
	SampleCount     uint32 `json:"sampleCount"`
}

// FrameDuration returns one video frame's duration.
func (v VideoMeta) FrameDuration() time.Duration {
	return time.Duration(uint64(v.FrameDurTicks) * uint64(time.Second) / uint64(v.Timescale))
}

// FrameDuration returns one audio frame's duration.
func (a AudioMeta) FrameDuration() time.Duration {
	return time.Duration(uint64(a.SamplesPerFrame) * uint64(time.Second) / uint64(a.SampleRate))
}

// validate reports a manifest missing what Load needs.
func (m Manifest) validate() error {
	switch {
	case m.Video.Codec == "" || m.Audio.Codec == "":
		return errors.New("a codec string is missing")
	case m.Video.Timescale == 0 || m.Video.FrameDurTicks == 0:
		return errors.New("video timescale or frame duration is 0")
	case m.Video.SampleCount == 0 || m.Audio.SampleCount == 0:
		return errors.New("a sample count is 0")
	case m.Audio.SampleRate <= 0 || m.Audio.SamplesPerFrame <= 0:
		return errors.New("audio sample rate or samples per frame is missing")
	}
	return nil
}
