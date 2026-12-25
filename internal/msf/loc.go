// Package msf packages the media publisher's output in the MOQT Streaming
// Format (draft-ietf-moq-msf-02): LOC properties on every object and track
// (M§4.1), and the catalog (Phase 8 step 2).
package msf

import (
	"fmt"

	"github.com/Boughtmanatee5/moqt-relay/internal/loc"
	"github.com/Boughtmanatee5/moqt-relay/internal/media"
)

// PublisherConfig returns a media.PublisherConfig that adds LOC properties:
// ObjectProperties on every object, and TrackProperties' codec configs.
// Callers may set the other fields.
func PublisherConfig(loaded *media.Media) (media.PublisherConfig, error) {
	trackProperties, err := TrackProperties(loaded)
	if err != nil {
		return media.PublisherConfig{}, err
	}
	return media.PublisherConfig{Properties: ObjectProperties, TrackProperties: trackProperties}, nil
}

// ObjectProperties returns a frame's encoded LOC Object Properties:
//   - TIMESTAMP on every object: when the frame is shown, in wall-clock
//     microseconds since the Unix epoch. No TIMESCALE is sent, so that is
//     what timestamps mean (LOC §2.3.1.1), and a player can measure
//     latency as now − timestamp. Audio and video share the clock.
//   - VIDEO_FRAME_MARKING on every video object: one whole frame per object
//     (Start and End), Independent on keyframes, LOC's only explicit
//     keyframe signal (LOC §2.3.2.2). Discardable stays clear: which frames
//     are references isn't known.
func ObjectProperties(frame media.Frame) []byte {
	var props loc.ObjectProperties
	if micros := frame.Timestamp.UnixMicro(); micros >= 0 {
		props.Timestamp, props.HasTimestamp = uint64(micros), true
	}
	if frame.Kind == media.Video {
		props.FrameMarking = &loc.FrameMarking{Start: true, End: true, Independent: frame.Keyframe}
	}
	encoded, err := loc.AppendObjectProperties(nil, props)
	if err != nil { // only a temporal ID above 7 fails, and it's always 0
		panic(fmt.Sprintf("msf: encoding object properties: %v", err))
	}
	return encoded
}

// TrackProperties returns each track's encoded LOC Track Properties:
// VIDEO_CONFIG (the avcC record) on video and AUDIO_CONFIG (the
// AudioSpecificConfig) on audio. The configs never change, so they go on
// the track, sent in SUBSCRIBE_OK, and the catalog's initData points at
// them (M§12.2). They're plain properties, not IMMUTABLE_PROPERTIES:
// nothing is encrypted, and relays forward Track Properties unchanged.
func TrackProperties(loaded *media.Media) (func(media.Kind) []byte, error) {
	video, err := loc.AppendTrackProperties(nil, loc.TrackProperties{VideoConfig: loaded.VideoConfig})
	if err != nil {
		return nil, fmt.Errorf("msf: video track properties: %w", err)
	}
	audio, err := loc.AppendTrackProperties(nil, loc.TrackProperties{AudioConfig: loaded.AudioConfig})
	if err != nil {
		return nil, fmt.Errorf("msf: audio track properties: %w", err)
	}
	return func(kind media.Kind) []byte {
		if kind == media.Audio {
			return audio
		}
		return video
	}, nil
}
