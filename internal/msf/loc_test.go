package msf

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/loc"
	"github.com/Boughtmanatee5/moqt-relay/internal/media"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

func parseObject(t *testing.T, encoded []byte) loc.ObjectProperties {
	t.Helper()
	props, err := loc.ParseObjectProperties(encoded)
	require.NoError(t, err)
	return props
}

func TestObjectProperties(t *testing.T) {
	shown := time.UnixMicro(1_798_065_255_123_456).Add(789 * time.Nanosecond) // truncated to µs
	keyframe := parseObject(t, ObjectProperties(media.Frame{Kind: media.Video, Timestamp: shown, Keyframe: true}))
	assert.Equal(t, loc.ObjectProperties{Timestamp: 1_798_065_255_123_456, HasTimestamp: true,
		FrameMarking: &loc.FrameMarking{Start: true, End: true, Independent: true}}, keyframe)

	delta := parseObject(t, ObjectProperties(media.Frame{Kind: media.Video, Timestamp: shown}))
	assert.Equal(t, &loc.FrameMarking{Start: true, End: true}, delta.FrameMarking)

	audio := parseObject(t, ObjectProperties(media.Frame{Kind: media.Audio, Timestamp: shown}))
	assert.Equal(t, loc.ObjectProperties{Timestamp: 1_798_065_255_123_456, HasTimestamp: true}, audio, "no frame marking on audio")

	// Before the Unix epoch there's no wall-clock timestamp to send.
	early := parseObject(t, ObjectProperties(media.Frame{Kind: media.Audio, Timestamp: time.Unix(-1, 0)}))
	assert.False(t, early.HasTimestamp)
}

func TestTrackProperties(t *testing.T) {
	loaded := &media.Media{VideoConfig: []byte{0x01, 0x64, 0x00, 0x28}, AudioConfig: []byte{0x11, 0x90}}
	properties, err := TrackProperties(loaded)
	require.NoError(t, err)
	video, err := loc.ParseTrackProperties(properties(media.Video))
	require.NoError(t, err)
	assert.Equal(t, loc.TrackProperties{VideoConfig: loaded.VideoConfig}, video)
	audio, err := loc.ParseTrackProperties(properties(media.Audio))
	require.NoError(t, err)
	assert.Equal(t, loc.TrackProperties{AudioConfig: loaded.AudioConfig}, audio)

	_, err = TrackProperties(&media.Media{VideoConfig: make([]byte, wire.MaxKeyValueLength+1), AudioConfig: []byte{1}})
	assert.Error(t, err)
}

// tinyMedia is two GOPs of three video frames, 10 ms apart (100 fps), with
// one audio frame per video frame: 5-byte video frames and 1-byte audio
// frames, so 4000 and 800 bits/s.
func tinyMedia() *media.Media {
	loaded := &media.Media{
		Manifest: media.Manifest{
			Video: media.VideoMeta{Codec: "avc1.640028", Width: 1920, Height: 1080, Timescale: 1000, FrameDurTicks: 10},
			Audio: media.AudioMeta{Codec: "mp4a.40.2", SampleRate: 48000, Channels: 2},
		},
		VideoConfig: []byte{0x01, 0x64}, AudioConfig: []byte{0x11, 0x90}, Duration: 60 * time.Millisecond,
	}
	for index := range 2 {
		gop := media.GOP{Index: index, Start: time.Duration(index) * 30 * time.Millisecond, Duration: 30 * time.Millisecond}
		for frame := range 3 {
			pts := gop.Start + time.Duration(frame)*10*time.Millisecond
			gop.Video = append(gop.Video, media.VideoFrame{PTS: pts, Keyframe: frame == 0, Data: []byte{0, 0, 0, 1, 0x65}})
			gop.Audio = append(gop.Audio, media.AudioFrame{PTS: pts, Data: []byte{0x21}})
		}
		loaded.GOPs = append(loaded.GOPs, gop)
	}
	return loaded
}

// Through the publisher: the tracks carry the configs, and every object the
// matching LOC properties (status objects none).
func TestPublisherConfig(t *testing.T) {
	loaded := tinyMedia()
	cfg, err := PublisherConfig(loaded)
	require.NoError(t, err)
	epoch := time.Now()
	cfg.Epoch = epoch
	publisher, err := media.NewPublisher(loaded, track.NewCache(), cfg)
	require.NoError(t, err)

	videoTrack, err := loc.ParseTrackProperties(publisher.Video().Properties())
	require.NoError(t, err)
	assert.Equal(t, loaded.VideoConfig, videoTrack.VideoConfig)
	audioTrack, err := loc.ParseTrackProperties(publisher.Audio().Properties())
	require.NoError(t, err)
	assert.Equal(t, loaded.AudioConfig, audioTrack.AudioConfig)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- publisher.Run(ctx) }()
	require.Eventually(t, func() bool { // a whole loop and the next keyframe
		largest, ok := publisher.Video().Largest()
		return ok && largest.Group >= 2
	}, 2*time.Second, time.Millisecond)
	cancel()
	require.NoError(t, <-done)

	for _, tc := range []struct {
		cached *track.Track
		video  bool
	}{{publisher.Video(), true}, {publisher.Audio(), false}} {
		for group := range uint64(2) {
			gop := loaded.GOPs[group]
			for objectID := range uint64(3) {
				obj, state := tc.cached.Lookup(wire.Location{Group: group, Object: objectID})
				require.Equal(t, track.StateExists, state, "{%d,%d}", group, objectID)
				props := parseObject(t, obj.Properties)
				require.True(t, props.HasTimestamp)
				want := epoch.Add(gop.Video[objectID].PTS).UnixMicro()
				assert.Equal(t, uint64(want), props.Timestamp, "{%d,%d}", group, objectID)
				if tc.video {
					require.NotNil(t, props.FrameMarking)
					assert.Equal(t, objectID == 0, props.FrameMarking.Independent, "{%d,%d}", group, objectID)
				} else {
					assert.Nil(t, props.FrameMarking)
				}
			}
			endOfGroup, state := tc.cached.Lookup(wire.Location{Group: group, Object: 3})
			require.Equal(t, track.StateExists, state)
			assert.Equal(t, track.StatusEndOfGroup, endOfGroup.Status)
			assert.Empty(t, endOfGroup.Properties)
		}
	}
}
