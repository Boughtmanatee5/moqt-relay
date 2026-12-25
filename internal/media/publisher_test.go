package media

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// virtualClock jumps to each deadline at once, so publishing runs as fast
// as the CPU allows. A wait that would go past limit parks for ever instead
// (closing parked), so a test can stop the publisher at a precise moment.
type virtualClock struct {
	mu       sync.Mutex
	now      time.Time
	limit    time.Time
	parked   chan struct{}
	parkOnce sync.Once
}

func newVirtualClock(now, limit time.Time) *virtualClock {
	return &virtualClock{now: now, limit: limit, parked: make(chan struct{})}
}

func (c *virtualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *virtualClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.now.Add(d).After(c.limit) {
		c.parkOnce.Do(func() { close(c.parked) })
		return nil // never fires
	}
	c.now = c.now.Add(d)
	fired := make(chan time.Time, 1)
	fired <- c.now
	return fired
}

// syntheticMedia loads media with gops whole GOPs of gopFrames frames and a
// final GOP of tail frames, each frame's payload naming it.
func syntheticMedia(t *testing.T, gopFrames, gops, tail int) *Media {
	t.Helper()
	frames := gopFrames*gops + tail
	var video, audio []byte
	for frame := range frames {
		video = AppendVideoRecord(video, videoPTS(frame), frame%gopFrames == 0, []byte{byte(frame), byte(frame >> 8)})
	}
	end := videoPTS(frames-1) + videoPTS(1)
	audioFrames := 0
	for ; audioPTS(audioFrames) < end; audioFrames++ {
		audio = AppendAudioRecord(audio, audioPTS(audioFrames), []byte{byte(audioFrames), byte(audioFrames >> 8)})
	}
	dir := testMedia{manifest: testManifest(frames, audioFrames), video: video, audio: audio}.write(t)
	loaded, err := Load(dir)
	require.NoError(t, err)
	return loaded
}

// testEpoch is a fixed epoch for tests.
var testEpoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// publishUntil runs a publisher on a virtual clock from start until the
// next object would be due after limit, and returns it. record, if set,
// collects every Frame.
func publishUntil(t *testing.T, loaded *Media, start, limit time.Time, record *[]Frame) *Publisher {
	t.Helper()
	clock := newVirtualClock(start, limit)
	var mu sync.Mutex
	cfg := PublisherConfig{Epoch: testEpoch, Clock: clock, Track: track.Config{Retention: 1000 * time.Hour}}
	if record != nil {
		cfg.Properties = func(frame Frame) []byte {
			mu.Lock()
			defer mu.Unlock()
			*record = append(*record, frame)
			return nil
		}
	}
	publisher, err := NewPublisher(loaded, track.NewCache(), cfg)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- publisher.Run(ctx) }()
	select {
	case <-clock.parked:
	case err := <-done:
		t.Fatalf("Run returned early: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("the publisher didn't reach the limit")
	}
	cancel()
	require.NoError(t, <-done)
	return publisher
}

// objects returns every object of a track, in order.
func objects(t *testing.T, cached *track.Track) []*track.Object {
	t.Helper()
	largest, ok := cached.Largest()
	if !ok {
		return nil
	}
	var list []*track.Object
	for _, span := range cached.Range(wire.Location{}, largest) {
		if span.Object != nil {
			list = append(list, span.Object)
		}
	}
	return list
}

// One loop: every frame, in groups with End of Group, at its time.
func TestPublisherOneLoop(t *testing.T) {
	loaded := syntheticMedia(t, 4, 3, 2) // GOPs of 4, 4, 4, 2
	publisher := publishUntil(t, loaded, testEpoch, testEpoch.Add(loaded.Duration-time.Nanosecond), nil)

	video := objects(t, publisher.Video())
	require.Len(t, video, 14+4, "every frame and an End of Group per GOP")
	index := 0
	for gopIndex, gop := range loaded.GOPs {
		for frameIndex, frame := range gop.Video {
			obj := video[index]
			index++
			assert.Equal(t, wire.Location{Group: uint64(gopIndex), Object: uint64(frameIndex)}, obj.Location)
			assert.Equal(t, frameIndex == 0, obj.FirstInSubgroup)
			assert.Equal(t, uint8(DefaultVideoPriority), obj.Priority)
			assert.Same(t, &frame.Data[0], &obj.Payload[0], "the loaded bytes, shared")
			assert.Equal(t, testEpoch.Add(frame.PTS), obj.Arrived, "published when it's shown")
		}
		endOfGroup := video[index]
		index++
		assert.Equal(t, track.StatusEndOfGroup, endOfGroup.Status)
		assert.Equal(t, wire.Location{Group: uint64(gopIndex), Object: uint64(len(gop.Video))}, endOfGroup.Location)
	}

	audio := objects(t, publisher.Audio())
	audioFrames := 0
	for _, gop := range loaded.GOPs {
		audioFrames += len(gop.Audio)
	}
	require.Len(t, audio, audioFrames+len(loaded.GOPs))
	assert.Equal(t, uint8(DefaultAudioPriority), audio[0].Priority)
	assert.Equal(t, wire.Location{Group: 0, Object: uint64(len(loaded.GOPs[0].Audio))}, audio[len(loaded.GOPs[0].Audio)].Location)
	assert.Equal(t, track.StatusEndOfGroup, audio[len(loaded.GOPs[0].Audio)].Status, "audio groups end with End of Group too")
	assert.Equal(t, uint64(1), audio[len(loaded.GOPs[0].Audio)+1].Location.Group, "the same Group IDs as video")
}

// Across loops: consecutive Group IDs, continuous timestamps.
func TestPublisherLoopSeam(t *testing.T) {
	loaded := syntheticMedia(t, 4, 3, 2)
	var frames []Frame
	publishUntil(t, loaded, testEpoch, testEpoch.Add(2*loaded.Duration+time.Millisecond), &frames)

	var video []Frame
	for _, frame := range frames {
		if frame.Kind == Video {
			video = append(video, frame)
		}
	}
	require.Greater(t, len(video), 28)
	lastOfLoop, firstOfNext := video[13], video[14]
	assert.Equal(t, wire.Location{Group: 3, Object: 1}, lastOfLoop.Location)
	assert.Equal(t, wire.Location{Group: 4, Object: 0}, firstOfNext.Location, "Group IDs carry on")
	assert.True(t, firstOfNext.Keyframe)
	gap := firstOfNext.Timestamp.Sub(lastOfLoop.Timestamp) - loaded.Manifest.Video.FrameDuration()
	assert.Less(t, gap.Abs(), time.Microsecond, "one frame apart at the seam, as within a loop")
	for index := 1; index < len(video); index++ {
		require.True(t, video[index].Timestamp.After(video[index-1].Timestamp), "timestamps always increase")
	}
}

// 12 simulated minutes of a realistic schedule (GOPs of 48 frames, a short
// last GOP): audio and video stay together in every group, every loop.
func TestPublisherNoDrift(t *testing.T) {
	loaded := syntheticMedia(t, 48, 20, 11) // a 40.4 s loop
	var frames []Frame
	publishUntil(t, loaded, testEpoch, testEpoch.Add(12*time.Minute), &frames)

	type groupStart struct{ video, audio time.Time }
	starts := map[uint64]*groupStart{}
	for _, frame := range frames {
		if frame.Location.Object != 0 {
			continue
		}
		start := starts[frame.Location.Group]
		if start == nil {
			start = &groupStart{}
			starts[frame.Location.Group] = start
		}
		if frame.Kind == Video {
			start.video = frame.Timestamp
		} else {
			start.audio = frame.Timestamp
		}
	}
	require.Greater(t, len(starts), 17*21, "more than 17 loops")
	audioFrame := loaded.Manifest.Audio.FrameDuration()
	for group, start := range starts {
		if start.video.IsZero() || start.audio.IsZero() {
			continue // the last, partly published group
		}
		require.Less(t, start.audio.Sub(start.video).Abs(), audioFrame, "group %d: audio and video start together", group)
	}
	last := frames[len(frames)-1].Timestamp
	assert.Less(t, testEpoch.Add(12*time.Minute).Sub(last), time.Second, "no drift against the wall clock")
}

// Started part-way through a GOP: the GOP playing now is in the cache at
// once, from its keyframe, with its Group ID from the wall clock.
func TestPublisherStartsMidGOP(t *testing.T) {
	loaded := syntheticMedia(t, 4, 3, 2)
	gopDuration := loaded.GOPs[0].Duration
	start := testEpoch.Add(5*loaded.Duration + gopDuration + gopDuration/2) // loop 5, half way through GOP 1
	publisher := publishUntil(t, loaded, start, start, nil)                 // no waiting allowed

	video := objects(t, publisher.Video())
	require.NotEmpty(t, video)
	assert.Equal(t, wire.Location{Group: 5*4 + 1, Object: 0}, video[0].Location, "the current GOP, from its keyframe")
	assert.Len(t, video, 2, "the frames already due")
	assert.NotEmpty(t, objects(t, publisher.Audio()))
}

// A restarted publisher (or a replica) with the same epoch publishes the
// same Group IDs and timestamps for the same moment, never lower ones.
func TestPublisherRestart(t *testing.T) {
	loaded := syntheticMedia(t, 4, 3, 2)
	var first, second []Frame
	firstStart := testEpoch.Add(time.Hour)
	publishUntil(t, loaded, firstStart, firstStart.Add(2*time.Second), &first)
	secondStart := firstStart.Add(time.Second)
	publishUntil(t, loaded, secondStart, secondStart.Add(2*time.Second), &second)

	byLocation := map[[2]any]time.Time{}
	for _, frame := range first {
		byLocation[[2]any{frame.Kind, frame.Location}] = frame.Timestamp
	}
	overlap := 0
	for _, frame := range second {
		if timestamp, ok := byLocation[[2]any{frame.Kind, frame.Location}]; ok {
			assert.Equal(t, timestamp, frame.Timestamp, "%v %v", frame.Kind, frame.Location)
			overlap++
		}
	}
	assert.Positive(t, overlap, "the runs overlap in time")
	assert.GreaterOrEqual(t, second[len(second)-1].Location.Group, first[len(first)-1].Location.Group)
}

// The Properties hook's bytes become each object's properties.
func TestPublisherProperties(t *testing.T) {
	loaded := syntheticMedia(t, 4, 1, 0)
	clock := newVirtualClock(testEpoch, testEpoch.Add(loaded.Duration-time.Nanosecond))
	publisher, err := NewPublisher(loaded, track.NewCache(), PublisherConfig{Epoch: testEpoch, Clock: clock,
		Properties: func(frame Frame) []byte {
			encoded, err := wire.AppendKeyValues(nil, wire.KeyValues{{Type: 0x10, Value: uint64(frame.Timestamp.Sub(testEpoch).Microseconds())}})
			require.NoError(t, err)
			return encoded
		}})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- publisher.Run(ctx) }()
	<-clock.parked
	cancel()
	require.NoError(t, <-done)

	second := objects(t, publisher.Video())[1]
	want, err := wire.AppendKeyValues(nil, wire.KeyValues{{Type: 0x10, Value: uint64(loaded.GOPs[0].Video[1].PTS.Microseconds())}})
	require.NoError(t, err)
	assert.Equal(t, want, second.Properties)
	endOfGroup := objects(t, publisher.Video())[4]
	assert.Empty(t, endOfGroup.Properties, "status objects carry no properties")
}

// TrackProperties' result for each kind becomes that track's Track
// Properties; without the hook there are none.
func TestPublisherTrackProperties(t *testing.T) {
	encode := func(value uint64) []byte {
		encoded, err := wire.AppendKeyValues(nil, wire.KeyValues{{Type: 0x0D, Bytes: []byte{byte(value)}}})
		require.NoError(t, err)
		return encoded
	}
	publisher, err := NewPublisher(syntheticMedia(t, 4, 1, 0), track.NewCache(), PublisherConfig{
		TrackProperties: func(kind Kind) []byte {
			if kind == Video {
				return encode(1)
			}
			return encode(2)
		}})
	require.NoError(t, err)
	assert.Equal(t, encode(1), publisher.Video().Properties())
	assert.Equal(t, encode(2), publisher.Audio().Properties())

	plain, err := NewPublisher(syntheticMedia(t, 4, 1, 0), track.NewCache(), PublisherConfig{})
	require.NoError(t, err)
	assert.Empty(t, plain.Video().Properties())
	assert.Empty(t, plain.Audio().Properties())
}

func TestPublisherNames(t *testing.T) {
	cache := track.NewCache()
	_, err := NewPublisher(syntheticMedia(t, 4, 1, 0), cache, PublisherConfig{})
	require.NoError(t, err)
	_, ok := cache.Get(wire.FullTrackName{Namespace: DefaultNamespace, Name: []byte("video")})
	assert.True(t, ok)
	_, ok = cache.Get(wire.FullTrackName{Namespace: DefaultNamespace, Name: []byte("audio")})
	assert.True(t, ok)
}

// Run stops when its context ends (the system clock).
func TestPublisherRunStops(t *testing.T) {
	publisher, err := NewPublisher(syntheticMedia(t, 4, 1, 0), track.NewCache(), PublisherConfig{})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- publisher.Run(ctx) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Run didn't stop")
	}
}

// The real file, if present: one loop is 299 groups.
func TestPublisherPreparedMedia(t *testing.T) {
	dir := filepath.Join("..", "..", "media")
	if _, err := os.Stat(filepath.Join(dir, ManifestFile)); err != nil {
		t.Skip("no prepared media")
	}
	loaded, err := Load(dir)
	require.NoError(t, err)
	publisher := publishUntil(t, loaded, testEpoch, testEpoch.Add(loaded.Duration-time.Nanosecond), nil)
	video := objects(t, publisher.Video())
	assert.Len(t, video, 14315+299)
	largest, _ := publisher.Video().Largest()
	assert.Equal(t, uint64(298), largest.Group)
}
