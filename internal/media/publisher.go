package media

import (
	"context"
	"fmt"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// Publisher defaults. The names and priorities are provisional: Phase 8's
// MSF catalog makes the final choice.
const (
	DefaultVideoPriority = 128
	DefaultAudioPriority = 96 // ahead of video
)

// DefaultNamespace is the tracks' namespace: bbb/video and bbb/audio.
var DefaultNamespace = wire.Namespace{[]byte("bbb")}

// Kind is which track an object belongs to.
type Kind uint8

const (
	Video Kind = iota
	Audio
)

func (k Kind) String() string {
	if k == Audio {
		return "audio"
	}
	return "video"
}

// PublisherConfig is how a Publisher publishes. Zero fields mean defaults.
type PublisherConfig struct {
	Namespace     wire.Namespace // default DefaultNamespace
	VideoPriority uint8          // Publisher Priority; 0 means DefaultVideoPriority
	AudioPriority uint8          // 0 means DefaultAudioPriority
	// Track is the tracks' cache config. A zero Retention means
	// track.DefaultRetention, and a nil Now means Clock's.
	Track track.Config
	// Epoch anchors the schedule: the loop's first frame was shown at Epoch,
	// and has been looping since. Zero means the Unix epoch.
	Epoch time.Time
	// Properties, if set, returns each object's encoded Object Properties
	// (LOC's TIMESTAMP and frame marking: msf.PublisherConfig). nil: none.
	Properties func(Frame) []byte
	// TrackProperties, if set, returns each track's encoded Track Properties
	// (LOC's VIDEO_CONFIG and AUDIO_CONFIG), sent in SUBSCRIBE_OK. nil: none.
	TrackProperties func(Kind) []byte
	Clock           Clock // nil: the system clock
}

// Frame is what Properties is told about an object.
type Frame struct {
	Kind      Kind
	Location  wire.Location
	Timestamp time.Time // the wall-clock time the frame is shown
	Keyframe  bool
}

// Publisher publishes the loaded media into the cache as two live tracks,
// looping for ever in real time (Phase 7).
//
// The schedule is a function of the wall clock, anchored at Epoch: the loop
// has been playing since then, so at any moment a given frame is "now", its
// Group ID is the number of GOPs shown since Epoch, and its timestamp is
// when it's shown. Restarts therefore continue with higher Group IDs, and
// replicas with synced clocks publish the same objects at the same time
// (a client moved to another relay carries on seamlessly). Nothing is
// accumulated, so nothing drifts.
//
// Each GOP is a group on both tracks, with the same Group ID: video frames
// and the audio that plays during the GOP, objects numbered from 0 on
// subgroup 0, the first marked FirstInSubgroup, and an End of Group status
// object right after each track's last one. There is no End of Track: the
// loop is live. Payloads are the loaded frames' bytes, shared, never copied.
type Publisher struct {
	media      *Media
	cfg        PublisherConfig
	clock      Clock
	epoch      time.Time
	video      *track.Track
	audio      *track.Track
	properties func(Frame) []byte
}

// NewPublisher creates the two tracks and adds them to cache.
func NewPublisher(loaded *Media, cache *track.Cache, cfg PublisherConfig) (*Publisher, error) {
	if len(cfg.Namespace) == 0 {
		cfg.Namespace = DefaultNamespace
	}
	if cfg.VideoPriority == 0 {
		cfg.VideoPriority = DefaultVideoPriority
	}
	if cfg.AudioPriority == 0 {
		cfg.AudioPriority = DefaultAudioPriority
	}
	if cfg.Clock == nil {
		cfg.Clock = realClock{}
	}
	if cfg.Track.Retention == 0 {
		cfg.Track.Retention = track.DefaultRetention
	}
	if cfg.Track.Now == nil {
		cfg.Track.Now = cfg.Clock.Now
	}
	epoch := cfg.Epoch
	if epoch.IsZero() {
		epoch = time.Unix(0, 0)
	}
	publisher := &Publisher{media: loaded, cfg: cfg, clock: cfg.Clock, epoch: epoch.Round(0), properties: cfg.Properties}
	for _, t := range []struct {
		kind   Kind
		target **track.Track
	}{{Video, &publisher.video}, {Audio, &publisher.audio}} {
		var properties []byte
		if cfg.TrackProperties != nil {
			properties = cfg.TrackProperties(t.kind)
		}
		cached, err := track.New(wire.FullTrackName{Namespace: cfg.Namespace, Name: []byte(t.kind.String())}, properties, cfg.Track)
		if err != nil {
			return nil, err
		}
		if err := cache.Add(cached); err != nil {
			return nil, err
		}
		*t.target = cached
	}
	return publisher, nil
}

// Video returns the video track.
func (p *Publisher) Video() *track.Track { return p.video }

// Audio returns the audio track.
func (p *Publisher) Audio() *track.Track { return p.audio }

// Run publishes until ctx ends. It starts with the GOP playing now, from its
// keyframe, so the cache holds a whole group at once (the objects already
// due are appended immediately), then publishes each object when it is
// shown. Audio and video interleave by time.
func (p *Publisher) Run(ctx context.Context) error {
	start := p.clock.Now() // with a monotonic reading: every wait is measured against it
	loopDuration := p.media.Duration
	elapsed := start.Round(0).Sub(p.epoch)
	if elapsed < 0 {
		return fmt.Errorf("media: the clock is before the epoch %v", p.epoch)
	}
	loop := int64(elapsed / loopDuration)
	offset := elapsed % loopDuration // into the loop, from the first frame
	firstPTS := p.media.GOPs[0].Start
	gopIndex := 0
	for gopIndex+1 < len(p.media.GOPs) && p.media.GOPs[gopIndex+1].Start-firstPTS <= offset {
		gopIndex++
	}

	// at is when a frame of loop is shown: its media time in the loop, as
	// time since the epoch.
	at := func(loop int64, pts time.Duration) time.Duration {
		return time.Duration(loop)*loopDuration + pts - firstPTS
	}
	for {
		gop := &p.media.GOPs[gopIndex]
		group := uint64(loop)*uint64(len(p.media.GOPs)) + uint64(gop.Index)
		if err := p.publishGOP(ctx, start, elapsed, gop, group, func(pts time.Duration) time.Duration { return at(loop, pts) }); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if gopIndex++; gopIndex == len(p.media.GOPs) {
			gopIndex = 0
			loop++
		}
	}
}

// publishGOP appends one GOP's objects to both tracks at their times:
// at(pts) is a frame's time since the epoch, start and elapsed the clock and
// the time since the epoch when Run began.
func (p *Publisher) publishGOP(ctx context.Context, start time.Time, elapsed time.Duration, gop *GOP, group uint64,
	at func(pts time.Duration) time.Duration) error {
	videoNext, audioNext := 0, 0
	for videoNext < len(gop.Video) || audioNext < len(gop.Audio) {
		kind := Video
		switch {
		case videoNext == len(gop.Video):
			kind = Audio
		case audioNext < len(gop.Audio) && gop.Audio[audioNext].PTS < gop.Video[videoNext].PTS:
			kind = Audio
		}
		var pts time.Duration
		var payload []byte
		keyframe := false
		objectID := uint64(videoNext)
		if kind == Video {
			frame := gop.Video[videoNext]
			pts, payload, keyframe = frame.PTS, frame.Data, frame.Keyframe
			videoNext++
		} else {
			frame := gop.Audio[audioNext]
			pts, payload, objectID = frame.PTS, frame.Data, uint64(audioNext)
			audioNext++
		}

		sinceEpoch := at(pts)
		if wait := start.Add(sinceEpoch - elapsed).Sub(p.clock.Now()); wait > 0 {
			select {
			case <-p.clock.After(wait):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		location := wire.Location{Group: group, Object: objectID}
		cached, priority := p.video, p.cfg.VideoPriority
		if kind == Audio {
			cached, priority = p.audio, p.cfg.AudioPriority
		}
		obj := &track.Object{Location: location, Priority: priority, Payload: payload, FirstInSubgroup: objectID == 0}
		if p.properties != nil {
			obj.Properties = p.properties(Frame{Kind: kind, Location: location, Timestamp: p.epoch.Add(sinceEpoch), Keyframe: keyframe})
		}
		if err := cached.Append(obj); err != nil {
			return fmt.Errorf("media: publishing %v %v: %w", kind, location, err)
		}
		// End of Group right after the track's last object (T§11.1.1): the
		// group is complete, so streams can FIN and fills can say so.
		last := videoNext == len(gop.Video)
		if kind == Audio {
			last = audioNext == len(gop.Audio)
		}
		if last {
			endOfGroup := &track.Object{Location: wire.Location{Group: group, Object: objectID + 1}, Priority: priority, Status: track.StatusEndOfGroup}
			if err := cached.Append(endOfGroup); err != nil {
				return fmt.Errorf("media: publishing %v End of Group %d: %w", kind, group, err)
			}
		}
	}
	return nil
}
