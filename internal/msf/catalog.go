package msf

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/loc"
	"github.com/Boughtmanatee5/moqt-relay/internal/media"
)

// CatalogVersion is the catalog format this package writes (M§5.1.1).
const CatalogVersion = "draft-02"

// CatalogTrackName is the catalog track's name (M§5).
const CatalogTrackName = "catalog"

// Packaging, role and init data type values (M§5.2.4, M§5.2.7, M§5.1.7).
const (
	PackagingLOC = "loc"

	RoleVideo = "video"
	RoleAudio = "audio"

	InitDataTrackProperty  = "track-property"
	InitDataObjectProperty = "object-property"
	InitDataInline         = "inline"
)

// Init data ids for the codec configs, referenced by each track's initRef.
const (
	videoInitID = "video-config"
	audioInitID = "audio-config"
)

// Catalog is an MSF catalog (M§5): what the namespace's tracks are and how
// to decode them. Only the fields this publisher uses are modelled; zero
// values are left out of the JSON. Field order is the JSON order, with
// initDataList after tracks as M§5.1.7 recommends.
type Catalog struct {
	Version string `json:"version"`
	// GeneratedAt is wall-clock milliseconds since the Unix epoch (M§5.1.2).
	GeneratedAt  int64      `json:"generatedAt,omitempty"`
	Tracks       []Track    `json:"tracks"`
	InitDataList []InitData `json:"initDataList,omitempty"`
}

// Track is one track in the catalog (M§5.2). Without Namespace a track
// inherits the catalog track's namespace.
type Track struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace,omitempty"` // "/"-separated fields (M§5.2.2)
	Packaging string `json:"packaging"`
	// PackagingMetadata is ";"-separated key=value pairs (M§5.2.5). Absent,
	// LOC's streamMapping is "group": a group's objects on one subgroup.
	PackagingMetadata string `json:"packagingMetadata,omitempty"`
	Role              string `json:"role,omitempty"`
	// IsLive is required on every track, so it's always written.
	IsLive bool `json:"isLive"`
	// TargetLatency (ms) and Buffers are mutually exclusive (M§5.2.9).
	TargetLatency int      `json:"targetLatency,omitempty"`
	Buffers       *Buffers `json:"buffers,omitempty"`
	Codec         string   `json:"codec,omitempty"`      // WebCodecs codec string
	Bitrate       int      `json:"bitrate,omitempty"`    // maximum, bits per second
	AvgBitrate    int      `json:"avgBitrate,omitempty"` // bits per second over the track's lifetime
	Framerate     float64  `json:"framerate,omitempty"`  // frames per second
	Width         int      `json:"width,omitempty"`
	Height        int      `json:"height,omitempty"`
	Samplerate    int      `json:"samplerate,omitempty"`    // audio samples per second
	ChannelConfig string   `json:"channelConfig,omitempty"` // e.g. "2"
	RenderGroup   int      `json:"renderGroup,omitempty"`   // tracks rendered together, for A/V sync
	// MaxGopDuration is the longest GOP in milliseconds (M§5.2.25).
	MaxGopDuration int `json:"maxGopDuration,omitempty"`
	// InitRef is the id of the InitDataList entry holding the decoder
	// config (M§5.2.14).
	InitRef string `json:"initRef,omitempty"`
}

// Buffers is a buffer model in milliseconds (M§5.2.10).
type Buffers struct {
	Target int `json:"target"`
	Min    int `json:"min,omitempty"`
	Max    int `json:"max,omitempty"`
}

// InitData is an Initialization Data List entry (M§5.1.7). For the
// property types, Data is the property type in hex.
type InitData struct {
	ID   string `json:"id"`
	Type string `json:"type"`
	Data string `json:"data"`
}

// NewCatalog describes loaded's two LOC tracks, named videoName and
// audioName in the catalog's namespace. The codec strings, picture size and
// audio format come from the manifest; bitrates are measured from the
// frames (bitrate is the highest of any GOP, avgBitrate the whole loop's);
// the decoder configs are step 1's VIDEO_CONFIG and AUDIO_CONFIG track
// properties. GeneratedAt is left for the publisher to set.
func NewCatalog(loaded *media.Media, videoName, audioName string) (*Catalog, error) {
	manifest := loaded.Manifest
	video := Track{
		Name:      videoName,
		Packaging: PackagingLOC,
		Role:      RoleVideo,
		IsLive:    true,
		Codec:     manifest.Video.Codec,
		Width:     int(manifest.Video.Width),
		Height:    int(manifest.Video.Height),
		// Tracks rendered together share a clock: the LOC TIMESTAMPs.
		RenderGroup: 1,
		InitRef:     videoInitID,
	}
	if manifest.Video.FrameDurTicks > 0 {
		video.Framerate = float64(manifest.Video.Timescale) / float64(manifest.Video.FrameDurTicks)
	}
	audio := Track{
		Name:        audioName,
		Packaging:   PackagingLOC,
		Role:        RoleAudio,
		IsLive:      true,
		Codec:       manifest.Audio.Codec,
		Samplerate:  manifest.Audio.SampleRate,
		RenderGroup: 1,
		InitRef:     audioInitID,
	}
	if manifest.Audio.Channels > 0 {
		audio.ChannelConfig = fmt.Sprint(manifest.Audio.Channels)
	}

	var videoBytes, audioBytes int
	for _, gop := range loaded.GOPs {
		gopVideo, gopAudio := 0, 0
		for _, frame := range gop.Video {
			gopVideo += len(frame.Data)
		}
		for _, frame := range gop.Audio {
			gopAudio += len(frame.Data)
		}
		videoBytes += gopVideo
		audioBytes += gopAudio
		video.Bitrate = max(video.Bitrate, bitsPerSecond(gopVideo, gop.Duration))
		audio.Bitrate = max(audio.Bitrate, bitsPerSecond(gopAudio, gop.Duration))
		video.MaxGopDuration = max(video.MaxGopDuration, int(math.Ceil(float64(gop.Duration)/float64(time.Millisecond))))
	}
	video.AvgBitrate = bitsPerSecond(videoBytes, loaded.Duration)
	audio.AvgBitrate = bitsPerSecond(audioBytes, loaded.Duration)

	catalog := &Catalog{
		Version: CatalogVersion,
		Tracks:  []Track{video, audio},
		InitDataList: []InitData{
			{ID: videoInitID, Type: InitDataTrackProperty, Data: propertyHex(loc.PropVideoConfig)},
			{ID: audioInitID, Type: InitDataTrackProperty, Data: propertyHex(loc.PropAudioConfig)},
		},
	}
	if err := catalog.Validate(); err != nil {
		return nil, err
	}
	return catalog, nil
}

// bitsPerSecond is n bytes over d, rounded up.
func bitsPerSecond(n int, d time.Duration) int {
	if d <= 0 {
		return 0
	}
	return int(math.Ceil(float64(n) * 8 / d.Seconds()))
}

// propertyHex is a property type in hex notation, as init data refers to
// it (M§5.1.7, Table 3): "0x0D". The spec doesn't say whether the 0x prefix
// is included; this is the form it writes the types in (M§12.2).
func propertyHex(typ uint64) string { return fmt.Sprintf("0x%02X", typ) }

// Validate checks what MSF requires of a catalog: a version; on every track
// a name (unique within its namespace), packaging and isLive (which the
// struct always writes); the per-(packaging, role) fields of M§5.2.4.1
// Table 6; targetLatency and buffers not both set; init data entries with
// unique ids and a known type; and every initRef naming one.
func (c *Catalog) Validate() error {
	var problems []error
	if c.Version == "" {
		problems = append(problems, errors.New("no version"))
	}
	initIDs := make(map[string]bool)
	for _, entry := range c.InitDataList {
		switch {
		case entry.ID == "":
			problems = append(problems, errors.New("init data with no id"))
		case initIDs[entry.ID]:
			problems = append(problems, fmt.Errorf("init data id %q used twice", entry.ID))
		}
		initIDs[entry.ID] = true
		switch entry.Type {
		case InitDataInline, InitDataTrackProperty, InitDataObjectProperty:
		default:
			problems = append(problems, fmt.Errorf("init data %q: unknown type %q", entry.ID, entry.Type))
		}
		if entry.Data == "" {
			problems = append(problems, fmt.Errorf("init data %q: no data", entry.ID))
		}
	}
	type trackKey struct{ namespace, name string }
	names := make(map[trackKey]bool)
	for index, track := range c.Tracks {
		label := fmt.Sprintf("track %d (%q)", index, track.Name)
		if track.Name == "" {
			problems = append(problems, fmt.Errorf("%s: no name", label))
		} else if key := (trackKey{track.Namespace, track.Name}); names[key] {
			problems = append(problems, fmt.Errorf("%s: name used twice", label))
		} else {
			names[key] = true
		}
		if track.Packaging == "" {
			problems = append(problems, fmt.Errorf("%s: no packaging", label))
		}
		missing := func(field string, absent bool) {
			if absent {
				problems = append(problems, fmt.Errorf("%s: %s %s track needs %s", label, track.Packaging, track.Role, field))
			}
		}
		if track.Packaging == PackagingLOC {
			switch track.Role {
			case RoleVideo:
				missing("codec", track.Codec == "")
				missing("bitrate", track.Bitrate == 0)
				missing("framerate", track.Framerate == 0)
			case RoleAudio:
				missing("codec", track.Codec == "")
				missing("bitrate", track.Bitrate == 0)
				missing("samplerate", track.Samplerate == 0)
				missing("channelConfig", track.ChannelConfig == "")
			}
		}
		if track.TargetLatency != 0 && track.Buffers != nil {
			problems = append(problems, fmt.Errorf("%s: both targetLatency and buffers", label))
		}
		if track.InitRef != "" && !initIDs[track.InitRef] {
			problems = append(problems, fmt.Errorf("%s: initRef %q isn't in initDataList", label, track.InitRef))
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("msf: invalid catalog: %w", errors.Join(problems...))
	}
	return nil
}
