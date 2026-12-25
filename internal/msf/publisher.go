package msf

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/media"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// DefaultCatalogInterval is how often a fresh catalog group is published.
const DefaultCatalogInterval = time.Minute

// Config is how a Publisher publishes. Zero fields mean defaults.
type Config struct {
	Namespace wire.Namespace // default media.DefaultNamespace
	// CatalogInterval is how often a new catalog group starts (default
	// DefaultCatalogInterval). Group IDs count intervals since the Unix
	// epoch, so lengthening it across a restart would make them go back.
	CatalogInterval time.Duration
	// CatalogPriority is the catalog's Publisher Priority: 0, the highest,
	// above the tracks it describes (M§5).
	CatalogPriority uint8
	// Track is the tracks' cache config, as media.PublisherConfig's.
	Track track.Config
	Clock media.Clock // nil: the system clock
}

// Publisher publishes an MSF broadcast of the loaded media: the catalog
// track and the two LOC media tracks (media.Publisher with step 1's LOC
// properties), all in one namespace.
//
// Each catalog group holds one object, the independent catalog (M§5), then
// End of Group, so its stream ends at once. A new group starts every
// CatalogInterval, so the catalog stays in downstream caches. Group IDs
// come from the wall clock (the intervals since the Unix epoch) and
// generatedAt is the group's start, so restarts continue with higher Group
// IDs (M§6.1) and replicas with synced clocks publish identical catalog
// objects, as the media tracks do.
type Publisher struct {
	media    *media.Publisher
	catalog  *track.Track
	contents *Catalog
	cfg      Config
	clock    media.Clock
}

// NewPublisher creates the three tracks and adds them to cache.
func NewPublisher(loaded *media.Media, cache *track.Cache, cfg Config) (*Publisher, error) {
	if len(cfg.Namespace) == 0 {
		cfg.Namespace = media.DefaultNamespace
	}
	if cfg.CatalogInterval <= 0 {
		cfg.CatalogInterval = DefaultCatalogInterval
	}
	if cfg.Clock == nil {
		cfg.Clock = systemClock{}
	}
	if cfg.Track.Retention == 0 {
		cfg.Track.Retention = track.DefaultRetention
	}
	if cfg.Track.Now == nil {
		cfg.Track.Now = cfg.Clock.Now
	}
	mediaCfg, err := PublisherConfig(loaded)
	if err != nil {
		return nil, err
	}
	mediaCfg.Namespace, mediaCfg.Track, mediaCfg.Clock = cfg.Namespace, cfg.Track, cfg.Clock
	mediaPublisher, err := media.NewPublisher(loaded, cache, mediaCfg)
	if err != nil {
		return nil, err
	}
	contents, err := NewCatalog(loaded, string(mediaPublisher.Video().Name().Name), string(mediaPublisher.Audio().Name().Name))
	if err != nil {
		return nil, err
	}
	catalogTrack, err := track.New(wire.FullTrackName{Namespace: cfg.Namespace, Name: []byte(CatalogTrackName)}, nil, cfg.Track)
	if err != nil {
		return nil, err
	}
	if err := cache.Add(catalogTrack); err != nil {
		return nil, err
	}
	return &Publisher{media: mediaPublisher, catalog: catalogTrack, contents: contents, cfg: cfg, clock: cfg.Clock}, nil
}

// Catalog returns the catalog track.
func (p *Publisher) Catalog() *track.Track { return p.catalog }

// Video returns the video track.
func (p *Publisher) Video() *track.Track { return p.media.Video() }

// Audio returns the audio track.
func (p *Publisher) Audio() *track.Track { return p.media.Audio() }

// Contents returns the catalog as published, without generatedAt.
func (p *Publisher) Contents() *Catalog { return p.contents }

// Run publishes until ctx ends: the current catalog group first, so a
// catalog object precedes every media object (M§11.3), then the media and
// a new catalog group every CatalogInterval.
func (p *Publisher) Run(ctx context.Context) error {
	group, err := p.publishCatalog(p.clock.Now())
	if err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan error, 2)
	go func() { results <- p.media.Run(runCtx) }()
	go func() { results <- p.runCatalog(runCtx, group) }()
	var first error
	for range 2 {
		if err := <-results; err != nil && first == nil {
			first = err
			cancel() // one failed: stop the other
		}
	}
	if ctx.Err() != nil {
		return nil
	}
	return first
}

// runCatalog publishes a catalog group at each interval boundary after
// published, until ctx ends.
func (p *Publisher) runCatalog(ctx context.Context, published uint64) error {
	for {
		next := p.groupStart(published + 1)
		select {
		case <-p.clock.After(next.Sub(p.clock.Now().Round(0))):
		case <-ctx.Done():
			return nil
		}
		group, err := p.publishCatalog(p.clock.Now())
		if err != nil {
			return err
		}
		published = max(published, group)
	}
}

// publishCatalog publishes the catalog group for now, unless the track
// already has it, and returns its Group ID.
func (p *Publisher) publishCatalog(now time.Time) (uint64, error) {
	group := p.groupAt(now)
	if largest, ok := p.catalog.Largest(); ok && largest.Group >= group {
		return largest.Group, nil
	}
	payload, err := p.CatalogObject(group)
	if err != nil {
		return 0, err
	}
	priority := p.cfg.CatalogPriority
	if err := p.catalog.Append(&track.Object{Location: wire.Location{Group: group}, Priority: priority, Payload: payload, FirstInSubgroup: true}); err != nil {
		return 0, fmt.Errorf("msf: publishing catalog group %d: %w", group, err)
	}
	endOfGroup := &track.Object{Location: wire.Location{Group: group, Object: 1}, Priority: priority, Status: track.StatusEndOfGroup}
	if err := p.catalog.Append(endOfGroup); err != nil {
		return 0, fmt.Errorf("msf: publishing catalog End of Group %d: %w", group, err)
	}
	return group, nil
}

// CatalogObject returns the catalog JSON published as group's object 0:
// the catalog with generatedAt set to the group's start. The same group
// always gives the same bytes.
func (p *Publisher) CatalogObject(group uint64) ([]byte, error) {
	stamped := *p.contents
	stamped.GeneratedAt = p.groupStart(group).UnixMilli()
	payload, err := json.Marshal(&stamped)
	if err != nil {
		return nil, fmt.Errorf("msf: encoding the catalog: %w", err)
	}
	return payload, nil
}

// groupAt is the catalog group for wall-clock time now.
func (p *Publisher) groupAt(now time.Time) uint64 {
	since := now.Round(0).Sub(time.Unix(0, 0))
	if since < 0 {
		return 0
	}
	return uint64(since / p.cfg.CatalogInterval)
}

// groupStart is when group starts.
func (p *Publisher) groupStart(group uint64) time.Time {
	return time.Unix(0, 0).Add(time.Duration(group) * p.cfg.CatalogInterval)
}

// systemClock is the system clock, for when Config has none. (media's
// default isn't exported.)
type systemClock struct{}

func (systemClock) Now() time.Time                         { return time.Now() }
func (systemClock) After(d time.Duration) <-chan time.Time { return time.After(d) }
