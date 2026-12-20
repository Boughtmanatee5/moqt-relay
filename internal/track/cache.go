package track

import (
	"errors"
	"sync"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// ErrTrackExists: a track with the same Full Track Name is already cached.
var ErrTrackExists = errors.New("track: track already exists")

// Cache is the relay's set of tracks, keyed by Full Track Name.
type Cache struct {
	mu     sync.RWMutex
	tracks map[wire.Key]*Track // key: FullTrackName.Key(), the canonical wire encoding
}

// NewCache returns an empty cache.
func NewCache() *Cache {
	return &Cache{tracks: make(map[wire.Key]*Track)}
}

// Add caches track, or returns ErrTrackExists if its name is taken.
func (c *Cache) Add(track *Track) error {
	key := track.Name().Key()
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.tracks[key]; exists {
		return ErrTrackExists
	}
	c.tracks[key] = track
	return nil
}

// Get returns the track with this name, if cached.
func (c *Cache) Get(name wire.FullTrackName) (*Track, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	track, found := c.tracks[name.Key()]
	return track, found
}

// Remove drops the track with this name, if cached. Cursors already reading
// it keep working.
func (c *Cache) Remove(name wire.FullTrackName) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.tracks, name.Key())
}
