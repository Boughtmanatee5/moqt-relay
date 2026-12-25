package track

import (
	"bytes"
	"errors"
	"slices"
	"sync"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// ErrTrackExists: a track with the same Full Track Name is already cached.
var ErrTrackExists = errors.New("track: track already exists")

// Cache is the relay's set of tracks, keyed by Full Track Name. It also
// knows which namespaces its tracks are in, for namespace discovery
// (WatchNamespaces).
type Cache struct {
	mu     sync.RWMutex
	tracks map[wire.Key]*Track // key: FullTrackName.Key(), the canonical wire encoding
	// namespaces counts the tracks in each namespace (key: Namespace.Key()).
	namespaces map[wire.Key]*namespaceCount
	watchers   map[*NamespaceWatch]struct{}
}

type namespaceCount struct {
	namespace wire.Namespace
	tracks    int
}

// NewCache returns an empty cache.
func NewCache() *Cache {
	return &Cache{tracks: make(map[wire.Key]*Track), namespaces: make(map[wire.Key]*namespaceCount),
		watchers: make(map[*NamespaceWatch]struct{})}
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
	namespace := track.Name().Namespace
	namespaceKey := namespace.Key()
	count, known := c.namespaces[namespaceKey]
	if !known {
		count = &namespaceCount{namespace: namespace}
		c.namespaces[namespaceKey] = count
		c.notify(NamespaceEvent{Namespace: namespace})
	}
	count.tracks++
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
	key := name.Key()
	if _, cached := c.tracks[key]; !cached {
		return
	}
	delete(c.tracks, key)
	namespaceKey := name.Namespace.Key()
	count := c.namespaces[namespaceKey]
	if count.tracks--; count.tracks == 0 {
		delete(c.namespaces, namespaceKey)
		c.notify(NamespaceEvent{Namespace: count.namespace, Gone: true})
	}
}

// WatchNamespaces returns the namespaces with cached tracks now, sorted
// field by field, and a watch that reports each change from then on: a
// namespace appears when its first track is added, and goes when its last
// is removed. Close the watch when done.
func (c *Cache) WatchNamespaces() ([]wire.Namespace, *NamespaceWatch) {
	c.mu.Lock()
	defer c.mu.Unlock()
	current := make([]wire.Namespace, 0, len(c.namespaces))
	for _, count := range c.namespaces {
		current = append(current, count.namespace)
	}
	slices.SortFunc(current, func(a, b wire.Namespace) int { return slices.CompareFunc(a, b, bytes.Compare) })
	watch := newNamespaceWatch(c)
	c.watchers[watch] = struct{}{}
	return current, watch
}

// unwatch forgets a closed watch.
func (c *Cache) unwatch(watch *NamespaceWatch) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.watchers, watch)
}

// notify queues event on every watch. The caller holds c.mu.
func (c *Cache) notify(event NamespaceEvent) {
	for watch := range c.watchers {
		watch.push(event)
	}
}
