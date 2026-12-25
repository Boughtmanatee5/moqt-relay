package track

import (
	"context"
	"errors"
	"sync"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// ErrWatchClosed: the namespace watch was closed.
var ErrWatchClosed = errors.New("track: namespace watch closed")

// NamespaceEvent is a change in the cache's namespaces.
type NamespaceEvent struct {
	Namespace wire.Namespace
	// Gone: the namespace's last track was removed; otherwise its first was
	// added.
	Gone bool
}

// NamespaceWatch reports changes in a Cache's namespaces
// (Cache.WatchNamespaces), in order, for one consumer. Events queue without
// limit so the cache never waits for a slow consumer; there are only as many
// as namespaces come and go.
type NamespaceWatch struct {
	cache *Cache

	mu      sync.Mutex
	events  []NamespaceEvent
	closed  bool
	changed chan struct{} // closed and replaced on every push and on Close
}

func newNamespaceWatch(cache *Cache) *NamespaceWatch {
	return &NamespaceWatch{cache: cache, changed: make(chan struct{})}
}

// push queues an event.
func (w *NamespaceWatch) push(event NamespaceEvent) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}
	w.events = append(w.events, event)
	w.wake()
}

// wake wakes Next. The caller holds w.mu.
func (w *NamespaceWatch) wake() {
	close(w.changed)
	w.changed = make(chan struct{})
}

// Next returns the next change, waiting for one. It returns ErrWatchClosed
// once the watch is closed, or ctx's error.
func (w *NamespaceWatch) Next(ctx context.Context) (NamespaceEvent, error) {
	for {
		w.mu.Lock()
		if w.closed {
			w.mu.Unlock()
			return NamespaceEvent{}, ErrWatchClosed
		}
		if len(w.events) > 0 {
			event := w.events[0]
			w.events = w.events[1:]
			w.mu.Unlock()
			return event, nil
		}
		changed := w.changed
		w.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return NamespaceEvent{}, ctx.Err()
		}
	}
}

// Close stops the watch; Next returns ErrWatchClosed. Closing twice is fine.
func (w *NamespaceWatch) Close() {
	w.cache.unwatch(w)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}
	w.closed, w.events = true, nil
	w.wake()
}
