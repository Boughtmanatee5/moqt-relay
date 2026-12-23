package relay

import (
	"context"
	"fmt"
	"sync"

	"github.com/Boughtmanatee5/moqt-relay/internal/track"
)

// Aliases maps one session's Track Aliases to cached tracks. The publisher
// chooses each alias, and it means something only within its session
// (T§3.1.3.1), so every session has its own table. The subscription code
// (Phase 6, Phase 11) registers an alias when SUBSCRIBE_OK or PUBLISH names
// it, and unregisters it when the subscription ends. It is safe for
// concurrent use.
type Aliases struct {
	mu     sync.Mutex
	tracks map[uint64]*track.Track
	// waiters are the streams waiting for an alias that isn't registered
	// yet. Register closes the channel; the last waiter to give up removes
	// it, so aliases that never arrive don't accumulate.
	waiters map[uint64]*aliasWaiter
}

type aliasWaiter struct {
	registered chan struct{}
	count      int
}

// NewAliases returns an empty table.
func NewAliases() *Aliases {
	return &Aliases{
		tracks:  make(map[uint64]*track.Track),
		waiters: make(map[uint64]*aliasWaiter),
	}
}

// Register maps alias to cached, and wakes any stream waiting for it. An
// alias already in use is an error, which the subscription code answers
// (Phase 6, Phase 11).
func (a *Aliases) Register(alias uint64, cached *track.Track) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, used := a.tracks[alias]; used {
		return fmt.Errorf("relay: Track Alias %d is already in use", alias)
	}
	a.tracks[alias] = cached
	if waiter, ok := a.waiters[alias]; ok {
		close(waiter.registered)
		delete(a.waiters, alias)
	}
	return nil
}

// Unregister removes alias. Streams already receiving for it keep their track.
func (a *Aliases) Unregister(alias uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.tracks, alias)
}

// Lookup returns the track registered for alias.
func (a *Aliases) Lookup(alias uint64) (*track.Track, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	cached, ok := a.tracks[alias]
	return cached, ok
}

// Wait returns the track once alias is registered, or ctx's error.
func (a *Aliases) Wait(ctx context.Context, alias uint64) (*track.Track, error) {
	registered, release := a.awaitRegistration(alias)
	defer release()
	select {
	case <-registered:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if cached, ok := a.Lookup(alias); ok {
		return cached, nil
	}
	return nil, fmt.Errorf("relay: Track Alias %d was unregistered again", alias)
}

// awaitRegistration returns a channel that is closed once alias is
// registered (already closed if it is), and a release func the caller must
// call when it stops waiting.
func (a *Aliases) awaitRegistration(alias uint64) (<-chan struct{}, func()) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, ok := a.tracks[alias]; ok {
		done := make(chan struct{})
		close(done)
		return done, func() {}
	}
	waiter, ok := a.waiters[alias]
	if !ok {
		waiter = &aliasWaiter{registered: make(chan struct{})}
		a.waiters[alias] = waiter
	}
	waiter.count++
	var once sync.Once
	return waiter.registered, func() {
		once.Do(func() {
			a.mu.Lock()
			defer a.mu.Unlock()
			waiter.count--
			// Register already removed it if it fired.
			if waiter.count == 0 && a.waiters[alias] == waiter {
				delete(a.waiters, alias)
			}
		})
	}
}
