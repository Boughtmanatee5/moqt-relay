package relay

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// ErrNoFillStream: the subscription ended without the publisher opening a
// fill stream (its fill range was empty, or the subscription was paused).
var ErrNoFillStream = errors.New("relay: no fill stream arrived")

// Fills maps one session's Request IDs to the fills our subscriptions asked
// for, so the Receiver can route an incoming fill stream (FETCH_HEADER
// carries the subscription's Request ID, T§3.4). It is safe for concurrent use.
type Fills struct {
	mu      sync.Mutex
	targets map[uint64]*Fill
}

// NewFills returns an empty table.
func NewFills() *Fills { return &Fills{targets: make(map[uint64]*Fill)} }

// Register routes the fill stream for requestID to fill.
func (f *Fills) Register(requestID uint64, fill *Fill) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, used := f.targets[requestID]; used {
		return fmt.Errorf("relay: a fill for request %d is already registered", requestID)
	}
	f.targets[requestID] = fill
	return nil
}

// Unregister removes requestID's fill.
func (f *Fills) Unregister(requestID uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.targets, requestID)
}

// Lookup returns requestID's fill.
func (f *Fills) Lookup(requestID uint64) (*Fill, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fill, ok := f.targets[requestID]
	return fill, ok
}

// FillEntry is one entry received on a fill stream.
type FillEntry struct {
	wire.FetchEntry
	Arrived time.Time
}

// Fill is a subscription's fill, or a FETCH's response, as it arrives: the
// entries of its FETCH stream in stream order, for one consumer. The Receiver pushes entries
// without ever blocking, since a stream left unread holds connection
// flow-control credit; the queue is bounded by the publisher's cache window.
//
// Fill objects aren't put in the subscriber's track: they are older than
// objects the subscription may already have delivered, and the track only
// accepts objects in order (Phase 11 adds out-of-order inserts).
type Fill struct {
	order wire.GroupOrder

	mu      sync.Mutex
	claimed bool // a stream has arrived for it
	entries []FillEntry
	next    int   // the consumer's position
	end     error // once ended: io.EOF for a FIN, or why it ended
	ended   bool
	changed chan struct{} // closed and replaced on every push and on finish
	done    chan struct{} // closed on finish
}

func newFill(order wire.GroupOrder) *Fill {
	return &Fill{order: order, changed: make(chan struct{}), done: make(chan struct{})}
}

// hasStream reports whether a stream has arrived for the fill.
func (f *Fill) hasStream() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.claimed
}

// Done is closed once the fill has ended: its stream finished or failed,
// or no stream will come. Entries may still be waiting for Next.
func (f *Fill) Done() <-chan struct{} { return f.done }

// claim reports whether this is the fill's first stream.
func (f *Fill) claim() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.claimed || f.ended {
		return false
	}
	f.claimed = true
	return true
}

func (f *Fill) push(entry FillEntry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries = append(f.entries, entry)
	f.wake()
}

// finish ends the fill with err (io.EOF: complete). Only the first call counts.
func (f *Fill) finish(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ended {
		return
	}
	f.end, f.ended = err, true
	close(f.done)
	f.wake()
}

// wake wakes the consumer. The caller holds f.mu.
func (f *Fill) wake() {
	close(f.changed)
	f.changed = make(chan struct{})
}

// Next returns the next entry. After the last one it returns io.EOF if the
// fill stream ended with FIN, or the stream's error (a reset, with its code
// via moqtransport.StreamErrorCode), or that no fill stream arrived.
func (f *Fill) Next(ctx context.Context) (FillEntry, error) {
	for {
		f.mu.Lock()
		if f.next < len(f.entries) {
			entry := f.entries[f.next]
			f.next++
			f.mu.Unlock()
			return entry, nil
		}
		if f.ended {
			f.mu.Unlock()
			return FillEntry{}, f.end
		}
		changed := f.changed
		f.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return FillEntry{}, ctx.Err()
		}
	}
}
