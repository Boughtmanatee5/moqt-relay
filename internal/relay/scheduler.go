package relay

import (
	"context"
	"errors"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
)

// Scheduler defaults.
const (
	// DefaultSchedulerSlots is one write at a time: strict priority order.
	DefaultSchedulerSlots = 1
	// DefaultSchedulerChunk is the most one turn writes, so a higher
	// priority object waits at most this long behind a large keyframe.
	DefaultSchedulerChunk = 16 << 10
	// DefaultSchedulerYieldAfter is how long a turn may take before the
	// write gives up its slot.
	DefaultSchedulerYieldAfter = 25 * time.Millisecond
)

// SchedulerConfig is how a Scheduler shares a session. Zero fields mean
// their defaults.
type SchedulerConfig struct {
	// Slots is how many writes run at once. More fill a high-latency path
	// better, but let lower priorities overtake.
	Slots int
	// Chunk is the most bytes one turn writes.
	Chunk int
	// YieldAfter is each turn's write deadline. A write that can't finish
	// in time (the stream is stuck on flow control, or the path is
	// congested) gives up its slot and queues again behind every write
	// that hasn't been held up.
	YieldAfter time.Duration
	// Now returns the current time, for delivery timeouts; nil means
	// time.Now. Tests share the track's fake clock.
	Now func() time.Time
}

// ErrDeliveryTimeout: a write's delivery timeout passed before all of it
// was handed to the transport (T§5.2). The caller resets the stream with
// DELIVERY_TIMEOUT.
var ErrDeliveryTimeout = errors.New("relay: delivery timeout")

// Priority orders writes from different senders (T§5.1.2): subscriber
// priority first, then publisher priority (lower numbers go first), then a
// fill stream's write before a subscription's (rule 4: in the same group a
// fill-delivered object goes first). Rule 3's exception, that a fill whose
// group order differs from the subscription's goes second, isn't applied.
type Priority struct {
	Subscriber uint8
	Publisher  uint8
	Fill       bool // a fill stream's write
}

// Scheduler decides which of a session's senders writes next (T§5.1.2).
//
// Each sender queues at most one write at a time, the next object in its
// own order (cache order: ascending groups), so the scheduler only compares
// senders: by Priority (including fill before subscription), then first
// come first served. That covers group
// order and subgroup order within a subscription for ascending,
// one-subgroup-per-group tracks such as MSF; descending group order would
// need a sender that reads several groups at once.
//
// It exists because transport priorities can't do this: webtransport-go has
// no stream priorities, and quic-go has only 8 urgency levels. quic-go and
// webtransport-go Writes block until the data is packed into packets, so
// with one slot only one data stream per session is ever being sent, and
// the scheduler alone sets the order on both transports. Datagrams don't go
// through it: sending one never blocks.
//
// It is safe for concurrent use; one Scheduler serves one session.
type Scheduler struct {
	chunk      int
	yieldAfter time.Duration
	now        func() time.Time

	mu      sync.Mutex
	free    int             // slots not in use
	queue   []*writeRequest // waiting for a slot
	nextSeq uint64
}

// writeRequest is one Write waiting for its next turn.
type writeRequest struct {
	priority Priority
	seq      uint64 // arrival order; kept across turns
	// heldUp: the last turn hit the deadline. Such a write can't be
	// scheduled (T§5.1.1: flow control), so it ranks behind every write
	// that isn't held up, until a turn finishes in time.
	heldUp bool
	turn   chan struct{} // receives once the request is given a slot
}

// before reports whether r should get a slot before other.
func (r *writeRequest) before(other *writeRequest) bool {
	switch {
	case r.heldUp != other.heldUp:
		return !r.heldUp
	case r.priority.Subscriber != other.priority.Subscriber:
		return r.priority.Subscriber < other.priority.Subscriber
	case r.priority.Publisher != other.priority.Publisher:
		return r.priority.Publisher < other.priority.Publisher
	case r.priority.Fill != other.priority.Fill:
		return r.priority.Fill
	}
	return r.seq < other.seq
}

// NewScheduler returns a scheduler for one session.
func NewScheduler(cfg SchedulerConfig) *Scheduler {
	if cfg.Slots <= 0 {
		cfg.Slots = DefaultSchedulerSlots
	}
	if cfg.Chunk <= 0 {
		cfg.Chunk = DefaultSchedulerChunk
	}
	if cfg.YieldAfter <= 0 {
		cfg.YieldAfter = DefaultSchedulerYieldAfter
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Scheduler{chunk: cfg.Chunk, yieldAfter: cfg.YieldAfter, now: cfg.Now, free: cfg.Slots}
}

// Write writes all of b to stream, one chunk per turn. It returns:
//   - ErrDeliveryTimeout if a turn would start after expires (zero: never).
//     Bytes still in our queue haven't reached the transport, so this is
//     the check before passing an object to the transport (T§5.2), and it
//     also ends a write held up on flow control. A turn's write deadline
//     is never later than expires.
//   - ctx's error if ctx ends while waiting for a turn;
//   - any write error other than the turn's deadline (a reset stream, a
//     closed session).
//
// After an error, stream may hold part of b.
//
// Between chunks the write queues for its next turn and gives up its slot
// in one step, so the best waiting write gets the next turn, and that may
// be this one again: a lower priority write only overtakes it while it
// isn't asking.
func (s *Scheduler) Write(ctx context.Context, stream moqtransport.SendStream, priority Priority, expires time.Time, b []byte) error {
	if len(b) == 0 {
		return nil
	}
	request := s.newRequest(priority)
	if err := s.wait(ctx, request, false); err != nil {
		return err
	}
	for {
		if s.expired(expires) {
			s.release()
			return ErrDeliveryTimeout
		}
		written, err := s.writeTurn(stream, b[:min(len(b), s.chunk)], expires)
		b = b[written:]
		request.heldUp = errors.Is(err, os.ErrDeadlineExceeded)
		if (err != nil && !request.heldUp) || len(b) == 0 {
			s.release()
			return err
		}
		if err := s.wait(ctx, request, true); err != nil {
			return err
		}
	}
}

func (s *Scheduler) newRequest(priority Priority) *writeRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextSeq++
	return &writeRequest{priority: priority, seq: s.nextSeq, turn: make(chan struct{}, 1)}
}

// wait queues request and waits until it is given a slot. With
// releasing, the caller holds a slot and gives it up in the same step.
func (s *Scheduler) wait(ctx context.Context, request *writeRequest, releasing bool) error {
	s.mu.Lock()
	s.queue = append(s.queue, request)
	if releasing {
		s.free++
	}
	s.dispatch()
	s.mu.Unlock()

	select {
	case <-request.turn:
		return nil
	case <-ctx.Done():
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if index := slices.Index(s.queue, request); index >= 0 {
		s.queue = slices.Delete(s.queue, index, index+1)
		return ctx.Err()
	}
	// The slot was given at the same moment: hand it on.
	<-request.turn
	s.free++
	s.dispatch()
	return ctx.Err()
}

// expired reports whether expires (if set) has passed.
func (s *Scheduler) expired(expires time.Time) bool {
	return !expires.IsZero() && s.now().After(expires)
}

// writeTurn writes chunk with the turn's deadline, then clears it. The
// deadline is YieldAfter from now, or sooner if the delivery timeout is.
func (s *Scheduler) writeTurn(stream moqtransport.SendStream, chunk []byte, expires time.Time) (int, error) {
	turn := s.yieldAfter
	if !expires.IsZero() {
		// expires is on s.now's clock, which may be a fake one: convert it
		// to a duration rather than comparing it with real time.
		turn = min(turn, max(expires.Sub(s.now()), time.Millisecond))
	}
	_ = stream.SetWriteDeadline(time.Now().Add(turn)) // fails only on a stream that is already gone
	written, err := stream.Write(chunk)
	_ = stream.SetWriteDeadline(time.Time{})
	return written, err
}

// release frees a slot and gives it to the best waiting request.
func (s *Scheduler) release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.free++
	s.dispatch()
}

// dispatch gives free slots to the best waiting requests. The caller holds s.mu.
func (s *Scheduler) dispatch() {
	for s.free > 0 && len(s.queue) > 0 {
		best := 0
		for index, request := range s.queue {
			if request.before(s.queue[best]) {
				best = index
			}
		}
		request := s.queue[best]
		s.queue = slices.Delete(s.queue, best, best+1)
		s.free--
		request.turn <- struct{}{}
	}
}
