package relay

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- fakes ---

// writeLog records completed Write calls across streams, in order.
type writeLog struct {
	mu      sync.Mutex
	entries []string
}

func (l *writeLog) add(entry string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = append(l.entries, entry)
}

func (l *writeLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.entries...)
}

// gatedStream is a send stream whose Writes can be held: with a gate, each
// Write waits for one value from it (or for the gate to close) and gives up
// at the write deadline, as a stream stuck on flow control does.
type gatedStream struct {
	fakeStream
	name    string
	log     *writeLog
	gate    chan struct{}
	entered chan struct{} // receives when a Write starts waiting
}

func newGatedStream(name string, log *writeLog, gated bool) *gatedStream {
	stream := &gatedStream{name: name, log: log, entered: make(chan struct{}, 100)}
	if gated {
		stream.gate = make(chan struct{})
	}
	return stream
}

func (s *gatedStream) Write(p []byte) (int, error) {
	if s.gate != nil {
		s.entered <- struct{}{}
		s.mu.Lock()
		deadline := s.deadline
		s.mu.Unlock()
		var timeout <-chan time.Time
		if !deadline.IsZero() {
			timer := time.NewTimer(time.Until(deadline))
			defer timer.Stop()
			timeout = timer.C
		}
		select {
		case <-s.gate:
		case <-timeout:
			return 0, fmt.Errorf("fake: %w", os.ErrDeadlineExceeded)
		}
	}
	s.log.add(fmt.Sprintf("%s:%d", s.name, len(p)))
	return s.fakeStream.Write(p)
}

func (s *gatedStream) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-s.entered:
	case <-time.After(time.Second):
		t.Fatalf("no Write started on %s", s.name)
	}
}

// --- helpers ---

// startWrite runs scheduler.Write on its own goroutine.
func startWrite(t *testing.T, ctx context.Context, scheduler *Scheduler, stream *gatedStream, priority Priority, size int) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- scheduler.Write(ctx, stream, priority, time.Time{}, make([]byte, size)) }()
	return done
}

// waitQueued waits until n writes are waiting for a slot.
func waitQueued(t *testing.T, scheduler *Scheduler, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return len(queuedPriorities(scheduler)) == n }, time.Second, time.Millisecond)
}

// queuedPriorities returns the priorities of the writes waiting for a slot.
func queuedPriorities(scheduler *Scheduler) []Priority {
	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	priorities := make([]Priority, len(scheduler.queue))
	for index, request := range scheduler.queue {
		priorities[index] = request.priority
	}
	return priorities
}

// holdSlot occupies scheduler's only slot until the returned func is called.
func holdSlot(t *testing.T, scheduler *Scheduler, log *writeLog) func() {
	t.Helper()
	holder := newGatedStream("holder", log, true)
	done := startWrite(t, t.Context(), scheduler, holder, Priority{}, 1)
	holder.waitEntered(t)
	return func() {
		close(holder.gate)
		require.NoError(t, waitRun(t, done))
	}
}

// --- tests ---

func TestSchedulerOrder(t *testing.T) {
	log := &writeLog{}
	scheduler := NewScheduler(SchedulerConfig{YieldAfter: time.Hour})
	release := holdSlot(t, scheduler, log)

	writes := []struct {
		name     string
		priority Priority
	}{
		{"sub5", Priority{Subscriber: 5, Publisher: 0}},
		{"pub9", Priority{Subscriber: 1, Publisher: 9}},
		{"pub2first", Priority{Subscriber: 1, Publisher: 2}},
		{"pub2second", Priority{Subscriber: 1, Publisher: 2}},
		{"pub2fill", Priority{Subscriber: 1, Publisher: 2, Fill: true}},
	}
	var done []<-chan error
	for index, write := range writes {
		done = append(done, startWrite(t, t.Context(), scheduler, newGatedStream(write.name, log, false), write.priority, 1))
		waitQueued(t, scheduler, index+1) // queue them in this order
	}
	release()
	for _, writeDone := range done {
		require.NoError(t, waitRun(t, writeDone))
	}
	assert.Equal(t, []string{"holder:1", "pub2fill:1", "pub2first:1", "pub2second:1", "pub9:1", "sub5:1"}, log.snapshot(),
		"subscriber priority, then publisher priority, then fill before subscription, then first come first served")
}

func TestSchedulerChunks(t *testing.T) {
	log := &writeLog{}
	scheduler := NewScheduler(SchedulerConfig{Chunk: 4, YieldAfter: time.Hour})
	low := newGatedStream("low", log, true)
	lowDone := startWrite(t, t.Context(), scheduler, low, Priority{Subscriber: 200}, 12)
	low.waitEntered(t) // writing its first chunk

	highDone := startWrite(t, t.Context(), scheduler, newGatedStream("high", log, false), Priority{Subscriber: 1}, 6)
	waitQueued(t, scheduler, 1)
	low.gate <- struct{}{} // the first chunk finishes; the high write gets the next turn
	require.NoError(t, waitRun(t, highDone))
	close(low.gate)
	require.NoError(t, waitRun(t, lowDone))

	assert.Equal(t, []string{"low:4", "high:4", "high:2", "low:4", "low:4"}, log.snapshot())
	written, _, _ := low.state()
	assert.Len(t, written, 12)
}

func TestSchedulerYieldsHeldUpWrite(t *testing.T) {
	log := &writeLog{}
	scheduler := NewScheduler(SchedulerConfig{YieldAfter: 20 * time.Millisecond})
	stuck := newGatedStream("stuck", log, true) // as if the peer stopped reading
	stuckDone := startWrite(t, t.Context(), scheduler, stuck, Priority{Subscriber: 1}, 8)
	stuck.waitEntered(t)

	// A lower-priority write still gets through: the stuck write gives up its
	// slot at the deadline and then ranks behind writes that aren't held up.
	otherDone := startWrite(t, t.Context(), scheduler, newGatedStream("other", log, false), Priority{Subscriber: 200}, 3)
	require.NoError(t, waitRun(t, otherDone))
	select {
	case err := <-stuckDone:
		t.Fatalf("the stuck write finished early: %v", err)
	default:
	}

	close(stuck.gate) // the peer reads again
	require.NoError(t, waitRun(t, stuckDone))
	assert.Equal(t, []string{"other:3", "stuck:8"}, log.snapshot())
	stuck.mu.Lock()
	defer stuck.mu.Unlock()
	assert.True(t, stuck.deadline.IsZero(), "the deadline is cleared after each turn")
}

func TestSchedulerSlots(t *testing.T) {
	log := &writeLog{}
	scheduler := NewScheduler(SchedulerConfig{Slots: 2, YieldAfter: time.Hour})
	first := newGatedStream("first", log, true)
	second := newGatedStream("second", log, true)
	firstDone := startWrite(t, t.Context(), scheduler, first, Priority{}, 1)
	secondDone := startWrite(t, t.Context(), scheduler, second, Priority{}, 1)
	first.waitEntered(t)
	second.waitEntered(t) // both write at once

	third := newGatedStream("third", log, false)
	thirdDone := startWrite(t, t.Context(), scheduler, third, Priority{}, 1)
	waitQueued(t, scheduler, 1) // but not three

	close(first.gate)
	close(second.gate)
	for _, done := range []<-chan error{firstDone, secondDone, thirdDone} {
		require.NoError(t, waitRun(t, done))
	}
}

func TestSchedulerCancel(t *testing.T) {
	log := &writeLog{}
	scheduler := NewScheduler(SchedulerConfig{YieldAfter: time.Hour})
	release := holdSlot(t, scheduler, log)

	ctx, cancel := context.WithCancel(t.Context())
	cancelledDone := startWrite(t, ctx, scheduler, newGatedStream("cancelled", log, false), Priority{}, 1)
	waitQueued(t, scheduler, 1)
	cancel()
	assert.ErrorIs(t, waitRun(t, cancelledDone), context.Canceled)
	assert.Empty(t, queuedPriorities(scheduler))

	release()
	require.NoError(t, waitRun(t, startWrite(t, t.Context(), scheduler, newGatedStream("next", log, false), Priority{}, 1)),
		"the slot is still usable")
	assert.Equal(t, []string{"holder:1", "next:1"}, log.snapshot())
}

func TestSchedulerReturnsWriteErrors(t *testing.T) {
	stream := newGatedStream("reset", &writeLog{}, false)
	stopped := errors.New("stopped by peer")
	stream.failWrites(stopped)
	scheduler := NewScheduler(SchedulerConfig{})
	assert.ErrorIs(t, scheduler.Write(t.Context(), stream, Priority{}, time.Time{}, []byte("x")), stopped)
	assert.NoError(t, scheduler.Write(t.Context(), newGatedStream("next", &writeLog{}, false), Priority{}, time.Time{}, []byte("x")),
		"the slot was released")
}

func TestSchedulerDeliveryTimeout(t *testing.T) {
	t.Run("expires while waiting for a turn", func(t *testing.T) {
		clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
		log := &writeLog{}
		scheduler := NewScheduler(SchedulerConfig{YieldAfter: time.Hour, Now: clock.Now})
		release := holdSlot(t, scheduler, log)

		stream := newGatedStream("late", log, false)
		done := make(chan error, 1)
		go func() {
			done <- scheduler.Write(t.Context(), stream, Priority{}, clock.Now().Add(time.Second), []byte("x"))
		}()
		waitQueued(t, scheduler, 1)
		clock.Advance(2 * time.Second)
		release()
		assert.ErrorIs(t, waitRun(t, done), ErrDeliveryTimeout)
		assert.Equal(t, []string{"holder:1"}, log.snapshot(), "nothing was handed to the transport")
		assert.NoError(t, scheduler.Write(t.Context(), newGatedStream("next", log, false), Priority{}, time.Time{}, []byte("x")),
			"the slot was released")
	})

	t.Run("expires between chunks", func(t *testing.T) {
		clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
		log := &writeLog{}
		scheduler := NewScheduler(SchedulerConfig{Chunk: 4, YieldAfter: time.Hour, Now: clock.Now})
		stream := newGatedStream("big", log, true)
		done := make(chan error, 1)
		go func() {
			done <- scheduler.Write(t.Context(), stream, Priority{}, clock.Now().Add(time.Second), make([]byte, 12))
		}()
		stream.waitEntered(t)
		clock.Advance(2 * time.Second)
		stream.gate <- struct{}{} // the first chunk goes through; the next turn is too late
		assert.ErrorIs(t, waitRun(t, done), ErrDeliveryTimeout)
		written, _, _ := stream.state()
		assert.Len(t, written, 4)
	})

	t.Run("a held-up turn ends at the expiry", func(t *testing.T) {
		scheduler := NewScheduler(SchedulerConfig{YieldAfter: time.Hour}) // the real clock
		stuck := newGatedStream("stuck", &writeLog{}, true)
		start := time.Now()
		err := scheduler.Write(t.Context(), stuck, Priority{}, start.Add(30*time.Millisecond), []byte("x"))
		assert.ErrorIs(t, err, ErrDeliveryTimeout)
		assert.Less(t, time.Since(start), 5*time.Second, "the turn's deadline is the expiry, not YieldAfter")
	})
}
