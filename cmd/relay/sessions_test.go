package main

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// fakeRunner runs until it is told to go away (if leaves) or stopped.
type fakeRunner struct {
	leaves  bool // Goaway ends Run, like a client that moves straight away
	started chan struct{}
	end     chan struct{}
	once    sync.Once

	goaways atomic.Int32
	closes  []wire.SessionErrorCode // only written when refused, before run returns
	ran     atomic.Bool
}

func newRunner(leaves bool) *fakeRunner {
	return &fakeRunner{leaves: leaves, started: make(chan struct{}), end: make(chan struct{})}
}

func (f *fakeRunner) Run() error {
	f.ran.Store(true)
	close(f.started)
	<-f.end
	return nil
}

func (f *fakeRunner) Goaway(string, time.Duration) {
	f.goaways.Add(1)
	if f.leaves {
		f.stop()
	}
}

func (f *fakeRunner) CloseWithError(code wire.SessionErrorCode, _ string) {
	f.closes = append(f.closes, code)
}

func (f *fakeRunner) stop() { f.once.Do(func() { close(f.end) }) }

func waitCtx(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), d)
	t.Cleanup(cancel)
	return ctx
}

func TestSessionsDrain(t *testing.T) {
	tr := newSessions()
	r := newRunner(true)
	result := make(chan error, 1)
	go func() { result <- tr.run(r) }()
	<-r.started

	assert.False(t, tr.draining())
	tr.goawayAll("", time.Second)
	assert.True(t, tr.draining())
	assert.Equal(t, int32(1), r.goaways.Load())

	assert.True(t, tr.wait(waitCtx(t, time.Second)), "the session left after GOAWAY")
	assert.NoError(t, <-result)
	assert.Empty(t, tr.live)
}

func TestSessionsRefuseAfterShutdown(t *testing.T) {
	tr := newSessions()
	tr.goawayAll("", time.Second)

	r := newRunner(false)
	assert.ErrorIs(t, tr.run(r), errShuttingDown)
	assert.False(t, r.ran.Load(), "a refused session isn't run")
	assert.Equal(t, []wire.SessionErrorCode{wire.ErrCodeNoError}, r.closes)
}

func TestSessionsWaitTimesOut(t *testing.T) {
	tr := newSessions()
	r := newRunner(false) // ignores GOAWAY
	go tr.run(r)
	<-r.started

	tr.goawayAll("", time.Second)
	assert.False(t, tr.wait(waitCtx(t, 20*time.Millisecond)))

	r.stop() // the hard close
	assert.True(t, tr.wait(waitCtx(t, time.Second)), "wait can be called again")
}

// TestSessionsRunRacesShutdown is the old main.go TODO: sessions arriving
// while shutdown starts. Under -race, every session is either refused or
// reached by GOAWAY, and wait never returns while one is still running.
func TestSessionsRunRacesShutdown(t *testing.T) {
	for range 50 {
		tr := newSessions()
		runners := make([]*fakeRunner, 20)
		var starters sync.WaitGroup
		for i := range runners {
			runners[i] = newRunner(true)
			starters.Go(func() { _ = tr.run(runners[i]) })
		}
		tr.goawayAll("", time.Second)
		require.True(t, tr.wait(waitCtx(t, 5*time.Second)))
		starters.Wait()

		for _, r := range runners {
			refused := len(r.closes) == 1
			assert.True(t, refused != r.ran.Load(), "either refused or run")
			if r.ran.Load() {
				assert.Equal(t, int32(1), r.goaways.Load(), "a session that ran got GOAWAY")
			}
		}
	}
}
