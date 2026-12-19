package main

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// errShuttingDown is returned by sessions.run once shutdown has started.
var errShuttingDown = errors.New("relay shutting down: session refused")

// runner is the part of *session.Session the tracker uses.
type runner interface {
	Run() error
	Goaway(uri string, timeout time.Duration)
	CloseWithError(code wire.SessionErrorCode, reason string)
}

// sessions tracks live MOQT sessions so shutdown can send each a GOAWAY and
// wait for them to end.
//
// wg.Add only happens under mu while !closed, and wait sets closed under mu
// before it waits, so an Add can never run concurrently with a Wait at zero
// (the WaitGroup misuse the old main.go comment described).
type sessions struct {
	mu     sync.Mutex
	closed bool
	live   map[runner]struct{}
	wg     sync.WaitGroup
}

func newSessions() *sessions {
	return &sessions{live: make(map[runner]struct{})}
}

// run registers s and runs it until it ends, returning Run's result. If
// shutdown has started, s is closed with NO_ERROR instead and run returns
// errShuttingDown.
func (t *sessions) run(s runner) error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		s.CloseWithError(wire.ErrCodeNoError, "relay shutting down")
		return errShuttingDown
	}
	t.live[s] = struct{}{}
	t.wg.Add(1)
	t.mu.Unlock()

	defer func() {
		t.mu.Lock()
		delete(t.live, s)
		t.mu.Unlock()
		t.wg.Done()
	}()
	return s.Run()
}

// draining reports whether shutdown has started.
func (t *sessions) draining() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.closed
}

// goawayAll stops new registrations and asks every live session to move
// (T§6.6.1). Goaway doesn't block, so holding mu here is fine.
func (t *sessions) goawayAll(uri string, timeout time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed = true
	for s := range t.live {
		s.Goaway(uri, timeout)
	}
}

// wait stops new registrations, then waits for every registered session to
// end or for ctx. It reports whether they all ended. It may be called more
// than once.
func (t *sessions) wait(ctx context.Context) bool {
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()
	return waitTimeout(ctx, &t.wg)
}
