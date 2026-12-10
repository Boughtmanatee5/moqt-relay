package session

import (
	"context"
	"math"
	"net"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
)

// fakeTransport records CloseWithError calls. The embedded nil Session makes
// any method the session starts calling unexpectedly panic loudly.
type fakeTransport struct {
	moqtransport.Session
	ctx     context.Context
	cancel  context.CancelFunc
	maxCode uint64
	mu      sync.Mutex
	closes  []uint64
}

func newFake(maxCode uint64) *fakeTransport {
	ctx, cancel := context.WithCancel(context.Background())
	return &fakeTransport{ctx: ctx, cancel: cancel, maxCode: maxCode}
}

func (f *fakeTransport) Context() context.Context { return f.ctx }
func (f *fakeTransport) RemoteAddr() net.Addr     { return &net.UDPAddr{} }
func (f *fakeTransport) CloseWithError(code uint64, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes = append(f.closes, code)
	if code > f.maxCode {
		return &moqtransport.CodeRangeError{Code: code, Max: f.maxCode}
	}
	f.cancel()
	return nil
}

func (f *fakeTransport) closeCodes() []uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]uint64(nil), f.closes...)
}

func TestCloseFallsBackToInternalError(t *testing.T) {
	ft := newFake(math.MaxUint32)
	s := New(t.Context(), ft)

	s.CloseWithError(1<<40, "huge") // blocks until the watcher has finished

	assert.Equal(t, []uint64{1 << 40, codeInternalError}, ft.closeCodes())
}

func TestCloseWithErrorSendsCode(t *testing.T) {
	ft := newFake(math.MaxUint32)
	s := New(t.Context(), ft)

	s.CloseWithError(0x3, "protocol violation")

	assert.Equal(t, []uint64{0x3}, ft.closeCodes())
}

func TestShutdownClosesWithNoError(t *testing.T) {
	ft := newFake(math.MaxUint32)
	parent, cancel := context.WithCancel(t.Context())
	New(parent, ft)

	cancel()        // relay shutdown
	<-ft.ctx.Done() // the watcher has closed the transport

	assert.Equal(t, []uint64{codeNoError}, ft.closeCodes())
}

func TestPeerCloseDoesNotCloseAgain(t *testing.T) {
	ft := newFake(math.MaxUint32)
	s := New(t.Context(), ft)

	ft.cancel() // the peer closed the transport
	<-s.done

	assert.Empty(t, ft.closeCodes())
	assert.Error(t, s.ctx.Err(), "session context should be cancelled")
}
