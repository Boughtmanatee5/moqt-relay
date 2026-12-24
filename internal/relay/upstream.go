package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/session"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// upstreamLinger is how long a finished subscription's Track Alias stays
// registered: data streams closed before PUBLISH_DONE can still be arriving
// after it (T§9.9 has the subscriber keep its state a while).
const upstreamLinger = 2 * time.Second

// RejectedError is a REQUEST_ERROR answering one of our requests.
type RejectedError struct {
	RequestError *wire.RequestError
}

func (e *RejectedError) Error() string {
	return fmt.Sprintf("request refused: %v: %s", e.RequestError.Code, e.RequestError.Reason)
}

// Upstream is a subscription we made (Peer.Subscribe), received into its
// own track. It ends when the publisher sends PUBLISH_DONE, when the request
// stream fails, when the subscription's context ends, on Cancel, or when the
// track turns out malformed (T§12.1); in the last three it cancels with
// STOP_SENDING and a reset.
type Upstream struct {
	peer   *Peer
	stream *session.RequestStream
	alias  uint64
	reply  *wire.SubscribeOK
	cached *track.Track
	fill   *Fill // nil: no fill asked for

	cancel context.CancelFunc // set by run
	ready  chan struct{}      // closed once cancel is set
	done   chan struct{}      // closed when the subscription has ended

	mu     sync.Mutex
	result *wire.PublishDone
	err    error
}

func newUpstream(peer *Peer, stream *session.RequestStream, reply *wire.SubscribeOK, cached *track.Track, fill *Fill) *Upstream {
	return &Upstream{
		peer:   peer,
		stream: stream,
		alias:  reply.TrackAlias,
		reply:  reply,
		cached: cached,
		fill:   fill,
		ready:  make(chan struct{}),
		done:   make(chan struct{}),
	}
}

// Track returns the track the subscription's objects are received into.
func (u *Upstream) Track() *track.Track { return u.cached }

// Reply returns the SUBSCRIBE_OK: Track Alias, Largest Object, Track Properties.
func (u *Upstream) Reply() *wire.SubscribeOK { return u.reply }

// RequestID returns the SUBSCRIBE's Request ID, which its fill stream carries.
func (u *Upstream) RequestID() uint64 { return u.stream.ID() }

// Fill returns the subscription's fill, or nil if it didn't ask for one.
// Its objects aren't in Track (see Fill). If no fill stream arrives (an
// empty range, or a paused subscription), Next reports that once the
// subscription has ended.
func (u *Upstream) Fill() *Fill { return u.fill }

// Done is closed when the subscription has ended.
func (u *Upstream) Done() <-chan struct{} { return u.done }

// Result returns, once Done is closed, the publisher's PUBLISH_DONE, or why
// the subscription ended without one.
func (u *Upstream) Result() (*wire.PublishDone, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.result, u.err
}

// Cancel cancels the subscription (STOP_SENDING and a reset, T§6.4.2.3).
func (u *Upstream) Cancel() {
	<-u.ready
	u.cancel()
}

// run reads the request stream until the subscription ends, then
// unregisters the Track Alias after upstreamLinger.
func (u *Upstream) run(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	u.cancel = cancel
	close(u.ready)
	defer cancel()

	go u.watchMalformed(ctx)
	go func() { // cancellation unblocks the read below
		<-ctx.Done()
		select {
		case <-u.done:
		default:
			cancelUpstream(u.stream)
		}
	}()

	result, err := u.read()
	u.mu.Lock()
	u.result, u.err = result, err
	u.mu.Unlock()
	if result != nil {
		_ = u.stream.Close() // the subscriber FINs after PUBLISH_DONE (T§6.4.2.2)
	}
	close(u.done)
	time.AfterFunc(upstreamLinger, func() {
		u.peer.aliases.Unregister(u.alias)
		if u.fill != nil {
			u.peer.fills.Unregister(u.stream.ID())
			u.fill.finish(ErrNoFillStream) // no-op if the fill stream came and ended
		}
	})
}

// read reads the publisher's messages until PUBLISH_DONE or an error.
func (u *Upstream) read() (*wire.PublishDone, error) {
	for {
		typ, body, err := u.stream.ReadMessage()
		switch {
		case errors.Is(err, io.EOF):
			return nil, errors.New("relay: request stream ended without PUBLISH_DONE")
		case err != nil:
			return nil, err
		}
		if typ == wire.MsgRequestOK || typ == wire.MsgRequestError {
			continue // replies to REQUEST_UPDATEs (step 4)
		}
		if typ != wire.MsgPublishDone {
			cancelUpstream(u.stream)
			return nil, &wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: fmt.Sprintf("message %#x on a subscription", typ)}
		}
		return wire.DecodePublishDone(body)
	}
}

// watchMalformed cancels the subscription if its track turns out
// malformed (T§12.1).
func (u *Upstream) watchMalformed(ctx context.Context) {
	cursor := u.cached.Cursor(wire.Location{})
	for {
		_, err := cursor.Next(ctx)
		switch {
		case errors.Is(err, track.ErrMalformedTrack):
			u.cancel()
			return
		case errors.Is(err, track.ErrTooFarBehind):
			cursor = u.cached.Cursor(wire.Location{}) // starts again at the cache's floor
		case err != nil:
			return // ctx ended, or End of Track
		}
	}
}

// cancelUpstream cancels a request of ours: STOP_SENDING for the reply
// side, a reset for ours (T§6.4.2.3).
func cancelUpstream(stream *session.RequestStream) {
	stream.Stop(wire.StreamErrCancelled)
	stream.Reset(wire.StreamErrCancelled)
}
