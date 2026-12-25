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
	params wire.SubscriptionParams // the SUBSCRIBE's
	alias  uint64
	reply  *wire.SubscribeOK
	cached *track.Track
	fill   *Fill // nil: no fill asked for

	// updateMu keeps a waiter's place in line in step with its update on
	// the wire: replies carry no Request ID, only their order (T§9.5).
	updateMu sync.Mutex
	// credits holds one token per outstanding update when the publisher
	// set MAX_REQUEST_UPDATES (nil: no limit, T§9.1.7).
	credits chan struct{}

	cancel context.CancelFunc // set by run
	ready  chan struct{}      // closed once cancel is set
	done   chan struct{}      // closed when the subscription has ended

	goaway         *wire.Goaway  // written once, before goawayReceived is closed
	goawayReceived chan struct{} // closed when the publisher's GOAWAY arrives

	mu          sync.Mutex
	result      *wire.PublishDone
	err         error
	ended       bool
	waiters     []chan updateReply // updates awaiting their reply, in order
	updateFills []uint64           // Request IDs of fills asked for by updates
}

// updateReply is the reply to one REQUEST_UPDATE.
type updateReply struct {
	ok  *wire.RequestOK
	err error
}

// UpdateResult is a successful REQUEST_UPDATE's outcome.
type UpdateResult struct {
	RequestID uint64          // the update's own (T§6.4.2.1); its fill stream carries it
	OK        *wire.RequestOK // LARGEST_OBJECT
	Fill      *Fill           // the fill it asked for, or nil
}

// errSubscriptionEnded: an update's subscription ended before its reply.
var errSubscriptionEnded = errors.New("relay: the subscription ended")

func newUpstream(peer *Peer, stream *session.RequestStream, params wire.SubscriptionParams, reply *wire.SubscribeOK,
	cached *track.Track, fill *Fill, maxUpdates uint64) *Upstream {
	var credits chan struct{}
	if maxUpdates > 0 {
		credits = make(chan struct{}, min(maxUpdates, 1<<16))
	}
	return &Upstream{
		peer:           peer,
		stream:         stream,
		params:         params,
		credits:        credits,
		alias:          reply.TrackAlias,
		reply:          reply,
		cached:         cached,
		fill:           fill,
		ready:          make(chan struct{}),
		done:           make(chan struct{}),
		goawayReceived: make(chan struct{}),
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

// Goaway returns the GOAWAY the publisher sent on the subscription's request
// stream (T§9.2), or nil. The subscription carries on until the publisher
// resets it (with GOING_AWAY) or it is cancelled; re-issuing the SUBSCRIBE
// at the New Session URI (empty: this session) is the caller's job.
func (u *Upstream) Goaway() *wire.Goaway {
	select {
	case <-u.goawayReceived:
		return u.goaway // safe: written before goawayReceived was closed
	default:
		return nil
	}
}

// GoawayReceived is closed when the publisher's GOAWAY arrives.
func (u *Upstream) GoawayReceived() <-chan struct{} { return u.goawayReceived }

// Done is closed when the subscription has ended.
func (u *Upstream) Done() <-chan struct{} { return u.done }

// Result returns, once Done is closed, the publisher's PUBLISH_DONE, or why
// the subscription ended without one.
func (u *Upstream) Result() (*wire.PublishDone, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.result, u.err
}

// Update sends a REQUEST_UPDATE (T§9.5) with params (absent ones keep their
// value) and waits for its reply. A fill it asks for comes back in the
// result, to read like Fill. A REQUEST_ERROR is returned as *RejectedError;
// the publisher then ends the subscription (PUBLISH_DONE UPDATE_FAILED,
// T§9.5.1). With the publisher's MAX_REQUEST_UPDATES updates outstanding,
// it waits for a reply first (T§9.1.7). If ctx ends while waiting for the
// reply, the update has still been sent.
func (u *Upstream) Update(ctx context.Context, params wire.SubscriptionParams) (*UpdateResult, error) {
	if u.credits != nil {
		select {
		case u.credits <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-u.done:
			return nil, errSubscriptionEnded
		}
	}
	reply := make(chan updateReply, 1)
	requestID, fill, err := u.sendUpdate(params, reply)
	if err != nil {
		u.releaseCredit()
		return nil, err
	}
	select {
	case result := <-reply:
		if result.err != nil {
			return nil, result.err
		}
		return &UpdateResult{RequestID: requestID, OK: result.ok, Fill: fill}, nil
	case <-ctx.Done():
		return nil, ctx.Err() // its reply is still consumed in order
	}
}

// sendUpdate queues reply for the update's answer and sends the update. A
// fill it asks for is registered under the update's own Request ID first
// (T§3.4), so its stream can't arrive before it.
func (u *Upstream) sendUpdate(params wire.SubscriptionParams, reply chan updateReply) (uint64, *Fill, error) {
	u.updateMu.Lock()
	defer u.updateMu.Unlock()
	u.mu.Lock()
	ended := u.ended
	u.mu.Unlock()
	if ended {
		return 0, nil, errSubscriptionEnded
	}
	requestID := u.stream.NextRequestID()
	var fill *Fill
	if params.Fill != nil {
		fill = newFill(fillOrder(params.Fill, u.params))
		if err := u.peer.fills.Register(requestID, fill); err != nil {
			return 0, nil, err
		}
	}
	u.mu.Lock()
	u.waiters = append(u.waiters, reply)
	if fill != nil {
		u.updateFills = append(u.updateFills, requestID)
	}
	u.mu.Unlock()
	if err := u.stream.Send(&wire.RequestUpdate{RequestID: requestID, Params: params}); err != nil {
		u.mu.Lock()
		u.waiters = u.waiters[:len(u.waiters)-1] // ours is last: updateMu is held
		u.mu.Unlock()
		if fill != nil {
			u.peer.fills.Unregister(requestID)
		}
		return 0, nil, err
	}
	return requestID, fill, nil
}

// releaseCredit returns one MAX_REQUEST_UPDATES credit.
func (u *Upstream) releaseCredit() {
	if u.credits != nil {
		select {
		case <-u.credits:
		default:
		}
	}
}

// deliverReply hands a REQUEST_OK or REQUEST_ERROR to the oldest waiting
// update. A reply nobody waits for is UNEXPECTED_MESSAGE.
func (u *Upstream) deliverReply(typ uint64, body []byte) error {
	u.mu.Lock()
	if len(u.waiters) == 0 {
		u.mu.Unlock()
		return &wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: "a reply with no REQUEST_UPDATE outstanding"}
	}
	waiter := u.waiters[0]
	u.waiters = u.waiters[1:]
	u.mu.Unlock()
	u.releaseCredit()

	var result updateReply
	if typ == wire.MsgRequestOK {
		ok, err := wire.DecodeRequestOK(body)
		if err == nil {
			err = ok.Validate(wire.MsgRequestUpdate)
		}
		if err != nil {
			return err
		}
		result.ok = ok
	} else {
		rejection, err := wire.DecodeRequestError(body)
		if err != nil {
			return err
		}
		result.err = &RejectedError{RequestError: rejection}
	}
	waiter <- result
	return nil
}

// fillOrder is the group order a fill is decoded with: its own, else the
// subscription's, else Ascending.
func fillOrder(fill *wire.SubscriptionParams, subscription wire.SubscriptionParams) wire.GroupOrder {
	switch {
	case fill.GroupOrder != 0:
		return fill.GroupOrder
	case subscription.GroupOrder != 0:
		return subscription.GroupOrder
	}
	return wire.GroupOrderAscending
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
	u.result, u.err, u.ended = result, err, true
	waiters := u.waiters
	u.waiters = nil
	updateFills := u.updateFills
	u.mu.Unlock()
	for _, waiter := range waiters {
		waiter <- updateReply{err: errSubscriptionEnded}
	}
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
		for _, requestID := range updateFills {
			if fill, ok := u.peer.fills.Lookup(requestID); ok {
				u.peer.fills.Unregister(requestID)
				fill.finish(ErrNoFillStream)
			}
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
		if typ == wire.MsgGoaway { // the session checked the rules (T§9.2)
			goaway, err := wire.DecodeGoaway(body)
			if err != nil {
				return nil, err
			}
			u.goaway = goaway
			close(u.goawayReceived)
			continue
		}
		if typ == wire.MsgRequestOK || typ == wire.MsgRequestError {
			if err := u.deliverReply(typ, body); err != nil {
				cancelUpstream(u.stream)
				return nil, err
			}
			continue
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
