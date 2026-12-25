package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/session"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// defaultSubscriberPriority is SUBSCRIBER_PRIORITY when SUBSCRIBE omits it
// (T§9.19.7).
const defaultSubscriberPriority = 128

// errInvalidRange: an Absolute Range filter that ends before it starts.
var errInvalidRange = errors.New("relay: filter ends before it starts")

// nextObject returns Next Object (T§3.1.4): just after Largest Object, or
// {0,0} if nothing has been published.
func nextObject(largest wire.Location, hasLargest bool) wire.Location {
	switch {
	case !hasLargest:
		return wire.Location{}
	case largest.Object == math.MaxUint64:
		return wire.Location{Group: largest.Group + 1}
	}
	return wire.Location{Group: largest.Group, Object: largest.Object + 1}
}

// millisecondTimeout converts a delivery timeout parameter (ms, 0: none).
// A value too large for time.Duration means none.
func millisecondTimeout(milliseconds uint64) time.Duration {
	if milliseconds > uint64(math.MaxInt64/int64(time.Millisecond)) {
		return 0
	}
	return time.Duration(milliseconds) * time.Millisecond
}

// laterLocation returns the later of a and b.
func laterLocation(a, b wire.Location) wire.Location {
	if a.Less(b) {
		return b
	}
	return a
}

// filterStart returns where a LOCATION_FILTER starts (T§9.19.9), against
// Largest Object, without clamping to Next Object: {0,0} for no filter,
// Next Object for Next Object, {Largest.Group + 1 − StartGroup, 0} for
// Relative Start (within the Group ID range), and the given start for the
// Absolute types.
func filterStart(filter wire.LocationFilter, largest wire.Location, hasLargest bool) wire.Location {
	switch filter.Type {
	case wire.FilterNextObject:
		return nextObject(largest, hasLargest)
	case wire.FilterRelativeStart:
		var base uint64
		if hasLargest {
			base = largest.Group
			if base < math.MaxUint64 {
				base++
			}
		}
		if filter.StartGroup < base {
			return wire.Location{Group: base - filter.StartGroup}
		}
		return wire.Location{}
	case wire.FilterAbsoluteStart, wire.FilterAbsoluteStartGroupEnd, wire.FilterAbsoluteRange:
		return wire.Location{Group: filter.StartGroup, Object: filter.StartObject}
	}
	return wire.Location{} // None, or no filter
}

// filterEnd returns the last Location a LOCATION_FILTER includes (nil:
// open-ended), or errInvalidRange for an Absolute Range ending before it
// starts.
func filterEnd(filter wire.LocationFilter) (*wire.Location, error) {
	switch filter.Type {
	case wire.FilterAbsoluteStartGroupEnd:
		last := wire.Location{Group: filter.StartGroup + filter.EndGroupDelta, Object: math.MaxUint64} // the codec rejects overflow
		return &last, nil
	case wire.FilterAbsoluteRange:
		last := wire.Location{Group: filter.StartGroup + filter.EndGroupDelta, Object: filter.EndObject}
		if last.Less(wire.Location{Group: filter.StartGroup, Object: filter.StartObject}) {
			return nil, errInvalidRange
		}
		return &last, nil
	}
	return nil, nil
}

// resolveFilter turns a subscription's LOCATION_FILTER into where its
// cursor starts and the last Location it includes (nil: open-ended),
// against Largest Object at the time of the SUBSCRIBE (T§3.3.1, T§9.19.9).
//
// A subscription delivers newly published objects (T§3): the start is
// never before Next Object. Earlier objects come from a fill or FETCH. So
// Relative Start N≥1 and an Absolute Start in the past both start at Next
// Object, and Relative Start 0 at the Next Group.
func resolveFilter(filter wire.LocationFilter, largest wire.Location, hasLargest bool) (start wire.Location, end *wire.Location, err error) {
	end, err = filterEnd(filter)
	if err != nil {
		return wire.Location{}, nil, err
	}
	return laterLocation(filterStart(filter, largest, hasLargest), nextObject(largest, hasLargest)), end, nil
}

// resolveFill turns a fill's LOCATION_FILTER into the range it covers, by
// FETCH rules (T§3.4, T§9.19.9): a missing end is Largest Object, and the
// range never goes past it. Relative Start counts back from Largest Object
// (StartGroup 1: the current group). ok is false for an empty range, which
// opens no fill stream: an empty track, a start after Largest Object (Next
// Object, Relative Start 0), or an end before the start.
//
// The caller passes the same Largest Object snapshot the subscription's
// start came from, so a Next Object subscription plus an open-ended fill
// delivers each object exactly once.
func resolveFill(filter wire.LocationFilter, largest wire.Location, hasLargest bool) (from, to wire.Location, ok bool) {
	if !hasLargest {
		return wire.Location{}, wire.Location{}, false
	}
	to = largest
	switch filter.Type {
	case wire.FilterNextObject:
		return wire.Location{}, wire.Location{}, false
	case wire.FilterRelativeStart:
		base := largest.Group
		if base < math.MaxUint64 {
			base++
		}
		if filter.StartGroup < base {
			from = wire.Location{Group: base - filter.StartGroup}
		}
	case wire.FilterAbsoluteStart:
		from = wire.Location{Group: filter.StartGroup, Object: filter.StartObject}
	case wire.FilterAbsoluteStartGroupEnd:
		from = wire.Location{Group: filter.StartGroup, Object: filter.StartObject}
		if end := (wire.Location{Group: filter.StartGroup + filter.EndGroupDelta, Object: math.MaxUint64}); end.Less(to) {
			to = end
		}
	case wire.FilterAbsoluteRange:
		from = wire.Location{Group: filter.StartGroup, Object: filter.StartObject}
		if end := (wire.Location{Group: filter.StartGroup + filter.EndGroupDelta, Object: filter.EndObject}); end.Less(to) {
			to = end
		}
	}
	if to.Less(from) {
		return wire.Location{}, wire.Location{}, false
	}
	return from, to, true
}

// maxConcurrentFills caps a subscription's open fill streams. An update
// asking for another is refused with EXCESSIVE_LOAD (T§9.19.15), which ends
// the subscription (T§9.5.1).
const maxConcurrentFills = 4

// fillPlan is a fill stream to open.
type fillPlan struct {
	from, to wire.Location
	order    wire.GroupOrder
	priority uint8
}

// planFill returns the fill stream FILL_PARAMETERS ask for, or nil: none
// asked for, or an empty range. Absent parameters take the subscription's
// (T§9.19.15): its location filter, SUBSCRIBER_PRIORITY and group order.
func planFill(fill *wire.SubscriptionParams, subscriptionFilter wire.LocationFilter, subscriptionPriority uint8,
	subscriptionOrder wire.GroupOrder, largest wire.Location, hasLargest bool) *fillPlan {
	if fill == nil {
		return nil
	}
	filter := subscriptionFilter
	if fill.HasLocationFilter {
		filter = fill.LocationFilter
	}
	from, to, ok := resolveFill(filter, largest, hasLargest)
	if !ok {
		return nil
	}
	plan := &fillPlan{from: from, to: to, order: subscriptionOrder, priority: subscriptionPriority}
	if fill.GroupOrder != 0 {
		plan.order = fill.GroupOrder
	}
	if fill.HasSubscriberPriority {
		plan.priority = fill.SubscriberPriority
	}
	return plan
}

// subscription is one SUBSCRIBE being served, from SUBSCRIBE_OK until it
// ends. Its parameters change with REQUEST_UPDATE (T§9.5); every field is
// used only by run's goroutine.
type subscription struct {
	peer    *Peer
	request *session.Request
	cached  *track.Track
	alias   uint64

	// The current parameters. Updates are sticky: an absent parameter
	// keeps its value.
	filter     wire.LocationFilter
	end        *wire.Location
	paused     bool
	priority   uint8
	timeouts   track.DeliveryTimeouts
	groupOrder wire.GroupOrder // fills that don't name one use it

	ctx          context.Context // the session's
	sender       *Sender         // nil while paused, after the filter's end, or once stopped
	cancelSender context.CancelFunc
	senderDone   chan error
	// retired are the Senders that have stopped: for Stream Count, and to
	// stop their delivery timers when the subscriber goes.
	retired []*Sender
	// resumeAt is where a Sender restarted by a filter change continues:
	// the previous Sender's position, so nothing it hadn't sent is lost.
	resumeAt    wire.Location
	fills       map[*fetchSender]context.CancelFunc
	fillEnded   chan *fetchSender
	fillsOpened uint64 // fill streams opened by fills that have finished

	// goaway carries Peer.MoveSubscriptions' request to run (once).
	goaway     chan goawayRequest
	goawayOnce sync.Once
}

// goawayRequest asks a subscription to move (T§9.2).
type goawayRequest struct {
	uri     string
	timeout time.Duration
}

// newSubscription returns a subscription with SUBSCRIBE's parameters and
// their defaults (T§9.19): SUBSCRIBER_PRIORITY 128, not paused, no filter,
// Ascending.
func newSubscription(peer *Peer, req *session.Request, cached *track.Track, alias uint64, params wire.SubscriptionParams, end *wire.Location) *subscription {
	sub := &subscription{
		peer:       peer,
		request:    req,
		cached:     cached,
		alias:      alias,
		filter:     wire.LocationFilter{Type: wire.FilterNone},
		end:        end,
		paused:     params.Paused,
		priority:   defaultSubscriberPriority,
		groupOrder: wire.GroupOrderAscending,
		timeouts: track.DeliveryTimeouts{
			Object:   millisecondTimeout(params.ObjectDeliveryTimeout),
			Subgroup: millisecondTimeout(params.SubgroupDeliveryTimeout),
		},
		fills:     make(map[*fetchSender]context.CancelFunc),
		fillEnded: make(chan *fetchSender, maxConcurrentFills),
		goaway:    make(chan goawayRequest, 1),
	}
	if params.HasLocationFilter {
		sub.filter = params.LocationFilter
	}
	if params.HasSubscriberPriority {
		sub.priority = params.SubscriberPriority
	}
	if params.GroupOrder != 0 {
		sub.groupOrder = params.GroupOrder
	}
	return sub
}

// requestMessage is one message read from the request stream.
type requestMessage struct {
	typ  uint64
	body []byte
	err  error
}

// run delivers the subscription from start, with the SUBSCRIBE's fill (nil:
// none), until it ends:
//   - the Sender ends (End of Track, too far behind, a malformed track):
//     PUBLISH_DONE with the matching status and the Stream Count, then FIN;
//   - the filter's end passes: nothing more is sent, but the subscription
//     stays established (T§3.3.1); an update can move the filter;
//   - the subscriber cancels (STOP_SENDING, or a reset of its side): the
//     data and fill streams are reset with CANCELLED and so is our side; no
//     PUBLISH_DONE (T§6.4.2.3);
//   - a REQUEST_UPDATE that fails: REQUEST_ERROR, then PUBLISH_DONE
//     UPDATE_FAILED (T§9.5.1);
//   - the session closes.
//
// REQUEST_UPDATEs are applied one at a time, in order, each answered with
// REQUEST_OK (see applyUpdate). A move (requestGoaway) sends GOAWAY on the
// request stream and carries on delivering; if the subscription is still
// open when its timeout passes, its data, fill and request streams are reset
// with GOING_AWAY (T§9.2), without PUBLISH_DONE. Fill streams run alongside the Sender
// (T§3.4): PUBLISH_DONE waits for them, they count in Stream Count, and
// cancelling the subscription resets them. A PAUSED subscription starts no
// Sender and no fill.
func (sub *subscription) run(ctx context.Context, start wire.Location, fill *fillPlan) error {
	stream := sub.request.Stream
	// The subscription's own context: a GOAWAY's timeout cancels it with
	// ErrGoingAway, so its streams are reset with GOING_AWAY.
	subCtx, cancelSub := context.WithCancelCause(ctx)
	defer cancelSub(nil)
	sub.ctx = subCtx
	var goawayTimeout <-chan time.Time
	if !sub.paused {
		sub.startSender(start)
		if fill != nil {
			sub.startFill(sub.request.ID, fill)
		}
	}

	messages := make(chan requestMessage)
	readerQuit := make(chan struct{})
	defer close(readerQuit)
	go func() {
		for {
			typ, body, err := stream.ReadMessage()
			select {
			case messages <- requestMessage{typ, body, err}:
			case <-readerQuit:
				return
			}
			if err != nil {
				return
			}
		}
	}()

	for {
		select {
		case fill := <-sub.fillEnded:
			sub.fillFinished(fill) // the subscription carries on

		case err := <-sub.senderDone:
			sender := sub.retireSender()
			switch {
			case errors.Is(err, ErrFilterEnded):
				sub.resumeAt = sender.Position() // established; an update may move the filter
				continue
			case ctx.Err() != nil:
				sub.stopAll(true)
				return nil // the session is closing
			}
			sub.waitFills() // PUBLISH_DONE comes after every stream is closed (T§9.9)
			return sub.finish(publishDoneStatus(err))

		case request := <-sub.goaway:
			goaway := &wire.Goaway{NewSessionURI: request.uri, Timeout: uint64(request.timeout.Milliseconds())}
			if err := stream.Send(goaway); err != nil {
				sub.stopAll(true)
				return nil // the subscriber has gone
			}
			if request.timeout > 0 {
				timer := time.NewTimer(request.timeout)
				defer timer.Stop()
				goawayTimeout = timer.C
			}

		case <-goawayTimeout: // the subscriber didn't move in time (T§9.2)
			cancelSub(ErrGoingAway)
			sub.stopAll(true)
			stream.Reset(wire.StreamErrGoingAway)
			stream.Stop(wire.StreamErrGoingAway)
			return nil

		case <-stream.Cancelled(): // the subscriber's STOP_SENDING
			sub.stopAll(true)
			stream.Reset(wire.StreamErrCancelled)
			return nil

		case message := <-messages:
			switch {
			case message.err == io.EOF:
				messages = nil // the subscriber's FIN isn't a cancellation (T§6.4.2.2)
				continue
			case message.err != nil:
				sub.stopAll(true)
				if _, ok := errors.AsType[*wire.ProtocolError](message.err); ok {
					return message.err // a malformed message: the session closes
				}
				// The subscriber reset its side, or the session is closing.
				if ctx.Err() == nil {
					stream.Reset(wire.StreamErrCancelled)
				}
				return nil
			}
			switch message.typ {
			case wire.MsgRequestUpdate:
				update, err := wire.DecodeRequestUpdate(message.body)
				if err == nil {
					err = update.Validate(wire.MsgSubscribe)
				}
				if err != nil {
					sub.stopAll(true)
					return err
				}
				var reply wire.Message
				failure := sub.applyUpdate(update)
				if failure != nil {
					reply = failure
				} else {
					largest, hasLargest := sub.cached.Largest()
					reply = &wire.RequestOK{LargestObject: largest, HasLargestObject: hasLargest}
				}
				if err := stream.Send(reply); err != nil {
					sub.stopAll(true)
					return nil // the subscriber has gone
				}
				if failure != nil { // T§9.5.1
					sub.stopAll(false)
					return sub.finish(wire.DoneUpdateFailed)
				}
			default:
				sub.stopAll(true)
				return &wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: "unexpected message on a subscription's request stream"}
			}

		case <-ctx.Done():
			sub.stopAll(true)
			return nil
		}
	}
}

// requestGoaway asks the subscription to move: run sends GOAWAY with uri
// and timeout (0: no deadline). Only the first request counts.
func (sub *subscription) requestGoaway(uri string, timeout time.Duration) {
	sub.goawayOnce.Do(func() { sub.goaway <- goawayRequest{uri: uri, timeout: timeout} })
}

// applyUpdate applies one REQUEST_UPDATE (T§9.5). Everything is checked
// first, so a refused update changes nothing; the subscription then ends
// (T§9.5.1). Refusals:
//   - range filters (here or in its FILL_PARAMETERS): INVALID_FILTER;
//   - an Absolute Range ending before its start: INVALID_FILTER
//     (INVALID_RANGE is only defined for SUBSCRIBE and FETCH, T§12.3);
//   - a fill when maxConcurrentFills are open: EXCESSIVE_LOAD (T§9.19.15).
//
// Then, in this order:
//   - SUBSCRIBER_PRIORITY and the delivery timeouts go to the Sender for
//     the objects it hasn't scheduled yet (T§5.1.1, T§5.2);
//   - pausing stops the Sender, which resets its open streams with
//     CANCELLED (T§11.3.2 requires a reset); fills already running carry
//     on. Resuming starts a Sender at the filter's start, but not before
//     Next Object: what was published while paused isn't owed (T§3.1.1);
//   - a new LOCATION_FILTER replaces the old one, resolved now (T§9.19.9).
//     A running Sender is restarted: its open streams are reset with
//     CANCELLED (required when the start moves later or the end earlier,
//     T§11.3.2; always allowed), and the new one continues from where the
//     old one got to, or the filter's start if later, so nothing is lost;
//   - FILL_PARAMETERS opens a fill stream with the update's Request ID
//     (T§3.4), over the updated filter by default, unless paused.
//
// NEW_GROUP_REQUEST is ignored (no dynamic groups, T§9.19.19), as is
// AUTHORIZATION_TOKEN (Phase 12).
func (sub *subscription) applyUpdate(update *wire.RequestUpdate) *wire.RequestError {
	params := update.Params
	if hasRangeFilter(params.RangeFilters) || (params.Fill != nil && hasRangeFilter(params.Fill.RangeFilters)) {
		return &wire.RequestError{Code: wire.ReqErrInvalidFilter, Reason: "range filters are not supported (MAX_FILTER_RANGES is 0)"}
	}
	largest, hasLargest := sub.cached.Largest()
	filter, end := sub.filter, sub.end
	if params.HasLocationFilter {
		newEnd, err := filterEnd(params.LocationFilter)
		if err != nil {
			return &wire.RequestError{Code: wire.ReqErrInvalidFilter, Reason: err.Error()}
		}
		filter, end = params.LocationFilter, newEnd
	}
	paused := sub.paused
	if params.HasPaused {
		paused = params.Paused
	}
	wantsFill := params.Fill != nil && !paused // no fill while paused (T§3.4.1)
	if wantsFill && len(sub.fills) >= maxConcurrentFills {
		return &wire.RequestError{Code: wire.ReqErrExcessiveLoad, Reason: fmt.Sprintf("%d fill streams already open", len(sub.fills))}
	}

	if params.HasSubscriberPriority {
		sub.priority = params.SubscriberPriority
		if sub.sender != nil {
			sub.sender.SetSubscriberPriority(sub.priority)
		}
	}
	if params.HasObjectDeliveryTimeout || params.HasSubgroupDeliveryTimeout {
		if params.HasObjectDeliveryTimeout {
			sub.timeouts.Object = millisecondTimeout(params.ObjectDeliveryTimeout)
		}
		if params.HasSubgroupDeliveryTimeout {
			sub.timeouts.Subgroup = millisecondTimeout(params.SubgroupDeliveryTimeout)
		}
		if sub.sender != nil {
			sub.sender.SetDeliveryTimeouts(sub.timeouts)
		}
	}

	resuming := sub.paused && !paused
	if sub.sender != nil && (paused || params.HasLocationFilter) {
		sub.resumeAt = sub.stopSender()
	}
	sub.filter, sub.end, sub.paused = filter, end, paused
	if !paused && sub.sender == nil && (resuming || params.HasLocationFilter) {
		from := sub.resumeAt
		if resuming {
			from = nextObject(largest, hasLargest)
		}
		sub.startSender(laterLocation(filterStart(filter, largest, hasLargest), from))
	}

	if wantsFill {
		if plan := planFill(params.Fill, filter, sub.priority, sub.groupOrder, largest, hasLargest); plan != nil {
			sub.startFill(update.RequestID, plan)
		}
	}
	return nil
}

// hasRangeFilter reports whether filters has one that filters anything: an
// empty one removes a filter (T§3.3.2).
func hasRangeFilter(filters []wire.RangeFilter) bool {
	for _, filter := range filters {
		if len(filter.Value) > 0 {
			return true
		}
	}
	return false
}

// startSender starts a Sender at start with the current parameters.
func (sub *subscription) startSender(start wire.Location) {
	ctx, cancel := context.WithCancel(sub.ctx)
	sender := NewSender(sub.peer.transport, sub.peer.scheduler, sub.cached.Cursor(start), SenderConfig{
		TrackAlias:         sub.alias,
		SubscriberPriority: sub.priority,
		Timeouts:           sub.timeouts,
		End:                sub.end,
	})
	done := make(chan error, 1)
	go func() { done <- sender.Run(ctx) }()
	sub.sender, sub.cancelSender, sub.senderDone = sender, cancel, done
}

// stopSender stops the running Sender, which resets its open streams with
// CANCELLED, and returns where it got to.
func (sub *subscription) stopSender() wire.Location {
	sub.cancelSender()
	<-sub.senderDone
	return sub.retireSender().Position()
}

// retireSender forgets the Sender once its Run has returned.
func (sub *subscription) retireSender() *Sender {
	sender := sub.sender
	sub.cancelSender()
	sub.retired = append(sub.retired, sender)
	sub.sender, sub.cancelSender, sub.senderDone = nil, nil, nil
	return sender
}

// startFill opens a fill stream for requestID (the SUBSCRIBE's, or a
// REQUEST_UPDATE's, T§3.4).
func (sub *subscription) startFill(requestID uint64, plan *fillPlan) {
	ctx, cancel := context.WithCancel(sub.ctx)
	fill := &fetchSender{
		transport: sub.peer.transport,
		scheduler: sub.peer.scheduler,
		cached:    sub.cached,
		requestID: requestID,
		from:      plan.from,
		to:        plan.to,
		order:     plan.order,
		fill:      true,
	}
	fill.setPriority(plan.priority)
	sub.fills[fill] = cancel
	go func() {
		_ = fill.Run(ctx) // a fill's failure is a reset of its stream; the subscription carries on
		sub.fillEnded <- fill
	}()
}

// fillFinished forgets a fill whose Run has returned.
func (sub *subscription) fillFinished(fill *fetchSender) {
	sub.fills[fill]()
	delete(sub.fills, fill)
	if fill.opened {
		sub.fillsOpened++
	}
}

// waitFills waits for every running fill to finish.
func (sub *subscription) waitFills() {
	for len(sub.fills) > 0 {
		sub.fillFinished(<-sub.fillEnded)
	}
}

// stopAll stops the Sender and every fill, which reset their open streams
// with CANCELLED. With cancelTimers, pending subgroup delivery timeouts are
// dropped too: the subscriber has gone.
func (sub *subscription) stopAll(cancelTimers bool) {
	if sub.sender != nil {
		sub.stopSender()
	}
	for _, cancel := range sub.fills {
		cancel()
	}
	sub.waitFills()
	if cancelTimers {
		for _, sender := range sub.retired {
			sender.Stop()
		}
	}
}

// streamCount is every data stream the subscription opened: its Senders'
// and its fills'. Call it once they have all stopped.
func (sub *subscription) streamCount() uint64 {
	count := sub.fillsOpened
	for _, sender := range sub.retired {
		count += sender.StreamCount()
	}
	return count
}

// finish ends the subscription with PUBLISH_DONE and FIN (T§9.9). Every
// Sender and fill has stopped, so every data stream is already closed.
// Pending subgroup delivery timeouts keep running.
func (sub *subscription) finish(status wire.PublishDoneCode) error {
	stream := sub.request.Stream
	if err := stream.Send(&wire.PublishDone{Status: status, StreamCount: sub.streamCount(), Reason: status.String()}); err != nil {
		return nil // the subscriber has gone
	}
	_ = stream.Close()
	return nil
}

// publishDoneStatus maps how a Sender ended to a PUBLISH_DONE status.
func publishDoneStatus(err error) wire.PublishDoneCode {
	switch {
	case err == nil:
		return wire.DoneTrackEnded // End of Track was sent
	case errors.Is(err, track.ErrTooFarBehind):
		return wire.DoneTooFarBehind
	case errors.Is(err, track.ErrMalformedTrack):
		return wire.DoneMalformedTrack
	}
	return wire.DoneInternalError
}
