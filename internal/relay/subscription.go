package relay

import (
	"context"
	"errors"
	"io"
	"math"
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

// resolveFilter turns a subscription's LOCATION_FILTER into where its
// cursor starts and the last Location it includes (nil: open-ended),
// against Largest Object at the time of the SUBSCRIBE (T§3.3.1, T§9.19.9).
//
// A subscription delivers newly published objects (T§3): the start is
// never before Next Object. Earlier objects come from a fill (step 3) or
// FETCH. So Relative Start N≥1 and an Absolute Start in the past both start
// at Next Object, and Relative Start 0 at the Next Group.
func resolveFilter(filter wire.LocationFilter, largest wire.Location, hasLargest bool) (start wire.Location, end *wire.Location, err error) {
	next := nextObject(largest, hasLargest)
	switch filter.Type {
	case wire.FilterRelativeStart:
		// {Largest.Group + 1 − StartGroup, 0}, clamped to the Group ID range.
		var base uint64
		if hasLargest {
			base = largest.Group
			if base < math.MaxUint64 {
				base++
			}
		}
		group := uint64(0)
		if filter.StartGroup < base {
			group = base - filter.StartGroup
		}
		return laterLocation(wire.Location{Group: group}, next), nil, nil
	case wire.FilterAbsoluteStart:
		return laterLocation(wire.Location{Group: filter.StartGroup, Object: filter.StartObject}, next), nil, nil
	case wire.FilterAbsoluteStartGroupEnd:
		start := wire.Location{Group: filter.StartGroup, Object: filter.StartObject}
		last := wire.Location{Group: filter.StartGroup + filter.EndGroupDelta, Object: math.MaxUint64} // the codec rejects overflow
		return laterLocation(start, next), &last, nil
	case wire.FilterAbsoluteRange:
		start := wire.Location{Group: filter.StartGroup, Object: filter.StartObject}
		last := wire.Location{Group: filter.StartGroup + filter.EndGroupDelta, Object: filter.EndObject}
		if last.Less(start) {
			return wire.Location{}, nil, errInvalidRange
		}
		return laterLocation(start, next), &last, nil
	}
	return next, nil, nil // None, Next Object, or no filter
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

// fillPlan is the fill stream a SUBSCRIBE asked for.
type fillPlan struct {
	from, to wire.Location
	order    wire.GroupOrder
	priority uint8
}

// subscription is one SUBSCRIBE being served, from SUBSCRIBE_OK until it
// ends.
type subscription struct {
	peer    *Peer
	request *session.Request
	params  wire.SubscriptionParams
	cached  *track.Track
	alias   uint64
	start   wire.Location
	end     *wire.Location
	fill    *fillPlan // nil: no fill stream
}

// requestMessage is one message read from the request stream.
type requestMessage struct {
	typ  uint64
	body []byte
	err  error
}

// run delivers the subscription until it ends:
//   - the Sender ends (End of Track, too far behind, a malformed track):
//     PUBLISH_DONE with the matching status and the Stream Count, then FIN;
//   - the filter's end passes: nothing more is sent, but the subscription
//     stays established until it is cancelled (T§3.3.1);
//   - the subscriber cancels (STOP_SENDING, or a reset of its side): the
//     data streams are reset with CANCELLED and so is our side; no
//     PUBLISH_DONE (T§6.4.2.3);
//   - a REQUEST_UPDATE: not supported yet, so REQUEST_ERROR and then
//     PUBLISH_DONE UPDATE_FAILED (T§9.5.1);
//   - the session closes.
//
// A fill stream, if one was asked for, runs alongside the Sender (T§3.4):
// PUBLISH_DONE waits for it, it counts in Stream Count, and cancelling the
// subscription resets it. The subscriber stopping it doesn't affect the
// subscription.
//
// A PAUSED subscription starts no Sender and no fill: it sends nothing until
// it ends.
func (sub *subscription) run(ctx context.Context) error {
	stream := sub.request.Stream
	senderCtx, cancelSender := context.WithCancel(ctx)
	defer cancelSender()

	var sender *Sender
	var senderDone chan error // nil when no Sender is running
	if !sub.params.Paused {
		priority := uint8(defaultSubscriberPriority)
		if sub.params.HasSubscriberPriority {
			priority = sub.params.SubscriberPriority
		}
		sender = NewSender(sub.peer.transport, sub.peer.scheduler, sub.cached.Cursor(sub.start), SenderConfig{
			TrackAlias:         sub.alias,
			SubscriberPriority: priority,
			Timeouts: track.DeliveryTimeouts{
				Object:   millisecondTimeout(sub.params.ObjectDeliveryTimeout),
				Subgroup: millisecondTimeout(sub.params.SubgroupDeliveryTimeout),
			},
			End: sub.end,
		})
		senderDone = make(chan error, 1)
		go func() { senderDone <- sender.Run(senderCtx) }()
	}
	var fill *fetchSender
	var fillDone chan error // nil when no fill is running
	if !sub.params.Paused && sub.fill != nil {
		fill = &fetchSender{
			transport: sub.peer.transport,
			scheduler: sub.peer.scheduler,
			cached:    sub.cached,
			requestID: sub.request.ID,
			from:      sub.fill.from,
			to:        sub.fill.to,
			order:     sub.fill.order,
			priority:  sub.fill.priority,
			fill:      true,
		}
		fillDone = make(chan error, 1)
		go func() { fillDone <- fill.Run(senderCtx) }()
	}
	waitFill := func() {
		if fillDone != nil {
			<-fillDone
			fillDone = nil
		}
	}
	// streamCount is every data stream opened: the Sender's and the fill's.
	// Read it once both have returned.
	streamCount := func() uint64 {
		var count uint64
		if sender != nil {
			count = sender.StreamCount()
		}
		if fill != nil && fill.opened {
			count++
		}
		return count
	}
	// stopSender ends delivery and waits for the Sender and the fill, which
	// reset their open streams with CANCELLED; with cancelTimers, the
	// Sender's pending subgroup delivery timeouts are dropped too (the
	// subscriber has gone).
	stopSender := func(cancelTimers bool) {
		cancelSender()
		if senderDone != nil {
			<-senderDone
			senderDone = nil
		}
		waitFill()
		if cancelTimers && sender != nil {
			sender.Stop()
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
		case <-fillDone:
			fillDone = nil // the fill is done; the subscription carries on

		case err := <-senderDone:
			senderDone = nil
			switch {
			case errors.Is(err, ErrFilterEnded):
				continue // established until cancelled
			case ctx.Err() != nil:
				sender.Stop()
				waitFill()
				return nil // the session is closing
			}
			waitFill() // PUBLISH_DONE comes after every stream is closed (T§9.9)
			return sub.finish(publishDoneStatus(err), streamCount())

		case <-stream.Cancelled(): // the subscriber's STOP_SENDING
			stopSender(true)
			stream.Reset(wire.StreamErrCancelled)
			return nil

		case message := <-messages:
			switch {
			case message.err == io.EOF:
				messages = nil // the subscriber's FIN isn't a cancellation (T§6.4.2.2)
				continue
			case message.err != nil:
				if _, ok := errors.AsType[*wire.ProtocolError](message.err); ok {
					stopSender(true)
					return message.err // a malformed message: the session closes
				}
				// The subscriber reset its side, or the session is closing.
				stopSender(true)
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
					stopSender(true)
					return err
				}
				// Step 4 applies updates. Until then an update fails, which
				// ends the subscription (T§9.5.1).
				if err := stream.Send(&wire.RequestError{Code: wire.ReqErrNotSupported, Reason: "REQUEST_UPDATE not supported yet"}); err != nil {
					stopSender(true)
					return nil
				}
				stopSender(false)
				return sub.finish(wire.DoneUpdateFailed, streamCount())
			case wire.MsgGoaway:
				stopSender(true)
				return &wire.ProtocolError{Code: wire.ErrCodeProtocolViolation, Reason: "GOAWAY on a subscription we serve"}
			default:
				stopSender(true)
				return &wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: "unexpected message on a subscription's request stream"}
			}

		case <-ctx.Done():
			stopSender(true)
			return nil
		}
	}
}

// finish ends the subscription with PUBLISH_DONE and FIN (T§9.9). The
// Sender has returned, so every data stream is already closed. Pending
// subgroup delivery timeouts keep running.
func (sub *subscription) finish(status wire.PublishDoneCode, streamCount uint64) error {
	stream := sub.request.Stream
	if err := stream.Send(&wire.PublishDone{Status: status, StreamCount: streamCount, Reason: status.String()}); err != nil {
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
