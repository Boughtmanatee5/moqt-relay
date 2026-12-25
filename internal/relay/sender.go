// Package relay moves objects between the cache (internal/track) and peers:
// senders forward a subscription's objects onto data streams and datagrams.
package relay

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// dataStreamUrgency is the send urgency of every data stream, below the
// session's control (0) and request (1) streams (T§5.1.2). The order among
// data streams is the Scheduler's.
const dataStreamUrgency int8 = 2

// SenderConfig is one subscription's sending parameters.
type SenderConfig struct {
	TrackAlias uint64
	// SubscriberPriority is the subscription's SUBSCRIBER_PRIORITY
	// (T§9.19.7); Phase 6 passes 128 when SUBSCRIBE omits it.
	SubscriberPriority uint8
	// Timeouts are the subscriber's delivery timeouts (SUBSCRIBE
	// parameters, T§9.19.3, T§9.19.4). Each object's own (the publisher's,
	// track.Object.Timeouts) are combined with them (T§5.2).
	Timeouts track.DeliveryTimeouts
	// End is the last Location the subscription's filter includes (nil:
	// open-ended). Objects after it aren't sent (T§3.3.1).
	End *wire.Location
	// Now returns the current time, on the same clock as the track's
	// Object.Arrived; nil means time.Now.
	Now func() time.Time
}

// ErrFilterEnded: the subscription's filter end has passed, so nothing more
// will be sent. The subscription itself stays established: a publisher
// doesn't end it for that (T§3.3.1).
var ErrFilterEnded = errors.New("relay: subscription filter ended")

// ErrGoingAway is the cause a subscription's context is cancelled with when
// a GOAWAY's timeout passes (T§9.2): its streams are then reset with
// GOING_AWAY instead of CANCELLED.
var ErrGoingAway = errors.New("relay: going away")

// cancelCode is the reset code for streams stopped because ctx ended:
// GOING_AWAY if it was cancelled with ErrGoingAway, otherwise CANCELLED.
func cancelCode(ctx context.Context) wire.StreamErrorCode {
	if errors.Is(context.Cause(ctx), ErrGoingAway) {
		return wire.StreamErrGoingAway
	}
	return wire.StreamErrCancelled
}

// Sender forwards one subscription's objects from the cache to a peer:
// subgroup-mode objects on one uni stream per (group, subgroup), and
// datagram-mode objects as datagrams (T§2.2, T§11). Phase 6 creates one per
// subscription and runs it on its own goroutine. Run isn't safe for
// concurrent use; the setters and Stop are.
//
// A subgroup stream is complete, and gets a FIN, when the next group starts,
// at its group's End of Group, or at End of Track. That relies on the cache
// accepting objects only in order (no more objects can arrive for a group
// once a later group has started); Phase 11's out-of-order inserts will need
// the subgroup finals that Track.EndSubgroup records.
//
// Stream writes go through the session's Scheduler, which orders them
// against other senders by subscriber and then publisher priority
// (T§5.1.2). They happen in order on one goroutine, so a stream stuck on
// flow control delays the subscription's later streams (though not other
// subscriptions) until its object's delivery timeout resets it.
//
// Delivery timeouts (T§5.2), counted from each object's Arrived time:
//   - OBJECT_DELIVERY_TIMEOUT: an object whose time passes before it is
//     all handed to the transport resets its subgroup's stream with
//     DELIVERY_TIMEOUT, and the rest of that subgroup is skipped. If the
//     stream isn't open yet it is never opened. Datagrams are dropped.
//   - SUBGROUP_DELIVERY_TIMEOUT: when a stream gets its FIN, a timer resets
//     it with DELIVERY_TIMEOUT once the subgroup timeout has passed since
//     the object that ended the subgroup arrived. Neither transport reports
//     when a stream's data is all acknowledged; a reset after that is
//     ignored by both ends. The timers outlive Run: Stop cancels them.
type Sender struct {
	transport moqtransport.Session
	scheduler *Scheduler
	cursor    *track.Cursor
	alias     uint64
	end       *wire.Location
	now       func() time.Time
	// subscriberPriority and timeouts are the subscriber's, changed by
	// REQUEST_UPDATE.
	subscriberPriority atomic.Uint32
	timeouts           atomic.Pointer[track.DeliveryTimeouts]
	streams            map[subgroupKey]*subgroupStream // open streams
	// abandoned subgroups were stopped by the subscriber (STOP_SENDING) or
	// timed out: their later objects are skipped, not sent on a new stream.
	abandoned map[subgroupKey]bool
	opened    uint64 // data streams opened, for PUBLISH_DONE
	// position: every object before it has been handled (sent, dropped
	// for a timeout, or skipped). It moves only after an object is done, so
	// an object interrupted mid-write is still ahead of it (see Position).
	position wire.Location

	timersMu sync.Mutex
	timers   map[*time.Timer]struct{} // pending subgroup delivery timeouts
	stopped  bool
}

type subgroupKey struct{ group, subgroup uint64 }

type subgroupStream struct {
	stream moqtransport.SendStream
	writer *wire.SubgroupWriter
	// publisherTimeouts are the subgroup's own (the same on every object).
	publisherTimeouts track.DeliveryTimeouts
}

// NewSender returns a sender that reads cursor and writes through the
// session's scheduler.
func NewSender(transport moqtransport.Session, scheduler *Scheduler, cursor *track.Cursor, cfg SenderConfig) *Sender {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	sender := &Sender{
		transport: transport,
		scheduler: scheduler,
		cursor:    cursor,
		alias:     cfg.TrackAlias,
		end:       cfg.End,
		now:       cfg.Now,
		streams:   make(map[subgroupKey]*subgroupStream),
		abandoned: make(map[subgroupKey]bool),
		timers:    make(map[*time.Timer]struct{}),
		position:  cursor.Position(),
	}
	sender.subscriberPriority.Store(uint32(cfg.SubscriberPriority))
	sender.timeouts.Store(&cfg.Timeouts)
	return sender
}

// SetSubscriberPriority changes the subscriber priority (REQUEST_UPDATE).
// It applies from the next object scheduled; objects already waiting for
// their turn keep the old one (T§5.1.1 asks for a best effort).
func (s *Sender) SetSubscriberPriority(priority uint8) {
	s.subscriberPriority.Store(uint32(priority))
}

// SetDeliveryTimeouts changes the subscriber's delivery timeouts
// (REQUEST_UPDATE). They apply from the next object.
func (s *Sender) SetDeliveryTimeouts(timeouts track.DeliveryTimeouts) {
	s.timeouts.Store(&timeouts)
}

// Stop cancels the pending subgroup delivery timeouts. The subscription's
// owner calls it once the subscription or the session is gone.
func (s *Sender) Stop() {
	s.timersMu.Lock()
	defer s.timersMu.Unlock()
	s.stopped = true
	for timer := range s.timers {
		timer.Stop()
	}
	clear(s.timers)
}

// StreamCount returns how many data streams Run opened, for PUBLISH_DONE's
// Stream Count (T§9.9). Call it after Run returns.
func (s *Sender) StreamCount() uint64 { return s.opened }

// Position returns where the Sender got to: the next object it would have
// handled is the first at or after this Location. A replacement Sender
// started there misses nothing (a filter change, T§9.5). Call it after Run
// returns.
func (s *Sender) Position() wire.Location { return s.position }

// Run forwards objects until something stops it:
//   - End of Track was sent and every stream got a FIN: it returns nil.
//   - ctx was cancelled (the subscription ended): open streams are reset
//     with CANCELLED (GOING_AWAY if cancelled with ErrGoingAway) and it
//     returns ctx's error.
//   - the cursor fell behind the cache (track.ErrTooFarBehind): open
//     streams are reset with TOO_FAR_BEHIND and it returns that error.
//   - the track is malformed (track.ErrMalformedTrack): open streams are
//     reset with MALFORMED_TRACK and it returns that error. Phase 6 then
//     ends the subscription with PUBLISH_DONE.
//   - the filter's end passed: every stream gets a FIN and it returns
//     ErrFilterEnded.
//   - the session closed: it returns the error without resetting anything.
func (s *Sender) Run(ctx context.Context) error {
	for {
		obj, err := s.cursor.Next(ctx)
		if err != nil {
			return s.exit(ctx, err)
		}
		if s.end != nil && s.end.Less(obj.Location) {
			// The rest of any open subgroup is outside the subscription.
			s.finishStreams(func(subgroupKey) bool { return true }, obj)
			return ErrFilterEnded // position stays before obj: it wasn't sent
		}
		if err := s.forward(ctx, obj); err != nil {
			return s.exit(ctx, err) // obj may not have been sent: position stays before it
		}
		s.position = afterSpan(obj.Location)
		if obj.Status == track.StatusEndOfTrack {
			s.finishStreams(func(subgroupKey) bool { return true }, obj)
			return nil
		}
	}
}

// exit ends Run for err, resetting open streams with the matching code.
func (s *Sender) exit(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, track.ErrTrackEnded):
		// The cursor started after End of Track: nothing more will come.
		s.finishStreams(func(subgroupKey) bool { return true }, nil)
		return nil
	case s.transport.Context().Err() != nil:
		return err // the session is closing; its streams go with it
	case errors.Is(err, track.ErrTooFarBehind):
		s.resetStreams(wire.StreamErrTooFarBehind)
	case errors.Is(err, track.ErrMalformedTrack):
		s.resetStreams(wire.StreamErrMalformedTrack)
	case ctx.Err() != nil:
		s.resetStreams(cancelCode(ctx))
		return ctx.Err()
	default:
		s.resetStreams(wire.StreamErrInternalError)
	}
	return err
}

// forward sends one object. It returns an error only when the sender can't
// continue: the session closed, ctx was cancelled, or a stream couldn't be
// opened.
func (s *Sender) forward(ctx context.Context, obj *track.Object) error {
	group := obj.Location.Group
	// In-order appends: a later group means every earlier group is complete.
	s.finishStreams(func(key subgroupKey) bool { return key.group < group }, obj)

	if obj.Mode == track.ModeDatagram {
		if err := s.sendDatagram(obj); err != nil {
			return err
		}
	} else if err := s.sendOnStream(ctx, obj); err != nil {
		return err
	}
	if obj.Status == track.StatusEndOfGroup {
		s.finishStreams(func(key subgroupKey) bool { return key.group == group }, obj)
	}
	return nil
}

// currentTimeouts returns the subscriber's delivery timeouts.
func (s *Sender) currentTimeouts() track.DeliveryTimeouts { return *s.timeouts.Load() }

// expiry returns when an object that arrived at arrived times out, or the
// zero time for no timeout.
func expiry(arrived time.Time, timeout time.Duration) time.Time {
	if timeout == 0 {
		return time.Time{}
	}
	return arrived.Add(timeout)
}

// sendDatagram sends a datagram-mode object. An expired one is dropped
// (T§5.2). Errors are dropped silently (an object too large for a datagram
// "will be dropped without any explicit notification", T§11.2), except the
// session closing.
func (s *Sender) sendDatagram(obj *track.Object) error {
	expires := expiry(obj.Arrived, s.currentTimeouts().Combine(obj.Timeouts).ForDatagram())
	if !expires.IsZero() && s.now().After(expires) {
		return nil
	}
	datagram, err := wire.AppendObjectDatagram(nil, wire.ObjectDatagram{
		TrackAlias:  s.alias,
		GroupID:     obj.Location.Group,
		ObjectID:    obj.Location.Object,
		Priority:    obj.Priority,
		HasPriority: true,
		Properties:  obj.Properties,
		Status:      obj.Status,
		Payload:     obj.Payload,
	})
	if err != nil {
		return nil // the cache only holds valid objects; nothing to send
	}
	if err := s.transport.SendDatagram(datagram); err != nil && s.transport.Context().Err() != nil {
		return err
	}
	return nil
}

// sendOnStream writes a subgroup-mode object on its subgroup's stream,
// opening it first if needed. If the subscriber stopped the stream, it is
// reset and the rest of the subgroup is skipped (T§11.3.2); likewise, with
// DELIVERY_TIMEOUT, if the object's delivery timeout passes first (T§5.2).
func (s *Sender) sendOnStream(ctx context.Context, obj *track.Object) error {
	key := subgroupKey{group: obj.Location.Group, subgroup: obj.Subgroup}
	if s.abandoned[key] {
		return nil
	}
	expires := expiry(obj.Arrived, s.currentTimeouts().Combine(obj.Timeouts).Object)
	if !expires.IsZero() && s.now().After(expires) {
		s.timeOut(key)
		return nil
	}
	var buf []byte
	open, ok := s.streams[key]
	if !ok {
		var err error
		if open, buf, err = s.openStream(ctx, key, obj); err != nil {
			return err
		}
		s.streams[key] = open
	}
	buf, err := open.writer.AppendObject(buf, wire.SubgroupObject{
		ObjectID:   obj.Location.Object,
		Properties: obj.Properties,
		Status:     obj.Status,
		Payload:    obj.Payload,
	})
	if err != nil {
		return fmt.Errorf("relay: encoding object %v: %w", obj.Location, err)
	}
	priority := Priority{Subscriber: uint8(s.subscriberPriority.Load()), Publisher: obj.Priority}
	if err := s.scheduler.Write(ctx, open.stream, priority, expires, buf); err != nil {
		if errors.Is(err, ErrDeliveryTimeout) {
			s.timeOut(key) // possibly mid-object (T§11.3.2 allows it)
			return nil
		}
		if s.transport.Context().Err() != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err() // the subscription ended while waiting for a turn
		}
		// The subscriber sent STOP_SENDING: answer with a reset and don't
		// reopen the subgroup.
		open.stream.Reset(uint32(wire.StreamErrCancelled))
		delete(s.streams, key)
		s.abandoned[key] = true
	}
	return nil
}

// timeOut handles a delivery timeout in a subgroup: its stream, if open, is
// reset with DELIVERY_TIMEOUT, and the subgroup isn't (re)opened (T§5.2).
func (s *Sender) timeOut(key subgroupKey) {
	if open, ok := s.streams[key]; ok {
		open.stream.Reset(uint32(wire.StreamErrDeliveryTimeout))
		delete(s.streams, key)
	}
	s.abandoned[key] = true
}

// openStream opens the stream for a subgroup whose first object here is
// first, and returns its header bytes, to be written with that object.
func (s *Sender) openStream(ctx context.Context, key subgroupKey, first *track.Object) (*subgroupStream, []byte, error) {
	header := wire.SubgroupHeader{
		TrackAlias: s.alias,
		GroupID:    key.group,
		SubgroupID: key.subgroup,
		// Always set: it's decided when the stream opens, and a later object
		// may carry properties. Objects without them cost one byte.
		HasProperties: true,
		Priority:      first.Priority, // the same for the whole subgroup (track checks)
		HasPriority:   true,
		FirstObject:   first.FirstInSubgroup,
		// END_OF_GROUP stays clear: when a stream opens we can't know it
		// will hold the group's last object. The End of Group status object
		// says the same thing.
	}
	switch key.subgroup {
	case 0:
		header.IDMode = wire.SubgroupIDZero
	case first.Location.Object:
		header.IDMode = wire.SubgroupIDFirstObject
	default:
		header.IDMode = wire.SubgroupIDExplicit
	}
	writer, err := wire.NewSubgroupWriter(header)
	if err != nil {
		return nil, nil, fmt.Errorf("relay: subgroup header: %w", err)
	}
	stream, err := s.transport.OpenUniStreamSync(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("relay: opening data stream: %w", err)
	}
	stream.SetPriority(dataStreamUrgency, true)
	s.opened++
	open := &subgroupStream{stream: stream, writer: writer, publisherTimeouts: first.Timeouts}
	return open, writer.AppendHeader(nil), nil
}

// finishStreams sends FIN on every open stream whose key matches, and
// forgets abandoned subgroups that match: their group is over. trigger is
// the object that showed the subgroups are complete (nil: none), which
// starts their subgroup delivery timeouts.
func (s *Sender) finishStreams(match func(subgroupKey) bool, trigger *track.Object) {
	for key, open := range s.streams {
		if match(key) {
			_ = open.stream.Close() // best effort: a failed FIN means the stream is already gone
			delete(s.streams, key)
			s.startSubgroupTimeout(open, trigger)
		}
	}
	for key := range s.abandoned {
		if match(key) {
			delete(s.abandoned, key)
		}
	}
}

// startSubgroupTimeout resets a stream that just got its FIN with
// DELIVERY_TIMEOUT once SUBGROUP_DELIVERY_TIMEOUT has passed since its
// subgroup was complete: since trigger arrived (T§5.2). If that time has
// already passed, it resets the stream now.
func (s *Sender) startSubgroupTimeout(open *subgroupStream, trigger *track.Object) {
	timeout := s.currentTimeouts().Combine(open.publisherTimeouts).Subgroup
	if timeout == 0 {
		return
	}
	now := s.now()
	completed := now
	if trigger != nil {
		completed = trigger.Arrived
	}
	// The deadline is on s.now's clock, which may be a fake one: wait for
	// the difference rather than for a real time.
	delay := completed.Add(timeout).Sub(now)
	if delay <= 0 {
		open.stream.Reset(uint32(wire.StreamErrDeliveryTimeout))
		return
	}
	s.timersMu.Lock()
	defer s.timersMu.Unlock()
	if s.stopped {
		return
	}
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		s.timersMu.Lock()
		_, pending := s.timers[timer] // false once Stop has run
		delete(s.timers, timer)
		s.timersMu.Unlock()
		if pending {
			open.stream.Reset(uint32(wire.StreamErrDeliveryTimeout))
		}
	})
	s.timers[timer] = struct{}{}
}

// resetStreams resets every open stream with code (T§11.3.2: a sender that
// stops before delivering every object MUST reset).
func (s *Sender) resetStreams(code wire.StreamErrorCode) {
	for key, open := range s.streams {
		open.stream.Reset(uint32(code))
		delete(s.streams, key)
	}
}
