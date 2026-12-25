package relay

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/session"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// fetchStreamGrace is how long after the publisher FINs a FETCH's request
// stream its FETCH stream may still take to show up. The publisher FINs
// only once it has written the stream, so this only matters when the
// stream was reset before its header arrived (QUIC drops unsent data on
// reset), which would otherwise leave Entries waiting for ever.
const fetchStreamGrace = 2 * time.Second

// FETCH range errors, all refused with INVALID_RANGE (T§3.2).
var (
	// errRelativeFetch: Relative Start and Next Object are relative to the
	// live edge. T§3.2 refuses relative filters in FETCH, though T§9.19.9's
	// table lists Relative Start among FETCH's; this follows T§3.2.
	errRelativeFetch = errors.New("relay: a FETCH range can't be relative to the live edge")
	errEmptyTrack    = errors.New("relay: no objects have been published")
	errFetchTooLate  = errors.New("relay: the range starts after Largest Object")
)

// resolveFetch turns a FETCH's LOCATION_FILTER into the range it covers
// (T§3.2, T§9.19.9): inclusive, an absent start {0, 0} and an absent end
// Largest Object, and never past Largest Object. largestInRange reports
// whether Largest Object is inside the requested range, when REQUEST_OK
// must carry LARGEST_OBJECT and the response ends there.
//
// Refused (INVALID_RANGE): a relative filter, an empty track, a start after
// Largest Object, and an Absolute Range ending before it starts (the spec
// names no code for that; INVALID_RANGE is the closest, T§12.3).
func resolveFetch(filter wire.LocationFilter, largest wire.Location, hasLargest bool) (from, to wire.Location, largestInRange bool, err error) {
	switch filter.Type {
	case wire.FilterRelativeStart, wire.FilterNextObject:
		return wire.Location{}, wire.Location{}, false, errRelativeFetch
	}
	end, err := filterEnd(filter)
	if err != nil {
		return wire.Location{}, wire.Location{}, false, err
	}
	if !hasLargest {
		return wire.Location{}, wire.Location{}, false, errEmptyTrack
	}
	from = filterStart(filter, largest, hasLargest) // {0, 0} for None
	if largest.Less(from) {
		return wire.Location{}, wire.Location{}, false, errFetchTooLate
	}
	to = largest
	if end != nil && end.Less(largest) {
		to = *end
	}
	return from, to, to == largest, nil
}

// serveFetchStreams runs an accepted FETCH (T§3.2): sender writes the
// range while the request stream is read for REQUEST_UPDATEs, which may
// change the subscriber priority (T§9.5). When the FETCH stream is done
// (complete, stopped by the subscriber, or reset for a malformed track),
// the request stream is FINed. The subscriber's STOP_SENDING on the request
// stream cancels the FETCH: both streams are reset with CANCELLED
// (T§3.2.4). A malformed message on the request stream is returned, which
// closes the session.
func serveFetchStreams(ctx context.Context, stream *session.RequestStream, sender *fetchSender) error {
	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- sender.Run(fetchCtx) }()
	stopSender := func() {
		cancel() // the sender resets its stream with CANCELLED
		<-done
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
		case <-done:
			if ctx.Err() == nil && sender.transport.Context().Err() == nil {
				_ = stream.Close() // the FETCH stream is done, one way or another
			}
			return nil

		case <-stream.Cancelled(): // the subscriber's STOP_SENDING (T§3.2.4)
			stopSender()
			stream.Reset(wire.StreamErrCancelled)
			return nil

		case message := <-messages:
			switch {
			case message.err == io.EOF:
				messages = nil // the subscriber's FIN isn't a cancellation (T§6.4.2.2)
				continue
			case message.err != nil:
				stopSender()
				if _, ok := errors.AsType[*wire.ProtocolError](message.err); ok {
					return message.err
				}
				if ctx.Err() == nil {
					stream.Reset(wire.StreamErrCancelled) // the subscriber reset its side
				}
				return nil
			}
			if message.typ != wire.MsgRequestUpdate {
				stopSender()
				return &wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: "unexpected message on a FETCH's request stream"}
			}
			update, err := wire.DecodeRequestUpdate(message.body)
			if err == nil {
				err = update.Validate(wire.MsgFetch) // SUBSCRIBER_PRIORITY, AUTHORIZATION_TOKEN
			}
			if err != nil {
				stopSender()
				return err
			}
			if update.Params.HasSubscriberPriority {
				sender.setPriority(update.Params.SubscriberPriority)
			}
			if err := stream.Send(&wire.RequestOK{}); err != nil {
				stopSender()
				return nil // the subscriber has gone
			}

		case <-ctx.Done():
			stopSender()
			return nil
		}
	}
}

// FetchRequest is a FETCH we sent (Peer.Fetch) and its response: the
// REQUEST_OK, and the FETCH stream's entries as they arrive. It ends when
// the stream does (Entries' Next returns io.EOF for a complete response, or
// the stream's error), or with Cancel.
type FetchRequest struct {
	peer    *Peer
	sess    *session.Session
	stream  *session.RequestStream
	reply   *wire.RequestOK
	entries *Fill

	// updateMu allows one REQUEST_UPDATE at a time, so replies (which carry
	// no Request ID, T§9.5) match their update.
	updateMu sync.Mutex
	replies  chan requestMessage // REQUEST_OK / REQUEST_ERROR, or the stream's end
	quit     chan struct{}       // closed by Cancel
	quitOnce sync.Once
}

func newFetchRequest(peer *Peer, sess *session.Session, stream *session.RequestStream, reply *wire.RequestOK, entries *Fill) *FetchRequest {
	fetch := &FetchRequest{peer: peer, sess: sess, stream: stream, reply: reply, entries: entries,
		replies: make(chan requestMessage, 1), quit: make(chan struct{})}
	go fetch.readReplies()
	go func() {
		<-entries.Done() // a stream came and ended, or the request failed
		peer.fills.Unregister(stream.ID())
	}()
	return fetch
}

// RequestID returns the FETCH's Request ID, which its FETCH stream carries.
func (f *FetchRequest) RequestID() uint64 { return f.stream.ID() }

// Reply returns the REQUEST_OK. LARGEST_OBJECT is set when Largest Object
// was inside the requested range: the response ends there (T§3.2).
func (f *FetchRequest) Reply() *wire.RequestOK { return f.reply }

// Entries returns the response's entries, in stream order.
func (f *FetchRequest) Entries() *Fill { return f.entries }

// UpdatePriority asks the publisher to send the rest at a new subscriber
// priority (REQUEST_UPDATE, T§9.5). A refusal is a *RejectedError; the
// publisher then resets the FETCH stream (T§9.5.1).
func (f *FetchRequest) UpdatePriority(ctx context.Context, priority uint8) error {
	f.updateMu.Lock()
	defer f.updateMu.Unlock()
	select {
	case <-f.quit:
		return context.Canceled
	default:
	}
	update := &wire.RequestUpdate{RequestID: f.stream.NextRequestID(),
		Params: wire.SubscriptionParams{SubscriberPriority: priority, HasSubscriberPriority: true}}
	if err := f.stream.Send(update); err != nil {
		return err
	}
	select {
	case reply := <-f.replies:
		if reply.err != nil {
			return reply.err
		}
		if reply.typ == wire.MsgRequestError {
			rejection, err := wire.DecodeRequestError(reply.body)
			if err != nil {
				return err
			}
			return &RejectedError{RequestError: rejection}
		}
		return nil
	case <-f.quit:
		return context.Canceled
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Cancel abandons the FETCH (T§3.2.4): STOP_SENDING on the request stream,
// which makes the publisher reset both streams. Entries ends with
// context.Canceled unless it had already ended.
func (f *FetchRequest) Cancel() {
	f.quitOnce.Do(func() {
		f.entries.finish(context.Canceled) // first, so the streams' errors don't take its place
		close(f.quit)
		f.stream.Stop(wire.StreamErrCancelled)
		f.stream.Reset(wire.StreamErrCancelled)
	})
}

// readReplies reads the request stream after REQUEST_OK: replies to
// UpdatePriority, then the publisher's FIN (it has finished writing; the
// FETCH stream may still be arriving) or a reset, which also ends Entries
// if no FETCH stream will finish it.
func (f *FetchRequest) readReplies() {
	for {
		typ, body, err := f.stream.ReadMessage()
		if err == io.EOF {
			// The publisher is done with the request. Its FETCH stream has
			// been written; if it hasn't arrived soon, it never will.
			select {
			case <-f.entries.Done():
			case <-f.quit:
			case <-time.After(fetchStreamGrace):
				if !f.entries.hasStream() {
					f.entries.finish(ErrNoFillStream)
				}
			}
			return
		}
		if err != nil {
			// The publisher reset the request stream (it resets the FETCH
			// stream with it, T§3.2.4), or the session closed: either way
			// no complete response is coming.
			f.entries.finish(err)
			f.deliver(requestMessage{err: err})
			return
		}
		switch typ {
		case wire.MsgRequestOK, wire.MsgRequestError:
			f.deliver(requestMessage{typ: typ, body: body})
		default:
			protocolErr := &wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: "unexpected message on a FETCH's request stream"}
			f.sess.CloseWithError(protocolErr.Code, protocolErr.Reason)
			f.entries.finish(protocolErr)
			return
		}
	}
}

// deliver hands a reply to UpdatePriority, dropping it if none is waiting
// (a reply nobody asked for).
func (f *FetchRequest) deliver(message requestMessage) {
	select {
	case f.replies <- message:
	default:
	}
}
