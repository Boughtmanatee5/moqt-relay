package relay

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"sync"

	"github.com/Boughtmanatee5/moqt-relay/internal/session"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// serveNamespaces runs an accepted SUBSCRIBE_NAMESPACE (T§4.2) after its
// REQUEST_OK: a NAMESPACE for each namespace in current matching prefix,
// then NAMESPACE and NAMESPACE_DONE as watch reports namespaces coming and
// going. A REQUEST_UPDATE with TRACK_NAMESPACE_PREFIX moves the prefix: its
// REQUEST_OK implies NAMESPACE_DONE for advertised namespaces no longer
// matching (T§9.5.2), so none is sent for them, and newly matching ones are
// announced, with suffixes relative to the new prefix. A reserved prefix
// in an update is refused with DOES_NOT_EXIST, which ends the request. The
// subscriber's reset or STOP_SENDING ends it too (T§6.4.2.3). A malformed
// message is returned, closing the session.
//
// Messages are sent as they come; a subscriber that stops reading isn't
// reset (T§4.2.2 allows it), as there are only as many as namespaces.
func serveNamespaces(ctx context.Context, stream *session.RequestStream, prefix wire.Namespace, current []wire.Namespace, watch *track.NamespaceWatch) error {
	defer watch.Close()
	known := make(map[wire.Key]wire.Namespace, len(current)) // every namespace in the cache
	advertised := make(map[wire.Key]bool)                    // the ones announced under the current prefix
	announce := func(namespace wire.Namespace) error {
		advertised[namespace.Key()] = true
		return stream.Send(&wire.NamespaceMessage{Suffix: namespace[len(prefix):]})
	}
	for _, namespace := range current {
		known[namespace.Key()] = namespace
		if namespace.HasPrefix(prefix) {
			if err := announce(namespace); err != nil {
				return nil // the subscriber has gone
			}
		}
	}

	watchCtx, stopWatching := context.WithCancel(ctx)
	defer stopWatching()
	events := make(chan track.NamespaceEvent)
	go func() {
		for {
			event, err := watch.Next(watchCtx)
			if err != nil {
				return
			}
			select {
			case events <- event:
			case <-watchCtx.Done():
				return
			}
		}
	}()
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
		case event := <-events:
			key := event.Namespace.Key()
			if event.Gone {
				delete(known, key)
				if advertised[key] {
					delete(advertised, key)
					if err := stream.Send(&wire.NamespaceDone{Suffix: event.Namespace[len(prefix):]}); err != nil {
						return nil
					}
				}
				continue
			}
			known[key] = event.Namespace
			if event.Namespace.HasPrefix(prefix) && !advertised[key] {
				if err := announce(event.Namespace); err != nil {
					return nil
				}
			}

		case <-stream.Cancelled(): // the subscriber's STOP_SENDING
			stream.Reset(wire.StreamErrCancelled)
			return nil

		case message := <-messages:
			switch {
			case message.err == io.EOF:
				messages = nil // the subscriber's FIN isn't a cancellation (T§6.4.2.2)
				continue
			case message.err != nil:
				if _, ok := errors.AsType[*wire.ProtocolError](message.err); ok {
					return message.err
				}
				if ctx.Err() == nil {
					stream.Reset(wire.StreamErrCancelled) // the subscriber reset its side
				}
				return nil
			}
			if message.typ != wire.MsgRequestUpdate {
				return &wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: "unexpected message on a SUBSCRIBE_NAMESPACE's request stream"}
			}
			update, err := wire.DecodeRequestUpdate(message.body)
			if err == nil {
				err = update.Validate(wire.MsgSubscribeNamespace) // AUTHORIZATION_TOKEN, TRACK_NAMESPACE_PREFIX
			}
			if err != nil {
				return err
			}
			if !update.Params.HasTrackNamespacePrefix {
				if err := stream.Send(&wire.RequestOK{}); err != nil {
					return nil
				}
				continue
			}
			newPrefix := update.Params.TrackNamespacePrefix
			if newPrefix.Reserved() {
				_ = stream.Send(&wire.RequestError{Code: wire.ReqErrDoesNotExist, Reason: "reserved namespace"})
				_ = stream.Close()
				return nil
			}
			if err := stream.Send(&wire.RequestOK{}); err != nil {
				return nil
			}
			for key := range advertised { // implied NAMESPACE_DONE
				if !known[key].HasPrefix(newPrefix) {
					delete(advertised, key)
				}
			}
			prefix = newPrefix
			for _, namespace := range sortedNamespaces(known) {
				if namespace.HasPrefix(prefix) && !advertised[namespace.Key()] {
					if err := announce(namespace); err != nil {
						return nil
					}
				}
			}

		case <-ctx.Done():
			return nil
		}
	}
}

// sortedNamespaces returns namespaces' values sorted field by field.
func sortedNamespaces(namespaces map[wire.Key]wire.Namespace) []wire.Namespace {
	sorted := make([]wire.Namespace, 0, len(namespaces))
	for _, namespace := range namespaces {
		sorted = append(sorted, namespace)
	}
	slices.SortFunc(sorted, compareNamespaces)
	return sorted
}

// compareNamespaces orders namespaces field by field.
func compareNamespaces(a, b wire.Namespace) int { return slices.CompareFunc(a, b, bytes.Compare) }

// NamespaceEvent is a change a NamespaceSubscription reports.
type NamespaceEvent struct {
	Namespace wire.Namespace // the whole namespace: the prefix and the suffix
	Suffix    wire.Namespace // as the message carried it, after the prefix
	// Done: the namespace is no longer served (NAMESPACE_DONE, implied by a
	// prefix update, or the request ending); otherwise it was announced.
	Done bool
}

// NamespaceSubscription is a SUBSCRIBE_NAMESPACE we sent
// (Peer.SubscribeNamespace): the namespaces under its prefix, as NAMESPACE
// and NAMESPACE_DONE messages report them.
type NamespaceSubscription struct {
	sess   *session.Session
	stream *session.RequestStream

	mu         sync.Mutex
	prefix     wire.Namespace
	pending    *wire.Namespace // the prefix an update in flight asks for
	advertised map[wire.Key]wire.Namespace
	events     []NamespaceEvent
	end        error // once ended
	ended      bool
	changed    chan struct{} // closed and replaced on every change

	updateMu sync.Mutex          // one REQUEST_UPDATE at a time: replies carry no Request ID
	replies  chan requestMessage // REQUEST_OK / REQUEST_ERROR, or the stream's end
	quit     chan struct{}       // closed by Cancel
	quitOnce sync.Once
}

func newNamespaceSubscription(sess *session.Session, stream *session.RequestStream, prefix wire.Namespace) *NamespaceSubscription {
	subscription := &NamespaceSubscription{sess: sess, stream: stream, prefix: prefix, advertised: make(map[wire.Key]wire.Namespace),
		changed: make(chan struct{}), replies: make(chan requestMessage, 1), quit: make(chan struct{})}
	go subscription.read()
	return subscription
}

// Prefix returns the current prefix.
func (n *NamespaceSubscription) Prefix() wire.Namespace {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.prefix
}

// Next returns the next change. After the last it returns io.EOF if the
// publisher ended the request cleanly, context.Canceled after Cancel, or
// why it ended (a reset, the session closing, a protocol error).
func (n *NamespaceSubscription) Next(ctx context.Context) (NamespaceEvent, error) {
	for {
		n.mu.Lock()
		if len(n.events) > 0 {
			event := n.events[0]
			n.events = n.events[1:]
			n.mu.Unlock()
			return event, nil
		}
		if n.ended {
			n.mu.Unlock()
			return NamespaceEvent{}, n.end
		}
		changed := n.changed
		n.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return NamespaceEvent{}, ctx.Err()
		}
	}
}

// UpdatePrefix moves the subscription to prefix (REQUEST_UPDATE with
// TRACK_NAMESPACE_PREFIX, T§9.5.2). On REQUEST_OK, namespaces announced
// before that don't match the new prefix are reported Done. A refusal is a
// *RejectedError.
func (n *NamespaceSubscription) UpdatePrefix(ctx context.Context, prefix wire.Namespace) error {
	n.updateMu.Lock()
	defer n.updateMu.Unlock()
	select {
	case <-n.quit:
		return context.Canceled
	default:
	}
	n.mu.Lock()
	n.pending = &prefix
	n.mu.Unlock()
	update := &wire.RequestUpdate{RequestID: n.stream.NextRequestID(),
		Params: wire.SubscriptionParams{TrackNamespacePrefix: prefix, HasTrackNamespacePrefix: true}}
	if err := n.stream.Send(update); err != nil {
		return err
	}
	select {
	case reply := <-n.replies:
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
	case <-n.quit:
		return context.Canceled
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Cancel ends the subscription (T§4.2: STOP_SENDING and a reset). Next
// returns context.Canceled once queued events are read.
func (n *NamespaceSubscription) Cancel() {
	n.quitOnce.Do(func() {
		n.finish(context.Canceled, false) // first, so the streams' errors don't take its place
		close(n.quit)
		n.stream.Stop(wire.StreamErrCancelled)
		n.stream.Reset(wire.StreamErrCancelled)
	})
}

// read reads the request stream after REQUEST_OK: NAMESPACE, NAMESPACE_DONE
// and replies to UpdatePrefix, until it ends.
func (n *NamespaceSubscription) read() {
	for {
		typ, body, err := n.stream.ReadMessage()
		if err != nil {
			if err != io.EOF {
				// A reset: as though each namespace got NAMESPACE_DONE (T§4.2.2).
				n.finish(err, true)
			} else {
				n.finish(io.EOF, false)
			}
			n.deliver(requestMessage{err: err})
			return
		}
		if err := n.handle(typ, body); err != nil {
			if protocolErr, ok := errors.AsType[*wire.ProtocolError](err); ok {
				n.sess.CloseWithError(protocolErr.Code, protocolErr.Reason)
			}
			n.finish(err, true)
			return
		}
	}
}

// handle applies one message from the publisher.
func (n *NamespaceSubscription) handle(typ uint64, body []byte) error {
	switch typ {
	case wire.MsgNamespace:
		message, err := wire.DecodeNamespaceMessage(body)
		if err != nil {
			return err
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		namespace := joinNamespace(n.prefix, message.Suffix)
		key := namespace.Key()
		if _, known := n.advertised[key]; known {
			return nil // sent again with changed parameters (T§9.15); NAMESPACE has none
		}
		n.advertised[key] = namespace
		n.queue(NamespaceEvent{Namespace: namespace, Suffix: message.Suffix})
	case wire.MsgNamespaceDone:
		message, err := wire.DecodeNamespaceDone(body)
		if err != nil {
			return err
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		namespace := joinNamespace(n.prefix, message.Suffix)
		key := namespace.Key()
		if _, known := n.advertised[key]; !known {
			return &wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: "NAMESPACE_DONE before its NAMESPACE"}
		}
		delete(n.advertised, key)
		n.queue(NamespaceEvent{Namespace: namespace, Suffix: message.Suffix, Done: true})
	case wire.MsgRequestOK, wire.MsgRequestError:
		n.mu.Lock()
		if pending := n.pending; pending != nil {
			n.pending = nil
			if typ == wire.MsgRequestOK {
				n.prefix = *pending
				for key, namespace := range n.advertised { // implied NAMESPACE_DONE (T§9.5.2)
					if !namespace.HasPrefix(n.prefix) {
						delete(n.advertised, key)
						n.queue(NamespaceEvent{Namespace: namespace, Done: true})
					}
				}
			}
		}
		n.mu.Unlock()
		n.deliver(requestMessage{typ: typ, body: body})
	default:
		return &wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: "unexpected message on a SUBSCRIBE_NAMESPACE's request stream"}
	}
	return nil
}

// queue adds an event. The caller holds n.mu.
func (n *NamespaceSubscription) queue(event NamespaceEvent) {
	n.events = append(n.events, event)
	close(n.changed)
	n.changed = make(chan struct{})
}

// finish ends the subscription with err; with doneAll, each namespace still
// advertised is reported Done first. Only the first call counts.
func (n *NamespaceSubscription) finish(err error, doneAll bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.ended {
		return
	}
	if doneAll {
		for _, namespace := range sortedNamespaces(n.advertised) {
			n.queue(NamespaceEvent{Namespace: namespace, Done: true})
		}
		clear(n.advertised)
	}
	n.end, n.ended = err, true
	close(n.changed)
	n.changed = make(chan struct{})
}

// deliver hands a reply to UpdatePrefix, dropping it if none is waiting.
func (n *NamespaceSubscription) deliver(message requestMessage) {
	select {
	case n.replies <- message:
	default:
	}
}

// joinNamespace returns prefix followed by suffix, sharing neither.
func joinNamespace(prefix, suffix wire.Namespace) wire.Namespace {
	return append(append(wire.Namespace{}, prefix...), suffix...)
}
