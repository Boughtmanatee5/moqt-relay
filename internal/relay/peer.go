package relay

import (
	"bufio"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/session"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// PeerConfig is how a Peer serves its session. Zero fields mean defaults.
type PeerConfig struct {
	Receiver  ReceiverConfig
	Scheduler SchedulerConfig
	// Track is the cache config for tracks this peer subscribes to
	// (Subscribe: cmd/moqcli now, upstream subscriptions in Phase 11).
	Track track.Config
	// Logf logs events worth knowing about (nil: none), such as a
	// Descending subscription served in ascending order.
	Logf func(format string, args ...any)
}

// Peer is the relay side of one session: it implements session.Handler.
// It serves the peer's SUBSCRIBEs from the cache, receives the peer's data
// into the tracks its subscriptions name, and makes subscriptions of its
// own (Subscribe). Every session needs its own Peer: Track Aliases, the
// receive budget and the send scheduler are per session.
type Peer struct {
	cache     *track.Cache
	transport moqtransport.Session
	aliases   *Aliases
	fills     *Fills
	receiver  *Receiver
	scheduler *Scheduler
	trackCfg  track.Config
	logf      func(format string, args ...any)
	nextAlias atomic.Uint64 // Track Aliases we have assigned
	active    atomic.Int32  // subscriptions being served

	subsMu sync.Mutex
	subs   map[*subscription]struct{} // being served, for MoveSubscriptions
}

// NewPeer returns the relay side of a session over transport, serving
// subscriptions from cache.
func NewPeer(cache *track.Cache, transport moqtransport.Session, cfg PeerConfig) *Peer {
	aliases := NewAliases()
	fills := NewFills()
	receiver := NewReceiver(aliases, cfg.Receiver)
	receiver.fills = fills
	logf := cfg.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &Peer{
		cache:     cache,
		transport: transport,
		aliases:   aliases,
		fills:     fills,
		receiver:  receiver,
		scheduler: NewScheduler(cfg.Scheduler),
		trackCfg:  cfg.Track,
		logf:      logf,
		subs:      make(map[*subscription]struct{}),
	}
}

// ActiveSubscriptions returns how many of the peer's subscriptions are
// being served.
func (p *Peer) ActiveSubscriptions() int { return int(p.active.Load()) }

// HandleDataStream receives the peer's data streams (see Receiver).
func (p *Peer) HandleDataStream(ctx context.Context, streamType uint64, r *bufio.Reader, stream moqtransport.ReceiveStream) error {
	return p.receiver.HandleDataStream(ctx, streamType, r, stream)
}

// HandleDatagram receives the peer's datagrams (see Receiver).
func (p *Peer) HandleDatagram(ctx context.Context, datagram []byte) error {
	return p.receiver.HandleDatagram(ctx, datagram)
}

// HandleRequest serves one of the peer's requests. Only SUBSCRIBE is
// supported so far; the rest are refused with NOT_SUPPORTED.
func (p *Peer) HandleRequest(ctx context.Context, req *session.Request) error {
	switch req.Type {
	case wire.MsgSubscribe:
		return p.serveSubscribe(ctx, req)
	case wire.MsgFetch:
		return p.serveFetch(ctx, req)
	case wire.MsgTrackStatus:
		return p.serveTrackStatus(req)
	case wire.MsgSubscribeNamespace:
		return p.serveSubscribeNamespace(ctx, req)
	default:
		return req.Stream.Reject(wire.ReqErrNotSupported, "not supported yet")
	}
}

// serveSubscribe answers a SUBSCRIBE (T§9.6) and serves the subscription
// until it ends. Refusals are REQUEST_ERROR and FIN:
//   - range filters, in the SUBSCRIBE or its FILL_PARAMETERS: INVALID_FILTER
//     (our MAX_FILTER_RANGES is 0, T§3.3.2);
//   - a track not in the cache: DOES_NOT_EXIST, at once, whatever
//     RENDEZVOUS_TIMEOUT asks (there is no publisher to wait for yet);
//   - an Absolute Range that ends before it starts: INVALID_RANGE.
//
// FILL_PARAMETERS opens a fill stream (T§3.4) over the range resolveFill
// gives, from the same Largest Object snapshot as the subscription's start.
// FILL_TIMEOUT is ignored: the relay is its tracks' origin, so there is
// nothing to wait for, and anything not cached is reported as Unknown.
//
// Not applied yet: AUTHORIZATION_TOKEN (Phase 12) and NEW_GROUP_REQUEST
// (publishers that don't support it ignore it, T§9.19.19). Descending
// GROUP_ORDER is served ascending: a subscription starts at the live edge,
// so the order only matters with a backlog. A fill's own order is honoured.
func (p *Peer) serveSubscribe(ctx context.Context, req *session.Request) error {
	subscribe, err := wire.DecodeSubscribe(req.Body)
	if err != nil {
		return err // closes the session
	}
	params := subscribe.Params
	if len(params.RangeFilters) > 0 || (params.Fill != nil && len(params.Fill.RangeFilters) > 0) {
		return req.Stream.Reject(wire.ReqErrInvalidFilter, "range filters are not supported (MAX_FILTER_RANGES is 0)")
	}
	cached, ok := p.cache.Get(subscribe.Track)
	if !ok {
		return req.Stream.Reject(wire.ReqErrDoesNotExist, "no such track")
	}
	largest, hasLargest := cached.Largest()
	filter := wire.LocationFilter{Type: wire.FilterNone}
	if params.HasLocationFilter {
		filter = params.LocationFilter
	}
	start, end, err := resolveFilter(filter, largest, hasLargest)
	if err != nil {
		return req.Stream.Reject(wire.ReqErrInvalidRange, err.Error())
	}
	if params.GroupOrder == wire.GroupOrderDescending {
		p.logf("subscription to %v asked for Descending group order; serving it Ascending", subscribe.Track)
	}

	sub := newSubscription(p, req, cached, p.assignAlias(), params, end)
	fill := planFill(params.Fill, sub.filter, sub.priority, sub.groupOrder, largest, hasLargest)
	reply := &wire.SubscribeOK{TrackAlias: sub.alias, LargestObject: largest, HasLargestObject: hasLargest}
	if !params.HasIncludeProperties || params.IncludeProperties {
		reply.TrackProperties = cached.Properties()
	}
	if err := req.Stream.Send(reply); err != nil {
		return &session.StreamError{Code: wire.StreamErrInternalError, Reason: err.Error()}
	}
	p.active.Add(1)
	p.subsMu.Lock()
	p.subs[sub] = struct{}{}
	p.subsMu.Unlock()
	defer func() {
		p.subsMu.Lock()
		delete(p.subs, sub)
		p.subsMu.Unlock()
		p.active.Add(-1)
	}()
	return sub.run(ctx, start, fill)
}

// serveFetch answers a FETCH (T§3.2, T§9.11) from the cache and serves it
// until its FETCH stream is done (serveFetchStreams). Refusals are
// REQUEST_ERROR and FIN:
//   - range filters: INVALID_FILTER (our MAX_FILTER_RANGES is 0, T§3.3.2);
//   - a track not in the cache: DOES_NOT_EXIST;
//   - a malformed track: MALFORMED_TRACK (T§12.1), before REQUEST_OK, since
//     a FETCH stream reset straight after its header may lose the header,
//     leaving the subscriber unable to tell which request it was for;
//   - a relative filter, an empty track, a start after Largest Object, or a
//     range ending before it starts: INVALID_RANGE (resolveFetch).
//
// REQUEST_OK goes at once (the relay is its tracks' origin, so Largest
// Object is known, T§7.5), with LARGEST_OBJECT when it's inside the
// requested range, and the Track Properties unless INCLUDE_PROPERTIES is 0.
// The range is written from a snapshot of the cache, in the requested
// group order; anything not cached (never published, or evicted) is
// Unknown, never Gone (T§3.2.3). FILL_TIMEOUT is ignored, as for fills:
// there is no upstream to wait for. AUTHORIZATION_TOKEN isn't applied yet
// (Phase 12).
func (p *Peer) serveFetch(ctx context.Context, req *session.Request) error {
	fetch, err := wire.DecodeFetch(req.Body)
	if err != nil {
		return err // closes the session
	}
	params := fetch.Params
	if len(params.RangeFilters) > 0 {
		return req.Stream.Reject(wire.ReqErrInvalidFilter, "range filters are not supported (MAX_FILTER_RANGES is 0)")
	}
	cached, ok := p.cache.Get(fetch.Track)
	if !ok {
		return req.Stream.Reject(wire.ReqErrDoesNotExist, "no such track")
	}
	if malformed := cached.Malformed(); malformed != nil {
		return req.Stream.Reject(wire.ReqErrMalformedTrack, malformed.Error())
	}
	filter := wire.LocationFilter{Type: wire.FilterNone}
	if params.HasLocationFilter {
		filter = params.LocationFilter
	}
	largest, hasLargest := cached.Largest()
	from, to, largestInRange, err := resolveFetch(filter, largest, hasLargest)
	if err != nil {
		return req.Stream.Reject(wire.ReqErrInvalidRange, err.Error())
	}
	order := params.GroupOrder
	if order == 0 {
		order = wire.GroupOrderAscending // FETCH's default (T§9.19.8)
	}
	priority := uint8(defaultSubscriberPriority) // the same default for FETCH (T§9.19.7)
	if params.HasSubscriberPriority {
		priority = params.SubscriberPriority
	}

	reply := &wire.RequestOK{}
	if largestInRange {
		reply.LargestObject, reply.HasLargestObject = largest, true
	}
	if !params.HasIncludeProperties || params.IncludeProperties {
		reply.TrackProperties = cached.Properties()
	}
	if err := req.Stream.Send(reply); err != nil {
		return &session.StreamError{Code: wire.StreamErrInternalError, Reason: err.Error()}
	}
	sender := &fetchSender{transport: p.transport, scheduler: p.scheduler, cached: cached, requestID: req.ID,
		from: from, to: to, order: order}
	sender.setPriority(priority)
	return serveFetchStreams(ctx, req.Stream, sender)
}

// serveTrackStatus answers a TRACK_STATUS (T§9.12) as a SUBSCRIBE would be
// answered, without creating a subscription or sending objects: REQUEST_OK
// (TRACK_STATUS_OK) with LARGEST_OBJECT if the track has any objects (left
// out for an empty track, T§9.19.17) and the Track Properties unless
// INCLUDE_PROPERTIES is 0, then FIN. Refusals are REQUEST_ERROR and FIN: a
// track not in the cache is DOES_NOT_EXIST, a malformed one MALFORMED_TRACK.
//
// INCLUDE_PROPERTIES 0 is honoured although T§7.8 says a relay MUST include
// all of a track's properties in TRACK_STATUS_OK: that reads as a relay not
// stripping them of its own accord, and here the requester asked
// (T§9.19.22). The stream isn't read after the reply, so a REQUEST_UPDATE
// on it (UNEXPECTED_MESSAGE, T§9.5) goes unnoticed.
func (p *Peer) serveTrackStatus(req *session.Request) error {
	status, err := wire.DecodeTrackStatus(req.Body)
	if err != nil {
		return err // closes the session
	}
	cached, ok := p.cache.Get(status.Track)
	if !ok {
		return req.Stream.Reject(wire.ReqErrDoesNotExist, "no such track")
	}
	if malformed := cached.Malformed(); malformed != nil {
		return req.Stream.Reject(wire.ReqErrMalformedTrack, malformed.Error())
	}
	reply := &wire.RequestOK{}
	reply.LargestObject, reply.HasLargestObject = cached.Largest()
	if params := status.Params; !params.HasIncludeProperties || params.IncludeProperties {
		reply.TrackProperties = cached.Properties()
	}
	if err := req.Stream.Send(reply); err != nil {
		return &session.StreamError{Code: wire.StreamErrInternalError, Reason: err.Error()}
	}
	_ = req.Stream.Close() // best effort: if the FIN fails the stream is already gone
	return nil
}

// serveSubscribeNamespace answers a SUBSCRIBE_NAMESPACE (T§4.2, T§9.14)
// with the namespaces of the cache's tracks, which the relay originates, so
// it knows them (T§4.2; namespaces from PUBLISH_NAMESPACE come in Phase 11).
// A prefix in the reserved "." namespace is DOES_NOT_EXIST (T§2.4.3);
// otherwise REQUEST_OK, then serveNamespaces until the request ends. There
// is no NAMESPACE_TOO_LARGE limit yet (Phase 12).
func (p *Peer) serveSubscribeNamespace(ctx context.Context, req *session.Request) error {
	subscribe, err := wire.DecodeSubscribeNamespace(req.Body)
	if err != nil {
		return err // closes the session
	}
	if subscribe.Prefix.Reserved() {
		return req.Stream.Reject(wire.ReqErrDoesNotExist, "reserved namespace")
	}
	current, watch := p.cache.WatchNamespaces() // before REQUEST_OK, so no change is missed
	if err := req.Stream.Send(&wire.RequestOK{}); err != nil {
		watch.Close()
		return &session.StreamError{Code: wire.StreamErrInternalError, Reason: err.Error()}
	}
	return serveNamespaces(ctx, req.Stream, subscribe.Prefix, current, watch)
}

// SubscribeNamespace asks for the namespaces under prefix over sess, the
// session this Peer serves (T§4.2): the returned subscription reports them
// as NAMESPACE and NAMESPACE_DONE arrive. A REQUEST_ERROR is returned as a
// *RejectedError.
func (p *Peer) SubscribeNamespace(ctx context.Context, sess *session.Session, prefix wire.Namespace) (*NamespaceSubscription, error) {
	stream, err := sess.OpenRequest(ctx)
	if err != nil {
		return nil, err
	}
	if err := stream.Send(&wire.SubscribeNamespace{RequestID: stream.ID(), Prefix: prefix}); err != nil {
		stream.Reset(wire.StreamErrInternalError)
		return nil, err
	}
	typ, body, err := stream.ReadMessage()
	if err != nil {
		stream.Reset(wire.StreamErrCancelled)
		return nil, err
	}
	switch typ {
	case wire.MsgRequestError:
		rejection, err := wire.DecodeRequestError(body)
		if err != nil {
			return nil, err
		}
		return nil, &RejectedError{RequestError: rejection}
	case wire.MsgRequestOK:
	default: // the reply must come first (T§4.2)
		err := &wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: "unexpected reply to SUBSCRIBE_NAMESPACE"}
		sess.CloseWithError(err.Code, err.Reason)
		return nil, err
	}
	reply, err := wire.DecodeRequestOK(body)
	if err == nil {
		err = reply.Validate(wire.MsgSubscribeNamespace)
	}
	if err != nil {
		if protocolErr, ok := errors.AsType[*wire.ProtocolError](err); ok {
			sess.CloseWithError(protocolErr.Code, protocolErr.Reason)
		}
		return nil, err
	}
	return newNamespaceSubscription(sess, stream, prefix), nil
}

// TrackStatus asks for name's status over sess, the session this Peer
// serves (T§9.12): its REQUEST_OK carries LARGEST_OBJECT (absent: nothing
// published yet) and, unless params' INCLUDE_PROPERTIES is 0, the Track
// Properties. A REQUEST_ERROR is returned as a *RejectedError.
func (p *Peer) TrackStatus(ctx context.Context, sess *session.Session, name wire.FullTrackName, params wire.SubscriptionParams) (*wire.RequestOK, error) {
	stream, err := sess.OpenRequest(ctx)
	if err != nil {
		return nil, err
	}
	if err := stream.Send(&wire.TrackStatus{RequestID: stream.ID(), Track: name, Params: params}); err != nil {
		stream.Reset(wire.StreamErrInternalError)
		return nil, err
	}
	_ = stream.Close() // nothing more to send: TRACK_STATUS can't be updated
	typ, body, err := stream.ReadMessage()
	if err != nil {
		stream.Stop(wire.StreamErrCancelled)
		return nil, err
	}
	switch typ {
	case wire.MsgRequestError:
		rejection, err := wire.DecodeRequestError(body)
		if err != nil {
			return nil, err
		}
		return nil, &RejectedError{RequestError: rejection}
	case wire.MsgRequestOK:
	default:
		err := &wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: "unexpected reply to TRACK_STATUS"}
		sess.CloseWithError(err.Code, err.Reason)
		return nil, err
	}
	reply, err := wire.DecodeRequestOK(body)
	if err == nil {
		err = reply.Validate(wire.MsgTrackStatus)
	}
	if err != nil {
		if protocolErr, ok := errors.AsType[*wire.ProtocolError](err); ok {
			sess.CloseWithError(protocolErr.Code, protocolErr.Reason)
		}
		return nil, err
	}
	return reply, nil
}

// Fetch fetches a range of name over sess, the session this Peer serves
// (T§3.2, T§9.11): params carries the range (LOCATION_FILTER), group order
// and priority. On REQUEST_OK it returns the request, whose Entries the
// Receiver fills from the FETCH stream; a REQUEST_ERROR is returned as a
// *RejectedError.
func (p *Peer) Fetch(ctx context.Context, sess *session.Session, name wire.FullTrackName, params wire.SubscriptionParams) (*FetchRequest, error) {
	stream, err := sess.OpenRequest(ctx)
	if err != nil {
		return nil, err
	}
	order := params.GroupOrder
	if order == 0 {
		order = wire.GroupOrderAscending
	}
	// The FETCH stream carries this request's ID; register it before the
	// FETCH goes, so the stream can't arrive first.
	entries := newFill(order)
	if err := p.fills.Register(stream.ID(), entries); err != nil {
		stream.Reset(wire.StreamErrInternalError)
		return nil, err
	}
	accepted := false
	defer func() {
		if !accepted {
			p.fills.Unregister(stream.ID())
		}
	}()
	if err := stream.Send(&wire.Fetch{RequestID: stream.ID(), Track: name, Params: params}); err != nil {
		stream.Reset(wire.StreamErrInternalError)
		return nil, err
	}
	typ, body, err := stream.ReadMessage()
	if err != nil {
		stream.Reset(wire.StreamErrCancelled)
		return nil, err
	}
	switch typ {
	case wire.MsgRequestError:
		rejection, err := wire.DecodeRequestError(body)
		if err != nil {
			return nil, err
		}
		return nil, &RejectedError{RequestError: rejection}
	case wire.MsgRequestOK:
	default:
		err := &wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: "unexpected reply to FETCH"}
		sess.CloseWithError(err.Code, err.Reason)
		return nil, err
	}
	reply, err := wire.DecodeRequestOK(body)
	if err == nil {
		err = reply.Validate(wire.MsgFetch)
	}
	if err != nil {
		if protocolErr, ok := errors.AsType[*wire.ProtocolError](err); ok {
			sess.CloseWithError(protocolErr.Code, protocolErr.Reason)
		}
		return nil, err
	}
	accepted = true
	return newFetchRequest(p, sess, stream, reply, entries), nil
}

// Subscribe subscribes to name over sess, the session this Peer serves
// (T§9.6). On SUBSCRIBE_OK it creates a track from the Track Properties,
// registers the Track Alias so the Receiver fills it, and returns the
// subscription; a REQUEST_ERROR is returned as a *RejectedError. See
// Upstream for how it ends.
func (p *Peer) Subscribe(ctx context.Context, sess *session.Session, name wire.FullTrackName, params wire.SubscriptionParams) (*Upstream, error) {
	stream, err := sess.OpenRequest(ctx)
	if err != nil {
		return nil, err
	}
	// A fill stream carries this request's ID; register it before the
	// SUBSCRIBE goes, so the stream can't arrive first.
	var fill *Fill
	if params.Fill != nil {
		fill = newFill(fillOrder(params.Fill, params))
		if err := p.fills.Register(stream.ID(), fill); err != nil {
			stream.Reset(wire.StreamErrInternalError)
			return nil, err
		}
	}
	accepted := false
	defer func() {
		if !accepted && fill != nil {
			p.fills.Unregister(stream.ID())
		}
	}()
	if err := stream.Send(&wire.Subscribe{RequestID: stream.ID(), Track: name, Params: params}); err != nil {
		stream.Reset(wire.StreamErrInternalError)
		return nil, err
	}
	typ, body, err := stream.ReadMessage()
	if err != nil {
		stream.Reset(wire.StreamErrCancelled)
		return nil, err
	}
	switch typ {
	case wire.MsgRequestError:
		rejection, err := wire.DecodeRequestError(body)
		if err != nil {
			return nil, err
		}
		return nil, &RejectedError{RequestError: rejection}
	case wire.MsgSubscribeOK:
	default:
		err := &wire.ProtocolError{Code: wire.ErrCodeUnexpectedMessage, Reason: "unexpected reply to SUBSCRIBE"}
		sess.CloseWithError(err.Code, err.Reason)
		return nil, err
	}
	reply, err := wire.DecodeSubscribeOK(body)
	if err != nil {
		if protocolErr, ok := errors.AsType[*wire.ProtocolError](err); ok {
			sess.CloseWithError(protocolErr.Code, protocolErr.Reason)
		}
		return nil, err
	}
	cached, err := track.New(name, reply.TrackProperties, p.trackCfg)
	if err != nil {
		cancelUpstream(stream)
		return nil, err
	}
	if err := p.aliases.Register(reply.TrackAlias, cached); err != nil {
		// The same alias for two tracks (T§3.1.3).
		sess.CloseWithError(wire.ErrCodeDuplicateTrackAlias, err.Error())
		return nil, err
	}
	accepted = true
	var maxUpdates uint64
	if setup := sess.PeerSetup(); setup != nil {
		maxUpdates = setup.MaxRequestUpdates
	}
	upstream := newUpstream(p, stream, params, reply, cached, fill, maxUpdates)
	go upstream.run(ctx)
	return upstream, nil
}

// MoveSubscriptions sends GOAWAY on every live subscription's request
// stream (T§9.2), asking each subscriber to re-issue its SUBSCRIBE at uri
// (empty: on this session). A subscription still open after timeout is
// ended: its data, fill and request streams are reset with GOING_AWAY.
// timeout 0 means no deadline. Each subscription is moved once; it doesn't
// block.
//
// The shutdown drain doesn't use it: the control stream's GOAWAY moves the
// whole session (T§6.6.1). It is for moving single requests, such as a
// track whose publisher went away (Phase 11).
func (p *Peer) MoveSubscriptions(uri string, timeout time.Duration) {
	p.subsMu.Lock()
	defer p.subsMu.Unlock()
	for sub := range p.subs {
		sub.requestGoaway(uri, timeout)
	}
}

// assignAlias returns a new Track Alias. Each subscription gets its own,
// never reused, so no alias ever names two tracks (T§3.1.3).
func (p *Peer) assignAlias() uint64 { return p.nextAlias.Add(1) - 1 }
