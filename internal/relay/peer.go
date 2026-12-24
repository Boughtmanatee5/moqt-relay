package relay

import (
	"bufio"
	"context"
	"errors"
	"sync/atomic"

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

	sub := &subscription{peer: p, request: req, params: params, cached: cached,
		alias: p.assignAlias(), start: start, end: end, fill: planFill(params, filter, largest, hasLargest)}
	reply := &wire.SubscribeOK{TrackAlias: sub.alias, LargestObject: largest, HasLargestObject: hasLargest}
	if !params.HasIncludeProperties || params.IncludeProperties {
		reply.TrackProperties = cached.Properties()
	}
	if err := req.Stream.Send(reply); err != nil {
		return &session.StreamError{Code: wire.StreamErrInternalError, Reason: err.Error()}
	}
	p.active.Add(1)
	defer p.active.Add(-1)
	return sub.run(ctx)
}

// planFill returns the fill stream a SUBSCRIBE asks for, or nil: none asked
// for, or an empty range. Its parameters default to the subscription's
// (T§9.19.15): the location filter, SUBSCRIBER_PRIORITY (default 128) and
// GROUP_ORDER (default Ascending).
func planFill(params wire.SubscriptionParams, subscriptionFilter wire.LocationFilter, largest wire.Location, hasLargest bool) *fillPlan {
	if params.Fill == nil {
		return nil
	}
	fillParams := params.Fill
	filter := subscriptionFilter
	if fillParams.HasLocationFilter {
		filter = fillParams.LocationFilter
	}
	from, to, ok := resolveFill(filter, largest, hasLargest)
	if !ok {
		return nil
	}
	plan := &fillPlan{from: from, to: to, order: wire.GroupOrderAscending, priority: defaultSubscriberPriority}
	switch {
	case fillParams.GroupOrder != 0:
		plan.order = fillParams.GroupOrder
	case params.GroupOrder != 0:
		plan.order = params.GroupOrder
	}
	switch {
	case fillParams.HasSubscriberPriority:
		plan.priority = fillParams.SubscriberPriority
	case params.HasSubscriberPriority:
		plan.priority = params.SubscriberPriority
	}
	return plan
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
		order := wire.GroupOrderAscending
		switch {
		case params.Fill.GroupOrder != 0:
			order = params.Fill.GroupOrder
		case params.GroupOrder != 0:
			order = params.GroupOrder
		}
		fill = newFill(order)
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
	upstream := newUpstream(p, stream, reply, cached, fill)
	go upstream.run(ctx)
	return upstream, nil
}

// assignAlias returns a new Track Alias. Each subscription gets its own,
// never reused, so no alias ever names two tracks (T§3.1.3).
func (p *Peer) assignAlias() uint64 { return p.nextAlias.Add(1) - 1 }
