package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/msf"
	"github.com/Boughtmanatee5/moqt-relay/internal/relay"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// printer writes moqcli's output. Object lines come from the cursor loop
// and stream events from the Receiver's goroutines, so every line is
// written whole under one lock; an event and the object it concerns can
// appear in either order, and the timestamps tell which came first. Lines
// start with the time since the SUBSCRIBE was sent.
type printer struct {
	mu      sync.Mutex
	out     io.Writer
	verbose bool // also print stream events
	// groupMode prints a line per group (-groups); live is the group being
	// received on the subscription.
	groupMode bool
	live      groupTally
	// msf decodes LOC properties and catalog objects (-msf); catalogTrack:
	// the subscription is to a catalog track (MSF names it "catalog").
	msf          bool
	catalogTrack bool
	start        time.Time

	// The subscription, once SUBSCRIBE_OK has arrived.
	alias    uint64
	hasAlias bool

	// The current subscription's fills (its SUBSCRIBE's, and any updates
	// asked for), by Request ID; pastFillObjects counts earlier
	// subscriptions' fill objects.
	fills           map[uint64]*fillView
	pastFillObjects int

	// Totals for the summary, and the previous object for gaps.
	objects     int
	bytes       int
	groups      int
	prev        wire.Location
	prevArrived time.Time
	hasPrev     bool
	// Streams seen, keyed by connection (a reconnect starts a new one, and
	// aliases and Request IDs repeat across sessions) and Track Alias or,
	// for FETCH streams, Request ID.
	streams      map[streamKey]int
	fetchStreams map[streamKey]int
	connection   int // the current subscription's connection
	dropped      int
	publishDone  *wire.PublishDone
	sawLastGroup bool
	lastGroup    uint64
	// For "moqcli namespaces": the namespaces announced and not done.
	activeNamespaces map[wire.Key]bool
	announced        int
	// With -msf, live objects' latency (arrival − LOC TIMESTAMP).
	latencies              int
	latencySum             time.Duration
	latencyMin, latencyMax time.Duration
}

// streamKey identifies a subscription's (or fill's) streams across
// connections.
type streamKey struct {
	connection int
	id         uint64 // Track Alias, or Request ID for FETCH streams
}

// fillView is one fill stream being printed.
type fillView struct {
	tag        string // "fill", or "fill#ID" for an update's
	descending bool
	objects    int
	bytes      int
	groups     int           // distinct groups with objects, counted on change
	lastGroup  uint64        // the latest object's group, for groups
	prev       wire.Location // the previous entry's location
	hasPrev    bool
	tally      groupTally // with -groups, the group being received
}

// groupTally adds up one group's objects for -groups.
type groupTally struct {
	active                    bool
	group                     uint64
	objects, bytes            int
	firstID, lastID           uint64
	firstMarked               bool // the first object was marked FirstInSubgroup
	firstArrived, lastArrived time.Time
	// With -msf: keyframes' object IDs, and the latency (or age) range.
	keys                   []uint64
	latencies              int
	latencyMin, latencyMax time.Duration
}

// add counts one object of the group (the first starts the tally).
func (g *groupTally) add(location wire.Location, size int, firstInSubgroup bool, at time.Time) {
	if !g.active {
		*g = groupTally{active: true, group: location.Group, firstID: location.Object, firstMarked: firstInSubgroup, firstArrived: at}
	}
	g.objects++
	g.bytes += size
	g.lastID = location.Object
	g.lastArrived = at
}

// noteLOC adds what -msf decoded of the group's latest object.
func (g *groupTally) noteLOC(objectID uint64, summary locSummary) {
	if summary.key {
		g.keys = append(g.keys, objectID)
	}
	if summary.hasLatency {
		if g.latencies == 0 || summary.latency < g.latencyMin {
			g.latencyMin = summary.latency
		}
		if g.latencies == 0 || summary.latency > g.latencyMax {
			g.latencyMax = summary.latency
		}
		g.latencies++
	}
}

// newPrinter returns a printer for cfg's output options (-v, -groups,
// -msf).
func newPrinter(out io.Writer, cfg config) *printer {
	return &printer{out: out, verbose: cfg.verbose, groupMode: cfg.groups, msf: cfg.msf, start: time.Now(),
		streams: make(map[streamKey]int), fetchStreams: make(map[streamKey]int), fills: make(map[uint64]*fillView)}
}

// newFill starts printing the fill with requestID; tag names it in the
// output.
func (p *printer) newFill(requestID uint64, tag string, descending bool) *fillView {
	p.mu.Lock()
	defer p.mu.Unlock()
	view := &fillView{tag: tag, descending: descending}
	p.fills[requestID] = view
	return view
}

// update prints the outcome of a REQUEST_UPDATE that command sent.
func (p *printer) update(command string, result *relay.UpdateResult, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	if rejected, ok := errors.AsType[*relay.RejectedError](err); ok {
		p.line(now, "update (%s): REQUEST_ERROR %v %q", command, rejected.RequestError.Code, rejected.RequestError.Reason)
		return
	}
	if err != nil {
		p.line(now, "update (%s): %v", command, err)
		return
	}
	largest := "none"
	if result.OK.HasLargestObject {
		largest = result.OK.LargestObject.String()
	}
	p.line(now, "update %d (%s): OK, largest object %s", result.RequestID, command, largest)
}

// goaway prints a GOAWAY the relay sent on the session's control stream or
// on the subscription's request stream (T§9.2).
func (p *printer) goaway(on string, goaway *wire.Goaway) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.line(time.Now(), "GOAWAY on the %s: new session URI %q, timeout %dms", on, goaway.NewSessionURI, goaway.Timeout)
}

// migrated reports a followed GOAWAY.
func (p *printer) migrated(uri string, newSession bool, upstream *relay.Upstream) {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case !newSession:
		p.line(time.Now(), "resubscribed on the same session (request %d, track alias %d)", upstream.RequestID(), upstream.Reply().TrackAlias)
	case uri == "":
		p.line(time.Now(), "reconnected to the same address (request %d, track alias %d)", upstream.RequestID(), upstream.Reply().TrackAlias)
	default:
		p.line(time.Now(), "reconnected to %s (request %d, track alias %d)", uri, upstream.RequestID(), upstream.Reply().TrackAlias)
	}
	p.alias = upstream.Reply().TrackAlias
	for _, view := range p.fills { // earlier fills belong to the earlier subscription
		p.pastFillObjects += view.objects
	}
	p.fills = make(map[uint64]*fillView)
}

// setConnection marks connection as the current subscription's, for the
// summary's stream count.
func (p *printer) setConnection(connection int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.connection = connection
}

// eventsFor returns a Receiver event handler for one connection.
func (p *printer) eventsFor(connection int) func(relay.ReceiveEvent) {
	return func(event relay.ReceiveEvent) { p.event(connection, event) }
}

// migrationFailed reports a GOAWAY that couldn't be followed.
func (p *printer) migrationFailed(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.line(time.Now(), "couldn't follow the GOAWAY: %v", err)
}

// commandError reports a command that couldn't be sent.
func (p *printer) commandError(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.line(time.Now(), "command: %v", err)
}

// begin marks when the SUBSCRIBE is sent: the zero of every timestamp.
func (p *printer) begin() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.start = time.Now()
}

// line writes one line stamped with at. The caller holds p.mu.
func (p *printer) line(at time.Time, format string, args ...any) {
	fmt.Fprintf(p.out, "+%.3fs %s\n", at.Sub(p.start).Seconds(), fmt.Sprintf(format, args...))
}

// peer prints the relay's SETUP.
func (p *printer) peer(setup *wire.Setup) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if setup == nil {
		return
	}
	fmt.Fprintf(p.out, "peer: implementation=%q max_control_message_size=%d max_request_updates=%d\n",
		setup.Implementation, setup.MaxControlMessageSize, setup.MaxRequestUpdates)
}

// subscribed prints the SUBSCRIBE_OK.
func (p *printer) subscribed(name wire.FullTrackName, upstream *relay.Upstream) {
	p.mu.Lock()
	defer p.mu.Unlock()
	reply := upstream.Reply()
	p.alias, p.hasAlias = reply.TrackAlias, true
	p.catalogTrack = string(name.Name) == msf.CatalogTrackName
	largest := "none"
	if reply.HasLargestObject {
		largest = reply.LargestObject.String()
	}
	expires := "none"
	if reply.HasExpires && reply.Expires > 0 {
		expires = fmt.Sprintf("%dms", reply.Expires)
	}
	trackProperties := formatProperties(reply.TrackProperties)
	if p.msf {
		trackProperties = describeTrackProperties(reply.TrackProperties)
	}
	p.line(time.Now(), "subscribed to %v: track alias %d, largest object %s, expires %s, track properties: %s",
		name, reply.TrackAlias, largest, expires, trackProperties)
}

// object prints one object from the subscription's track, after any IDs
// skipped since the previous one.
func (p *printer) object(received *track.Track, obj *track.Object) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.hasPrev {
		p.reportSkipped(received, p.prev, obj.Location, obj.Arrived)
	}
	gap := "Δ—"
	if p.hasPrev {
		gap = "Δ" + obj.Arrived.Sub(p.prevArrived).Round(time.Millisecond).String()
	}
	p.prev, p.prevArrived, p.hasPrev = obj.Location, obj.Arrived, true

	if obj.Status != track.StatusNormal {
		if p.groupMode {
			if obj.Status == track.StatusEndOfGroup && p.live.active && p.live.group == obj.Location.Group {
				p.flushGroup(&p.live, "", ", End of Group")
				return
			}
			p.flushGroup(&p.live, "", "")
		}
		p.line(obj.Arrived, "%v %v %s", obj.Location, obj.Status, gap)
		return
	}
	p.objects++
	p.bytes += len(obj.Payload)
	if !p.sawLastGroup || obj.Location.Group != p.lastGroup {
		p.groups++
		p.lastGroup, p.sawLastGroup = obj.Location.Group, true
	}
	var decoded locSummary
	if p.msf && !p.catalogTrack {
		decoded = describeLOC(obj.Properties, obj.Arrived, "latency")
		p.noteLatency(decoded)
	}
	if p.groupMode && !(p.msf && p.catalogTrack) { // catalog objects are always shown whole
		if p.live.active && p.live.group != obj.Location.Group {
			p.flushGroup(&p.live, "", "") // its End of Group didn't arrive (yet)
		}
		p.live.add(obj.Location, len(obj.Payload), obj.FirstInSubgroup, obj.Arrived)
		p.live.noteLOC(obj.Location.Object, decoded)
		return
	}
	mode := "stream"
	if obj.Mode == track.ModeDatagram {
		mode = "datagram"
	}
	var flags strings.Builder
	if obj.FirstInSubgroup {
		flags.WriteString(" first")
	}
	switch {
	case p.msf && p.catalogTrack:
		header, body := describeCatalog(obj.Location, obj.Payload)
		p.line(obj.Arrived, "%v %s subgroup=%d priority=%d%s size=%d %s %s",
			obj.Location, mode, obj.Subgroup, obj.Priority, flags.String(), len(obj.Payload), gap, header)
		p.indented(body)
		return
	case p.msf:
		flags.WriteString(decoded.text)
	case len(obj.Properties) > 0:
		fmt.Fprintf(&flags, " props=[%s]", formatProperties(obj.Properties))
	}
	p.line(obj.Arrived, "%v %s subgroup=%d priority=%d%s size=%d %s%s",
		obj.Location, mode, obj.Subgroup, obj.Priority, flags.String(), len(obj.Payload), gap, payloadText(obj.Payload))
}

// noteLatency adds a live object's latency to the summary's. The caller
// holds p.mu.
func (p *printer) noteLatency(decoded locSummary) {
	if !decoded.hasLatency {
		return
	}
	if p.latencies == 0 || decoded.latency < p.latencyMin {
		p.latencyMin = decoded.latency
	}
	if p.latencies == 0 || decoded.latency > p.latencyMax {
		p.latencyMax = decoded.latency
	}
	p.latencies++
	p.latencySum += decoded.latency
}

// indented writes lines (a catalog's JSON) under the line before, without
// timestamps. The caller holds p.mu.
func (p *printer) indented(lines []string) {
	for _, text := range lines {
		fmt.Fprintf(p.out, "    %s\n", text)
	}
}

// flushGroup prints the group tally holds, if any, and clears it. tag
// names a fill ("" for the subscription); ending follows the totals. The
// caller holds p.mu.
func (p *printer) flushGroup(tally *groupTally, tag, ending string) {
	if !tally.active {
		return
	}
	prefix := ""
	if tag != "" {
		prefix = tag + " "
	}
	ids := fmt.Sprintf("object %d", tally.firstID)
	if tally.objects > 1 {
		ids = fmt.Sprintf("objects %d..%d", tally.firstID, tally.lastID)
	}
	marked := ""
	if tally.firstMarked {
		marked = " (first)"
	}
	if len(tally.keys) > 0 {
		keys := make([]string, len(tally.keys))
		for index, objectID := range tally.keys {
			keys[index] = fmt.Sprint(objectID)
		}
		marked += " key@" + strings.Join(keys, ",")
	}
	latency := ""
	if tally.latencies > 0 {
		label := "latency"
		if tag != "" {
			label = "age" // fill entries come from the cache
		}
		latency = fmt.Sprintf(", %s %s–%s", label, formatLatency(tally.latencyMin), formatLatency(tally.latencyMax))
	}
	p.line(tally.lastArrived, "%sgroup %d: %d %s%s, %s over %s%s%s", prefix, tally.group, tally.objects, ids, marked,
		formatBytes(tally.bytes), tally.lastArrived.Sub(tally.firstArrived).Round(time.Millisecond), latency, ending)
	*tally = groupTally{}
}

// reportSkipped prints the locations skipped between prev and next with
// their state in the track: Unknown (not received, possibly dropped) or Does
// Not Exist (signalled by the publisher). The rest of a group after its last
// object isn't reported: group sizes aren't known. The caller holds p.mu.
func (p *printer) reportSkipped(received *track.Track, prev, next wire.Location, at time.Time) {
	switch {
	case next.Group == prev.Group:
		if prev.Object < math.MaxUint64 && next.Object > prev.Object+1 {
			p.reportRange(received, wire.Location{Group: prev.Group, Object: prev.Object + 1},
				wire.Location{Group: next.Group, Object: next.Object - 1}, at)
		}
	case next.Group > prev.Group:
		if next.Group > prev.Group+1 { // whole groups
			p.reportRange(received, wire.Location{Group: prev.Group + 1},
				wire.Location{Group: next.Group - 1, Object: math.MaxUint64}, at)
		}
		if next.Object > 0 { // the start of next's group
			p.reportRange(received, wire.Location{Group: next.Group},
				wire.Location{Group: next.Group, Object: next.Object - 1}, at)
		}
	}
}

// reportRange prints each run of from..to that isn't a cached object. The
// caller holds p.mu.
func (p *printer) reportRange(received *track.Track, from, to wire.Location, at time.Time) {
	runStart := from
	for _, span := range received.Range(from, to) {
		if span.State != track.StateExists {
			p.line(at, "  skipped %s..%s: %s", formatLocation(runStart), formatLocation(span.End), describeState(span.State))
		}
		runStart = afterLocation(span.End)
	}
}

// fillEntry prints one entry of a fill stream.
func (p *printer) fillEntry(view *fillView, entry relay.FillEntry) {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch entry.Kind {
	case wire.FetchObject:
		view.objects++
		view.bytes += len(entry.Payload)
		if view.objects == 1 || entry.Location.Group != view.lastGroup {
			view.groups++
			view.lastGroup = entry.Location.Group
		}
		catalog := p.msf && p.catalogTrack
		var decoded locSummary
		if p.msf && !catalog {
			decoded = describeLOC(entry.Properties, entry.Arrived, "age")
		}
		if p.groupMode && !catalog {
			if view.tally.active && view.tally.group != entry.Location.Group {
				p.flushGroup(&view.tally, view.tag, "")
			}
			view.tally.add(entry.Location, len(entry.Payload), false, entry.Arrived)
			view.tally.noteLOC(entry.Location.Object, decoded)
			view.prev, view.hasPrev = entry.Location, true
			return
		}
		where := fmt.Sprintf("subgroup=%d", entry.SubgroupID)
		if entry.Datagram {
			where = "datagram"
		}
		props := ""
		switch {
		case catalog:
			header, body := describeCatalog(entry.Location, entry.Payload)
			p.line(entry.Arrived, "%v %s %s priority=%d size=%d %s",
				entry.Location, view.tag, where, entry.Priority, len(entry.Payload), header)
			p.indented(body)
			view.prev, view.hasPrev = entry.Location, true
			return
		case p.msf:
			props = decoded.text
		case len(entry.Properties) > 0:
			props = fmt.Sprintf(" props=[%s]", formatProperties(entry.Properties))
		}
		p.line(entry.Arrived, "%v %s %s priority=%d%s size=%d%s",
			entry.Location, view.tag, where, entry.Priority, props, len(entry.Payload), payloadText(entry.Payload))
		view.prev, view.hasPrev = entry.Location, true
	case wire.FetchEndOfGroup, wire.FetchEndOfTrack:
		what := "End of Group"
		if entry.Kind == wire.FetchEndOfTrack {
			what = "End of Track"
		}
		// The marker is about the previous object (it carries no location),
		// which an active tally ends with: End of Range markers flush it.
		if entry.Kind == wire.FetchEndOfGroup && view.tally.active {
			p.flushGroup(&view.tally, view.tag, ", End of Group")
			view.prev.Object = math.MaxUint64
			return
		}
		p.flushGroup(&view.tally, view.tag, "")
		p.line(entry.Arrived, "  %s %s", view.tag, what)
		view.prev.Object = math.MaxUint64 // nothing more in that group
	case wire.FetchEndOfRange:
		p.flushGroup(&view.tally, view.tag, "")
		// The range covers the locations after the previous entry; in
		// descending order a new group starts from its first object.
		from := "the start"
		if view.hasPrev {
			start := afterLocation(view.prev)
			if view.descending && view.prev.Group != entry.Location.Group {
				start = wire.Location{Group: entry.Location.Group}
			}
			from = formatLocation(start)
		}
		p.line(entry.Arrived, "  %s %s..%s: %s", view.tag, from, formatLocation(entry.Location), rangeStateName(entry.Range))
		view.prev, view.hasPrev = entry.Location, true
	}
}

// fetchAccepted prints a FETCH's REQUEST_OK: whether Largest Object was
// inside the range (the response then ends there), and the Track
// Properties.
func (p *printer) fetchAccepted(name wire.FullTrackName, request *relay.FetchRequest) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.catalogTrack = string(name.Name) == msf.CatalogTrackName
	reply := request.Reply()
	largest := "beyond the range"
	if reply.HasLargestObject {
		largest = reply.LargestObject.String() + " (inside the range: the response ends there)"
	}
	trackProperties := formatProperties(reply.TrackProperties)
	if p.msf {
		trackProperties = describeTrackProperties(reply.TrackProperties)
	}
	p.line(time.Now(), "fetching %v: request %d, largest object %s, track properties: %s",
		name, request.RequestID(), largest, trackProperties)
}

// namespacesSubscribed prints a SUBSCRIBE_NAMESPACE's REQUEST_OK.
func (p *printer) namespacesSubscribed(prefix wire.Namespace) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.activeNamespaces = make(map[wire.Key]bool)
	p.line(time.Now(), "subscribed to namespaces under %s", describePrefix(prefix))
}

// namespaceEvent prints a NAMESPACE or NAMESPACE_DONE (or one implied by a
// prefix update or the subscription ending).
func (p *printer) namespaceEvent(event relay.NamespaceEvent) {
	p.mu.Lock()
	defer p.mu.Unlock()
	key := event.Namespace.Key()
	if event.Done {
		delete(p.activeNamespaces, key)
		p.line(time.Now(), "NAMESPACE_DONE %s", event.Namespace)
		return
	}
	p.activeNamespaces[key] = true
	p.announced++
	p.line(time.Now(), "NAMESPACE %s", event.Namespace)
}

// namespaceUpdate prints the outcome of a prefix update.
func (p *printer) namespaceUpdate(prefix wire.Namespace, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	if rejected, ok := errors.AsType[*relay.RejectedError](err); ok {
		p.line(now, "prefix %s: REQUEST_ERROR %v %q", describePrefix(prefix), rejected.RequestError.Code, rejected.RequestError.Reason)
		return
	}
	if err != nil {
		p.line(now, "prefix %s: %v", describePrefix(prefix), err)
		return
	}
	p.line(now, "prefix %s: REQUEST_OK", describePrefix(prefix))
}

// namespacesEnded prints how a namespace subscription ended, if not by us.
func (p *printer) namespacesEnded(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	switch code, _, isReset := moqtransport.StreamErrorCode(err); {
	case errors.Is(err, io.EOF):
		p.line(now, "the relay ended the namespace subscription")
	case errors.Is(err, context.Canceled):
	case isReset:
		p.line(now, "namespace subscription reset by the relay: %v (%#x)", wire.StreamErrorCode(code), code)
	default:
		p.line(now, "namespace subscription ended: %v", err)
	}
}

// namespacesSummary prints the totals.
func (p *printer) namespacesSummary() {
	p.mu.Lock()
	defer p.mu.Unlock()
	fmt.Fprintf(p.out, "summary: %s announced, %d active, over %.2fs\n",
		plural(p.announced, "namespace"), len(p.activeNamespaces), time.Since(p.start).Seconds())
}

// trackStatus prints a TRACK_STATUS reply.
func (p *printer) trackStatus(name wire.FullTrackName, reply *wire.RequestOK) {
	p.mu.Lock()
	defer p.mu.Unlock()
	largest := "none (nothing published yet)"
	if reply.HasLargestObject {
		largest = reply.LargestObject.String()
	}
	expires := "none"
	if reply.HasExpires && reply.Expires > 0 {
		expires = fmt.Sprintf("%dms", reply.Expires)
	}
	trackProperties := formatProperties(reply.TrackProperties)
	if p.msf {
		trackProperties = describeTrackProperties(reply.TrackProperties)
	}
	p.line(time.Now(), "track status %v: largest object %s, expires %s, track properties: %s", name, largest, expires, trackProperties)
}

// fetchSummary prints a FETCH's totals.
func (p *printer) fetchSummary(requestID uint64, view *fillView) {
	p.mu.Lock()
	defer p.mu.Unlock()
	elapsed := time.Since(p.start)
	fmt.Fprintf(p.out, "summary: %s (%d bytes) in %s over %.2fs; streams: %d seen; dropped: %d\n",
		plural(view.objects, "object"), view.bytes, plural(view.groups, "group"), elapsed.Seconds(),
		p.fetchStreams[streamKey{p.connection, requestID}], p.dropped)
}

// fillEnded prints how a fill ended. The context ending (we stopped
// printing) isn't worth a line.
func (p *printer) fillEnded(view *fillView, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	code, _, isReset := moqtransport.StreamErrorCode(err)
	if errors.Is(err, io.EOF) {
		p.flushGroup(&view.tally, view.tag, "") // the fill's range ended
	} else {
		p.flushGroup(&view.tally, view.tag, " (incomplete)")
	}
	switch {
	case errors.Is(err, io.EOF):
		p.line(now, "  %s complete: %s", view.tag, plural(view.objects, "object"))
	case errors.Is(err, relay.ErrNoFillStream):
		p.line(now, "  no %s stream arrived", view.tag) // a fill's range was empty, or a FETCH stream was reset before its header
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
	case isReset:
		p.line(now, "  %s reset by the relay: %v (%#x) after %s", view.tag, wire.StreamErrorCode(code), code, plural(view.objects, "object"))
	default:
		p.line(now, "  %s ended: %v", view.tag, err)
	}
}

// event handles a Receiver event from connection: drops are always printed
// (they explain missing objects), stream events with -v.
func (p *printer) event(connection int, event relay.ReceiveEvent) {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch event.Kind {
	case relay.StreamOpened:
		if event.StreamType == wire.StreamTypeFetchHeader {
			p.fetchStreams[streamKey{connection, event.RequestID}]++
			if p.verbose {
				p.line(event.Time, "  stream %d opened: FETCH for request %d", event.StreamID, event.RequestID)
			}
			return
		}
		p.streams[streamKey{connection, event.TrackAlias}]++
		if !p.verbose {
			return
		}
		header := event.Header
		subgroup := fmt.Sprint(header.SubgroupID)
		if header.IDMode == wire.SubgroupIDFirstObject {
			subgroup = "(first object's ID)"
		}
		priority := fmt.Sprint(header.Priority)
		if !header.HasPriority {
			priority = "(track default)"
		}
		var flags strings.Builder
		if header.FirstObject {
			flags.WriteString(" FIRST_OBJECT")
		}
		if header.EndOfGroup {
			flags.WriteString(" END_OF_GROUP")
		}
		p.line(event.Time, "  stream %d opened: track alias %d group %d subgroup %s priority %s%s",
			event.StreamID, header.TrackAlias, header.GroupID, subgroup, priority, flags.String())
	case relay.StreamEnded:
		if !p.verbose {
			return
		}
		count := plural(event.Objects, "object")
		if event.StreamType == wire.StreamTypeFetchHeader {
			count = plural(event.Objects, "entry")
		}
		switch event.End {
		case relay.EndFIN:
			p.line(event.Time, "  stream %d FIN after %s", event.StreamID, count)
		case relay.EndReset:
			p.line(event.Time, "  stream %d reset by the relay: %v (%#x) after %s",
				event.StreamID, wire.StreamErrorCode(event.Code), event.Code, count)
		case relay.EndStopped:
			p.line(event.Time, "  stream %d stopped by us: %v (%#x) after %s",
				event.StreamID, wire.StreamErrorCode(event.Code), event.Code, count)
		case relay.EndProtocolError:
			p.line(event.Time, "  stream %d protocol error after %s: %v", event.StreamID, count, event.Err)
		default:
			p.line(event.Time, "  stream %d ended with the session after %s", event.StreamID, count)
		}
	case relay.ObjectDropped:
		p.dropped++
		if event.Drop == relay.DropTooLarge && !event.FromStream {
			p.line(event.Time, "  dropped a datagram: %v", event.Drop)
			return
		}
		p.line(event.Time, "  dropped %v: %v", event.Location, event.Drop)
	}
}

// done prints how the subscription ended: its PUBLISH_DONE, or err.
func (p *printer) done(publishDone *wire.PublishDone, err error, cancelled bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.flushGroup(&p.live, "", " (incomplete)") // before the line saying why it ended
	now := time.Now()
	switch {
	case publishDone != nil:
		p.publishDone = publishDone
		p.line(now, "PUBLISH_DONE %v: %s, %q", publishDone.Status, plural(int(min(publishDone.StreamCount, math.MaxInt32)), "stream"), publishDone.Reason)
	case cancelled:
		p.line(now, "subscription cancelled")
	default:
		if code, _, isReset := moqtransport.StreamErrorCode(err); isReset {
			p.line(now, "subscription reset by the relay: %v (%#x)", wire.StreamErrorCode(code), code)
			return
		}
		p.line(now, "subscription ended: %v", err)
	}
}

// noPublishDone notes that PUBLISH_DONE didn't come in time.
func (p *printer) noPublishDone() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.flushGroup(&p.live, "", " (incomplete)")
	p.line(time.Now(), "no PUBLISH_DONE")
}

// summary prints the totals.
func (p *printer) summary() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.flushGroup(&p.live, "", " (incomplete)") // if done or noPublishDone didn't
	elapsed := time.Since(p.start)
	rate := 0.0
	if elapsed > 0 {
		rate = float64(p.objects) / elapsed.Seconds()
	}
	// The subscription's streams, and its fill stream (which carries its
	// Request ID), both count in PUBLISH_DONE's Stream Count.
	seen := p.streams[streamKey{p.connection, p.alias}]
	fillObjects := p.pastFillObjects
	for requestID, view := range p.fills {
		seen += p.fetchStreams[streamKey{p.connection, requestID}]
		fillObjects += view.objects
	}
	streams := fmt.Sprintf("%d seen", seen)
	if p.publishDone != nil && p.publishDone.StreamCount != wire.StreamCountUnknown {
		streams += fmt.Sprintf(", %d in PUBLISH_DONE", p.publishDone.StreamCount)
		if uint64(seen) != p.publishDone.StreamCount {
			streams += " (MISMATCH)"
		}
	}
	fill := ""
	if len(p.fills) > 0 {
		fill = fmt.Sprintf("; fill: %s", plural(fillObjects, "object"))
	}
	latency := ""
	if p.latencies > 0 {
		latency = fmt.Sprintf("; latency min/avg/max %s/%s/%s", formatLatency(p.latencyMin),
			formatLatency(p.latencySum/time.Duration(p.latencies)), formatLatency(p.latencyMax))
	}
	fmt.Fprintf(p.out, "summary: %s (%d bytes) in %s over %.2fs, %.2f objects/s%s; streams: %s; dropped: %d%s\n",
		plural(p.objects, "object"), p.bytes, plural(p.groups, "group"), elapsed.Seconds(), rate, fill, streams, p.dropped, latency)
}

// payloadText returns ` payload="…"` with the payload's first 32 bytes if
// they are printable ASCII, and nothing for binary payloads (media frames),
// where a preview tells nothing.
func payloadText(payload []byte) string {
	preview := payload[:min(len(payload), 32)]
	for _, b := range preview {
		if b < 0x20 || b > 0x7e {
			return ""
		}
	}
	return fmt.Sprintf(" payload=%q", preview)
}

// formatBytes formats a byte count for -groups: bytes, kB or MB.
func formatBytes(n int) string {
	switch {
	case n >= 1_000_000:
		return fmt.Sprintf("%.2f MB", float64(n)/1e6)
	case n >= 1_000:
		return fmt.Sprintf("%.1f kB", float64(n)/1e3)
	}
	return plural(n, "byte")
}

// formatProperties lists encoded properties as type=value: varints for even
// types, a byte count for odd ones.
func formatProperties(encoded []byte) string {
	if len(encoded) == 0 {
		return "none"
	}
	pairs, err := decodePairs(encoded)
	if err != nil {
		return fmt.Sprintf("<malformed: %d bytes>", len(encoded))
	}
	return formatPairs(pairs)
}

// decodePairs decodes encoded properties.
func decodePairs(encoded []byte) (wire.KeyValues, error) {
	decoder := wire.NewDecoder(encoded)
	pairs := decoder.KeyValuesRest()
	if err := decoder.Finish(); err != nil {
		return nil, err
	}
	return pairs, nil
}

// formatPairs lists pairs as type=value: varints for even types, a byte
// count for odd ones.
func formatPairs(pairs wire.KeyValues) string {
	parts := make([]string, len(pairs))
	for index, pair := range pairs {
		if pair.Odd() {
			parts[index] = fmt.Sprintf("%#x=<%d bytes>", pair.Type, len(pair.Bytes))
		} else {
			parts[index] = fmt.Sprintf("%#x=%d", pair.Type, pair.Value)
		}
	}
	return strings.Join(parts, " ")
}

// formatLocation writes the largest Object ID as "end".
func formatLocation(location wire.Location) string {
	if location.Object == math.MaxUint64 {
		return fmt.Sprintf("{%d,end}", location.Group)
	}
	return location.String()
}

// afterLocation returns the Location just after location.
func afterLocation(location wire.Location) wire.Location {
	if location.Object == math.MaxUint64 {
		return wire.Location{Group: location.Group + 1}
	}
	return wire.Location{Group: location.Group, Object: location.Object + 1}
}

func describeState(state track.State) string {
	switch state {
	case track.StateUnknown:
		return "Unknown (not received: possibly dropped)"
	case track.StateDoesNotExist:
		return "Does Not Exist (signalled by the publisher)"
	case track.StateGone:
		return "Gone"
	}
	return state.String()
}

// plural writes "1 object" or "n objects" ("entry": "entries").
func plural(n int, noun string) string {
	if n == 1 {
		return fmt.Sprintf("1 %s", noun)
	}
	if strings.HasSuffix(noun, "y") {
		return fmt.Sprintf("%d %sies", n, strings.TrimSuffix(noun, "y"))
	}
	return fmt.Sprintf("%d %ss", n, noun)
}

// rangeStateName names an End of Range marker's state.
func rangeStateName(state wire.RangeState) string {
	switch state {
	case wire.RangeUnknown:
		return "Unknown"
	case wire.RangeDoesNotExist:
		return "Does Not Exist"
	case wire.RangeTimedOut:
		return "Timed Out"
	case wire.RangeGone:
		return "Gone"
	}
	return fmt.Sprintf("RangeState(%#x)", uint64(state))
}
