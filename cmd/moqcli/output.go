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
	start   time.Time

	// The subscription, once SUBSCRIBE_OK has arrived.
	alias     uint64
	requestID uint64 // its fill stream carries it
	hasAlias  bool
	hasFill   bool // it asked for a fill

	// The fill, printed as it arrives.
	fillDescending bool
	fillObjects    int
	fillPrev       wire.Location // the previous fill entry's location
	hasFillPrev    bool

	// Totals for the summary, and the previous object for gaps.
	objects      int
	bytes        int
	groups       int
	prev         wire.Location
	prevArrived  time.Time
	hasPrev      bool
	streams      map[uint64]int // StreamOpened events per Track Alias
	fetchStreams map[uint64]int // FETCH streams per Request ID
	dropped      int
	publishDone  *wire.PublishDone
	sawLastGroup bool
	lastGroup    uint64
}

func newPrinter(out io.Writer, verbose, fillDescending bool) *printer {
	return &printer{out: out, verbose: verbose, fillDescending: fillDescending, start: time.Now(),
		streams: make(map[uint64]int), fetchStreams: make(map[uint64]int)}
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
	p.alias, p.requestID, p.hasAlias, p.hasFill = reply.TrackAlias, upstream.RequestID(), true, upstream.Fill() != nil
	largest := "none"
	if reply.HasLargestObject {
		largest = reply.LargestObject.String()
	}
	expires := "none"
	if reply.HasExpires && reply.Expires > 0 {
		expires = fmt.Sprintf("%dms", reply.Expires)
	}
	p.line(time.Now(), "subscribed to %v: track alias %d, largest object %s, expires %s, track properties: %s",
		name, reply.TrackAlias, largest, expires, formatProperties(reply.TrackProperties))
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
		p.line(obj.Arrived, "%v %v %s", obj.Location, obj.Status, gap)
		return
	}
	p.objects++
	p.bytes += len(obj.Payload)
	if !p.sawLastGroup || obj.Location.Group != p.lastGroup {
		p.groups++
		p.lastGroup, p.sawLastGroup = obj.Location.Group, true
	}
	mode := "stream"
	if obj.Mode == track.ModeDatagram {
		mode = "datagram"
	}
	var flags strings.Builder
	if obj.FirstInSubgroup {
		flags.WriteString(" first")
	}
	if len(obj.Properties) > 0 {
		fmt.Fprintf(&flags, " props=[%s]", formatProperties(obj.Properties))
	}
	preview := obj.Payload
	if len(preview) > 32 {
		preview = preview[:32]
	}
	p.line(obj.Arrived, "%v %s subgroup=%d priority=%d%s size=%d %s payload=%q",
		obj.Location, mode, obj.Subgroup, obj.Priority, flags.String(), len(obj.Payload), gap, preview)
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

// fillEntry prints one entry of the fill stream.
func (p *printer) fillEntry(entry relay.FillEntry) {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch entry.Kind {
	case wire.FetchObject:
		p.fillObjects++
		where := fmt.Sprintf("subgroup=%d", entry.SubgroupID)
		if entry.Datagram {
			where = "datagram"
		}
		props := ""
		if len(entry.Properties) > 0 {
			props = fmt.Sprintf(" props=[%s]", formatProperties(entry.Properties))
		}
		preview := entry.Payload
		if len(preview) > 32 {
			preview = preview[:32]
		}
		p.line(entry.Arrived, "%v fill %s priority=%d%s size=%d payload=%q",
			entry.Location, where, entry.Priority, props, len(entry.Payload), preview)
		p.fillPrev, p.hasFillPrev = entry.Location, true
	case wire.FetchEndOfGroup, wire.FetchEndOfTrack:
		what := "End of Group"
		if entry.Kind == wire.FetchEndOfTrack {
			what = "End of Track"
		}
		p.line(entry.Arrived, "  fill %s", what)
		p.fillPrev.Object = math.MaxUint64 // nothing more in that group
	case wire.FetchEndOfRange:
		// The range covers the locations after the previous entry; in
		// descending order a new group starts from its first object.
		from := "the start"
		if p.hasFillPrev {
			start := afterLocation(p.fillPrev)
			if p.fillDescending && p.fillPrev.Group != entry.Location.Group {
				start = wire.Location{Group: entry.Location.Group}
			}
			from = formatLocation(start)
		}
		p.line(entry.Arrived, "  fill %s..%s: %s", from, formatLocation(entry.Location), rangeStateName(entry.Range))
		p.fillPrev, p.hasFillPrev = entry.Location, true
	}
}

// fillEnded prints how the fill ended. The context ending (we stopped
// printing) isn't worth a line.
func (p *printer) fillEnded(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	code, _, isReset := moqtransport.StreamErrorCode(err)
	switch {
	case errors.Is(err, io.EOF):
		p.line(now, "  fill complete: %s", plural(p.fillObjects, "object"))
	case errors.Is(err, relay.ErrNoFillStream):
		p.line(now, "  no fill stream (the fill range was empty)")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
	case isReset:
		p.line(now, "  fill reset by the relay: %v (%#x) after %s", wire.StreamErrorCode(code), code, plural(p.fillObjects, "object"))
	default:
		p.line(now, "  fill ended: %v", err)
	}
}

// event handles a Receiver event: drops are always printed (they explain
// missing objects), stream events with -v.
func (p *printer) event(event relay.ReceiveEvent) {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch event.Kind {
	case relay.StreamOpened:
		if event.StreamType == wire.StreamTypeFetchHeader {
			p.fetchStreams[event.RequestID]++
			if p.verbose {
				p.line(event.Time, "  stream %d opened: FETCH for request %d", event.StreamID, event.RequestID)
			}
			return
		}
		p.streams[event.TrackAlias]++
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
	now := time.Now()
	switch {
	case publishDone != nil:
		p.publishDone = publishDone
		p.line(now, "PUBLISH_DONE %v: %s, %q", publishDone.Status, plural(int(min(publishDone.StreamCount, math.MaxInt32)), "stream"), publishDone.Reason)
	case cancelled:
		p.line(now, "subscription cancelled")
	default:
		p.line(now, "subscription ended: %v", err)
	}
}

// noPublishDone notes that PUBLISH_DONE didn't come in time.
func (p *printer) noPublishDone() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.line(time.Now(), "no PUBLISH_DONE")
}

// summary prints the totals.
func (p *printer) summary() {
	p.mu.Lock()
	defer p.mu.Unlock()
	elapsed := time.Since(p.start)
	rate := 0.0
	if elapsed > 0 {
		rate = float64(p.objects) / elapsed.Seconds()
	}
	// The subscription's streams, and its fill stream (which carries its
	// Request ID), both count in PUBLISH_DONE's Stream Count.
	seen := p.streams[p.alias] + p.fetchStreams[p.requestID]
	streams := fmt.Sprintf("%d seen", seen)
	if p.publishDone != nil && p.publishDone.StreamCount != wire.StreamCountUnknown {
		streams += fmt.Sprintf(", %d in PUBLISH_DONE", p.publishDone.StreamCount)
		if uint64(seen) != p.publishDone.StreamCount {
			streams += " (MISMATCH)"
		}
	}
	fill := ""
	if p.hasFill {
		fill = fmt.Sprintf("; fill: %s", plural(p.fillObjects, "object"))
	}
	fmt.Fprintf(p.out, "summary: %s (%d bytes) in %s over %.2fs, %.2f objects/s%s; streams: %s; dropped: %d\n",
		plural(p.objects, "object"), p.bytes, plural(p.groups, "group"), elapsed.Seconds(), rate, fill, streams, p.dropped)
}

// formatProperties lists encoded properties as type=value: varints for even
// types, a byte count for odd ones.
func formatProperties(encoded []byte) string {
	if len(encoded) == 0 {
		return "none"
	}
	decoder := wire.NewDecoder(encoded)
	pairs := decoder.KeyValuesRest()
	if err := decoder.Finish(); err != nil {
		return fmt.Sprintf("<malformed: %d bytes>", len(encoded))
	}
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
