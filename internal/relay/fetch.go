package relay

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync/atomic"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// errFetchStopped: the subscriber stopped a FETCH stream (STOP_SENDING); it
// was reset and the request carries on.
var errFetchStopped = errors.New("relay: FETCH stream stopped by the subscriber")

// fetchSender writes a range of the cache as a FETCH response (T§11.4): a
// subscription's fill stream (T§3.4), or a FETCH's (T§3.2).
type fetchSender struct {
	transport moqtransport.Session
	scheduler *Scheduler
	cached    *track.Track
	requestID uint64
	from, to  wire.Location // inclusive, already clamped to Largest Object
	order     wire.GroupOrder
	// priority is the subscriber priority, read on each write: a FETCH's
	// REQUEST_UPDATE can change it (T§9.5). Set it with setPriority.
	priority atomic.Uint32
	fill     bool // a fill stream: ahead of the subscription's writes at equal priority
	opened   bool // a stream was opened (Stream Count); read after Run returns
}

// Run writes the range from a snapshot of the cache, then FIN. It returns:
//   - nil when the stream is complete;
//   - ctx's error when the request ended first (the stream is reset with
//     CANCELLED, or GOING_AWAY if ctx was cancelled with ErrGoingAway);
//   - errFetchStopped when the subscriber stopped the stream (reset with
//     CANCELLED, T§11.3.2);
//   - track.ErrMalformedTrack for a malformed track: the stream is opened
//     and reset with MALFORMED_TRACK, as a fill has no other way to fail
//     (T§3.4.1, T§12.1);
//   - the session's error when it closed.
func (f *fetchSender) Run(ctx context.Context) error {
	writer, err := wire.NewFetchWriter(f.requestID, f.order)
	if err != nil {
		return err
	}
	stream, err := f.transport.OpenUniStreamSync(ctx)
	if err != nil {
		return fmt.Errorf("relay: opening FETCH stream: %w", err)
	}
	f.opened = true
	stream.SetPriority(dataStreamUrgency, true)
	buf := writer.AppendHeader(nil)
	if malformed := f.cached.Malformed(); malformed != nil {
		_, _ = stream.Write(buf)
		stream.Reset(uint32(wire.StreamErrMalformedTrack))
		return malformed
	}

	var publisher uint8 // the latest object's, for markers written after it
	write := func() error {
		if len(buf) == 0 {
			return nil
		}
		priority := Priority{Subscriber: uint8(f.priority.Load()), Publisher: publisher, Fill: f.fill}
		err := f.scheduler.Write(ctx, stream, priority, time.Time{}, buf) // no delivery timeouts on FETCH (T§5.2)
		buf = buf[:0]
		switch {
		case err == nil:
			return nil
		case f.transport.Context().Err() != nil:
			return err // the session is closing; its streams go with it
		case ctx.Err() != nil:
			stream.Reset(uint32(cancelCode(ctx)))
			return ctx.Err()
		}
		stream.Reset(uint32(wire.StreamErrCancelled)) // answering STOP_SENDING
		return errFetchStopped
	}
	for _, entry := range fetchEntries(f.cached.Range(f.from, f.to), f.from, f.order) {
		if entry.Kind == wire.FetchObject {
			if err := write(); err != nil { // the markers before it go with the previous object
				return err
			}
			publisher = entry.Priority
		}
		if buf, err = writer.AppendEntry(buf, entry); err != nil {
			stream.Reset(uint32(wire.StreamErrInternalError))
			return fmt.Errorf("relay: FETCH entry: %w", err)
		}
	}
	if err := write(); err != nil {
		return err
	}
	_ = stream.Close() // best effort: a failed FIN means the stream is already gone
	return nil
}

// setPriority sets the subscriber priority for the writes from now on.
func (f *fetchSender) setPriority(priority uint8) { f.priority.Store(uint32(priority)) }

// fetchEntries turns a range of the cache, from Track.Range starting at
// from, into FETCH entries in the stream's group order (T§11.4):
//   - a Normal object is an object entry;
//   - an End of Group or End of Track status object is a marker, when an
//     object of its group comes before it (a marker describes the previous
//     object);
//   - an Unknown or Gone run is an End of Range marker; a Does Not Exist run
//     is left out, since an unmarked gap means that (T§3.2.2).
//
// In descending order, groups come newest first with objects ascending in
// each, and Unknown and Gone runs are split per group: a marker covers the
// locations after the previous entry, which must be in its own group.
func fetchEntries(spans []track.Span, from wire.Location, order wire.GroupOrder) []wire.FetchEntry {
	type groupEntries struct {
		group      uint64
		entries    []wire.FetchEntry
		hasObjects bool
	}
	var groups []*groupEntries // ascending
	bucket := func(group uint64) *groupEntries {
		if len(groups) == 0 || groups[len(groups)-1].group != group {
			groups = append(groups, &groupEntries{group: group})
		}
		return groups[len(groups)-1]
	}
	addRange := func(state wire.RangeState, start, end wire.Location) {
		if order == wire.GroupOrderAscending {
			bucket(end.Group).entries = append(bucket(end.Group).entries,
				wire.FetchEntry{Kind: wire.FetchEndOfRange, Location: end, Range: state})
			return
		}
		for group := start.Group; ; group++ {
			last := wire.Location{Group: group, Object: math.MaxUint64}
			if group == end.Group {
				last = end
			}
			target := bucket(group)
			target.entries = append(target.entries, wire.FetchEntry{Kind: wire.FetchEndOfRange, Location: last, Range: state})
			if group == end.Group {
				return
			}
		}
	}

	start := from
	for _, span := range spans {
		switch span.State {
		case track.StateExists:
			obj := span.Object
			target := bucket(obj.Location.Group)
			switch obj.Status {
			case track.StatusNormal:
				target.entries = append(target.entries, wire.FetchEntry{
					Kind:       wire.FetchObject,
					Location:   obj.Location,
					SubgroupID: obj.Subgroup,
					Datagram:   obj.Mode == track.ModeDatagram,
					Priority:   obj.Priority,
					Properties: obj.Properties,
					Payload:    obj.Payload,
				})
				target.hasObjects = true
			case track.StatusEndOfGroup, track.StatusEndOfTrack:
				if target.hasObjects {
					kind := wire.FetchEndOfGroup
					if obj.Status == track.StatusEndOfTrack {
						kind = wire.FetchEndOfTrack
					}
					target.entries = append(target.entries, wire.FetchEntry{Kind: kind})
				}
			}
		case track.StateUnknown:
			addRange(wire.RangeUnknown, start, span.End)
		case track.StateGone:
			addRange(wire.RangeGone, start, span.End)
		}
		start = afterSpan(span.End)
	}

	if order == wire.GroupOrderDescending {
		slices.Reverse(groups)
	}
	var entries []wire.FetchEntry
	for _, group := range groups {
		entries = append(entries, group.entries...)
	}
	return entries
}

// afterSpan returns the Location after a span's last one.
func afterSpan(end wire.Location) wire.Location {
	if end.Object == math.MaxUint64 {
		return wire.Location{Group: end.Group + 1}
	}
	return wire.Location{Group: end.Group, Object: end.Object + 1}
}
