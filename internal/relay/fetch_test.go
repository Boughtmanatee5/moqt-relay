package relay

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// mixedTrack has: nothing in group 0; objects {1,0} and {1,1} then End of
// Group at {1,2}; nothing in group 2; a datagram at {3,0}, {3,1}..{3,2}
// Gone, and {3,4} Largest Object.
func mixedTrack(t *testing.T) *track.Track {
	t.Helper()
	cached := newTrack(t, track.Config{})
	datagram := object(3, 0, 0)
	datagram.Mode = track.ModeDatagram
	appendObjects(t, cached, object(1, 0, 0), object(1, 1, 0), status(1, 2, 0, track.StatusEndOfGroup), datagram)
	require.NoError(t, cached.MarkRange(track.StateGone, loc(3, 1), loc(3, 2)))
	appendObjects(t, cached, object(3, 4, 0))
	return cached
}

func objectEntry(group, objectID uint64) wire.FetchEntry {
	return wire.FetchEntry{Kind: wire.FetchObject, Location: loc(group, objectID), Priority: 10, Payload: []byte(loc(group, objectID).String())}
}

func rangeEntry(state wire.RangeState, group, objectID uint64) wire.FetchEntry {
	return wire.FetchEntry{Kind: wire.FetchEndOfRange, Location: loc(group, objectID), Range: state}
}

func TestFetchEntries(t *testing.T) {
	cached := mixedTrack(t)
	spans := cached.Range(loc(0, 0), loc(3, 4))
	datagram := objectEntry(3, 0)
	datagram.Datagram = true
	endOfGroup := wire.FetchEntry{Kind: wire.FetchEndOfGroup}

	ascending := []wire.FetchEntry{
		rangeEntry(wire.RangeUnknown, 0, math.MaxUint64),
		objectEntry(1, 0), objectEntry(1, 1), endOfGroup, // Does Not Exist after End of Group: unmarked
		rangeEntry(wire.RangeUnknown, 2, math.MaxUint64),
		datagram, rangeEntry(wire.RangeGone, 3, 2), rangeEntry(wire.RangeUnknown, 3, 3), objectEntry(3, 4),
	}
	assert.Equal(t, ascending, fetchEntries(spans, loc(0, 0), wire.GroupOrderAscending))

	descending := []wire.FetchEntry{
		datagram, rangeEntry(wire.RangeGone, 3, 2), rangeEntry(wire.RangeUnknown, 3, 3), objectEntry(3, 4),
		rangeEntry(wire.RangeUnknown, 2, math.MaxUint64),
		objectEntry(1, 0), objectEntry(1, 1), endOfGroup,
		rangeEntry(wire.RangeUnknown, 0, math.MaxUint64),
	}
	assert.Equal(t, descending, fetchEntries(spans, loc(0, 0), wire.GroupOrderDescending))

	// Both encode and decode back unchanged.
	for order, entries := range map[wire.GroupOrder][]wire.FetchEntry{wire.GroupOrderAscending: ascending, wire.GroupOrderDescending: descending} {
		writer, err := wire.NewFetchWriter(5, order)
		require.NoError(t, err)
		encoded := writer.AppendHeader(nil)
		for _, entry := range entries {
			encoded, err = writer.AppendEntry(encoded, entry)
			require.NoError(t, err, "%v", entry)
		}
		_, decoded := decodeFetch(t, encoded, order)
		assert.Equal(t, normalizeEntries(entries), normalizeEntries(decoded), "order %d", order)
	}
}

// A run crossing groups is split per group in descending order.
func TestFetchEntriesSplitsRunsWhenDescending(t *testing.T) {
	cached := newTrack(t, track.Config{})
	appendObjects(t, cached, object(4, 0, 0))
	entries := fetchEntries(cached.Range(loc(1, 5), loc(4, 0)), loc(1, 5), wire.GroupOrderDescending)
	assert.Equal(t, []wire.FetchEntry{
		objectEntry(4, 0),
		rangeEntry(wire.RangeUnknown, 3, math.MaxUint64),
		rangeEntry(wire.RangeUnknown, 2, math.MaxUint64),
		rangeEntry(wire.RangeUnknown, 1, math.MaxUint64),
	}, entries)
}

// An End of Group with no object of its group before it in the range is
// left out: a marker describes the previous object.
func TestFetchEntriesSkipsLoneMarkers(t *testing.T) {
	cached := newTrack(t, track.Config{})
	appendObjects(t, cached, object(1, 0, 0), status(1, 1, 0, track.StatusEndOfGroup), object(2, 0, 0))
	entries := fetchEntries(cached.Range(loc(1, 1), loc(2, 0)), loc(1, 1), wire.GroupOrderAscending)
	assert.Equal(t, []wire.FetchEntry{objectEntry(2, 0)}, entries)
}

// decodeFetch decodes a whole FETCH stream (its type included).
func decodeFetch(t *testing.T, stream []byte, order wire.GroupOrder) (uint64, []wire.FetchEntry) {
	t.Helper()
	r := bufio.NewReader(bytes.NewReader(stream))
	streamType, err := wire.ReadVarint(r)
	require.NoError(t, err)
	require.Equal(t, wire.StreamTypeFetchHeader, streamType)
	requestID, err := wire.ReadFetchRequestID(r)
	require.NoError(t, err)
	reader, err := wire.NewFetchReader(r, requestID, order, wire.ObjectLimits{})
	require.NoError(t, err)
	var entries []wire.FetchEntry
	for {
		entry, err := reader.Next()
		if err == io.EOF {
			return requestID, entries
		}
		require.NoError(t, err)
		entries = append(entries, entry)
	}
}

// normalizeEntries clears what the codec doesn't carry back exactly (a
// datagram's subgroup, empty vs nil slices).
func normalizeEntries(entries []wire.FetchEntry) []wire.FetchEntry {
	out := make([]wire.FetchEntry, len(entries))
	for index, entry := range entries {
		if entry.Datagram {
			entry.SubgroupID = 0
		}
		if len(entry.Properties) == 0 {
			entry.Properties = nil
		}
		if len(entry.Payload) == 0 {
			entry.Payload = nil
		}
		out[index] = entry
	}
	return out
}

func newFetchSender(transport *fakeTransport, cached *track.Track, scheduler *Scheduler, from, to wire.Location) *fetchSender {
	sender := &fetchSender{transport: transport, scheduler: scheduler, cached: cached, requestID: 4,
		from: from, to: to, order: wire.GroupOrderAscending, fill: true}
	sender.setPriority(128)
	return sender
}

func TestFetchSenderWritesRange(t *testing.T) {
	cached := mixedTrack(t)
	transport := newFakeTransport(t)
	sender := newFetchSender(transport, cached, NewScheduler(SchedulerConfig{}), loc(1, 0), loc(3, 4))
	require.NoError(t, sender.Run(t.Context()))
	assert.True(t, sender.opened)

	stream := transport.openedStreams()[0]
	written, closed, resets := stream.state()
	assert.True(t, closed, "FIN")
	assert.Empty(t, resets)
	requestID, entries := decodeFetch(t, written, wire.GroupOrderAscending)
	assert.Equal(t, uint64(4), requestID)
	require.Len(t, entries, 8)
	assert.Equal(t, loc(1, 0), entries[0].Location)
	assert.Equal(t, wire.FetchEndOfGroup, entries[2].Kind)
	assert.Equal(t, loc(3, 4), entries[7].Location)
}

func TestFetchSenderStops(t *testing.T) {
	t.Run("malformed track", func(t *testing.T) {
		cached := newTrack(t, track.Config{})
		appendObjects(t, cached, object(0, 0, 0))
		changed := object(0, 0, 0)
		changed.Payload = []byte("different")
		require.ErrorIs(t, cached.Append(changed), track.ErrMalformedTrack)
		transport := newFakeTransport(t)
		sender := newFetchSender(transport, cached, NewScheduler(SchedulerConfig{}), loc(0, 0), loc(0, 0))
		assert.ErrorIs(t, sender.Run(t.Context()), track.ErrMalformedTrack)
		written, _, resets := transport.openedStreams()[0].state()
		assert.Equal(t, []uint32{uint32(wire.StreamErrMalformedTrack)}, resets, "opened and reset: a fill can't fail any other way")
		_, header := decodeFetch(t, written, wire.GroupOrderAscending)
		assert.Empty(t, header, "just the FETCH_HEADER")
	})

	t.Run("cancelled", func(t *testing.T) {
		cached := newTrack(t, track.Config{})
		appendObjects(t, cached, object(0, 0, 0))
		scheduler := NewScheduler(SchedulerConfig{YieldAfter: time.Hour})
		release := holdSlot(t, scheduler, &writeLog{})
		defer release()
		transport := newFakeTransport(t)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- newFetchSender(transport, cached, scheduler, loc(0, 0), loc(0, 0)).Run(ctx) }()
		waitQueued(t, scheduler, 1)
		cancel()
		assert.ErrorIs(t, waitRun(t, done), context.Canceled)
		_, _, resets := transport.openedStreams()[0].state()
		assert.Equal(t, []uint32{uint32(wire.StreamErrCancelled)}, resets)
	})

	t.Run("going away", func(t *testing.T) {
		cached := newTrack(t, track.Config{})
		appendObjects(t, cached, object(0, 0, 0))
		scheduler := NewScheduler(SchedulerConfig{YieldAfter: time.Hour})
		release := holdSlot(t, scheduler, &writeLog{})
		defer release()
		transport := newFakeTransport(t)
		ctx, cancel := context.WithCancelCause(t.Context())
		done := make(chan error, 1)
		go func() { done <- newFetchSender(transport, cached, scheduler, loc(0, 0), loc(0, 0)).Run(ctx) }()
		waitQueued(t, scheduler, 1)
		cancel(ErrGoingAway)
		waitRun(t, done)
		_, _, resets := transport.openedStreams()[0].state()
		assert.Equal(t, []uint32{uint32(wire.StreamErrGoingAway)}, resets)
	})

	t.Run("stopped by the subscriber", func(t *testing.T) {
		cached := newTrack(t, track.Config{})
		appendObjects(t, cached, object(0, 0, 0))
		transport := &stoppingTransport{fakeTransport: newFakeTransport(t)}
		sender := &fetchSender{transport: transport, scheduler: NewScheduler(SchedulerConfig{}), cached: cached,
			from: loc(0, 0), to: loc(0, 0), order: wire.GroupOrderAscending}
		assert.ErrorIs(t, sender.Run(t.Context()), errFetchStopped)
		_, _, resets := transport.openedStreams()[0].state()
		assert.Equal(t, []uint32{uint32(wire.StreamErrCancelled)}, resets)
	})
}

// stoppingTransport opens streams whose writes fail, as after STOP_SENDING.
type stoppingTransport struct{ *fakeTransport }

func (s *stoppingTransport) OpenUniStreamSync(ctx context.Context) (moqtransport.SendStream, error) {
	stream, err := s.fakeTransport.OpenUniStreamSync(ctx)
	if err == nil {
		stream.(*fakeStream).failWrites(errors.New("stopped"))
	}
	return stream, err
}
