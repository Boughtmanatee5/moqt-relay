package relay

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync/atomic"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/session"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// Receiver defaults.
const (
	// DefaultAliasWait is how long a stream for an unknown Track Alias is
	// buffered: long enough for a SUBSCRIBE_OK that lost the race with the
	// first data stream (T§3.1.3.1 says "briefly").
	DefaultAliasWait = time.Second
	// DefaultPendingBytes is the per-session budget for those streams: a few
	// 1080p keyframes.
	DefaultPendingBytes = 4 << 20
)

// ReceiverConfig is how a Receiver treats incoming data. Zero fields mean
// their defaults.
type ReceiverConfig struct {
	Limits wire.ObjectLimits
	// AliasWait is how long a stream with an unknown Track Alias is buffered
	// before it is stopped.
	AliasWait time.Duration
	// PendingBytes caps the payload and property bytes buffered for unknown
	// aliases, across the whole session. Each object is read whole before
	// it's counted, so the real peak can exceed it by one object per stream.
	PendingBytes int64
}

// Receiver is a session's session.DataHandler: it reads the peer's subgroup
// streams and datagrams into the cached tracks its Aliases name (T§11). One
// Receiver serves one session; it is safe for concurrent use by that
// session's stream goroutines.
//
// Objects are appended as they arrive, so the cache's in-order rule applies:
// an object behind the track's Largest Object that isn't a duplicate
// (subgroups of one group arriving interleaved on parallel streams) is
// dropped and counted. Phase 11 needs ordered inserts for that.
type Receiver struct {
	aliases      *Aliases
	limits       wire.ObjectLimits
	aliasWait    time.Duration
	pendingLimit int64
	pending      atomic.Int64  // bytes buffered for unknown aliases
	dropped      atomic.Uint64 // objects read but not cached
}

// NewReceiver returns a receiver that resolves Track Aliases with aliases.
func NewReceiver(aliases *Aliases, cfg ReceiverConfig) *Receiver {
	if cfg.AliasWait == 0 {
		cfg.AliasWait = DefaultAliasWait
	}
	if cfg.PendingBytes == 0 {
		cfg.PendingBytes = DefaultPendingBytes
	}
	return &Receiver{
		aliases:      aliases,
		limits:       cfg.Limits,
		aliasWait:    cfg.AliasWait,
		pendingLimit: cfg.PendingBytes,
	}
}

// Dropped returns how many objects were read but not cached: out of order,
// too large, for an alias that never arrived, or a datagram for an unknown
// alias.
func (r *Receiver) Dropped() uint64 { return r.dropped.Load() }

// HandleDataStream reads one subgroup stream into its track. Outcomes:
//   - FIN: the subgroup's final object is recorded (Track.EndSubgroup), with
//     the header's END_OF_GROUP. A reset records nothing: the subgroup isn't
//     known to be complete.
//   - a malformed track (T§12.1): the stream is stopped with
//     MALFORMED_TRACK. Track.Malformed then reports it, and the
//     subscription's owner cancels it (Phase 6, Phase 11).
//   - an object over the size limits: stopped with EXCESSIVE_LOAD.
//   - a protocol error (a bad header, a truncated object): returned, so the
//     session closes with its code.
//
// An unknown Track Alias is buffered (see receivePending). FETCH streams are
// stopped with CANCELLED: the relay sends no FETCH yet (Phase 9, Phase 11).
func (r *Receiver) HandleDataStream(ctx context.Context, streamType uint64, reader *bufio.Reader, stream moqtransport.ReceiveStream) error {
	if streamType == wire.StreamTypeFetchHeader {
		return &session.StreamError{Code: wire.StreamErrCancelled, Reason: "no FETCH is open"}
	}
	subgroup, err := wire.NewSubgroupReader(reader, streamType, r.limits)
	if err != nil {
		return readError(err)
	}
	in := &incomingSubgroup{receiver: r, header: subgroup.Header()}
	if cached, ok := r.aliases.Lookup(in.header.TrackAlias); ok {
		in.cached = cached
		return in.receive(subgroup.Next)
	}
	return r.receivePending(ctx, in, subgroup, stream)
}

// readResult is one SubgroupReader.Next result.
type readResult struct {
	obj wire.SubgroupObject
	err error
}

// receivePending handles a stream whose Track Alias isn't registered yet.
// The stream is never left unread (T§3.1.3.1): objects are read on a
// goroutine and buffered, counted against the session's PendingBytes, until
// the alias is registered. Then the buffer is appended in order and the
// stream continues as normal. The stream is stopped with CANCELLED if the
// alias isn't registered within AliasWait, or EXCESSIVE_LOAD if the budget
// runs out.
func (r *Receiver) receivePending(ctx context.Context, in *incomingSubgroup, subgroup *wire.SubgroupReader, stream moqtransport.ReceiveStream) (err error) {
	alias := in.header.TrackAlias
	registered, release := r.aliases.awaitRegistration(alias)
	defer release()
	timer := time.NewTimer(r.aliasWait)
	defer timer.Stop()

	results := make(chan readResult)
	quit := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			obj, err := subgroup.Next()
			select {
			case results <- readResult{obj, err}:
			case <-quit:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	defer func() {
		close(quit)
		// The reader may be blocked on the stream: stop it so the reader
		// returns. The session stops it again with the same code, harmlessly.
		if streamErr, ok := errors.AsType[*session.StreamError](err); ok {
			stream.Stop(uint32(streamErr.Code))
		}
		<-readerDone
	}()

	var buffered []wire.SubgroupObject
	var reserved int64
	defer func() { r.pending.Add(-reserved) }()
	pendingResults := results // nil once the stream has ended
	ended := false            // the stream ended with FIN

	var cached *track.Track
	for cached == nil {
		select {
		case result := <-pendingResults:
			if result.err == io.EOF {
				ended, pendingResults = true, nil
				continue
			}
			if result.err != nil {
				r.dropped.Add(uint64(len(buffered)))
				return readError(result.err)
			}
			size := int64(len(result.obj.Payload) + len(result.obj.Properties))
			if r.pending.Add(size) > r.pendingLimit {
				r.pending.Add(-size)
				r.dropped.Add(uint64(len(buffered)) + 1)
				return &session.StreamError{Code: wire.StreamErrExcessiveLoad,
					Reason: fmt.Sprintf("too much data buffered for unknown Track Aliases (Track Alias %d)", alias)}
			}
			reserved += size
			buffered = append(buffered, result.obj)
		case <-registered:
			var ok bool
			if cached, ok = r.aliases.Lookup(alias); !ok {
				r.dropped.Add(uint64(len(buffered)))
				return &session.StreamError{Code: wire.StreamErrCancelled, Reason: fmt.Sprintf("Track Alias %d was unregistered", alias)}
			}
		case <-timer.C:
			r.dropped.Add(uint64(len(buffered)))
			return &session.StreamError{Code: wire.StreamErrCancelled,
				Reason: fmt.Sprintf("unknown Track Alias %d after %v", alias, r.aliasWait)}
		case <-ctx.Done():
			return nil // the session is closing
		}
	}

	in.cached = cached
	for _, obj := range buffered {
		if err := in.add(obj); err != nil {
			return err
		}
	}
	r.pending.Add(-reserved)
	reserved, buffered = 0, nil
	if ended {
		return in.finish()
	}
	return in.receive(func() (wire.SubgroupObject, error) {
		result := <-results // the reader sends a final error before it returns
		return result.obj, result.err
	})
}

// readError maps a data stream read error to the session's policy.
func readError(err error) error {
	if _, ok := errors.AsType[*wire.ProtocolError](err); ok {
		return err // ends the session with its code
	}
	if errors.Is(err, wire.ErrObjectTooLarge) {
		return &session.StreamError{Code: wire.StreamErrExcessiveLoad, Reason: err.Error()}
	}
	return nil // the peer reset the stream, or the session is closing
}

// incomingSubgroup is one subgroup stream being appended to its track.
type incomingSubgroup struct {
	receiver *Receiver
	header   wire.SubgroupHeader // as read; SubgroupID is set below for SubgroupIDFirstObject
	cached   *track.Track
	read     int    // objects read from the stream
	lastID   uint64 // the last object's ID, once read > 0
}

// receive appends every object next returns, until the stream ends.
func (in *incomingSubgroup) receive(next func() (wire.SubgroupObject, error)) error {
	for {
		obj, err := next()
		if err == io.EOF {
			return in.finish()
		}
		if err != nil {
			return readError(err)
		}
		if err := in.add(obj); err != nil {
			return err
		}
	}
}

// add converts one object from the stream and appends it.
func (in *incomingSubgroup) add(obj wire.SubgroupObject) error {
	first := in.read == 0
	if first && in.header.IDMode == wire.SubgroupIDFirstObject {
		in.header.SubgroupID = obj.ObjectID
	}
	in.read++
	in.lastID = obj.ObjectID

	priority := in.header.Priority
	if !in.header.HasPriority {
		priority = in.cached.DefaultPriority()
	}
	return in.receiver.append(in.cached, &track.Object{
		Location:        wire.Location{Group: in.header.GroupID, Object: obj.ObjectID},
		Subgroup:        in.header.SubgroupID,
		Priority:        priority,
		Mode:            track.ModeSubgroup,
		Status:          obj.Status,
		Properties:      obj.Properties,
		Payload:         obj.Payload,
		FirstInSubgroup: first && in.header.FirstObject,
	})
}

// finish records the subgroup's final object after a FIN. A stream with no
// objects says nothing about the subgroup.
func (in *incomingSubgroup) finish() error {
	if in.read == 0 {
		return nil
	}
	err := in.cached.EndSubgroup(in.header.GroupID, in.header.SubgroupID, in.lastID, in.header.EndOfGroup)
	if errors.Is(err, track.ErrMalformedTrack) {
		return &session.StreamError{Code: wire.StreamErrMalformedTrack, Reason: err.Error()}
	}
	return err
}

// append adds obj to cached and maps the outcome: malformed is a
// MALFORMED_TRACK stream error; out of order is dropped and counted.
func (r *Receiver) append(cached *track.Track, obj *track.Object) error {
	err := cached.Append(obj)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, track.ErrMalformedTrack):
		return &session.StreamError{Code: wire.StreamErrMalformedTrack, Reason: err.Error()}
	case errors.Is(err, track.ErrOutOfOrder):
		r.dropped.Add(1)
		return nil
	default:
		return &session.StreamError{Code: wire.StreamErrInternalError, Reason: err.Error()}
	}
}

// HandleDatagram appends one OBJECT_DATAGRAM to its track. Padding is
// ignored; a datagram that is too large, for an unknown Track Alias
// (T§3.1.3.1 allows dropping), or out of order is dropped and counted.
// END_OF_GROUP marks the rest of the group Does Not Exist. A malformed track
// can't be answered on a datagram: the track records it (Track.Malformed)
// for its owner. Protocol errors are returned, so the session closes.
func (r *Receiver) HandleDatagram(_ context.Context, datagram []byte) error {
	decoded, err := wire.DecodeObjectDatagram(datagram, r.limits)
	switch {
	case errors.Is(err, wire.ErrPaddingDatagram):
		return nil
	case errors.Is(err, wire.ErrObjectTooLarge):
		r.dropped.Add(1)
		return nil
	case err != nil:
		return err
	}
	cached, ok := r.aliases.Lookup(decoded.TrackAlias)
	if !ok {
		r.dropped.Add(1)
		return nil
	}
	priority := decoded.Priority
	if !decoded.HasPriority {
		priority = cached.DefaultPriority()
	}
	location := wire.Location{Group: decoded.GroupID, Object: decoded.ObjectID}
	err = cached.Append(&track.Object{
		Location: location,
		Priority: priority,
		Mode:     track.ModeDatagram,
		Status:   decoded.Status,
		// Decoded fields alias the datagram; the cache keeps them.
		Properties: bytes.Clone(decoded.Properties),
		Payload:    bytes.Clone(decoded.Payload),
	})
	if errors.Is(err, track.ErrOutOfOrder) {
		r.dropped.Add(1)
		return nil
	}
	if err != nil {
		return nil // malformed: recorded by the track
	}
	if decoded.EndOfGroup && location.Object < math.MaxUint64 {
		// An error makes the track malformed, which it records.
		_ = cached.MarkRange(track.StateDoesNotExist,
			wire.Location{Group: location.Group, Object: location.Object + 1},
			wire.Location{Group: location.Group, Object: math.MaxUint64})
	}
	return nil
}
