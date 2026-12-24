package relay

import (
	"strconv"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// ReceiveEventKind is what a ReceiveEvent reports.
type ReceiveEventKind uint8

const (
	// StreamOpened: a data stream arrived and its header was read.
	StreamOpened ReceiveEventKind = iota
	// StreamEnded: the stream is done; End says how.
	StreamEnded
	// ObjectDropped: an object was read but not cached; Drop says why.
	ObjectDropped
)

func (k ReceiveEventKind) String() string {
	switch k {
	case StreamOpened:
		return "StreamOpened"
	case StreamEnded:
		return "StreamEnded"
	case ObjectDropped:
		return "ObjectDropped"
	}
	return "ReceiveEventKind(" + strconv.Itoa(int(k)) + ")"
}

// StreamEnd is how a data stream ended.
type StreamEnd uint8

const (
	EndFIN           StreamEnd = iota // the peer finished the stream
	EndReset                          // the peer reset it; Code is its code (e.g. DELIVERY_TIMEOUT)
	EndStopped                        // we stopped it (STOP_SENDING); Code is our code
	EndProtocolError                  // the stream broke the protocol; the session closes (Err)
	EndSessionClosed                  // the session closed under it
)

func (e StreamEnd) String() string {
	switch e {
	case EndFIN:
		return "FIN"
	case EndReset:
		return "Reset"
	case EndStopped:
		return "Stopped"
	case EndProtocolError:
		return "ProtocolError"
	case EndSessionClosed:
		return "SessionClosed"
	}
	return "StreamEnd(" + strconv.Itoa(int(e)) + ")"
}

// DropReason is why an object was read but not cached.
type DropReason uint8

const (
	DropOutOfOrder   DropReason = iota // behind the track's Largest Object, and not a duplicate
	DropTooLarge                       // over the ObjectLimits (datagrams; a stream is stopped instead)
	DropUnknownAlias                   // a datagram for an unknown alias, or a stream whose alias was unregistered or that ended while waiting
	DropAliasTimeout                   // buffered for an alias that wasn't registered within AliasWait
	DropOverBudget                     // buffered for an unknown alias past PendingBytes
	DropMalformed                      // a datagram that made its track malformed
)

func (d DropReason) String() string {
	switch d {
	case DropOutOfOrder:
		return "out of order"
	case DropTooLarge:
		return "too large"
	case DropUnknownAlias:
		return "unknown Track Alias"
	case DropAliasTimeout:
		return "Track Alias never registered"
	case DropOverBudget:
		return "over the unknown-alias buffer budget"
	case DropMalformed:
		return "malformed"
	}
	return "DropReason(" + strconv.Itoa(int(d)) + ")"
}

// ReceiveEvent is something the Receiver did, for debugging (cmd/moqcli -v)
// and later metrics (Phase 12). Which fields are set depends on Kind.
type ReceiveEvent struct {
	Kind ReceiveEventKind
	Time time.Time
	// TrackAlias: the stream's or datagram's. Unknown (0) for a datagram too
	// large to decode, and for a FETCH stream (see RequestID).
	TrackAlias uint64
	// StreamID and StreamType: stream events, and drops from a stream.
	StreamID   uint64
	StreamType uint64 // a subgroup type, or wire.StreamTypeFetchHeader
	FromStream bool   // the event is about a stream (false: a datagram)
	// Header: a subgroup stream's header. For SubgroupIDFirstObject, the
	// Subgroup ID is only known once the first object has been appended.
	Header wire.SubgroupHeader
	// RequestID: a FETCH stream's (a fill's: the subscription's Request ID),
	// once its header is read.
	RequestID uint64
	// Objects: StreamEnded, how many objects (for a FETCH stream, entries)
	// were read from the stream.
	Objects int
	End     StreamEnd // StreamEnded
	Code    uint64    // StreamEnded with EndReset or EndStopped
	Err     error     // StreamEnded with EndProtocolError
	// Location and Drop: ObjectDropped. Location is zero for a datagram too
	// large to decode.
	Location wire.Location
	Drop     DropReason
}
