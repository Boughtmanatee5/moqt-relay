// Package track is the relay's in-memory data model and cache: tracks made
// of groups of objects (T§2). The publisher appends objects; subscriptions
// read them with pull cursors; FETCH and TRACK_STATUS look them up.
package track

import (
	"strconv"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// DeliveryMode is how an object travels (T§2.1).
type DeliveryMode uint8

const (
	ModeSubgroup DeliveryMode = iota // on a subgroup stream: reliable, ordered
	ModeDatagram                     // one object per datagram: unreliable
)

// Status marks an object that carries a signal rather than a payload. It is
// the wire's Object Status (T§11.1.1), so no translation is needed.
type Status = wire.ObjectStatus

const (
	StatusNormal     = wire.StatusNormal
	StatusEndOfGroup = wire.StatusEndOfGroup
	StatusEndOfTrack = wire.StatusEndOfTrack
)

// State is what the cache knows about a location (T§2.1.2).
type State uint8

const (
	// StateUnknown: the cache has no information, because the object hasn't
	// been received or produced yet, or its cached state expired. A gap in
	// IDs means this, never Does Not Exist.
	StateUnknown State = iota
	StateExists
	// StateDoesNotExist: the object never existed and never will. Permanent,
	// and only ever set from an explicit signal: a Prior-Gap property, an
	// End of Group or End of Track object, or MarkRange.
	StateDoesNotExist
	// StateGone: the original publisher can't deliver the object and doesn't
	// know whether it exists. The cache never creates it: it only comes from
	// upstream or the original publisher, through MarkRange (T§3.2.3).
	StateGone
)

func (s State) String() string {
	switch s {
	case StateUnknown:
		return "Unknown"
	case StateExists:
		return "Exists"
	case StateDoesNotExist:
		return "DoesNotExist"
	case StateGone:
		return "Gone"
	}
	return "State(" + strconv.Itoa(int(s)) + ")"
}

// Object is one cached object. It is immutable once appended: Append takes
// ownership of Properties and Payload, and every reader shares them, so
// nobody may modify them afterwards.
type Object struct {
	Location wire.Location
	Subgroup uint64 // the Subgroup ID; unused for datagrams
	Priority uint8  // Publisher Priority (T§5.1.1)
	Mode     DeliveryMode
	Status   Status
	// Properties are the encoded Object Properties. They are opaque to the
	// relay and forwarded unchanged (T§8.4).
	Properties []byte
	Payload    []byte
	Arrived    time.Time // set by Append; MAX_CACHE_DURATION uses it
	// FirstInSubgroup: this is the first object ever published in its
	// subgroup. The original publisher sets it on the first object it
	// appends to each subgroup; a relay copies it from an incoming stream's
	// FIRST_OBJECT flag. A sender sets FIRST_OBJECT on a stream that starts
	// with such an object (T§11.3.1). It isn't object content: a duplicate
	// that differs only here replaces the cached object.
	FirstInSubgroup bool
	// Timeouts are the publisher's delivery timeouts for the object, set by
	// Append (any value the caller sets is replaced): its subgroup's
	// override, from the subgroup's first cached object, or else the Track
	// Property. Datagrams use the Track Property only (T§5.2).
	Timeouts DeliveryTimeouts
}

// DeliveryTimeouts are delivery timeouts (T§5.2), from the publisher or a
// subscriber. Zero means none.
type DeliveryTimeouts struct {
	// Object: an object not passed to the transport this long after it
	// arrived is dropped, and its subgroup's stream reset.
	Object time.Duration
	// Subgroup: a subgroup stream not delivered this long after its last
	// object was published is reset. Datagrams treat it like Object.
	Subgroup time.Duration
}

// Combine returns the timeouts in force when d and other both apply: for
// each, the smaller of two non-zero values, or the non-zero one (T§5.2).
func (d DeliveryTimeouts) Combine(other DeliveryTimeouts) DeliveryTimeouts {
	return DeliveryTimeouts{Object: smallerTimeout(d.Object, other.Object), Subgroup: smallerTimeout(d.Subgroup, other.Subgroup)}
}

// ForDatagram returns the timeout for a datagram: both act the same way on
// datagrams, so the smaller non-zero one (T§5.2).
func (d DeliveryTimeouts) ForDatagram() time.Duration {
	return smallerTimeout(d.Object, d.Subgroup)
}

// smallerTimeout returns the smaller non-zero of a and b, or 0 if both are 0.
func smallerTimeout(a, b time.Duration) time.Duration {
	switch {
	case a == 0:
		return b
	case b == 0:
		return a
	}
	return min(a, b)
}
