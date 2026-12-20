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

// Status marks an object that carries a signal rather than a payload.
// Phase 5 maps these to their wire encodings.
type Status uint8

const (
	StatusNormal Status = iota
	StatusEndOfGroup
	StatusEndOfTrack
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
	Subgroup uint64
	Priority uint8 // Publisher Priority (T§5.1.1)
	Mode     DeliveryMode
	Status   Status
	// Properties are the encoded Object Properties. They are opaque to the
	// relay and forwarded unchanged (T§8.4).
	Properties []byte
	Payload    []byte
	Arrived    time.Time // set by Append; MAX_CACHE_DURATION uses it (step 3)
}
