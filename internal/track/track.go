package track

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

var (
	// ErrOutOfOrder: an appended object must come after Largest Object.
	ErrOutOfOrder = errors.New("track: object out of order")
	// ErrTrackEnded: nothing comes after an End of Track object. Cursors
	// return it once they have read everything.
	ErrTrackEnded = errors.New("track: track ended")
	// ErrMalformedTrack: the track breaks a MOQT rule (T§12.1), for example
	// an object inside a range already declared Does Not Exist. Once a track
	// is malformed it stays malformed: see Track.Malformed.
	ErrMalformedTrack = errors.New("track: malformed track")
)

// DefaultRetention is the relay's DVR window.
const DefaultRetention = 2 * time.Minute

// Config is how a track is cached.
type Config struct {
	// Retention is the DVR window: a group is evicted once its newest object
	// arrived more than Retention ago. The newest group is always kept, so a
	// late joiner can get the current group even if the publisher stalls.
	// 0 keeps everything.
	Retention time.Duration
	// Now returns the current time; nil means time.Now. Tests use a fake clock.
	Now func() time.Time
}

// lastLocation is the largest possible Location.
var lastLocation = wire.Location{Group: math.MaxUint64, Object: math.MaxUint64}

// Track holds one track's cached groups. It has one writer (the publisher)
// and any number of readers (cursors and lookups).
type Track struct {
	name       wire.FullTrackName
	properties []byte // encoded Track Properties, immutable

	retention time.Duration
	// maxCacheDuration is the MAX_CACHE_DURATION Track Property (T§10.3),
	// if hasMaxCacheDuration.
	maxCacheDuration    time.Duration
	hasMaxCacheDuration bool
	// defaultPriority is the DEFAULT_PUBLISHER_PRIORITY Track Property
	// (T§10.4), or 128.
	defaultPriority uint8
	// timeouts are the delivery timeout Track Properties (T§10.1, T§10.2).
	timeouts DeliveryTimeouts
	now      func() time.Time

	mu         sync.RWMutex
	groups     []*group // ascending Group ID; IDs may skip, and a skip means Unknown
	ranges     []stateRange
	largest    wire.Location
	hasLargest bool
	ended      bool          // an End of Track object was appended
	changed    chan struct{} // closed and replaced by every Append, to wake waiting cursors
	// floor: every Location before it has been evicted (if hasFloor).
	floor    wire.Location
	hasFloor bool
	// nextEviction is when evict next has something to remove; zero if
	// nothing is waiting to expire.
	nextEviction time.Time
	// malformed is the first malformed-track error. Once set, Append and
	// friends refuse everything and cursors return it (T§12.1).
	malformed error
}

// group is one group's cached objects.
type group struct {
	id      uint64
	objects []*Object // ascending Object ID, all subgroups interleaved
	// priorGroupGap is the Prior Group ID Gap the group's objects carry, if
	// any. Every object in a group that carries one must carry the same value.
	priorGroupGap *uint64
	subgroups     map[uint64]*subgroupState // by Subgroup ID
}

// subgroupState is what the cache remembers about one subgroup of a group,
// to detect a malformed track (T§12.1).
type subgroupState struct {
	// priority is the Publisher Priority of the subgroup's objects, which
	// must all match (if hasPriority).
	priority    uint8
	hasPriority bool
	// final is the last Object ID before the subgroup stream's FIN, set by
	// EndSubgroup. No object in the subgroup may come after it.
	final *uint64
	// timeouts are the subgroup's delivery timeouts: the Track Properties,
	// overridden by the delivery timeout properties of the subgroup's first
	// cached object (T§10.1, T§10.2), once hasTimeouts.
	timeouts    DeliveryTimeouts
	hasTimeouts bool
}

// stateRange records that every Location in [from, to] is Does Not Exist or
// Gone. Ranges may overlap; Does Not Exist wins over Gone.
type stateRange struct {
	from, to wire.Location
	state    State
	recorded time.Time // MAX_CACHE_DURATION counts from here (step 3)
}

// Span is one piece of a Range result: a cached object (State is
// StateExists and Object is set), or a run of locations that share a state,
// from just after the previous span up to End, inclusive. The spans map
// directly onto FETCH: an object, or an End-of-Range marker (T§11.4.2).
type Span struct {
	Object *Object
	State  State
	End    wire.Location // the object's Location for an Exists span
}

// defaultPublisherPriority is the Publisher Priority when a track has no
// DEFAULT_PUBLISHER_PRIORITY property (T§10.4).
const defaultPublisherPriority = 128

// New returns an empty track. properties are its encoded Track Properties,
// sent unchanged in SUBSCRIBE_OK, FETCH_OK and TRACK_STATUS_OK. The cache
// reads MAX_CACHE_DURATION and DEFAULT_PUBLISHER_PRIORITY from them, so
// properties that can't be decoded are ErrMalformedTrack.
func New(name wire.FullTrackName, properties []byte, cfg Config) (*Track, error) {
	parsed, err := parseProperties(properties, scopeTrack)
	if err != nil {
		return nil, err
	}
	maxCacheDuration, hasMaxCacheDuration := millisecondsDuration(parsed.maxCacheDuration)
	defaultPriority := uint8(defaultPublisherPriority)
	if parsed.defaultPriority != nil {
		defaultPriority = uint8(*parsed.defaultPriority) // parseProperties checked it fits
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Track{
		name:                name,
		properties:          properties,
		retention:           cfg.Retention,
		maxCacheDuration:    maxCacheDuration,
		hasMaxCacheDuration: hasMaxCacheDuration,
		defaultPriority:     defaultPriority,
		timeouts:            DeliveryTimeouts{}.override(parsed),
		now:                 now,
		changed:             make(chan struct{}),
	}, nil
}

// override returns d with the delivery timeout properties in parsed in place
// of its values.
func (d DeliveryTimeouts) override(parsed parsedProperties) DeliveryTimeouts {
	if timeout, ok := millisecondsDuration(parsed.objectTimeout); ok {
		d.Object = timeout
	} else if parsed.objectTimeout != nil {
		d.Object = 0 // too large to matter: no timeout
	}
	if timeout, ok := millisecondsDuration(parsed.subgroupTimeout); ok {
		d.Subgroup = timeout
	} else if parsed.subgroupTimeout != nil {
		d.Subgroup = 0
	}
	return d
}

// millisecondsDuration converts a property value in milliseconds
// (MAX_CACHE_DURATION, the delivery timeouts). A value too large for
// time.Duration (about 292 years) is treated as no limit.
func millisecondsDuration(milliseconds *uint64) (time.Duration, bool) {
	if milliseconds == nil || *milliseconds > uint64(math.MaxInt64/int64(time.Millisecond)) {
		return 0, false
	}
	return time.Duration(*milliseconds) * time.Millisecond, true
}

// Name returns the track's Full Track Name.
func (t *Track) Name() wire.FullTrackName { return t.name }

// Properties returns the encoded Track Properties. Callers must not modify them.
func (t *Track) Properties() []byte { return t.properties }

// DefaultPriority returns the DEFAULT_PUBLISHER_PRIORITY Track Property
// (T§10.4), or 128 if it is absent. Subgroups and datagrams without a
// Priority field inherit it.
func (t *Track) DefaultPriority() uint8 { return t.defaultPriority }

// Append adds obj. It must come after Largest Object, unless it is a
// duplicate of an object already cached (see appendDuplicate); otherwise it
// is ErrOutOfOrder. Skipping Group or Object IDs is allowed: the skipped
// locations stay Unknown.
//
// The object's explicit signals become Does Not Exist ranges: its Prior
// Group ID Gap and Prior Object ID Gap properties (T§10.8, T§10.9), and an
// End of Group or End of Track status (T§11.1.1), which covers everything
// after the status object.
//
// An object that breaks a MOQT rule (T§12.1) is never cached: Append returns
// ErrMalformedTrack and the track becomes malformed for good (see
// Malformed). An object after End of Track is one of those; its error also
// matches ErrTrackEnded. On any error the track's contents are unchanged.
//
// Append sets obj.Arrived, takes ownership of obj, and wakes every waiting
// cursor. Objects must arrive in order for now; Phase 11 (objects from
// upstream, possibly interleaved across subgroups) will need an ordered insert.
func (t *Track) Append(obj *Object) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	t.evict(now) // so the checks below don't see expired ranges
	if t.malformed != nil {
		return t.malformed
	}
	parsed, err := parseProperties(obj.Properties, scopeObject)
	if err != nil {
		return t.markMalformed(err)
	}
	if err := t.checkSubgroup(obj); err != nil {
		return t.markMalformed(err)
	}
	if t.hasLargest && !t.largest.Less(obj.Location) {
		return t.appendDuplicate(obj, parsed)
	}
	if t.ended {
		return t.markMalformed(fmt.Errorf("%w: %w: object %v after End of Track at %v",
			ErrMalformedTrack, ErrTrackEnded, obj.Location, t.largest))
	}
	newRanges, groupGap, err := t.checkSignals(obj, parsed)
	if err != nil {
		return t.markMalformed(err)
	}

	// Every check passed: change the track.
	obj.Arrived = now
	if len(t.groups) == 0 || t.groups[len(t.groups)-1].id != obj.Location.Group {
		t.groups = append(t.groups, &group{id: obj.Location.Group, subgroups: make(map[uint64]*subgroupState)})
	}
	lastGroup := t.groups[len(t.groups)-1]
	lastGroup.objects = append(lastGroup.objects, obj)
	if groupGap != nil {
		lastGroup.priorGroupGap = groupGap
	}
	if obj.Mode == ModeSubgroup {
		subgroup := lastGroup.subgroup(obj.Subgroup)
		subgroup.priority, subgroup.hasPriority = obj.Priority, true
		if !subgroup.hasTimeouts { // the subgroup's first object (T§10.1, T§10.2)
			subgroup.timeouts, subgroup.hasTimeouts = t.timeouts.override(parsed), true
		}
		obj.Timeouts = subgroup.timeouts
	} else {
		obj.Timeouts = t.timeouts
	}
	for _, newRange := range newRanges {
		newRange.recorded = now
		t.ranges = append(t.ranges, newRange)
	}

	t.largest, t.hasLargest = obj.Location, true
	if obj.Status == StatusEndOfTrack {
		t.ended = true
	}
	t.evict(now) // a new group can make the previous ones evictable
	t.wakeCursors()
	return nil
}

// appendDuplicate handles an object at or before Largest Object (T§12.1):
//   - nothing cached there: ErrOutOfOrder (in-order appends only, for now);
//   - the same Payload, Immutable Properties, Delivery Mode and Status as
//     the cached object: accepted with no change, and cursors aren't woken,
//     so it isn't forwarded twice;
//   - only the mutable properties (or FirstInSubgroup) differ: the cached object is replaced,
//     keeping its Arrived time ("the most recent set SHOULD replace any
//     cached values", T§8.4). Readers holding the old object keep it;
//   - anything else differs: ErrMalformedTrack.
//
// The caller holds t.mu for writing.
func (t *Track) appendDuplicate(obj *Object, parsed parsedProperties) error {
	location := obj.Location
	currentGroup := t.groupFor(location.Group)
	if currentGroup == nil {
		return fmt.Errorf("%w: %v is not after %v", ErrOutOfOrder, location, t.largest)
	}
	objectIndex, found := findObject(currentGroup.objects, location.Object)
	if !found {
		return fmt.Errorf("%w: %v is not after %v", ErrOutOfOrder, location, t.largest)
	}
	cached := currentGroup.objects[objectIndex]
	cachedParsed, _ := parseProperties(cached.Properties, scopeObject) // it parsed when it was cached

	switch {
	case !bytes.Equal(cached.Payload, obj.Payload):
		return t.markMalformed(fmt.Errorf("%w: object %v arrived again with a different payload", ErrMalformedTrack, location))
	case cachedParsed.hasImmutable != parsed.hasImmutable || !bytes.Equal(cachedParsed.immutable, parsed.immutable):
		return t.markMalformed(fmt.Errorf("%w: object %v arrived again with different Immutable Properties", ErrMalformedTrack, location))
	case cached.Mode != obj.Mode:
		return t.markMalformed(fmt.Errorf("%w: object %v arrived again with a different Delivery Mode", ErrMalformedTrack, location))
	case cached.Status != obj.Status:
		// An object's contents must never change (T§2.1).
		return t.markMalformed(fmt.Errorf("%w: object %v arrived again with a different status", ErrMalformedTrack, location))
	}
	if !bytes.Equal(cached.Properties, obj.Properties) || cached.FirstInSubgroup != obj.FirstInSubgroup {
		obj.Arrived = cached.Arrived // MAX_CACHE_DURATION still counts from first arrival
		obj.Timeouts = cached.Timeouts
		currentGroup.objects[objectIndex] = obj
	}
	return nil
}

// checkSubgroup applies the per-subgroup rules (T§12.1): every object in a
// subgroup has the same Publisher Priority, and none comes after the
// subgroup's final object. Datagrams belong to no subgroup, so the rules
// don't apply to them. The caller holds t.mu.
func (t *Track) checkSubgroup(obj *Object) error {
	if obj.Mode == ModeDatagram {
		return nil
	}
	currentGroup := t.groupFor(obj.Location.Group)
	if currentGroup == nil {
		return nil
	}
	subgroup, known := currentGroup.subgroups[obj.Subgroup]
	if !known {
		return nil
	}
	if subgroup.hasPriority && subgroup.priority != obj.Priority {
		return fmt.Errorf("%w: object %v has Publisher Priority %d, but subgroup %d's is %d",
			ErrMalformedTrack, obj.Location, obj.Priority, obj.Subgroup, subgroup.priority)
	}
	if subgroup.final != nil && obj.Location.Object > *subgroup.final {
		return fmt.Errorf("%w: object %v is after subgroup %d's final object %d",
			ErrMalformedTrack, obj.Location, obj.Subgroup, *subgroup.final)
	}
	return nil
}

// EndSubgroup records that a subgroup stream ended with FIN after
// lastObjectID (Phase 5 calls it). Later objects in that subgroup above
// lastObjectID are malformed. If endOfGroup (the stream's END_OF_GROUP bit)
// is set, every object after lastObjectID in the group Does Not Exist
// (T§11.3.1).
//
// It is ErrMalformedTrack (T§12.1) if the subgroup already ended with a
// different final object, if an object above lastObjectID is already cached
// in the subgroup, or if endOfGroup would declare a cached object Does Not
// Exist. A group that isn't cached (evicted, or never received) records
// only the endOfGroup range.
func (t *Track) EndSubgroup(groupID, subgroupID, lastObjectID uint64, endOfGroup bool) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	t.evict(now)
	if t.malformed != nil {
		return t.malformed
	}

	currentGroup := t.groupFor(groupID)
	if currentGroup != nil {
		if subgroup, known := currentGroup.subgroups[subgroupID]; known && subgroup.final != nil && *subgroup.final != lastObjectID {
			return t.markMalformed(fmt.Errorf("%w: subgroup %d of group %d ended at both %d and %d",
				ErrMalformedTrack, subgroupID, groupID, *subgroup.final, lastObjectID))
		}
		for _, obj := range currentGroup.objects {
			if obj.Mode == ModeSubgroup && obj.Subgroup == subgroupID && obj.Location.Object > lastObjectID {
				return t.markMalformed(fmt.Errorf("%w: object %v is after subgroup %d's final object %d",
					ErrMalformedTrack, obj.Location, subgroupID, lastObjectID))
			}
		}
	}
	var endRange *stateRange
	if endOfGroup && lastObjectID < math.MaxUint64 {
		endRange = &stateRange{
			from:  wire.Location{Group: groupID, Object: lastObjectID + 1},
			to:    wire.Location{Group: groupID, Object: math.MaxUint64},
			state: StateDoesNotExist,
		}
		if err := t.checkNoObjects(*endRange); err != nil {
			return t.markMalformed(err)
		}
	}

	if currentGroup != nil {
		final := lastObjectID
		currentGroup.subgroup(subgroupID).final = &final
	}
	if endRange != nil {
		endRange.recorded = now
		t.ranges = append(t.ranges, *endRange)
		t.nextEviction = t.computeNextEviction()
	}
	return nil
}

// Malformed returns why the track was found malformed, or nil. A relay
// ends downstream subscriptions with PUBLISH_DONE MALFORMED_TRACK and resets
// fetch streams with MALFORMED_TRACK (T§12.1); recovering (a new upstream
// subscription and a new Track) is up to the track's owner.
func (t *Track) Malformed() error {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.malformed
}

// markMalformed records the first malformed-track error, wakes every cursor
// so it can report it, and returns err. The caller holds t.mu for writing.
func (t *Track) markMalformed(err error) error {
	if t.malformed == nil {
		t.malformed = err
		t.wakeCursors()
	}
	return err
}

// wakeCursors wakes every cursor waiting in Next. The caller holds t.mu for writing.
func (t *Track) wakeCursors() {
	close(t.changed)
	t.changed = make(chan struct{})
}

// --- eviction (T§10.3, T§2.1.2) ---

// evict removes everything that has expired at now. Objects arrive in
// order and Arrived only increases, so expired objects are always a prefix
// of the track: eviction only ever drops from the front.
//
//  1. MAX_CACHE_DURATION, per object, from Arrived. It can empty even the
//     newest group: the spec's MUST overrides the DVR window.
//  2. Retention, by whole group, once the group's newest object is older
//     than the window. The newest group is always kept.
//  3. State ranges expire after MAX_CACHE_DURATION too, and are dropped
//     once they lie entirely below the floor.
//
// An evicted object or state is simply gone from the cache, so lookups
// answer Unknown, as the spec requires (T§2.1.2). The caller holds t.mu
// for writing.
func (t *Track) evict(now time.Time) {
	var lastEvicted *Object
	if t.hasMaxCacheDuration {
		for len(t.groups) > 0 {
			firstGroup := t.groups[0]
			expired := 0
			for expired < len(firstGroup.objects) && !now.Before(firstGroup.objects[expired].Arrived.Add(t.maxCacheDuration)) {
				expired++
			}
			if expired > 0 {
				lastEvicted = firstGroup.objects[expired-1]
				clear(firstGroup.objects[:expired]) // let the evicted objects be collected
				firstGroup.objects = firstGroup.objects[expired:]
			}
			if len(firstGroup.objects) > 0 {
				break
			}
			t.dropFirstGroup()
		}
	}
	if t.retention > 0 {
		for len(t.groups) > 1 {
			firstGroup := t.groups[0]
			newest := firstGroup.objects[len(firstGroup.objects)-1]
			if now.Before(newest.Arrived.Add(t.retention)) {
				break
			}
			lastEvicted = newest
			t.dropFirstGroup()
		}
	}
	if lastEvicted != nil {
		// The floor is just after the last evicted object, not at the next
		// group: a cursor that read a group's End of Group has finished
		// that group and isn't behind.
		t.floor, t.hasFloor = lastEvicted.Location, true
		if lastEvicted.Location != lastLocation {
			t.floor = after(lastEvicted.Location)
		}
	}

	keptRanges := t.ranges[:0]
	for _, candidate := range t.ranges {
		expired := t.hasMaxCacheDuration && !now.Before(candidate.recorded.Add(t.maxCacheDuration))
		belowFloor := t.hasFloor && candidate.to.Less(t.floor)
		if !expired && !belowFloor {
			keptRanges = append(keptRanges, candidate)
		}
	}
	clear(t.ranges[len(keptRanges):])
	t.ranges = keptRanges

	t.nextEviction = t.computeNextEviction()
}

// dropFirstGroup removes the oldest group. The caller holds t.mu for writing.
func (t *Track) dropFirstGroup() {
	t.groups[0] = nil
	t.groups = t.groups[1:]
}

// computeNextEviction returns the earliest time evict will have something
// to remove, or zero if nothing is waiting to expire. The caller holds t.mu.
func (t *Track) computeNextEviction() time.Time {
	var next time.Time
	consider := func(when time.Time) {
		if next.IsZero() || when.Before(next) {
			next = when
		}
	}
	if t.hasMaxCacheDuration {
		if len(t.groups) > 0 {
			consider(t.groups[0].objects[0].Arrived.Add(t.maxCacheDuration))
		}
		for _, candidate := range t.ranges {
			consider(candidate.recorded.Add(t.maxCacheDuration))
		}
	}
	if t.retention > 0 && len(t.groups) > 1 {
		firstGroup := t.groups[0]
		consider(firstGroup.objects[len(firstGroup.objects)-1].Arrived.Add(t.retention))
	}
	return next
}

// evictIfDue evicts if something has expired since the last eviction. Reads
// call it first, so an idle track (no appends) still expires on time. It
// takes the write lock only when there is something to remove.
func (t *Track) evictIfDue() {
	now := t.now()
	t.mu.RLock()
	due := !t.nextEviction.IsZero() && !now.Before(t.nextEviction)
	t.mu.RUnlock()
	if due {
		t.mu.Lock()
		t.evict(t.now())
		t.mu.Unlock()
	}
}

// checkSignals validates obj's explicit signals against the track without
// changing it, and returns the Does Not Exist ranges they add and the Prior
// Group ID Gap to record for its group. Every error it returns is
// ErrMalformedTrack. The caller holds t.mu.
func (t *Track) checkSignals(obj *Object, parsed parsedProperties) ([]stateRange, *uint64, error) {
	location := obj.Location
	if t.stateFromRanges(location) == StateDoesNotExist {
		return nil, nil, fmt.Errorf("%w: object %v is inside a Does Not Exist range", ErrMalformedTrack, location)
	}
	groupGap, objectGap := parsed.priorGroupGap, parsed.priorObjectGap

	var newRanges []stateRange
	recordGroupGap := groupGap
	if groupGap != nil {
		gapRange, err := t.checkGroupGap(location, *groupGap)
		if err != nil {
			return nil, nil, err
		}
		existingGroup := t.groupFor(location.Group)
		switch {
		case existingGroup != nil && existingGroup.priorGroupGap != nil && *existingGroup.priorGroupGap != *groupGap:
			return nil, nil, fmt.Errorf("%w: group %d has Prior Group ID Gaps %d and %d",
				ErrMalformedTrack, location.Group, *existingGroup.priorGroupGap, *groupGap)
		case existingGroup != nil && existingGroup.priorGroupGap != nil:
			recordGroupGap = nil // the same gap is already recorded
		case gapRange != nil:
			newRanges = append(newRanges, *gapRange)
		}
	}
	if objectGap != nil && *objectGap > 0 {
		if *objectGap > location.Object {
			return nil, nil, fmt.Errorf("%w: Prior Object ID Gap %d is larger than Object ID %d", ErrMalformedTrack, *objectGap, location.Object)
		}
		gapRange := stateRange{
			from:  wire.Location{Group: location.Group, Object: location.Object - *objectGap},
			to:    wire.Location{Group: location.Group, Object: location.Object - 1},
			state: StateDoesNotExist,
		}
		if err := t.checkNoObjects(gapRange); err != nil {
			return nil, nil, err
		}
		newRanges = append(newRanges, gapRange)
	}

	// End of Group / End of Track: everything after the status object does
	// not exist. The status object itself is cached and forwarded, so it
	// Exists ("an End of Group Object indicates the maximum Object ID in the
	// Group", T§11.3.2).
	switch obj.Status {
	case StatusEndOfGroup:
		if location.Object < math.MaxUint64 {
			newRanges = append(newRanges, stateRange{
				from:  after(location),
				to:    wire.Location{Group: location.Group, Object: math.MaxUint64},
				state: StateDoesNotExist,
			})
		}
	case StatusEndOfTrack:
		if location != lastLocation {
			newRanges = append(newRanges, stateRange{from: after(location), to: lastLocation, state: StateDoesNotExist})
		}
	}
	return newRanges, recordGroupGap, nil
}

// checkGroupGap validates a Prior Group ID Gap of n on an object at location
// and returns the range it declares, or nil for a gap of 0. The caller holds t.mu.
func (t *Track) checkGroupGap(location wire.Location, n uint64) (*stateRange, error) {
	if n == 0 {
		return nil, nil
	}
	if n > location.Group {
		return nil, fmt.Errorf("%w: Prior Group ID Gap %d is larger than Group ID %d", ErrMalformedTrack, n, location.Group)
	}
	gapRange := stateRange{
		from:  wire.Location{Group: location.Group - n},
		to:    wire.Location{Group: location.Group - 1, Object: math.MaxUint64},
		state: StateDoesNotExist,
	}
	if err := t.checkNoObjects(gapRange); err != nil {
		return nil, err
	}
	return &gapRange, nil
}

// checkNoObjects returns ErrMalformedTrack if a cached object lies inside
// candidate, which would declare it Does Not Exist. The caller holds t.mu.
func (t *Track) checkNoObjects(candidate stateRange) error {
	if obj := t.firstAtOrAfter(candidate.from); obj != nil && obj.Location.Compare(candidate.to) <= 0 {
		return fmt.Errorf("%w: range %v–%v covers cached object %v", ErrMalformedTrack, candidate.from, candidate.to, obj.Location)
	}
	return nil
}

// MarkRange records [from, to] as Does Not Exist or Gone, for signals that
// don't arrive as objects: a subgroup's END_OF_GROUP bit followed by FIN
// (Phase 5), or End-of-Range markers in an upstream FETCH (Phase 11).
// Declaring a cached object Does Not Exist is ErrMalformedTrack, and makes
// the track malformed. A Gone range may cover cached objects: they still
// answer Exists.
func (t *Track) MarkRange(state State, from, to wire.Location) error {
	if state != StateDoesNotExist && state != StateGone {
		return fmt.Errorf("track: MarkRange with state %v", state)
	}
	if to.Less(from) {
		return fmt.Errorf("track: MarkRange from %v after to %v", from, to)
	}
	newRange := stateRange{from: from, to: to, state: state}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.malformed != nil {
		return t.malformed
	}
	if state == StateDoesNotExist {
		if err := t.checkNoObjects(newRange); err != nil {
			return t.markMalformed(err)
		}
	}
	newRange.recorded = t.now()
	t.ranges = append(t.ranges, newRange)
	t.nextEviction = t.computeNextEviction()
	return nil
}

// Largest returns Largest Object (T§3.1.4), or false if nothing was
// appended. Status objects (End of Group, End of Track) count: the draft
// doesn't say either way.
func (t *Track) Largest() (wire.Location, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.largest, t.hasLargest
}

// Lookup returns the object at location and what the cache knows about it:
// a cached object is Exists; otherwise a Does Not Exist range, then a Gone
// range; otherwise Unknown.
func (t *Track) Lookup(location wire.Location) (*Object, State) {
	t.evictIfDue()
	t.mu.RLock()
	defer t.mu.RUnlock()
	if obj := t.objectAt(location); obj != nil {
		return obj, StateExists
	}
	return nil, t.stateFromRanges(location)
}

// Range returns [from, to] as spans in Location order: each cached object,
// and each run of locations sharing a state in between. Unknown runs are
// explicit, because a FETCH response's unmarked gaps would otherwise mean
// Does Not Exist (T§3.2.2). It is a snapshot: a slow FETCH writer working
// through it never holds the lock. Clamping to Largest Object is the
// caller's job.
func (t *Track) Range(from, to wire.Location) []Span {
	if to.Less(from) {
		return nil
	}
	t.evictIfDue()
	t.mu.RLock()
	defer t.mu.RUnlock()

	var spans []Span
	current := from
	for {
		var span Span
		next := t.firstAtOrAfter(current)
		if next != nil && next.Location == current {
			span = Span{Object: next, State: StateExists, End: current}
		} else {
			runLimit := to
			if next != nil && next.Location.Compare(to) <= 0 {
				runLimit = before(next.Location)
			}
			state, runEnd := t.run(current, runLimit)
			span = Span{State: state, End: runEnd}
		}
		spans = append(spans, span)
		if span.End.Compare(to) >= 0 || span.End == lastLocation {
			return spans
		}
		current = after(span.End)
	}
}

// run returns the state at start and the last location up to limit that
// shares it, with no cached objects in [start, limit]. The caller holds t.mu.
func (t *Track) run(start, limit wire.Location) (State, wire.Location) {
	state := t.stateFromRanges(start)
	end := limit
	switch state {
	case StateUnknown:
		// Unknown until the next range of any state begins.
		for _, candidate := range t.ranges {
			if start.Less(candidate.from) && candidate.from.Compare(end) <= 0 {
				end = before(candidate.from)
			}
		}
	default:
		// Follow overlapping and adjacent ranges of the same state.
		end = start
		for end.Less(limit) {
			furthest := end
			for _, candidate := range t.ranges {
				if candidate.state == state && candidate.contains(end) && furthest.Less(candidate.to) {
					furthest = candidate.to
				}
			}
			if furthest == end {
				// No range reaches further from here: continue only if the
				// next location starts another range of the same state.
				if end == lastLocation || t.stateFromRanges(after(end)) != state {
					break
				}
				furthest = after(end)
			}
			end = furthest
		}
		end = minLocation(end, limit)
		if state == StateGone {
			// Does Not Exist wins over Gone: stop before the next one starts.
			for _, candidate := range t.ranges {
				if candidate.state == StateDoesNotExist && start.Less(candidate.from) && candidate.from.Compare(end) <= 0 {
					end = before(candidate.from)
				}
			}
		}
	}
	return state, end
}

// stateFromRanges returns Does Not Exist, Gone or Unknown for location from
// the recorded ranges alone. The caller holds t.mu.
func (t *Track) stateFromRanges(location wire.Location) State {
	state := StateUnknown
	for _, candidate := range t.ranges {
		if !candidate.contains(location) {
			continue
		}
		if candidate.state == StateDoesNotExist {
			return StateDoesNotExist
		}
		state = StateGone
	}
	return state
}

// Cursor returns a reader that starts at the first object at or after
// start. A start before the floor (history already evicted) is moved up to
// the floor: the cursor begins at the oldest object still cached. Only a
// cursor that falls behind after it is created gets ErrTooFarBehind.
func (t *Track) Cursor(start wire.Location) *Cursor {
	t.evictIfDue()
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.hasFloor && start.Less(t.floor) {
		start = t.floor
	}
	return &Cursor{track: t, next: start}
}

// objectAt returns the cached object at location, or nil. The caller holds t.mu.
func (t *Track) objectAt(location wire.Location) *Object {
	currentGroup := t.groupFor(location.Group)
	if currentGroup == nil {
		return nil
	}
	objectIndex, found := findObject(currentGroup.objects, location.Object)
	if !found {
		return nil
	}
	return currentGroup.objects[objectIndex]
}

// subgroup returns the group's state for a subgroup, creating it if needed.
// The caller holds the track's lock for writing.
func (g *group) subgroup(subgroupID uint64) *subgroupState {
	state, known := g.subgroups[subgroupID]
	if !known {
		state = &subgroupState{}
		g.subgroups[subgroupID] = state
	}
	return state
}

// groupFor returns the cached group with this ID, or nil. The caller holds t.mu.
func (t *Track) groupFor(groupID uint64) *group {
	groupIndex, found := t.findGroup(groupID)
	if !found {
		return nil
	}
	return t.groups[groupIndex]
}

// firstAtOrAfter returns the first cached object at or after location, or
// nil if there is none yet. The caller holds t.mu.
func (t *Track) firstAtOrAfter(location wire.Location) *Object {
	groupIndex, _ := t.findGroup(location.Group)
	for ; groupIndex < len(t.groups); groupIndex++ {
		currentGroup := t.groups[groupIndex]
		objectIndex := 0
		if currentGroup.id == location.Group {
			objectIndex, _ = findObject(currentGroup.objects, location.Object)
		}
		if objectIndex < len(currentGroup.objects) {
			return currentGroup.objects[objectIndex]
		}
	}
	return nil
}

// findGroup returns the index of the group with this ID, or where it would
// be inserted. The caller holds t.mu.
func (t *Track) findGroup(groupID uint64) (int, bool) {
	return slices.BinarySearchFunc(t.groups, groupID, func(candidate *group, id uint64) int {
		return cmp.Compare(candidate.id, id)
	})
}

// contains reports whether location is inside the range.
func (r stateRange) contains(location wire.Location) bool {
	return r.from.Compare(location) <= 0 && location.Compare(r.to) <= 0
}

// findObject returns the index of the object with this ID in objects, or
// where it would be inserted.
func findObject(objects []*Object, objectID uint64) (int, bool) {
	return slices.BinarySearchFunc(objects, objectID, func(candidate *Object, id uint64) int {
		return cmp.Compare(candidate.Location.Object, id)
	})
}

// after returns the location immediately after location. The caller must
// not pass lastLocation.
func after(location wire.Location) wire.Location {
	if location.Object == math.MaxUint64 {
		return wire.Location{Group: location.Group + 1}
	}
	return wire.Location{Group: location.Group, Object: location.Object + 1}
}

// before returns the location immediately before location. The caller must
// not pass {0, 0}.
func before(location wire.Location) wire.Location {
	if location.Object == 0 {
		return wire.Location{Group: location.Group - 1, Object: math.MaxUint64}
	}
	return wire.Location{Group: location.Group, Object: location.Object - 1}
}

func minLocation(a, b wire.Location) wire.Location {
	if b.Less(a) {
		return b
	}
	return a
}
