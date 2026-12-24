package wire

import (
	"bufio"
	"errors"
	"fmt"
	"io"
)

// FETCH object serialization flags, below 128 (T§11.4.1.1).
const (
	fetchSubgroupModeMask    = 0x03 // 00 zero, 01 previous, 10 previous+1, 11 field present
	fetchFlagObjectIDDelta   = 0x04 // absent: previous Object ID + 1
	fetchFlagGroupIDDelta    = 0x08 // absent: previous Group ID
	fetchFlagPriority        = 0x10 // absent: previous priority
	fetchFlagProperties      = 0x20
	fetchFlagDatagram        = 0x40 // ignore the subgroup bits
	fetchFirstMarker         = 128  // values from here on are markers
	fetchMarkerEndOfGroup    = 0x80
	fetchMarkerEndOfTrack    = 0x81
	fetchSubgroupZero        = 0x0
	fetchSubgroupPrevious    = 0x1
	fetchSubgroupPreviousOne = 0x2
	fetchSubgroupExplicit    = 0x3
)

// GroupOrder is a FETCH's group order. FETCH_HEADER doesn't carry it: both
// ends know it from the request, and it changes how Group ID deltas apply.
type GroupOrder uint8

const (
	GroupOrderAscending  GroupOrder = 0x1
	GroupOrderDescending GroupOrder = 0x2
)

func (o GroupOrder) valid() bool { return o == GroupOrderAscending || o == GroupOrderDescending }

// FetchEntryKind is what one FETCH entry is.
type FetchEntryKind uint8

const (
	FetchObject FetchEntryKind = iota
	// FetchEndOfGroup: the previous object is the last in its group.
	FetchEndOfGroup
	// FetchEndOfTrack: the previous object is the last in the track (and in
	// its group).
	FetchEndOfTrack
	// FetchEndOfRange: every location after the previous entry, up to and
	// including Location, is in Range's state.
	FetchEndOfRange
)

// RangeState is an End of Range marker's state. The values are the markers'
// serialization flags (T§11.4.2).
type RangeState uint64

const (
	RangeDoesNotExist RangeState = 0x8C
	RangeUnknown      RangeState = 0x10C
	RangeTimedOut     RangeState = 0x20C
	RangeGone         RangeState = 0x40C
)

func (s RangeState) valid() bool {
	return s == RangeDoesNotExist || s == RangeUnknown || s == RangeTimedOut || s == RangeGone
}

// FetchEntry is one entry on a FETCH stream: an object or a marker. FETCH
// objects have no status: End of Group and End of Track are markers.
type FetchEntry struct {
	Kind FetchEntryKind
	// Location is the object's, or an End of Range's inclusive end. Unused
	// for End of Group and End of Track.
	Location Location
	Range    RangeState // FetchEndOfRange
	// SubgroupID is the object's subgroup, unless Datagram.
	SubgroupID uint64
	// Datagram (0x40): the object's delivery mode is datagram, so it has no
	// subgroup. The draft requires the bit for datagram objects (T§11.4.1.1)
	// though it also says delivery mode doesn't apply to fetched objects
	// (T§3.2.1).
	Datagram   bool
	Priority   uint8
	Properties []byte // encoded KVPs, without their length
	// Payload may be empty: with no status field, a zero-length FETCH object
	// is read as an empty Normal object (an inference; the draft is silent).
	Payload []byte
}

// fetchState is what the delta encoding refers back to. Writer and reader
// share it so they can't disagree.
type fetchState struct {
	order    GroupOrder
	hasEntry bool   // any entry yet
	group    uint64 // the previous object's or End of Range's location
	object   uint64
	afterEnd bool // the previous entry was End of Group or End of Track
	hasSub   bool // previous Subgroup ID, from the last non-datagram object
	subgroup uint64
	hasPrio  bool // previous priority, from the last object
	priority uint8
}

func (s *fetchState) recordObject(entry FetchEntry) {
	s.hasEntry, s.afterEnd = true, false
	s.group, s.object = entry.Location.Group, entry.Location.Object
	if !entry.Datagram {
		s.hasSub, s.subgroup = true, entry.SubgroupID
	}
	s.hasPrio, s.priority = true, entry.Priority
}

func (s *fetchState) recordEnd() {
	// The previous Object ID becomes 2^64-1 (T§11.4.2.2), so the next
	// group's first object can omit its Object ID and come out as 0.
	s.object, s.afterEnd = MaxVarint, true
}

func (s *fetchState) recordRange(location Location) {
	s.hasEntry, s.afterEnd = true, false
	s.group, s.object = location.Group, location.Object
}

// --- writing ---

// FetchWriter encodes one FETCH stream (T§11.4). It picks the shortest form
// for each entry, omitting what follows from the previous entry, except
// that it always sends an explicit Object ID when the group changes, so it
// never relies on the after-End-of-Group reading.
type FetchWriter struct {
	requestID uint64
	state     fetchState
}

// NewFetchWriter returns a writer for the FETCH with requestID.
func NewFetchWriter(requestID uint64, order GroupOrder) (*FetchWriter, error) {
	if !order.valid() {
		return nil, fmt.Errorf("wire: invalid group order %d", order)
	}
	return &FetchWriter{requestID: requestID, state: fetchState{order: order}}, nil
}

// AppendHeader appends FETCH_HEADER: the stream type and Request ID.
func (w *FetchWriter) AppendHeader(b []byte) []byte {
	return AppendVarint(AppendVarint(b, StreamTypeFetchHeader), w.requestID)
}

// AppendEntry appends entry. It refuses (returning b unchanged) groups out
// of the requested order, Object IDs that don't increase within a group, an
// End of Range that doesn't move forward, anything in a group after its End
// of Group, an End of Group or End of Track first, and an unknown kind or
// range state.
func (w *FetchWriter) AppendEntry(b []byte, entry FetchEntry) ([]byte, error) {
	switch entry.Kind {
	case FetchObject:
		return w.appendObject(b, entry)
	case FetchEndOfGroup, FetchEndOfTrack:
		if !w.state.hasEntry {
			return b, errors.New("wire: FETCH End of Group/Track with no previous entry")
		}
		marker := uint64(fetchMarkerEndOfGroup)
		if entry.Kind == FetchEndOfTrack {
			marker = fetchMarkerEndOfTrack
		}
		w.state.recordEnd()
		return AppendVarint(b, marker), nil
	case FetchEndOfRange:
		return w.appendRange(b, entry)
	}
	return b, fmt.Errorf("wire: unknown FETCH entry kind %d", entry.Kind)
}

// checkForward refuses a location that doesn't follow the previous entry in
// the stream's order.
func (w *FetchWriter) checkForward(location Location) error {
	s := &w.state
	if !s.hasEntry {
		return nil
	}
	switch {
	case location.Group == s.group && s.afterEnd:
		return fmt.Errorf("wire: FETCH entry %v in a group that already ended", location)
	case location.Group == s.group && location.Object <= s.object:
		return fmt.Errorf("wire: FETCH entry %v is not after object %d", location, s.object)
	case s.order == GroupOrderAscending && location.Group < s.group,
		s.order == GroupOrderDescending && location.Group > s.group:
		return fmt.Errorf("wire: FETCH group %d is out of order after %d", location.Group, s.group)
	}
	return nil
}

func (w *FetchWriter) appendObject(b []byte, entry FetchEntry) ([]byte, error) {
	if err := w.checkForward(entry.Location); err != nil {
		return b, err
	}
	s := &w.state
	location := entry.Location
	var flags uint64
	groupChanged := !s.hasEntry || location.Group != s.group

	var groupDelta, objectDelta uint64
	if groupChanged {
		flags |= fetchFlagGroupIDDelta | fetchFlagObjectIDDelta // explicit IDs on every group change
		switch {
		case !s.hasEntry:
			groupDelta = location.Group // the first entry is absolute
		case s.order == GroupOrderAscending:
			groupDelta = location.Group - s.group - 1
		default:
			groupDelta = s.group - location.Group - 1
		}
		objectDelta = location.Object
	} else if location.Object != s.object+1 {
		flags |= fetchFlagObjectIDDelta
		objectDelta = location.Object - s.object - 2
	}

	subgroupMode := uint64(fetchSubgroupExplicit)
	if entry.Datagram {
		flags |= fetchFlagDatagram
		subgroupMode = fetchSubgroupZero // the subgroup bits SHOULD be zero
	} else {
		switch {
		case entry.SubgroupID == 0:
			subgroupMode = fetchSubgroupZero
		case s.hasSub && entry.SubgroupID == s.subgroup:
			subgroupMode = fetchSubgroupPrevious
		case s.hasSub && s.subgroup != MaxVarint && entry.SubgroupID == s.subgroup+1:
			subgroupMode = fetchSubgroupPreviousOne
		}
	}
	flags |= subgroupMode
	if !s.hasPrio || entry.Priority != s.priority {
		flags |= fetchFlagPriority
	}
	if len(entry.Properties) > 0 {
		flags |= fetchFlagProperties
	}

	b = AppendVarint(b, flags)
	if flags&fetchFlagGroupIDDelta != 0 {
		b = AppendVarint(b, groupDelta)
	}
	if !entry.Datagram && subgroupMode == fetchSubgroupExplicit {
		b = AppendVarint(b, entry.SubgroupID)
	}
	if flags&fetchFlagObjectIDDelta != 0 {
		b = AppendVarint(b, objectDelta)
	}
	if flags&fetchFlagPriority != 0 {
		b = append(b, entry.Priority)
	}
	if flags&fetchFlagProperties != 0 {
		b = AppendVarint(b, uint64(len(entry.Properties)))
		b = append(b, entry.Properties...)
	}
	b = AppendVarint(b, uint64(len(entry.Payload)))
	b = append(b, entry.Payload...)
	s.recordObject(entry)
	return b, nil
}

func (w *FetchWriter) appendRange(b []byte, entry FetchEntry) ([]byte, error) {
	if !entry.Range.valid() {
		return b, fmt.Errorf("wire: unknown FETCH range state %#x", uint64(entry.Range))
	}
	if err := w.checkForward(entry.Location); err != nil {
		return b, err
	}
	s := &w.state
	location := entry.Location
	var groupDelta, objectDelta uint64
	switch {
	case !s.hasEntry:
		groupDelta, objectDelta = location.Group, location.Object // absolute
	case location.Group == s.group:
		objectDelta = location.Object - s.object - 1 // Group ID Delta 0
	default:
		if s.order == GroupOrderAscending {
			groupDelta = location.Group - s.group
		} else {
			groupDelta = s.group - location.Group
		}
		objectDelta = location.Object // a new group: absolute
	}
	b = AppendVarint(b, uint64(entry.Range))
	b = AppendVarint(b, groupDelta)
	b = AppendVarint(b, objectDelta)
	s.recordRange(location)
	return b, nil
}

// --- reading ---

// FetchReader decodes one FETCH stream's entries.
type FetchReader struct {
	r         *bufio.Reader
	requestID uint64
	limits    ObjectLimits
	state     fetchState
}

// ReadFetchRequestID reads FETCH_HEADER's Request ID, after the stream type
// (0x05). The receiver routes the stream by it, to the request that knows
// the group order NewFetchReader needs. A stream that ends inside the header
// is TRUNCATED_OBJECT: the draft names no code for a truncated header.
func ReadFetchRequestID(r *bufio.Reader) (uint64, error) {
	requestID, err := ReadVarint(r)
	if err != nil {
		return 0, dataTruncated(err)
	}
	return requestID, nil
}

// NewFetchReader returns a reader for the entries of the FETCH stream for
// requestID, whose header ReadFetchRequestID has read. order is the
// request's group order: it changes how Group ID deltas apply. r must be the
// stream's only reader.
func NewFetchReader(r *bufio.Reader, requestID uint64, order GroupOrder, limits ObjectLimits) (*FetchReader, error) {
	if !order.valid() {
		return nil, fmt.Errorf("wire: invalid group order %d", order)
	}
	return &FetchReader{r: r, requestID: requestID, limits: limits.withDefaults(), state: fetchState{order: order}}, nil
}

// RequestID returns the FETCH's Request ID from FETCH_HEADER.
func (fr *FetchReader) RequestID() uint64 { return fr.requestID }

// Next returns the next entry. It returns io.EOF for a clean FIN between
// entries; TRUNCATED_OBJECT for a FIN inside one; MALFORMED_OBJECT for an
// undefined marker or a reference to a previous value that doesn't exist;
// DELTA_ENCODING_OVERFLOW for an ID below 0 or above 2^64-1;
// ErrObjectTooLarge past the limits; and any other read error (a reset)
// unchanged. After an error the stream can't be read further.
func (fr *FetchReader) Next() (FetchEntry, error) {
	flags, err := ReadVarint(fr.r)
	if err == io.EOF {
		return FetchEntry{}, io.EOF // FIN between entries
	}
	if err != nil {
		return FetchEntry{}, dataTruncated(err)
	}
	if flags < fetchFirstMarker {
		return fr.readObject(flags)
	}
	switch {
	case flags == fetchMarkerEndOfGroup || flags == fetchMarkerEndOfTrack:
		if !fr.state.hasEntry {
			return FetchEntry{}, malformedObject("End of Group/Track with no previous entry")
		}
		fr.state.recordEnd()
		if flags == fetchMarkerEndOfTrack {
			return FetchEntry{Kind: FetchEndOfTrack}, nil
		}
		return FetchEntry{Kind: FetchEndOfGroup}, nil
	case RangeState(flags).valid():
		return fr.readRange(RangeState(flags))
	}
	return FetchEntry{}, malformedObject(fmt.Sprintf("undefined serialization flags %#x", flags))
}

func (fr *FetchReader) readObject(flags uint64) (FetchEntry, error) {
	s := &fr.state
	if !s.hasEntry && (flags&fetchFlagGroupIDDelta == 0 || flags&fetchFlagObjectIDDelta == 0) {
		return FetchEntry{}, malformedObject("the first object must carry absolute Group and Object IDs")
	}
	entry := FetchEntry{Kind: FetchObject, Datagram: flags&fetchFlagDatagram != 0}

	// Fields come in the figure's order (T§11.4.1): Group ID Delta,
	// Subgroup ID, Object ID Delta, Priority, Properties, Payload.
	groupChanged := false
	entry.Location.Group = s.group
	if flags&fetchFlagGroupIDDelta != 0 {
		groupDelta, err := fr.readVarint()
		if err != nil {
			return FetchEntry{}, err
		}
		if entry.Location.Group, err = s.applyGroupDelta(groupDelta, 1); err != nil {
			return FetchEntry{}, err
		}
		groupChanged = true
	}

	if !entry.Datagram {
		switch flags & fetchSubgroupModeMask {
		case fetchSubgroupZero:
		case fetchSubgroupPrevious, fetchSubgroupPreviousOne:
			if !s.hasSub {
				return FetchEntry{}, malformedObject("subgroup refers to a previous object that has none")
			}
			entry.SubgroupID = s.subgroup
			if flags&fetchSubgroupModeMask == fetchSubgroupPreviousOne {
				if s.subgroup == MaxVarint {
					return FetchEntry{}, overflow("subgroup ID")
				}
				entry.SubgroupID++
			}
		case fetchSubgroupExplicit:
			subgroupID, err := fr.readVarint()
			if err != nil {
				return FetchEntry{}, err
			}
			entry.SubgroupID = subgroupID
		}
	}

	if flags&fetchFlagObjectIDDelta != 0 {
		objectDelta, err := fr.readVarint()
		if err != nil {
			return FetchEntry{}, err
		}
		if groupChanged {
			entry.Location.Object = objectDelta // absolute in a new group (and in the first entry)
		} else if entry.Location.Object, err = addDelta(s.object, objectDelta, 2); err != nil {
			return FetchEntry{}, err
		}
	} else if groupChanged && s.afterEnd {
		// Previous + 1 with the previous ID at 2^64-1 after End of Group:
		// the new group's first object, 0.
		entry.Location.Object = 0
	} else {
		var err error
		if entry.Location.Object, err = addDelta(s.object, 0, 1); err != nil {
			return FetchEntry{}, err
		}
	}

	if flags&fetchFlagPriority != 0 {
		priority, err := fr.r.ReadByte()
		if err != nil {
			return FetchEntry{}, dataTruncated(err)
		}
		entry.Priority = priority
	} else {
		if !s.hasPrio {
			return FetchEntry{}, malformedObject("priority refers to a previous object that doesn't exist")
		}
		entry.Priority = s.priority
	}

	if flags&fetchFlagProperties != 0 {
		length, err := fr.readVarint()
		if err != nil {
			return FetchEntry{}, err
		}
		if length > fr.limits.MaxProperties {
			return FetchEntry{}, fmt.Errorf("%w: %d bytes of properties", ErrObjectTooLarge, length)
		}
		// Length 0 is accepted as no properties: the draft only forbids it
		// for datagrams.
		if entry.Properties, err = readBytes(fr.r, length); err != nil {
			return FetchEntry{}, err
		}
	}
	payloadLength, err := fr.readVarint()
	if err != nil {
		return FetchEntry{}, err
	}
	if payloadLength > fr.limits.MaxPayload {
		return FetchEntry{}, fmt.Errorf("%w: %d-byte payload", ErrObjectTooLarge, payloadLength)
	}
	if entry.Payload, err = readBytes(fr.r, payloadLength); err != nil {
		return FetchEntry{}, err
	}
	s.recordObject(entry)
	return entry, nil
}

func (fr *FetchReader) readRange(state RangeState) (FetchEntry, error) {
	s := &fr.state
	groupDelta, err := fr.readVarint()
	if err != nil {
		return FetchEntry{}, err
	}
	objectDelta, err := fr.readVarint()
	if err != nil {
		return FetchEntry{}, err
	}
	entry := FetchEntry{Kind: FetchEndOfRange, Range: state}
	switch {
	case !s.hasEntry:
		entry.Location = Location{Group: groupDelta, Object: objectDelta} // absolute
	case groupDelta == 0:
		entry.Location.Group = s.group
		if entry.Location.Object, err = addDelta(s.object, objectDelta, 1); err != nil {
			return FetchEntry{}, err
		}
	default:
		if entry.Location.Group, err = s.applyGroupDelta(groupDelta, 0); err != nil {
			return FetchEntry{}, err
		}
		entry.Location.Object = objectDelta // a new group: absolute
	}
	s.recordRange(entry.Location)
	return entry, nil
}

// readVarint reads a field inside an entry, where the stream ending is
// TRUNCATED_OBJECT.
func (fr *FetchReader) readVarint() (uint64, error) {
	value, err := ReadVarint(fr.r)
	if err != nil {
		return 0, dataTruncated(err)
	}
	return value, nil
}

// applyGroupDelta returns the Group ID a delta leads to: the delta itself
// for the first entry, otherwise previous ± (delta + extra) by group order.
// Objects use extra 1 (no delta means the same group); End of Range uses 0.
func (s *fetchState) applyGroupDelta(delta, extra uint64) (uint64, error) {
	if !s.hasEntry {
		return delta, nil
	}
	if s.order == GroupOrderAscending {
		return addDelta(s.group, delta, extra)
	}
	return subtractDelta(s.group, delta, extra)
}

// addDelta returns base + delta + extra, or DELTA_ENCODING_OVERFLOW past 2^64-1.
func addDelta(base, delta, extra uint64) (uint64, error) {
	if delta > MaxVarint-base {
		return 0, overflow("ID")
	}
	sum := base + delta
	if extra > MaxVarint-sum {
		return 0, overflow("ID")
	}
	return sum + extra, nil
}

// subtractDelta returns base - (delta + extra), or DELTA_ENCODING_OVERFLOW below 0.
func subtractDelta(base, delta, extra uint64) (uint64, error) {
	if delta > MaxVarint-extra || delta+extra > base {
		return 0, overflow("group ID")
	}
	return base - delta - extra, nil
}

func overflow(what string) error {
	return &ProtocolError{ErrCodeDeltaEncodingOverflow, what + " out of range"}
}

func malformedObject(reason string) error {
	return &ProtocolError{ErrCodeMalformedObject, reason}
}
