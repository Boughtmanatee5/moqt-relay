package wire

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
)

// --- LOCATION_FILTER (T§9.19.9, T§3.3.1) ---

// FilterType is a LOCATION_FILTER's Location Filter Type. It decides which
// fields follow.
type FilterType uint64

const (
	FilterNone                  FilterType = 0x00 // no fields: no filter
	FilterRelativeStart         FilterType = 0x01 // StartGroup: groups back from Largest Object
	FilterAbsoluteStart         FilterType = 0x02 // StartGroup, StartObject; open-ended
	FilterAbsoluteStartGroupEnd FilterType = 0x03 // StartGroup, StartObject, EndGroupDelta
	FilterAbsoluteRange         FilterType = 0x04 // StartGroup, StartObject, EndGroupDelta, EndObject
	FilterNextObject            FilterType = 0x05 // no fields: from Next Object, open-ended
)

func (t FilterType) String() string {
	switch t {
	case FilterNone:
		return "None"
	case FilterRelativeStart:
		return "RelativeStart"
	case FilterAbsoluteStart:
		return "AbsoluteStart"
	case FilterAbsoluteStartGroupEnd:
		return "AbsoluteStartGroupEnd"
	case FilterAbsoluteRange:
		return "AbsoluteRange"
	case FilterNextObject:
		return "NextObject"
	}
	return "FilterType(" + strconv.FormatUint(uint64(t), 10) + ")"
}

// LocationFilter is a LOCATION_FILTER. Only the fields its Type carries are
// encoded; the others are ignored when encoding and zero when decoded.
// Resolving it against Largest Object (T§3.3) is the relay's job.
type LocationFilter struct {
	Type          FilterType
	StartGroup    uint64 // RelativeStart and the Absolute types
	StartObject   uint64 // the Absolute types
	EndGroupDelta uint64 // AbsoluteStartGroupEnd, AbsoluteRange: groups after StartGroup
	EndObject     uint64 // AbsoluteRange
}

// fields reports which fields f's Type carries.
func (f LocationFilter) fields() (startGroup, startObject, endGroup, endObject bool) {
	switch f.Type {
	case FilterRelativeStart:
		return true, false, false, false
	case FilterAbsoluteStart:
		return true, true, false, false
	case FilterAbsoluteStartGroupEnd:
		return true, true, true, false
	case FilterAbsoluteRange:
		return true, true, true, true
	}
	return false, false, false, false
}

// endOverflows reports whether StartGroup + EndGroupDelta exceeds 2^64-1,
// which is DELTA_ENCODING_OVERFLOW (T§9.19.9).
func (f LocationFilter) endOverflows() bool {
	_, _, endGroup, _ := f.fields()
	return endGroup && f.EndGroupDelta > math.MaxUint64-f.StartGroup
}

func appendLocationFilter(b []byte, f LocationFilter) ([]byte, error) {
	if f.Type > FilterNextObject {
		return b, fmt.Errorf("wire: unknown location filter type %d", f.Type)
	}
	if f.endOverflows() {
		return b, errors.New("wire: location filter end group overflows")
	}
	startGroup, startObject, endGroup, endObject := f.fields()
	b = AppendVarint(b, uint64(f.Type))
	if startGroup {
		b = AppendVarint(b, f.StartGroup)
	}
	if startObject {
		b = AppendVarint(b, f.StartObject)
	}
	if endGroup {
		b = AppendVarint(b, f.EndGroupDelta)
	}
	if endObject {
		b = AppendVarint(b, f.EndObject)
	}
	return b, nil
}

func decodeLocationFilter(d *Decoder) LocationFilter {
	f := LocationFilter{Type: FilterType(d.Varint())}
	if d.Err() != nil {
		return LocationFilter{}
	}
	if f.Type > FilterNextObject {
		d.Fail(&ProtocolError{ErrCodeInvalidParameter, fmt.Sprintf("unknown location filter type %d", f.Type)})
		return LocationFilter{}
	}
	startGroup, startObject, endGroup, endObject := f.fields()
	if startGroup {
		f.StartGroup = d.Varint()
	}
	if startObject {
		f.StartObject = d.Varint()
	}
	if endGroup {
		f.EndGroupDelta = d.Varint()
	}
	if endObject {
		f.EndObject = d.Varint()
	}
	if d.Err() == nil && f.endOverflows() {
		d.Fail(&ProtocolError{ErrCodeDeltaEncodingOverflow, "location filter end group overflows"})
	}
	return f
}

// --- range filters (T§3.3.2, T§9.19.10–9.19.14) ---

// RangeFilter is a SUBGROUP_, OBJECTID_, PRIORITY_, OBJECT_PROPERTY_ or
// TRACK_PROPERTY_FILTER, kept as its raw contents: the relay advertises
// MAX_FILTER_RANGES 0 and refuses them, but must decode them to parse the
// rest of the message.
//
// Framing follows the parameters' figures, a Length then the contents,
// though T§9.19 says parameters carry no length. Confirm against an interop
// peer.
type RangeFilter struct {
	Type  uint64 // ParamSubgroupFilter … ParamTrackPropertyFilter
	Value []byte // the bytes after Length: [SetID], [Property Type], ranges
}

// --- the parameter set ---

// SubscriptionParams are the Message Parameters of SUBSCRIBE, FETCH, TRACK_STATUS,
// REQUEST_UPDATE and FILL_PARAMETERS (T§9.19). Has* (or a non-zero GroupOrder, a non-nil
// Fill) says a parameter was present: REQUEST_UPDATE parameters are sticky,
// so an absent one means "unchanged" (T§9.5), and defaults depend on the
// message (SUBSCRIBER_PRIORITY 128, PAUSED 0, INCLUDE_PROPERTIES 1, ...).
// Which parameters a message may carry is checked when decoding and
// encoding it.
type SubscriptionParams struct {
	ObjectDeliveryTimeout      uint64 // ms; 0 means none
	HasObjectDeliveryTimeout   bool
	SubgroupDeliveryTimeout    uint64 // ms; 0 means none
	HasSubgroupDeliveryTimeout bool
	// AuthTokens are raw Token structures (T§8.9), parsed by the auth code
	// (Phase 12). The parameter may repeat.
	AuthTokens            [][]byte
	RendezvousTimeout     uint64 // ms; SUBSCRIBE only
	HasRendezvousTimeout  bool
	FillTimeout           uint64 // ms; FETCH, and inside FILL_PARAMETERS
	HasFillTimeout        bool
	Paused                bool
	HasPaused             bool
	SubscriberPriority    uint8
	HasSubscriberPriority bool
	LocationFilter        LocationFilter
	HasLocationFilter     bool
	GroupOrder            GroupOrder // 0: absent
	// Fill is FILL_PARAMETERS: nested parameters of their own, in a
	// separate scope (T§9.19.15).
	Fill *SubscriptionParams
	// RangeFilters may repeat (with different SetIDs, T§3.3.2).
	RangeFilters            []RangeFilter
	NewGroupRequest         uint64
	HasNewGroupRequest      bool
	TrackNamespacePrefix    Namespace // REQUEST_UPDATE for SUBSCRIBE_NAMESPACE or SUBSCRIBE_TRACKS
	HasTrackNamespacePrefix bool
	IncludeProperties       bool // SUBSCRIBE, FETCH and TRACK_STATUS
	HasIncludeProperties    bool
}

// paramSet is the parameters one message (or FILL_PARAMETERS) may carry.
type paramSet struct {
	name    string
	allowed map[uint64]bool
}

func newParamSet(name string, types ...uint64) paramSet {
	allowed := make(map[uint64]bool, len(types))
	for _, typ := range types {
		allowed[typ] = true
	}
	return paramSet{name: name, allowed: allowed}
}

var (
	// subscribeParams: T§9.6.
	subscribeParams = newParamSet("SUBSCRIBE",
		ParamObjectDeliveryTimeout, ParamAuthorizationToken, ParamRendezvousTimeout, ParamSubgroupDeliveryTimeout,
		ParamPaused, ParamSubscriberPriority, ParamLocationFilter, ParamGroupOrder, ParamFillParameters,
		ParamSubgroupFilter, ParamObjectIDFilter, ParamPriorityFilter, ParamObjectPropertyFilter,
		ParamNewGroupRequest, ParamIncludeProperties)
	// requestUpdateParams is everything a REQUEST_UPDATE may carry for any
	// request (T§9.5); RequestUpdate.Validate narrows it to the request it
	// updates.
	requestUpdateParams = newParamSet("REQUEST_UPDATE",
		ParamObjectDeliveryTimeout, ParamAuthorizationToken, ParamSubgroupDeliveryTimeout,
		ParamPaused, ParamSubscriberPriority, ParamLocationFilter, ParamFillParameters,
		ParamSubgroupFilter, ParamObjectIDFilter, ParamPriorityFilter, ParamObjectPropertyFilter, ParamTrackPropertyFilter,
		ParamNewGroupRequest, ParamTrackNamespacePrefix)
	// fillParams: inside FILL_PARAMETERS (T§9.19.15).
	fillParams = newParamSet("FILL_PARAMETERS",
		ParamFillTimeout, ParamSubscriberPriority, ParamLocationFilter, ParamGroupOrder,
		ParamSubgroupFilter, ParamObjectIDFilter, ParamPriorityFilter, ParamObjectPropertyFilter)
)

// repeatable reports whether a parameter type may appear more than once:
// AUTHORIZATION_TOKEN (T§8.9) and the range filters (one per SetID,
// T§3.3.2). Any other repeat is INVALID_PARAMETER.
func repeatable(typ uint64) bool {
	return typ == ParamAuthorizationToken || (typ >= ParamSubgroupFilter && typ <= ParamTrackPropertyFilter)
}

// paramEntry is one parameter to encode.
type paramEntry struct {
	typ         uint64
	appendValue func([]byte) ([]byte, error)
}

// entries returns p's parameters in ascending type order (T§9.19).
// Repeats keep their order.
func (p *SubscriptionParams) entries() []paramEntry {
	var list []paramEntry
	add := func(typ uint64, appendValue func([]byte) ([]byte, error)) {
		list = append(list, paramEntry{typ, appendValue})
	}
	varint := func(v uint64) func([]byte) ([]byte, error) {
		return func(b []byte) ([]byte, error) { return AppendVarint(b, v), nil }
	}
	flag := func(v bool) func([]byte) ([]byte, error) {
		return func(b []byte) ([]byte, error) {
			if v {
				return append(b, 1), nil
			}
			return append(b, 0), nil
		}
	}
	lengthPrefixed := func(v []byte) func([]byte) ([]byte, error) {
		return func(b []byte) ([]byte, error) { return append(AppendVarint(b, uint64(len(v))), v...), nil }
	}

	if p.HasObjectDeliveryTimeout {
		add(ParamObjectDeliveryTimeout, varint(p.ObjectDeliveryTimeout))
	}
	for _, token := range p.AuthTokens {
		add(ParamAuthorizationToken, lengthPrefixed(token))
	}
	if p.HasRendezvousTimeout {
		add(ParamRendezvousTimeout, varint(p.RendezvousTimeout))
	}
	if p.HasSubgroupDeliveryTimeout {
		add(ParamSubgroupDeliveryTimeout, varint(p.SubgroupDeliveryTimeout))
	}
	if p.HasFillTimeout {
		add(ParamFillTimeout, varint(p.FillTimeout))
	}
	if p.HasPaused {
		add(ParamPaused, flag(p.Paused))
	}
	if p.HasSubscriberPriority {
		add(ParamSubscriberPriority, func(b []byte) ([]byte, error) { return append(b, p.SubscriberPriority), nil })
	}
	if p.HasLocationFilter {
		add(ParamLocationFilter, func(b []byte) ([]byte, error) { return appendLocationFilter(b, p.LocationFilter) })
	}
	if p.GroupOrder != 0 {
		add(ParamGroupOrder, func(b []byte) ([]byte, error) {
			if !p.GroupOrder.valid() {
				return b, fmt.Errorf("wire: invalid group order %d", p.GroupOrder)
			}
			return append(b, uint8(p.GroupOrder)), nil
		})
	}
	if p.Fill != nil {
		add(ParamFillParameters, func(b []byte) ([]byte, error) { return appendParams(b, p.Fill, fillParams) })
	}
	for _, filter := range p.RangeFilters {
		add(filter.Type, lengthPrefixed(filter.Value))
	}
	if p.HasNewGroupRequest {
		add(ParamNewGroupRequest, varint(p.NewGroupRequest))
	}
	if p.HasTrackNamespacePrefix {
		add(ParamTrackNamespacePrefix, func(b []byte) ([]byte, error) { return AppendNamespace(b, p.TrackNamespacePrefix) })
	}
	if p.HasIncludeProperties {
		add(ParamIncludeProperties, flag(p.IncludeProperties))
	}
	slices.SortStableFunc(list, func(a, b paramEntry) int { return cmp.Compare(a.typ, b.typ) })
	return list
}

// appendParams appends p's count and parameters, refusing any set doesn't
// allow, or a repeat of a type that can't repeat.
func appendParams(b []byte, p *SubscriptionParams, set paramSet) ([]byte, error) {
	orig := b
	list := p.entries()
	b = AppendVarint(b, uint64(len(list)))
	var prev uint64
	for index, entry := range list {
		if !set.allowed[entry.typ] {
			return orig, fmt.Errorf("wire: parameter %#x not allowed in %s", entry.typ, set.name)
		}
		if index > 0 && entry.typ == prev && !repeatable(entry.typ) {
			return orig, fmt.Errorf("wire: parameter %#x repeated", entry.typ)
		}
		var err error
		if b, err = AppendParamType(b, prev, entry.typ); err != nil {
			return orig, err
		}
		if b, err = entry.appendValue(b); err != nil {
			return orig, err
		}
		prev = entry.typ
	}
	return b, nil
}

// decodeParams reads a parameter count and the parameters, which set must
// allow. An unknown, disallowed or repeated parameter, or a bad value, is
// INVALID_PARAMETER (T§9.19, T§9.19.1). Types must ascend: ParamType reads
// them as deltas. Kept bytes are copies.
func decodeParams(d *Decoder, set paramSet) SubscriptionParams {
	var p SubscriptionParams
	count := d.Varint()
	var prev uint64
	for index := uint64(0); index < count && d.Err() == nil; index++ {
		typ := d.ParamType(prev)
		if d.Err() != nil {
			break
		}
		if !set.allowed[typ] {
			d.Fail(&ProtocolError{ErrCodeInvalidParameter, fmt.Sprintf("parameter %#x not allowed in %s", typ, set.name)})
			break
		}
		if index > 0 && typ == prev && !repeatable(typ) {
			d.Fail(&ProtocolError{ErrCodeInvalidParameter, fmt.Sprintf("parameter %#x repeated in %s", typ, set.name)})
			break
		}
		decodeParam(d, &p, typ)
		prev = typ
	}
	return p
}

// decodeParam reads one parameter's value into p.
func decodeParam(d *Decoder, p *SubscriptionParams, typ uint64) {
	invalid := func(what string, value uint8) {
		d.Fail(&ProtocolError{ErrCodeInvalidParameter, fmt.Sprintf("%s %d", what, value)})
	}
	switch typ {
	case ParamObjectDeliveryTimeout:
		p.ObjectDeliveryTimeout, p.HasObjectDeliveryTimeout = d.Varint(), true
	case ParamAuthorizationToken:
		token := d.LengthPrefixed()
		if d.Err() == nil {
			p.AuthTokens = append(p.AuthTokens, bytes.Clone(token))
		}
	case ParamRendezvousTimeout:
		p.RendezvousTimeout, p.HasRendezvousTimeout = d.Varint(), true
	case ParamSubgroupDeliveryTimeout:
		p.SubgroupDeliveryTimeout, p.HasSubgroupDeliveryTimeout = d.Varint(), true
	case ParamFillTimeout:
		p.FillTimeout, p.HasFillTimeout = d.Varint(), true
	case ParamPaused:
		value := d.Uint8()
		if d.Err() == nil && value > 1 {
			invalid("PAUSED", value)
		}
		p.Paused, p.HasPaused = value == 1, true
	case ParamSubscriberPriority:
		p.SubscriberPriority, p.HasSubscriberPriority = d.Uint8(), true
	case ParamLocationFilter:
		p.LocationFilter, p.HasLocationFilter = decodeLocationFilter(d), true
	case ParamGroupOrder:
		value := d.Uint8()
		if d.Err() == nil && !GroupOrder(value).valid() {
			invalid("GROUP_ORDER", value)
		}
		p.GroupOrder = GroupOrder(value)
	case ParamFillParameters:
		// Nested parameters, "encoded as if a separate message": their type
		// deltas start again from 0.
		fill := decodeParams(d, fillParams)
		p.Fill = &fill
	case ParamSubgroupFilter, ParamObjectIDFilter, ParamPriorityFilter, ParamObjectPropertyFilter, ParamTrackPropertyFilter:
		value := d.LengthPrefixed()
		if d.Err() == nil {
			p.RangeFilters = append(p.RangeFilters, RangeFilter{Type: typ, Value: bytes.Clone(value)})
		}
	case ParamNewGroupRequest:
		p.NewGroupRequest, p.HasNewGroupRequest = d.Varint(), true
	case ParamTrackNamespacePrefix:
		p.TrackNamespacePrefix, p.HasTrackNamespacePrefix = d.Namespace(), true // Namespace copies
	case ParamIncludeProperties:
		value := d.Uint8()
		if d.Err() == nil && value > 1 {
			invalid("INCLUDE_PROPERTIES", value)
		}
		p.IncludeProperties, p.HasIncludeProperties = value == 1, true
	default:
		// Every allowed type is handled above.
		d.Fail(&ProtocolError{ErrCodeInvalidParameter, fmt.Sprintf("parameter %#x", typ)})
	}
}

// types returns the distinct parameter types present in p, ascending.
func (p *SubscriptionParams) types() []uint64 {
	var types []uint64
	for _, entry := range p.entries() {
		if len(types) == 0 || types[len(types)-1] != entry.typ {
			types = append(types, entry.typ)
		}
	}
	return types
}
