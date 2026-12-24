package wire

import "fmt"

// Message Parameters (T§9.19) are serialized as
//
//	Number of Parameters (vi64)
//	Message Parameter { Type Delta (vi64), Value (..) } ...
//
// Unlike Key-Value-Pairs, each parameter's definition fixes its Value encoding:
// uint8, vi64, Location, length-prefixed bytes or Track Namespace. There is no
// even/odd rule and no length, so an unknown parameter can't be skipped: the
// receiver closes the session with INVALID_PARAMETER. Parameters MUST be in
// ascending Type order, and a repeated Type is INVALID_PARAMETER unless the
// parameter's definition allows it.
//
// A message decoder reads the count, then for each parameter calls ParamType
// and the field method for that type, for example:
//
//	n := d.Varint()
//	var prev uint64
//	for i := uint64(0); i < n && d.Err() == nil; i++ {
//		typ := d.ParamType(prev)
//		switch typ {
//		case 0x20: // SUBSCRIBER_PRIORITY, uint8
//			priority = d.Uint8()
//		case 0x09: // LARGEST_OBJECT, Location
//			largest = d.Location()
//		default:
//			d.Fail(&ProtocolError{ErrCodeInvalidParameter, "unknown parameter"})
//		}
//		prev = typ
//	}

// AppendParamType appends the Type Delta for typ after a parameter of type
// prev (0 for the first). Types must be ascending (T§9.19); on error b is
// returned unchanged.
func AppendParamType(b []byte, prev, typ uint64) ([]byte, error) {
	if typ < prev {
		return b, fmt.Errorf("wire: parameter types out of order (%#x after %#x)", typ, prev)
	}
	return AppendVarint(b, typ-prev), nil
}

// Message Parameter types (T§9.19, Table 14), with their value encodings.
const (
	ParamObjectDeliveryTimeout   uint64 = 0x02 // varint, ms (T§9.19.4)
	ParamAuthorizationToken      uint64 = 0x03 // length-prefixed Token (T§9.19.2, T§8.9)
	ParamRendezvousTimeout       uint64 = 0x04 // varint, ms (T§9.19.6)
	ParamSubgroupDeliveryTimeout uint64 = 0x06 // varint, ms (T§9.19.3)
	ParamExpires                 uint64 = 0x08 // varint, ms (T§9.19.16)
	ParamLargestObject           uint64 = 0x09 // Location (T§9.19.17)
	ParamFillTimeout             uint64 = 0x0A // varint, ms (T§9.19.5)
	ParamPaused                  uint64 = 0x11 // uint8, 0 or 1 (T§9.19.18)
	ParamSubscriberPriority      uint64 = 0x20 // uint8 (T§9.19.7)
	ParamLocationFilter          uint64 = 0x21 // filter type and fields (T§9.19.9)
	ParamGroupOrder              uint64 = 0x22 // uint8, 1 or 2 (T§9.19.8)
	ParamFillParameters          uint64 = 0x23 // nested parameters (T§9.19.15)
	ParamSubgroupFilter          uint64 = 0x25 // range filter (T§9.19.10)
	ParamObjectIDFilter          uint64 = 0x26 // range filter (T§9.19.11)
	ParamPriorityFilter          uint64 = 0x27 // range filter (T§9.19.12)
	ParamObjectPropertyFilter    uint64 = 0x28 // range filter (T§9.19.13)
	ParamTrackPropertyFilter     uint64 = 0x29 // range filter (T§9.19.14)
	ParamNewGroupRequest         uint64 = 0x32 // varint (T§9.19.19)
	ParamTrackNamespacePrefix    uint64 = 0x34 // Track Namespace (T§9.19.20)
	ParamIncludeProperties       uint64 = 0x35 // uint8, 0 or 1 (T§9.19.22)
)
