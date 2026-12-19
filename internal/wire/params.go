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

// Message Parameter types used so far (T§9.19). More are added with the
// messages that use them.
const (
	ParamExpires       uint64 = 0x8 // varint, ms (T§9.19.16)
	ParamLargestObject uint64 = 0x9 // Location (T§9.19.17)
)
