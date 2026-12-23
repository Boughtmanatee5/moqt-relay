package wire

import (
	"errors"
	"fmt"
)

// OBJECT_DATAGRAM type flags (T§11.2.1). The Type is the flags field, of the
// form 0b00X0XXXX; any other bit is INVALID_STREAM_HEADER.
const (
	datagramFlagProperties      = 0x01
	datagramFlagEndOfGroup      = 0x02
	datagramFlagZeroObjectID    = 0x04
	datagramFlagDefaultPriority = 0x08
	datagramFlagStatus          = 0x20
	datagramFlagsDefined        = 0x2F // bit 0x10 must be 0; bits 0x40 and up are undefined
)

// ErrPaddingDatagram: the datagram is padding (T§11.5.2). The caller drops
// it silently.
var ErrPaddingDatagram = errors.New("wire: padding datagram")

// ObjectDatagram is an OBJECT_DATAGRAM: one object in one datagram.
type ObjectDatagram struct {
	TrackAlias uint64
	GroupID    uint64
	ObjectID   uint64 // written with ZERO_OBJECT_ID when 0
	// Priority is the Publisher Priority if HasPriority; otherwise
	// (DEFAULT_PRIORITY) it is inherited from the subscription.
	Priority    uint8
	HasPriority bool
	// Properties are the encoded Object Properties (KVPs, without their
	// length). PROPERTIES is set exactly when they're non-empty.
	Properties []byte
	// EndOfGroup (END_OF_GROUP): no object with a higher Object ID exists
	// in the group. It can't be combined with a status: use Status
	// StatusEndOfGroup instead.
	EndOfGroup bool
	// Status is Normal for any object with a payload. A status object has
	// no payload and no properties.
	Status ObjectStatus
	// Payload is the rest of the datagram. When decoded it aliases the
	// datagram, so copy it before keeping it.
	Payload []byte
}

// AppendObjectDatagram appends d as one datagram. An empty Normal payload is
// written with an explicit STATUS 0x0 (T§11.1.1), except with END_OF_GROUP:
// STATUS can't be combined with it, so that object is written with an empty
// payload instead, the only form that can carry it (and the form other
// publishers send). It refuses (returning b unchanged) an invalid status, a
// payload or properties on a status object, and END_OF_GROUP on a status
// object, which the format can't express.
func AppendObjectDatagram(b []byte, d ObjectDatagram) ([]byte, error) {
	if err := checkObject(d.Status, len(d.Properties) > 0, len(d.Payload) > 0); err != nil {
		return b, err
	}
	if d.Status != StatusNormal && d.EndOfGroup {
		return b, errors.New("wire: END_OF_GROUP on a datagram with a status; use StatusEndOfGroup")
	}
	withStatus := d.Status != StatusNormal || (len(d.Payload) == 0 && !d.EndOfGroup)

	var flags uint64
	if len(d.Properties) > 0 {
		flags |= datagramFlagProperties
	}
	if d.EndOfGroup {
		flags |= datagramFlagEndOfGroup
	}
	if d.ObjectID == 0 {
		flags |= datagramFlagZeroObjectID
	}
	if !d.HasPriority {
		flags |= datagramFlagDefaultPriority
	}
	if withStatus {
		flags |= datagramFlagStatus
	}

	b = AppendVarint(b, flags)
	b = AppendVarint(b, d.TrackAlias)
	b = AppendVarint(b, d.GroupID)
	if d.ObjectID != 0 {
		b = AppendVarint(b, d.ObjectID)
	}
	if d.HasPriority {
		b = append(b, d.Priority)
	}
	if len(d.Properties) > 0 {
		b = AppendVarint(b, uint64(len(d.Properties)))
		b = append(b, d.Properties...)
	}
	if withStatus {
		return AppendVarint(b, uint64(d.Status)), nil
	}
	return append(b, d.Payload...), nil
}

// DecodeObjectDatagram decodes one datagram. Errors:
//   - ErrPaddingDatagram for a padding datagram;
//   - INVALID_STREAM_HEADER for an undefined flag, bit 0x10, or STATUS with
//     END_OF_GROUP;
//   - MALFORMED_OBJECT for PROPERTIES with length 0, a truncated header, or
//     bytes after a status;
//   - INVALID_OBJECT_STATUS for an unknown status, or properties on a status
//     object;
//   - ErrObjectTooLarge past the limits.
//
// A datagram without STATUS and with an empty payload is accepted as a
// Normal empty object, though T§11.1.1 asks for an explicit status: other
// publishers may send it.
func DecodeObjectDatagram(datagram []byte, limits ObjectLimits) (ObjectDatagram, error) {
	limits = limits.withDefaults()
	decoder := NewDecoder(datagram)
	flags := decoder.Varint()
	if decoder.Err() != nil {
		return ObjectDatagram{}, &ProtocolError{ErrCodeMalformedObject, "empty datagram"}
	}
	if flags == DatagramTypePadding {
		return ObjectDatagram{}, ErrPaddingDatagram
	}
	if flags&^datagramFlagsDefined != 0 {
		return ObjectDatagram{}, &ProtocolError{ErrCodeInvalidStreamHeader, fmt.Sprintf("datagram type %#x has undefined flags", flags)}
	}
	if flags&datagramFlagStatus != 0 && flags&datagramFlagEndOfGroup != 0 {
		return ObjectDatagram{}, &ProtocolError{ErrCodeInvalidStreamHeader, "datagram has both STATUS and END_OF_GROUP"}
	}

	d := ObjectDatagram{
		TrackAlias: decoder.Varint(),
		GroupID:    decoder.Varint(),
		EndOfGroup: flags&datagramFlagEndOfGroup != 0,
	}
	if flags&datagramFlagZeroObjectID == 0 {
		d.ObjectID = decoder.Varint()
	}
	if flags&datagramFlagDefaultPriority == 0 {
		d.Priority, d.HasPriority = decoder.Uint8(), true
	}
	if flags&datagramFlagProperties != 0 {
		length := decoder.Varint()
		switch {
		case decoder.Err() != nil:
		case length == 0:
			return ObjectDatagram{}, &ProtocolError{ErrCodeMalformedObject, "PROPERTIES with length 0"}
		case length > limits.MaxProperties:
			return ObjectDatagram{}, fmt.Errorf("%w: %d bytes of properties", ErrObjectTooLarge, length)
		default:
			d.Properties = decoder.Bytes(length)
		}
	}
	if flags&datagramFlagStatus != 0 {
		d.Status = ObjectStatus(decoder.Varint())
		if err := decoder.Finish(); err != nil {
			return ObjectDatagram{}, &ProtocolError{ErrCodeMalformedObject, err.Error()}
		}
	} else {
		if remaining := uint64(decoder.Remaining()); remaining > limits.MaxPayload {
			return ObjectDatagram{}, fmt.Errorf("%w: %d-byte payload", ErrObjectTooLarge, remaining)
		}
		d.Payload = decoder.Bytes(uint64(decoder.Remaining()))
		if len(d.Payload) == 0 {
			d.Payload = nil
		}
	}
	if err := decoder.Err(); err != nil {
		return ObjectDatagram{}, &ProtocolError{ErrCodeMalformedObject, err.Error()}
	}
	if err := checkObject(d.Status, len(d.Properties) > 0, len(d.Payload) > 0); err != nil {
		return ObjectDatagram{}, err
	}
	return d, nil
}
