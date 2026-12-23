package wire

import (
	"errors"
	"fmt"
	"io"
)

// Data stream and datagram types (T§6.4.1, T§11.5).
const (
	StreamTypeFetchHeader uint64 = 0x05
	StreamTypePadding     uint64 = 0x132B3E28 // contents are zeros; the receiver discards them
	DatagramTypePadding   uint64 = 0x132B3E29 // likewise
)

// IsSubgroupType reports whether t has the SUBGROUP_HEADER form 0b0XX1XXXX
// (T§6.4.1). Its flags are validated by NewSubgroupReader.
func IsSubgroupType(t uint64) bool { return t < 0x80 && t&0x10 != 0 }

// IsDataStreamType reports whether t starts a data stream: a subgroup,
// FETCH_HEADER or padding stream.
func IsDataStreamType(t uint64) bool {
	return t == StreamTypeFetchHeader || t == StreamTypePadding || IsSubgroupType(t)
}

// ObjectStatus is an Object Status value (T§11.1.1). Only Normal objects
// may carry a payload or properties.
type ObjectStatus uint64

const (
	StatusNormal     ObjectStatus = 0x0
	StatusEndOfGroup ObjectStatus = 0x3
	StatusEndOfTrack ObjectStatus = 0x4
)

// Valid reports whether s is a defined status. Receiving any other value
// closes the session with INVALID_OBJECT_STATUS (T§11.1.1).
func (s ObjectStatus) Valid() bool {
	return s == StatusNormal || s == StatusEndOfGroup || s == StatusEndOfTrack
}

func (s ObjectStatus) String() string {
	switch s {
	case StatusNormal:
		return "Normal"
	case StatusEndOfGroup:
		return "EndOfGroup"
	case StatusEndOfTrack:
		return "EndOfTrack"
	}
	return fmt.Sprintf("ObjectStatus(%#x)", uint64(s))
}

// ErrObjectTooLarge: an object exceeds this endpoint's ObjectLimits. The
// draft sets no maximum object size, so this isn't a protocol violation:
// the caller stops that one stream (or drops the datagram) rather than
// closing the session.
var ErrObjectTooLarge = errors.New("wire: object exceeds the local size limit")

// ObjectLimits are this endpoint's resource limits for incoming objects.
// A zero field means its default.
type ObjectLimits struct {
	MaxPayload    uint64
	MaxProperties uint64
}

// Default object limits: 1080p keyframes are around 1 MB.
const (
	DefaultMaxObjectPayload    = 16 << 20
	DefaultMaxObjectProperties = 64 << 10
)

func (l ObjectLimits) withDefaults() ObjectLimits {
	if l.MaxPayload == 0 {
		l.MaxPayload = DefaultMaxObjectPayload
	}
	if l.MaxProperties == 0 {
		l.MaxProperties = DefaultMaxObjectProperties
	}
	return l
}

// checkObject applies the status rules common to every delivery mode
// (T§11.1.1, T§11.1.2): a defined status, and only Normal objects carry a
// payload or properties.
func checkObject(status ObjectStatus, hasProperties, hasPayload bool) error {
	if !status.Valid() {
		return &ProtocolError{ErrCodeInvalidObjectStatus, fmt.Sprintf("unknown object status %#x", uint64(status))}
	}
	if status != StatusNormal && hasProperties {
		return &ProtocolError{ErrCodeInvalidObjectStatus, fmt.Sprintf("properties on a %v object", status)}
	}
	if status != StatusNormal && hasPayload {
		return &ProtocolError{ErrCodeInvalidObjectStatus, fmt.Sprintf("payload on a %v object", status)}
	}
	return nil
}

// dataTruncated maps a read error inside a data stream's header or object:
// the stream ending there is TRUNCATED_OBJECT (T§11.3); other errors (a
// reset, a closed session) are returned unchanged.
func dataTruncated(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return &ProtocolError{ErrCodeTruncatedObject, "data stream ended inside an object"}
	}
	return err
}
