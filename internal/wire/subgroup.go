package wire

import (
	"bufio"
	"errors"
	"fmt"
	"io"
)

// SUBGROUP_HEADER type flags (T§11.3.1). The stream type is the flags field,
// of the form 0b0XX1XXXX.
const (
	subgroupFlagProperties      = 0x01
	subgroupIDModeMask          = 0x06 // SUBGROUP_ID_MODE, bits 1–2
	subgroupFlagEndOfGroup      = 0x08
	subgroupFlagRequired        = 0x10 // always 1
	subgroupFlagDefaultPriority = 0x20
	subgroupFlagFirstObject     = 0x40
)

// SubgroupIDMode is how a subgroup stream conveys its Subgroup ID.
type SubgroupIDMode uint8

const (
	SubgroupIDZero        SubgroupIDMode = 0 // the ID is 0
	SubgroupIDFirstObject SubgroupIDMode = 1 // the ID is the first object's ID
	SubgroupIDExplicit    SubgroupIDMode = 2 // an ID field in the header
	// 3 is reserved: INVALID_STREAM_HEADER.
)

// SubgroupHeader is a SUBGROUP_HEADER (T§11.3.1).
type SubgroupHeader struct {
	TrackAlias uint64
	GroupID    uint64
	IDMode     SubgroupIDMode
	// SubgroupID is 0 for SubgroupIDZero. For SubgroupIDFirstObject the
	// reader fills it in from the first object, and the writer requires the
	// first object to have this ID.
	SubgroupID uint64
	// HasProperties (PROPERTIES): every object on the stream carries a
	// Properties field, empty for objects without properties.
	HasProperties bool
	// EndOfGroup (END_OF_GROUP): this subgroup holds the group's largest
	// object; after a FIN, higher Object IDs in the group do not exist.
	EndOfGroup bool
	// FirstObject (FIRST_OBJECT): the stream's first object is the first
	// object ever published in the subgroup.
	FirstObject bool
	// Priority is the Publisher Priority if HasPriority; otherwise
	// (DEFAULT_PRIORITY) it is inherited from the subscription.
	Priority    uint8
	HasPriority bool
}

// Type returns the stream type: the header's flags.
func (h SubgroupHeader) Type() uint64 {
	t := uint64(subgroupFlagRequired) | uint64(h.IDMode)<<1
	if h.HasProperties {
		t |= subgroupFlagProperties
	}
	if h.EndOfGroup {
		t |= subgroupFlagEndOfGroup
	}
	if !h.HasPriority {
		t |= subgroupFlagDefaultPriority
	}
	if h.FirstObject {
		t |= subgroupFlagFirstObject
	}
	return t
}

// parseSubgroupType decodes a SUBGROUP_HEADER stream type into a header's
// flags.
func parseSubgroupType(streamType uint64) (SubgroupHeader, error) {
	if !IsSubgroupType(streamType) {
		return SubgroupHeader{}, &ProtocolError{ErrCodeInvalidStreamHeader, fmt.Sprintf("stream type %#x is not a subgroup", streamType)}
	}
	mode := SubgroupIDMode((streamType & subgroupIDModeMask) >> 1)
	if mode > SubgroupIDExplicit {
		return SubgroupHeader{}, &ProtocolError{ErrCodeInvalidStreamHeader, "reserved SUBGROUP_ID_MODE"}
	}
	return SubgroupHeader{
		IDMode:        mode,
		HasProperties: streamType&subgroupFlagProperties != 0,
		EndOfGroup:    streamType&subgroupFlagEndOfGroup != 0,
		HasPriority:   streamType&subgroupFlagDefaultPriority == 0,
		FirstObject:   streamType&subgroupFlagFirstObject != 0,
	}, nil
}

// SubgroupObject is one object on a subgroup stream.
type SubgroupObject struct {
	ObjectID uint64
	// Properties are the encoded Object Properties (KVPs, without their
	// length). They're opaque here.
	Properties []byte
	// Status is Normal for any object with a payload; a status object has
	// an empty payload and no properties.
	Status  ObjectStatus
	Payload []byte
}

// --- writing ---

// SubgroupWriter encodes one subgroup stream. It tracks the previous Object
// ID for the deltas, and refuses anything a receiver would reject.
type SubgroupWriter struct {
	header       SubgroupHeader
	previousID   uint64
	wroteObjects bool
}

// NewSubgroupWriter returns a writer for a stream with header h.
func NewSubgroupWriter(h SubgroupHeader) (*SubgroupWriter, error) {
	if h.IDMode > SubgroupIDExplicit {
		return nil, fmt.Errorf("wire: invalid subgroup ID mode %d", h.IDMode)
	}
	if h.IDMode == SubgroupIDZero && h.SubgroupID != 0 {
		return nil, fmt.Errorf("wire: subgroup ID %d with SubgroupIDZero", h.SubgroupID)
	}
	return &SubgroupWriter{header: h}, nil
}

// AppendHeader appends the stream type (the flags) and header fields.
func (w *SubgroupWriter) AppendHeader(b []byte) []byte {
	b = AppendVarint(b, w.header.Type())
	b = AppendVarint(b, w.header.TrackAlias)
	b = AppendVarint(b, w.header.GroupID)
	if w.header.IDMode == SubgroupIDExplicit {
		b = AppendVarint(b, w.header.SubgroupID)
	}
	if w.header.HasPriority {
		b = append(b, w.header.Priority)
	}
	return b
}

// AppendObject appends obj. It refuses (returning b unchanged) an Object ID
// that doesn't increase, an invalid status, a payload or properties on a
// status object, properties when the header lacks PROPERTIES, and for
// SubgroupIDFirstObject, a first object whose ID isn't the Subgroup ID.
func (w *SubgroupWriter) AppendObject(b []byte, obj SubgroupObject) ([]byte, error) {
	if err := checkObject(obj.Status, len(obj.Properties) > 0, len(obj.Payload) > 0); err != nil {
		return b, err
	}
	if len(obj.Properties) > 0 && !w.header.HasProperties {
		return b, errors.New("wire: object properties on a subgroup without PROPERTIES")
	}
	if w.wroteObjects && obj.ObjectID <= w.previousID {
		return b, fmt.Errorf("wire: object ID %d is not after %d", obj.ObjectID, w.previousID)
	}
	if !w.wroteObjects && w.header.IDMode == SubgroupIDFirstObject && obj.ObjectID != w.header.SubgroupID {
		return b, fmt.Errorf("wire: first object ID %d isn't subgroup ID %d", obj.ObjectID, w.header.SubgroupID)
	}

	delta := obj.ObjectID // the first object's ID is its delta
	if w.wroteObjects {
		delta = obj.ObjectID - w.previousID - 1
	}
	b = AppendVarint(b, delta)
	if w.header.HasProperties {
		b = AppendVarint(b, uint64(len(obj.Properties)))
		b = append(b, obj.Properties...)
	}
	if len(obj.Payload) == 0 {
		// A zero length is followed by the status, Normal included (T§11.1.1).
		b = AppendVarint(b, 0)
		b = AppendVarint(b, uint64(obj.Status))
	} else {
		b = AppendVarint(b, uint64(len(obj.Payload)))
		b = append(b, obj.Payload...)
	}
	w.previousID, w.wroteObjects = obj.ObjectID, true
	return b, nil
}

// --- reading ---

// SubgroupReader decodes one subgroup stream whose type was already read
// (the session reads it to decide what the stream is).
type SubgroupReader struct {
	r          *bufio.Reader
	header     SubgroupHeader
	limits     ObjectLimits
	previousID uint64
	readAny    bool
}

// NewSubgroupReader reads the header fields that follow streamType. r must
// be the stream's only reader. Header errors are INVALID_STREAM_HEADER, or
// TRUNCATED_OBJECT if the stream ends inside the header.
func NewSubgroupReader(r *bufio.Reader, streamType uint64, limits ObjectLimits) (*SubgroupReader, error) {
	header, err := parseSubgroupType(streamType)
	if err != nil {
		return nil, err
	}
	if header.TrackAlias, err = ReadVarint(r); err != nil {
		return nil, dataTruncated(err)
	}
	if header.GroupID, err = ReadVarint(r); err != nil {
		return nil, dataTruncated(err)
	}
	if header.IDMode == SubgroupIDExplicit {
		if header.SubgroupID, err = ReadVarint(r); err != nil {
			return nil, dataTruncated(err)
		}
	}
	if header.HasPriority {
		if header.Priority, err = r.ReadByte(); err != nil {
			return nil, dataTruncated(err)
		}
	}
	return &SubgroupReader{r: r, header: header, limits: limits.withDefaults()}, nil
}

// Header returns the stream's header. For SubgroupIDFirstObject, SubgroupID
// is filled in once the first object has been read.
func (sr *SubgroupReader) Header() SubgroupHeader { return sr.header }

// Next returns the next object. It returns io.EOF for a clean FIN between
// objects; TRUNCATED_OBJECT for a FIN inside one; a *ProtocolError for a
// decoding fault (DELTA_ENCODING_OVERFLOW, INVALID_OBJECT_STATUS);
// ErrObjectTooLarge past the limits; and any other read error (a reset)
// unchanged. After an error the stream can't be read further.
func (sr *SubgroupReader) Next() (SubgroupObject, error) {
	delta, err := ReadVarint(sr.r)
	if err == io.EOF {
		return SubgroupObject{}, io.EOF // FIN between objects
	}
	if err != nil {
		return SubgroupObject{}, dataTruncated(err)
	}
	objectID := delta
	if sr.readAny {
		if sr.previousID == MaxVarint || delta > MaxVarint-sr.previousID-1 {
			return SubgroupObject{}, &ProtocolError{ErrCodeDeltaEncodingOverflow, "object ID overflows"}
		}
		objectID = sr.previousID + delta + 1
	}

	obj := SubgroupObject{ObjectID: objectID}
	if sr.header.HasProperties {
		length, err := ReadVarint(sr.r)
		if err != nil {
			return SubgroupObject{}, dataTruncated(err)
		}
		if length > sr.limits.MaxProperties {
			return SubgroupObject{}, fmt.Errorf("%w: %d bytes of properties", ErrObjectTooLarge, length)
		}
		if obj.Properties, err = readBytes(sr.r, length); err != nil {
			return SubgroupObject{}, err
		}
	}
	payloadLength, err := ReadVarint(sr.r)
	if err != nil {
		return SubgroupObject{}, dataTruncated(err)
	}
	if payloadLength == 0 {
		status, err := ReadVarint(sr.r)
		if err != nil {
			return SubgroupObject{}, dataTruncated(err)
		}
		obj.Status = ObjectStatus(status)
	} else {
		if payloadLength > sr.limits.MaxPayload {
			return SubgroupObject{}, fmt.Errorf("%w: %d-byte payload", ErrObjectTooLarge, payloadLength)
		}
		if obj.Payload, err = readBytes(sr.r, payloadLength); err != nil {
			return SubgroupObject{}, err
		}
	}
	if err := checkObject(obj.Status, len(obj.Properties) > 0, len(obj.Payload) > 0); err != nil {
		return SubgroupObject{}, err
	}

	if !sr.readAny && sr.header.IDMode == SubgroupIDFirstObject {
		sr.header.SubgroupID = objectID
	}
	sr.previousID, sr.readAny = objectID, true
	return obj, nil
}

// readBytes reads exactly n bytes; nil for 0.
func readBytes(r *bufio.Reader, n uint64) ([]byte, error) {
	if n == 0 {
		return nil, nil
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return nil, dataTruncated(err)
	}
	return b, nil
}
