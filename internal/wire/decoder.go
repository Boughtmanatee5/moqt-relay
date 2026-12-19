package wire

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
)

// Decoder reads fields from a bounded buffer, such as a control-message body.
// After the first error, every read returns zero values and Err reports that
// error, so decoders can read field after field and check once at the end.
//
// Byte slices returned by Bytes and LengthPrefixed alias the input buffer.
// Copy anything kept beyond decoding.
type Decoder struct {
	b   []byte
	off int
	err error
}

func NewDecoder(b []byte) *Decoder { return &Decoder{b: b} }

// Varint reads one varint.
func (d *Decoder) Varint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n, err := ParseVarint(d.b[d.off:])
	if err != nil {
		d.err = truncated(err)
		return 0
	}
	d.off += n
	return v
}

// Uint8 reads one raw byte: a fixed-size field, not a vi64. Several Message
// Parameters use it (e.g. SUBSCRIBER_PRIORITY, GROUP_ORDER, PAUSED; T§9.19).
func (d *Decoder) Uint8() uint8 {
	if d.err != nil {
		return 0
	}
	if d.off >= len(d.b) {
		d.err = io.ErrUnexpectedEOF
		return 0
	}
	v := d.b[d.off]
	d.off++
	return v
}

// Fail records err as the decoder's error, unless one is already recorded
// (the first error wins). Message decoders outside this package use it for
// semantic errors, such as INVALID_PARAMETER for an unknown parameter type.
// A nil err is ignored.
func (d *Decoder) Fail(err error) {
	if d.err == nil && err != nil {
		d.err = err
	}
}

// deltaType reads a vi64 delta and returns prev+delta, failing with
// DELTA_ENCODING_OVERFLOW if the sum exceeds 2^64-1 (T§8.3, T§9.19).
func (d *Decoder) deltaType(prev uint64, what string) uint64 {
	delta := d.Varint()
	if d.err != nil {
		return 0
	}
	if delta > math.MaxUint64-prev {
		d.err = &ProtocolError{ErrCodeDeltaEncodingOverflow, what + " type overflow"}
		return 0
	}
	return prev + delta
}

// Bytes returns the next n bytes without copying. n comes from the peer, so
// it's checked against what's left before slicing.
func (d *Decoder) Bytes(n uint64) []byte {
	if d.err != nil {
		return nil
	}
	if n > uint64(len(d.b)-d.off) {
		d.err = io.ErrUnexpectedEOF
		return nil
	}
	out := d.b[d.off : d.off+int(n)]
	d.off += int(n)
	return out
}

// LengthPrefixed reads a varint length followed by that many bytes.
func (d *Decoder) LengthPrefixed() []byte { return d.Bytes(d.Varint()) }

// Remaining returns the number of unread bytes.
func (d *Decoder) Remaining() int { return len(d.b) - d.off }

// Err returns the first error encountered, if any.
func (d *Decoder) Err() error { return d.err }

// Finish reports any error, or a trailing-bytes error if the body wasn't
// fully consumed (a message decoder must use the whole Length).
func (d *Decoder) Finish() error {
	if d.err != nil {
		return d.err
	}
	if d.off != len(d.b) {
		return fmt.Errorf("wire: %d trailing bytes", len(d.b)-d.off)
	}
	return nil
}

// Inside a fixed-length body, running out of bytes always means truncation.
func truncated(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// --- Message Parameters (T§9.19) ---

// ParamType reads a Message Parameter Type Delta and returns the parameter's
// Type: prev + delta, where prev is the previous parameter's Type (0 for the
// first). A sum beyond 2^64-1 fails with DELTA_ENCODING_OVERFLOW (T§9.19).
// A returned Type equal to prev means the same Type appeared twice.
func (d *Decoder) ParamType(prev uint64) uint64 {
	return d.deltaType(prev, "parameter")
}

// --- Key-Value-Pairs (T§8.3) ---

// keyValue reads one pair; prev is the previous pair's Type (0 for the first).
func (d *Decoder) keyValue(prev uint64) KeyValue {
	typ := d.deltaType(prev, "key-value")
	if d.err != nil {
		return KeyValue{}
	}
	kv := KeyValue{Type: typ}
	if !kv.Odd() {
		kv.Value = d.Varint()
		return kv
	}
	n := d.Varint()
	if d.err == nil && n > MaxKeyValueLength {
		d.err = &ProtocolError{ErrCodeFieldLengthExceeded, fmt.Sprintf("key-value length %d", n)}
		return KeyValue{}
	}
	kv.Bytes = d.Bytes(n)
	return kv
}

// KeyValuesRest reads pairs until the buffer ends (SETUP options, Track Properties).
func (d *Decoder) KeyValuesRest() KeyValues {
	var kvs KeyValues
	var prev uint64
	for d.err == nil && d.Remaining() > 0 {
		kv := d.keyValue(prev)
		kvs, prev = append(kvs, kv), kv.Type
	}
	if d.err != nil {
		return nil
	}
	return kvs
}

// KeyValuesLength reads a byte length followed by exactly that many bytes of
// pairs (Object Properties).
func (d *Decoder) KeyValuesLength() KeyValues {
	body := d.LengthPrefixed()
	if d.err != nil {
		return nil
	}
	sub := NewDecoder(body)
	kvs := sub.KeyValuesRest()
	if sub.err != nil {
		d.err = sub.err
		return nil
	}
	return kvs
}

// --- Track Namespace and Track Name (T§2.4.1, T§8.7) ---

// Namespace reads a Track Namespace (T§8.7). Fields are copied into one
// allocation, so the result doesn't keep the message buffer alive.
func (d *Decoder) Namespace() Namespace {
	n := d.Varint()
	if d.err != nil {
		return nil
	}
	if n > MaxNamespaceFields {
		d.err = &ProtocolError{ErrCodeInvalidTrackNamespace, fmt.Sprintf("%d namespace fields", n)}
		return nil
	}
	views := make([][]byte, 0, n) // n ≤ 32, so safe to preallocate
	total := 0
	for i := uint64(0); i < n; i++ {
		l := d.Varint()
		switch {
		case d.err != nil:
			return nil
		case l == 0:
			d.err = &ProtocolError{ErrCodeInvalidTrackNamespace, fmt.Sprintf("namespace field %d is empty", i)}
			return nil
		case l > uint64(MaxFullTrackNameBytes-total):
			// Checked per field, before reading: an oversized field is rejected
			// without being read, and FIELD_LENGTH_EXCEEDED takes precedence (T§12.2).
			d.err = &ProtocolError{ErrCodeFieldLengthExceeded, "namespace exceeds 4096 bytes"}
			return nil
		}
		views = append(views, d.Bytes(l))
		if d.err != nil {
			return nil
		}
		total += int(l)
	}
	return copyFields(views, total)
}

// FullTrackName reads a namespace followed by Track Name Length and Track Name.
func (d *Decoder) FullTrackName() FullTrackName {
	ns := d.Namespace()
	l := d.Varint()
	if d.err != nil {
		return FullTrackName{}
	}
	if l == 0 {
		d.err = &ProtocolError{ErrCodeProtocolViolation, "empty track name"}
		return FullTrackName{}
	}
	if l > uint64(MaxFullTrackNameBytes-namespaceBytes(ns)) {
		d.err = &ProtocolError{ErrCodeFieldLengthExceeded, "full track name exceeds 4096 bytes"}
		return FullTrackName{}
	}
	name := bytes.Clone(d.Bytes(l))
	if d.err != nil {
		return FullTrackName{}
	}
	return FullTrackName{Namespace: ns, Name: name}
}

// copyFields copies views into one buffer of size total and returns
// sub-slices of it. Each field's capacity is capped so an append can't
// overwrite the next field.
func copyFields(views [][]byte, total int) Namespace {
	buf := make([]byte, 0, total)
	ns := make(Namespace, len(views))
	for i, v := range views {
		start := len(buf)
		buf = append(buf, v...)
		ns[i] = buf[start:len(buf):len(buf)]
	}
	return ns
}

// --- Reason Phrase (T§8.5) ---

// ReasonPhrase reads a Reason Phrase (T§8.5). The length is checked before
// reading. The result is a string, so it's a copy and safe to keep.
// Invalid UTF-8 is accepted as-is: it's diagnostic text and -23 defines no
// error for it. Sanitise with strings.ToValidUTF8 where it's logged.
func (d *Decoder) ReasonPhrase() string {
	n := d.Varint()
	if d.err == nil && n > MaxReasonPhraseBytes {
		d.err = &ProtocolError{ErrCodeFieldLengthExceeded, fmt.Sprintf("reason phrase length %d", n)}
	}
	b := d.Bytes(n) // a no-op once d.err is set
	if d.err != nil {
		return ""
	}
	return string(b)
}

// --- Location (T§8.2) ---

// Location reads a Location: Group (vi64), Object (vi64).
func (d *Decoder) Location() Location {
	l := Location{Group: d.Varint(), Object: d.Varint()}
	if d.err != nil {
		return Location{}
	}
	return l
}
