package wire

import "fmt"

// MaxKeyValueLength is the largest odd-type value, in bytes (T§8.3).
const MaxKeyValueLength = 1<<16 - 1

// KeyValue is one MOQT Key-Value-Pair (T§8.3). Even types carry Value;
// odd types carry Bytes.
//
// KVPs are used for SETUP options (T§9.1), Track and Object Properties
// (T§8.4, T§11.1.2) and REQUEST_ERROR Error Details (T§9.4.2). Message
// Parameters (T§9.19) are NOT KVPs: each parameter type defines its own value
// encoding (uint8, vi64, Location, ...) with no even/odd rule, so they are
// decoded per type in the message layer with ParamType and the Decoder's
// field methods.
type KeyValue struct {
	Type  uint64
	Value uint64 // even Type
	Bytes []byte // odd Type; aliases the decode buffer, so copy before keeping
}

// Odd reports whether the pair carries a byte string.
func (kv KeyValue) Odd() bool { return kv.Type&1 == 1 }

// KeyValues is a list in wire order, which is always ascending by Type.
// The same Type may appear more than once; whether that is legal depends on
// the context (message parameters, setup options, properties), which the
// message layer checks.
type KeyValues []KeyValue

// Get returns the first pair with type t.
func (kvs KeyValues) Get(t uint64) (KeyValue, bool) {
	for _, kv := range kvs {
		if kv.Type == t {
			return kv, true
		}
	}
	return KeyValue{}, false
}

// --- encoding ---

// AppendKeyValues appends kvs as delta-encoded pairs (no count or length prefix).
// kvs must be in ascending Type order; a list that came from the wire already is.
func AppendKeyValues(b []byte, kvs KeyValues) ([]byte, error) {
	orig := b // returned unchanged on error, so no half-written pairs
	var prev uint64
	for _, kv := range kvs {
		if kv.Type < prev {
			return orig, fmt.Errorf("wire: key-value types out of order (%#x after %#x)", kv.Type, prev)
		}
		delta := kv.Type - prev
		if kv.Odd() && len(kv.Bytes) > MaxKeyValueLength {
			return orig, fmt.Errorf("wire: key-value %#x length %d exceeds %d", kv.Type, len(kv.Bytes), MaxKeyValueLength)
		}
		b = AppendVarint(b, delta)
		if kv.Odd() {
			b = AppendVarint(b, uint64(len(kv.Bytes)))
			b = append(b, kv.Bytes...)
		} else {
			b = AppendVarint(b, kv.Value)
		}
		prev = kv.Type
	}
	return b, nil
}

// AppendKeyValuesLength writes the byte length, then the pairs (Object Properties).
func AppendKeyValuesLength(b []byte, kvs KeyValues) ([]byte, error) {
	body, err := AppendKeyValues(nil, kvs)
	if err != nil {
		return b, err
	}
	return append(AppendVarint(b, uint64(len(body))), body...), nil
}
