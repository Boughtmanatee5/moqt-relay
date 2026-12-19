package wire

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// LOC example: VIDEO_CONFIG (0x0D, odd) = 01 64 00, then TIMESTAMP (0x10, even) = 1000.
var (
	locKVs = KeyValues{
		{Type: 0x0D, Bytes: []byte{0x01, 0x64, 0x00}},
		{Type: 0x10, Value: 1000},
	}
	locWire = []byte{
		0x0D, 0x03, 0x01, 0x64, 0x00, // delta 0x0D from 0, length 3, bytes
		0x03, 0x83, 0xE8, // delta 3 from 0x0D -> 0x10, vi64 1000 (2 bytes: 10 prefix)
	}
)

// Repeated type: 0x79 (odd) twice, "a" then "b"; the second has delta 0.
// 0x79 = 121 <= 127, so the first delta fits in one vi64 byte.
var (
	repeatKVs = KeyValues{
		{Type: 0x79, Bytes: []byte("a")},
		{Type: 0x79, Bytes: []byte("b")},
	}
	repeatWire = []byte{0x79, 0x01, 'a', 0x00, 0x01, 'b'}
)

func TestAppendKeyValues(t *testing.T) {
	tests := []struct {
		name string
		kvs  KeyValues
		want []byte
	}{
		{"loc properties", locKVs, locWire},
		{"repeated type uses delta 0", repeatKVs, repeatWire},
		{"empty", nil, nil},
		{"even zero value", KeyValues{{Type: 0x02, Value: 0}}, []byte{0x02, 0x00}},
		{"odd empty bytes", KeyValues{{Type: 0x01}}, []byte{0x01, 0x00}},
		{"mandatory range type needs 3-byte delta", KeyValues{{Type: 0x4000, Value: 1}},
			[]byte{0xC0, 0x40, 0x00, 0x01}},
		{"second high type is a 1-byte delta", KeyValues{{Type: 0x4000, Value: 1}, {Type: 0x4002, Value: 2}},
			[]byte{0xC0, 0x40, 0x00, 0x01, 0x02, 0x02}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := AppendKeyValues(nil, tc.kvs)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestKeyValuesLength(t *testing.T) {
	in := append([]byte{byte(len(locWire))}, locWire...)
	in = append(in, 0xFF) // payload after the properties
	d := NewDecoder(in)
	got := d.KeyValuesLength()
	require.NoError(t, d.Err())
	assert.Equal(t, locKVs, got)
	assert.Equal(t, 1, d.Remaining(), "length framing stops after Length bytes")

	out, err := AppendKeyValuesLength(nil, locKVs)
	require.NoError(t, err)
	assert.Equal(t, append([]byte{byte(len(locWire))}, locWire...), out)
}

func TestKeyValuesGet(t *testing.T) {
	kv, ok := locKVs.Get(0x10)
	require.True(t, ok)
	assert.Equal(t, uint64(1000), kv.Value)

	kv, ok = repeatKVs.Get(0x79)
	require.True(t, ok)
	assert.Equal(t, []byte("a"), kv.Bytes, "Get returns the first instance")

	_, ok = locKVs.Get(0x11)
	assert.False(t, ok)
}

func TestAppendKeyValuesErrors(t *testing.T) {
	prefix := []byte{0xAA}
	tests := []struct {
		name string
		kvs  KeyValues
	}{
		{"out of order", KeyValues{{Type: 0x10, Value: 1}, {Type: 0x0D}}},
		{"bytes too long", KeyValues{{Type: 0x01, Bytes: make([]byte, MaxKeyValueLength+1)}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			out, err := AppendKeyValues(prefix, tc.kvs)
			assert.Error(t, err)
			assert.Equal(t, prefix, out, "buffer unchanged on error")

			out, err = AppendKeyValuesLength(prefix, tc.kvs)
			assert.Error(t, err)
			assert.Equal(t, prefix, out)
		})
	}
}

func FuzzKeyValuesRoundTrip(f *testing.F) {
	f.Add(locWire)
	f.Add(repeatWire)
	f.Add([]byte{0x80, 0x0D, 0x80, 0x01, 0xAA})
	f.Fuzz(func(t *testing.T, in []byte) {
		d := NewDecoder(in)
		kvs := d.KeyValuesRest() // must never panic
		if d.Err() != nil {
			return
		}
		out, err := AppendKeyValues(nil, kvs)
		require.NoError(t, err, "anything decoded must re-encode")

		d2 := NewDecoder(out)
		kvs2 := d2.KeyValuesRest()
		require.NoError(t, d2.Finish())
		require.Equal(t, len(kvs), len(kvs2))
		for i := range kvs {
			assert.Equal(t, kvs[i].Type, kvs2[i].Type)
			assert.Equal(t, kvs[i].Value, kvs2[i].Value)
			assert.True(t, bytes.Equal(kvs[i].Bytes, kvs2[i].Bytes))
		}
		// Re-encoding uses minimal varints, so it's never longer than the input.
		assert.LessOrEqual(t, len(out), len(in))
	})
}
