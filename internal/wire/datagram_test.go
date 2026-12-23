package wire

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func encodeDatagram(t *testing.T, d ObjectDatagram) []byte {
	t.Helper()
	datagram, err := AppendObjectDatagram(nil, d)
	require.NoError(t, err)
	return datagram
}

func TestDatagramExamples(t *testing.T) {
	payload := ObjectDatagram{TrackAlias: 1, GroupID: 5, ObjectID: 0, Payload: []byte("hi")}
	assert.Equal(t, []byte{0x0C, 0x01, 0x05, 'h', 'i'}, // ZERO_OBJECT_ID | DEFAULT_PRIORITY
		encodeDatagram(t, payload))

	status := ObjectDatagram{TrackAlias: 1, GroupID: 5, ObjectID: 9, Priority: 0x80, HasPriority: true, Status: StatusEndOfGroup}
	assert.Equal(t, []byte{0x20, 0x01, 0x05, 0x09, 0x80, 0x03}, // STATUS
		encodeDatagram(t, status))

	for _, d := range []ObjectDatagram{payload, status} {
		decoded, err := DecodeObjectDatagram(encodeDatagram(t, d), ObjectLimits{})
		require.NoError(t, err)
		assert.Equal(t, d, decoded)
	}
}

func TestDatagramRoundTrips(t *testing.T) {
	for _, objectID := range []uint64{0, 7} {
		for _, hasPriority := range []bool{false, true} {
			for _, properties := range [][]byte{nil, {0x02, 0x40}} {
				for _, endOfGroup := range []bool{false, true} {
					d := ObjectDatagram{TrackAlias: 3, GroupID: 1 << 40, ObjectID: objectID,
						Priority: 0x11, HasPriority: hasPriority, Properties: properties,
						EndOfGroup: endOfGroup, Payload: []byte("data")}
					if !hasPriority {
						d.Priority = 0
					}
					decoded, err := DecodeObjectDatagram(encodeDatagram(t, d), ObjectLimits{})
					require.NoError(t, err)
					assert.Equal(t, d, decoded)
				}
			}
		}
	}
}

func TestDatagramEmptyNormalObject(t *testing.T) {
	d := ObjectDatagram{TrackAlias: 1, GroupID: 2, ObjectID: 3}
	encoded := encodeDatagram(t, d)
	assert.Equal(t, []byte{0x28, 0x01, 0x02, 0x03, 0x00}, encoded, "written with an explicit STATUS 0x0")
	decoded, err := DecodeObjectDatagram(encoded, ObjectLimits{})
	require.NoError(t, err)
	assert.Equal(t, d, decoded)

	// Accepted without STATUS too, for interop.
	lenient, err := DecodeObjectDatagram([]byte{0x08, 0x01, 0x02, 0x03}, ObjectLimits{})
	require.NoError(t, err)
	assert.Equal(t, d, lenient)
}

func TestDatagramEmptyObjectEndingGroup(t *testing.T) {
	// STATUS can't be combined with END_OF_GROUP, so an empty Normal object
	// that ends its group is written without a status.
	d := ObjectDatagram{TrackAlias: 1, GroupID: 2, ObjectID: 3, EndOfGroup: true}
	encoded := encodeDatagram(t, d)
	assert.Equal(t, []byte{0x0A, 0x01, 0x02, 0x03}, encoded) // END_OF_GROUP | DEFAULT_PRIORITY, empty payload
	decoded, err := DecodeObjectDatagram(encoded, ObjectLimits{})
	require.NoError(t, err)
	assert.Equal(t, d, decoded)
}

func TestDatagramPadding(t *testing.T) {
	padding := append(AppendVarint(nil, DatagramTypePadding), 0x00, 0x00, 0x00)
	_, err := DecodeObjectDatagram(padding, ObjectLimits{})
	assert.ErrorIs(t, err, ErrPaddingDatagram)
}

func TestDatagramDecodeErrors(t *testing.T) {
	tests := []struct {
		name     string
		datagram []byte
		code     SessionErrorCode
		tooLarge bool
	}{
		{name: "empty", datagram: nil, code: ErrCodeMalformedObject},
		{name: "STATUS with END_OF_GROUP", datagram: []byte{0x22, 0x01, 0x02, 0x03, 0x00}, code: ErrCodeInvalidStreamHeader},
		{name: "bit 0x10", datagram: []byte{0x10, 0x01, 0x02, 0x03, 'a'}, code: ErrCodeInvalidStreamHeader},
		{name: "bit 0x40", datagram: []byte{0x40, 0x01, 0x02, 0x03, 'a'}, code: ErrCodeInvalidStreamHeader},
		{name: "PROPERTIES with length 0", datagram: []byte{0x0D, 0x01, 0x02, 0x00, 'a'}, code: ErrCodeMalformedObject},
		{name: "truncated header", datagram: []byte{0x00, 0x01}, code: ErrCodeMalformedObject},
		{name: "truncated priority", datagram: []byte{0x04, 0x01, 0x02}, code: ErrCodeMalformedObject},
		{name: "bytes after a status", datagram: []byte{0x2C, 0x01, 0x02, 0x03, 'x'}, code: ErrCodeMalformedObject},
		{name: "unknown status", datagram: []byte{0x2C, 0x01, 0x02, 0x01}, code: ErrCodeInvalidObjectStatus},
		{name: "properties on a status object", datagram: []byte{0x2D, 0x01, 0x02, 0x02, 0x02, 0x40, 0x04}, code: ErrCodeInvalidObjectStatus},
		{name: "properties over the limit", datagram: append([]byte{0x0D, 0x01, 0x02}, AppendVarint(nil, DefaultMaxObjectProperties+1)...), tooLarge: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeObjectDatagram(tc.datagram, ObjectLimits{})
			if tc.tooLarge {
				assert.ErrorIs(t, err, ErrObjectTooLarge)
				return
			}
			requireCode(t, err, tc.code)
		})
	}

	_, err := DecodeObjectDatagram([]byte{0x0C, 0x01, 0x02, 'a', 'b', 'c'}, ObjectLimits{MaxPayload: 2})
	assert.ErrorIs(t, err, ErrObjectTooLarge, "payload over the limit")
}

func TestDatagramWriterRefuses(t *testing.T) {
	tests := map[string]ObjectDatagram{
		"END_OF_GROUP with a status":    {Status: StatusEndOfTrack, EndOfGroup: true},
		"unknown status":                {Status: 0x1},
		"payload on a status object":    {Status: StatusEndOfGroup, Payload: []byte("a")},
		"properties on a status object": {Status: StatusEndOfGroup, Properties: []byte{0x02, 0x40}},
	}
	for name, d := range tests {
		t.Run(name, func(t *testing.T) {
			prefix := []byte{0xAA}
			got, err := AppendObjectDatagram(prefix, d)
			assert.Error(t, err)
			assert.Equal(t, prefix, got, "the buffer is returned unchanged")
		})
	}
}

func FuzzDatagram(f *testing.F) {
	f.Add([]byte{0x0C, 0x01, 0x05, 'h', 'i'})
	f.Add([]byte{0x20, 0x01, 0x05, 0x09, 0x80, 0x03})
	f.Add([]byte{0x0D, 0x01, 0x02, 0x02, 0x02, 0x40, 'x'})
	f.Fuzz(func(t *testing.T, datagram []byte) {
		decoded, err := DecodeObjectDatagram(datagram, ObjectLimits{MaxPayload: 1 << 16}) // must never panic
		if err != nil {
			return
		}
		// Whatever decodes re-encodes and decodes to the same object.
		reencoded, err := AppendObjectDatagram(nil, decoded)
		require.NoError(t, err)
		again, err := DecodeObjectDatagram(reencoded, ObjectLimits{MaxPayload: 1 << 16})
		require.NoError(t, err)
		require.Equal(t, decoded, again)
	})
}
