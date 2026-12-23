package wire

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// readSubgroup reads a whole subgroup stream: its type, header and every
// object until FIN.
func readSubgroup(t *testing.T, stream []byte) (SubgroupHeader, []SubgroupObject) {
	t.Helper()
	r := reader(stream)
	streamType, err := ReadVarint(r)
	require.NoError(t, err)
	subgroupReader, err := NewSubgroupReader(r, streamType, ObjectLimits{})
	require.NoError(t, err)
	var objects []SubgroupObject
	for {
		obj, err := subgroupReader.Next()
		if err == io.EOF {
			return subgroupReader.Header(), objects
		}
		require.NoError(t, err)
		objects = append(objects, obj)
	}
}

// writeSubgroup encodes a whole subgroup stream.
func writeSubgroup(t *testing.T, header SubgroupHeader, objects ...SubgroupObject) []byte {
	t.Helper()
	writer, err := NewSubgroupWriter(header)
	require.NoError(t, err)
	stream := writer.AppendHeader(nil)
	for _, obj := range objects {
		stream, err = writer.AppendObject(stream, obj)
		require.NoError(t, err)
	}
	return stream
}

func TestSubgroupExample(t *testing.T) {
	header := SubgroupHeader{TrackAlias: 1, GroupID: 5, IDMode: SubgroupIDExplicit, SubgroupID: 0,
		Priority: 0x80, HasPriority: true, EndOfGroup: true}
	objects := []SubgroupObject{
		{ObjectID: 0, Payload: []byte("ab")},
		{ObjectID: 1, Payload: []byte("cd")},
		{ObjectID: 2, Status: StatusEndOfGroup},
	}
	want := []byte{
		0x1C, 0x01, 0x05, 0x00, 0x80, // type 0x10|0x04 (explicit)|0x08 (END_OF_GROUP), alias, group, subgroup, priority
		0x00, 0x02, 'a', 'b', // object 0: delta 0, length 2
		0x00, 0x02, 'c', 'd', // object 1: delta 0 (previous + 0 + 1)
		0x00, 0x00, 0x03, // object 2: delta 0, length 0, status End of Group
	}
	stream := writeSubgroup(t, header, objects...)
	assert.Equal(t, want, stream)

	gotHeader, gotObjects := readSubgroup(t, stream)
	assert.Equal(t, header, gotHeader)
	assert.Equal(t, objects, gotObjects)
}

func TestSubgroupDeltas(t *testing.T) {
	header := SubgroupHeader{TrackAlias: 3, GroupID: 9, IDMode: SubgroupIDZero}
	stream := writeSubgroup(t, header,
		SubgroupObject{ObjectID: 4, Payload: []byte("x")},  // first: delta 4
		SubgroupObject{ObjectID: 5, Payload: []byte("y")},  // delta 0
		SubgroupObject{ObjectID: 10, Payload: []byte("z")}, // a gap: delta 4
	)
	assert.Equal(t, []byte{
		0x30, 0x03, 0x09, // type 0x10|0x20 (DEFAULT_PRIORITY), alias, group: no subgroup ID or priority
		0x04, 0x01, 'x',
		0x00, 0x01, 'y',
		0x04, 0x01, 'z',
	}, stream)
	_, objects := readSubgroup(t, stream)
	require.Len(t, objects, 3)
	assert.Equal(t, []uint64{4, 5, 10}, []uint64{objects[0].ObjectID, objects[1].ObjectID, objects[2].ObjectID})
}

func TestSubgroupRoundTrips(t *testing.T) {
	headers := map[string]SubgroupHeader{
		"zero ID, default priority":  {TrackAlias: 1, GroupID: 2, IDMode: SubgroupIDZero},
		"first-object ID":            {TrackAlias: 1, GroupID: 2, IDMode: SubgroupIDFirstObject, SubgroupID: 7},
		"explicit ID with priority":  {TrackAlias: 1, GroupID: 2, IDMode: SubgroupIDExplicit, SubgroupID: 300, Priority: 9, HasPriority: true},
		"properties":                 {TrackAlias: 1, GroupID: 2, IDMode: SubgroupIDFirstObject, SubgroupID: 7, HasProperties: true},
		"END_OF_GROUP, FIRST_OBJECT": {TrackAlias: 1 << 40, GroupID: 1 << 50, IDMode: SubgroupIDFirstObject, SubgroupID: 7, EndOfGroup: true, FirstObject: true},
	}
	for name, header := range headers {
		t.Run(name, func(t *testing.T) {
			objects := []SubgroupObject{
				{ObjectID: 7, Payload: []byte("payload")},
				{ObjectID: 8, Payload: nil}, // an empty Normal object: length 0, status 0
				{ObjectID: 20, Payload: bytes.Repeat([]byte{0xAB}, 300)},
				{ObjectID: 21, Status: StatusEndOfTrack},
			}
			if header.HasProperties {
				objects[0].Properties = []byte{0x02, 0x40}
			}
			gotHeader, gotObjects := readSubgroup(t, writeSubgroup(t, header, objects...))
			assert.Equal(t, header, gotHeader)
			assert.Equal(t, objects, gotObjects)
		})
	}
}

func TestSubgroupFirstObjectIDFilledIn(t *testing.T) {
	header := SubgroupHeader{TrackAlias: 1, GroupID: 2, IDMode: SubgroupIDFirstObject, SubgroupID: 7}
	stream := writeSubgroup(t, header, SubgroupObject{ObjectID: 7, Payload: []byte("a")})

	r := reader(stream)
	streamType, err := ReadVarint(r)
	require.NoError(t, err)
	subgroupReader, err := NewSubgroupReader(r, streamType, ObjectLimits{})
	require.NoError(t, err)
	assert.Zero(t, subgroupReader.Header().SubgroupID, "unknown until the first object")
	_, err = subgroupReader.Next()
	require.NoError(t, err)
	assert.Equal(t, uint64(7), subgroupReader.Header().SubgroupID)
}

func TestSubgroupReadErrors(t *testing.T) {
	plainType := SubgroupHeader{IDMode: SubgroupIDZero}.Type() // 0x30: alias, group, then objects
	tests := []struct {
		name       string
		streamType uint64
		rest       []byte
		code       SessionErrorCode // a session error, or
		tooLarge   bool             // ErrObjectTooLarge
	}{
		{name: "reserved ID mode 0b11", streamType: 0x16, code: ErrCodeInvalidStreamHeader},
		{name: "bit 0x10 clear", streamType: 0x0C, code: ErrCodeInvalidStreamHeader},
		{name: "type 0x80 or more", streamType: 0x90, code: ErrCodeInvalidStreamHeader},
		{name: "FIN inside the header", streamType: plainType, rest: []byte{0x01}, code: ErrCodeTruncatedObject},
		{name: "FIN inside an object", streamType: plainType, rest: []byte{0x01, 0x02, 0x00, 0x05, 'a', 'b'}, code: ErrCodeTruncatedObject},
		{name: "FIN after a length of 0", streamType: plainType, rest: []byte{0x01, 0x02, 0x00, 0x00}, code: ErrCodeTruncatedObject},
		{name: "unknown status", streamType: plainType, rest: []byte{0x01, 0x02, 0x00, 0x00, 0x01}, code: ErrCodeInvalidObjectStatus},
		{name: "properties on a status object", streamType: plainType | subgroupFlagProperties,
			rest: []byte{0x01, 0x02, 0x00, 0x02, 0x02, 0x40, 0x00, 0x03}, code: ErrCodeInvalidObjectStatus},
		{name: "object ID overflow", streamType: plainType,
			rest: append(append([]byte{0x01, 0x02}, append(AppendVarint(nil, MaxVarint), 0x01, 'a')...), 0x00, 0x01, 'b'),
			code: ErrCodeDeltaEncodingOverflow},
		{name: "payload over the limit", streamType: plainType,
			rest: append([]byte{0x01, 0x02, 0x00}, AppendVarint(nil, DefaultMaxObjectPayload+1)...), tooLarge: true},
		{name: "properties over the limit", streamType: plainType | subgroupFlagProperties,
			rest: append([]byte{0x01, 0x02, 0x00}, AppendVarint(nil, DefaultMaxObjectProperties+1)...), tooLarge: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			subgroupReader, err := NewSubgroupReader(reader(tc.rest), tc.streamType, ObjectLimits{})
			if err == nil {
				for err == nil {
					_, err = subgroupReader.Next()
				}
			}
			if tc.tooLarge {
				assert.ErrorIs(t, err, ErrObjectTooLarge)
				return
			}
			requireCode(t, err, tc.code)
		})
	}
}

func TestSubgroupResetPassesThrough(t *testing.T) {
	reset := errors.New("stream reset")
	header := writeSubgroup(t, SubgroupHeader{IDMode: SubgroupIDZero, TrackAlias: 1, GroupID: 2})
	r := bufio.NewReader(io.MultiReader(bytes.NewReader(header[1:]), iotest.ErrReader(reset)))
	subgroupReader, err := NewSubgroupReader(r, uint64(header[0]), ObjectLimits{})
	require.NoError(t, err)
	_, err = subgroupReader.Next()
	assert.ErrorIs(t, err, reset, "not the peer's encoding mistake")
	_, isProtocolError := errors.AsType[*ProtocolError](err)
	assert.False(t, isProtocolError)
}

func TestSubgroupWriterRefuses(t *testing.T) {
	_, err := NewSubgroupWriter(SubgroupHeader{IDMode: 3})
	assert.Error(t, err, "reserved ID mode")
	_, err = NewSubgroupWriter(SubgroupHeader{IDMode: SubgroupIDZero, SubgroupID: 4})
	assert.Error(t, err, "SubgroupIDZero with an ID")

	tests := []struct {
		name    string
		header  SubgroupHeader
		objects []SubgroupObject // the last one is refused
	}{
		{"ID doesn't increase", SubgroupHeader{}, []SubgroupObject{{ObjectID: 3, Payload: []byte("a")}, {ObjectID: 3, Payload: []byte("b")}}},
		{"unknown status", SubgroupHeader{}, []SubgroupObject{{Status: 0x1}}},
		{"payload on a status object", SubgroupHeader{}, []SubgroupObject{{Status: StatusEndOfGroup, Payload: []byte("a")}}},
		{"properties on a status object", SubgroupHeader{HasProperties: true}, []SubgroupObject{{Status: StatusEndOfGroup, Properties: []byte{0x02, 0x01}}}},
		{"properties without PROPERTIES", SubgroupHeader{}, []SubgroupObject{{Payload: []byte("a"), Properties: []byte{0x02, 0x01}}}},
		{"first object isn't the subgroup ID", SubgroupHeader{IDMode: SubgroupIDFirstObject, SubgroupID: 5}, []SubgroupObject{{ObjectID: 4, Payload: []byte("a")}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			writer, err := NewSubgroupWriter(tc.header)
			require.NoError(t, err)
			stream := writer.AppendHeader(nil)
			last := len(tc.objects) - 1
			for _, obj := range tc.objects[:last] {
				stream, err = writer.AppendObject(stream, obj)
				require.NoError(t, err)
			}
			got, err := writer.AppendObject(stream, tc.objects[last])
			assert.Error(t, err)
			assert.Equal(t, stream, got, "the buffer is returned unchanged")
		})
	}
}

func FuzzSubgroupReader(f *testing.F) {
	f.Add(writeSubgroupSeed(SubgroupHeader{TrackAlias: 1, GroupID: 5, IDMode: SubgroupIDExplicit, Priority: 0x80, HasPriority: true, EndOfGroup: true},
		SubgroupObject{ObjectID: 0, Payload: []byte("ab")}, SubgroupObject{ObjectID: 1, Status: StatusEndOfGroup}))
	f.Add(writeSubgroupSeed(SubgroupHeader{IDMode: SubgroupIDFirstObject, SubgroupID: 3, HasProperties: true},
		SubgroupObject{ObjectID: 3, Payload: []byte("x"), Properties: []byte{0x02, 0x40}}))
	f.Fuzz(func(t *testing.T, stream []byte) {
		r := reader(stream)
		streamType, err := ReadVarint(r)
		if err != nil {
			return
		}
		limits := ObjectLimits{MaxPayload: 1 << 16, MaxProperties: 1 << 12}
		subgroupReader, err := NewSubgroupReader(r, streamType, limits) // must never panic
		if err != nil {
			return
		}
		var objects []SubgroupObject
		for {
			obj, err := subgroupReader.Next()
			if err != nil {
				break
			}
			objects = append(objects, obj)
		}
		// Whatever decodes re-encodes and decodes to the same objects.
		header := subgroupReader.Header()
		writer, err := NewSubgroupWriter(header)
		require.NoError(t, err)
		encoded := writer.AppendHeader(nil)
		for _, obj := range objects {
			encoded, err = writer.AppendObject(encoded, obj)
			require.NoError(t, err)
		}
		_, decoded := readSubgroup(t, encoded)
		require.Equal(t, objects, decoded)
	})
}

// writeSubgroupSeed is writeSubgroup for fuzz seeds, where there's no *testing.T.
func writeSubgroupSeed(header SubgroupHeader, objects ...SubgroupObject) []byte {
	writer, err := NewSubgroupWriter(header)
	if err != nil {
		panic(err)
	}
	stream := writer.AppendHeader(nil)
	for _, obj := range objects {
		if stream, err = writer.AppendObject(stream, obj); err != nil {
			panic(err)
		}
	}
	return stream
}
