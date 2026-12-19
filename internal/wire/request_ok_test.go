package wire

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// FETCH_OK-style REQUEST_OK: EXPIRES 1000 ms, LARGEST_OBJECT {5,0}, no properties.
var (
	fetchOK     = &RequestOK{Expires: 1000, HasExpires: true, LargestObject: Location{5, 0}, HasLargestObject: true}
	fetchOKBody = []byte{
		0x02,             // 2 parameters
		0x08, 0x83, 0xe8, // delta 8 -> EXPIRES, vi64 1000
		0x01, 0x05, 0x00, // delta 1 -> LARGEST_OBJECT, Location {5,0}
	}
)

func TestRequestOKEncoding(t *testing.T) {
	got, err := fetchOK.AppendBody(nil)
	require.NoError(t, err)
	assert.Equal(t, fetchOKBody, got)

	m, err := DecodeRequestOK(fetchOKBody)
	require.NoError(t, err)
	assert.Equal(t, uint64(1000), m.Expires)
	assert.Equal(t, Location{5, 0}, m.LargestObject)
	assert.Empty(t, m.TrackProperties)
}

func TestRequestOKEmpty(t *testing.T) {
	b, err := (&RequestOK{}).AppendBody(nil)
	require.NoError(t, err)
	assert.Equal(t, []byte{0x00}, b, "no parameters, no properties")
	m, err := DecodeRequestOK(b)
	require.NoError(t, err)
	assert.False(t, m.HasExpires)
	assert.False(t, m.HasLargestObject)
}

func TestRequestOKTrackProperties(t *testing.T) {
	props, err := AppendKeyValues(nil, locKVs)
	require.NoError(t, err)
	in := &RequestOK{HasExpires: true, Expires: 5, TrackProperties: props}
	b, err := in.AppendBody(nil)
	require.NoError(t, err)

	out, err := DecodeRequestOK(b)
	require.NoError(t, err)
	assert.Equal(t, props, out.TrackProperties, "kept as raw bytes")
	kvs, err := out.Properties()
	require.NoError(t, err)
	assert.Equal(t, locKVs, kvs)
}

func TestRequestOKDecodeErrors(t *testing.T) {
	t.Run("unknown parameter", func(t *testing.T) {
		_, err := DecodeRequestOK([]byte{0x01, 0x20, 0x40}) // SUBSCRIBER_PRIORITY isn't allowed here
		requireCode(t, err, ErrCodeInvalidParameter)
	})
	t.Run("duplicate parameter", func(t *testing.T) {
		_, err := DecodeRequestOK([]byte{0x02, 0x08, 0x01, 0x00, 0x02})
		requireCode(t, err, ErrCodeInvalidParameter)
	})
	t.Run("malformed track properties", func(t *testing.T) {
		_, err := DecodeRequestOK([]byte{0x00, 0x01, 0x05, 'a'}) // odd property, length 5, 1 byte
		requireCode(t, err, ErrCodeMalformedMessage)
	})
	t.Run("truncated parameter", func(t *testing.T) {
		_, err := DecodeRequestOK([]byte{0x01, 0x09, 0x05}) // LARGEST_OBJECT missing Object
		requireCode(t, err, ErrCodeMalformedMessage)
	})
	t.Run("encoder rejects malformed properties", func(t *testing.T) {
		_, err := (&RequestOK{TrackProperties: []byte{0x01, 0x05}}).AppendBody(nil)
		assert.Error(t, err)
	})
}

func TestRequestOKValidate(t *testing.T) {
	withLargest := &RequestOK{HasLargestObject: true}
	withProps := &RequestOK{TrackProperties: []byte{0x02, 0x00}}
	plain := &RequestOK{HasExpires: true}

	tests := []struct {
		request            uint64
		largestOK, propsOK bool
	}{
		{MsgFetch, true, true},
		{MsgTrackStatus, true, true},
		{MsgRequestUpdate, true, false},
		{MsgSubscribeTracks, false, true},
		{MsgPublish, false, false},
		{MsgSubscribeNamespace, false, false},
		{MsgPublishNamespace, false, false},
	}
	for _, tc := range tests {
		assert.NoError(t, plain.Validate(tc.request), "EXPIRES is allowed in every reply (%#x)", tc.request)
		if tc.largestOK {
			assert.NoError(t, withLargest.Validate(tc.request), "%#x", tc.request)
		} else {
			requireCode(t, withLargest.Validate(tc.request), ErrCodeInvalidParameter)
		}
		if tc.propsOK {
			assert.NoError(t, withProps.Validate(tc.request), "%#x", tc.request)
		} else {
			requireCode(t, withProps.Validate(tc.request), ErrCodeInvalidField)
		}
	}
	requireCode(t, plain.Validate(MsgSubscribe), ErrCodeUnexpectedMessage) // SUBSCRIBE gets SUBSCRIBE_OK
}

func FuzzRequestOK(f *testing.F) {
	f.Add(fetchOKBody)
	f.Add([]byte{0x00})
	f.Fuzz(func(t *testing.T, in []byte) {
		m, err := DecodeRequestOK(in) // must never panic
		if err != nil {
			return
		}
		b, err := m.AppendBody(nil)
		require.NoError(t, err)
		again, err := DecodeRequestOK(b)
		require.NoError(t, err)
		assert.Equal(t, m, again)
	})
}
