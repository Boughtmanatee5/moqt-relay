package wire

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// subscribeBody is the 17-byte SUBSCRIBE body from the walkthrough, which
// the session tests and web/wt-test.html send: Request ID 0, bbb/video,
// SUBSCRIBER_PRIORITY 64, LOCATION_FILTER Next Object.
var subscribeBody = []byte{
	0x00,                      // Request ID
	0x01, 0x03, 'b', 'b', 'b', // Track Namespace: 1 field, "bbb"
	0x05, 'v', 'i', 'd', 'e', 'o', // Track Name
	0x02,       // Number of Parameters
	0x20, 0x40, // delta 0x20 -> SUBSCRIBER_PRIORITY, uint8 64
	0x01, 0x05, // delta 1 -> 0x21 LOCATION_FILTER, type 0x05
}

var bbbVideo = FullTrackName{Namespace: Namespace{[]byte("bbb")}, Name: []byte("video")}

func TestSubscribeWalkthrough(t *testing.T) {
	require.Len(t, subscribeBody, 17)
	m, err := DecodeSubscribe(subscribeBody)
	require.NoError(t, err)
	assert.Zero(t, m.RequestID)
	assert.True(t, m.Track.Equal(bbbVideo))
	assert.Equal(t, SubscriptionParams{
		SubscriberPriority: 64, HasSubscriberPriority: true,
		LocationFilter: LocationFilter{Type: FilterNextObject}, HasLocationFilter: true,
	}, m.Params)

	encoded, err := m.AppendBody(nil)
	require.NoError(t, err)
	assert.Equal(t, subscribeBody, encoded)
}

func TestSubscribeRoundTrip(t *testing.T) {
	in := &Subscribe{RequestID: 42, Track: bbbVideo, Params: allSubscribeParams()}
	encoded, err := in.AppendBody(nil)
	require.NoError(t, err)
	out, err := DecodeSubscribe(encoded)
	require.NoError(t, err)
	assert.Equal(t, in.RequestID, out.RequestID)
	assert.True(t, out.Track.Equal(in.Track))
	assert.Equal(t, in.Params, out.Params)
}

// SUBSCRIBER_PRIORITY is a uint8, not a vi64: 0xff is 255 in one byte, where
// a vi64 reader would take it as a long prefix and swallow the next
// parameter.
func TestSubscribePriorityIsUint8(t *testing.T) {
	m, err := DecodeSubscribe(subscribeWith(0x02, 0x20, 0xff, 0x01, 0x05))
	require.NoError(t, err)
	assert.Equal(t, uint8(255), m.Params.SubscriberPriority)
	assert.Equal(t, FilterNextObject, m.Params.LocationFilter.Type)
}

func TestSubscribeDecodeErrors(t *testing.T) {
	_, err := DecodeSubscribe([]byte{0x01, 0x01, 0x03, 'b', 'b', 'b', 0x00, 0x00}) // empty Track Name
	requireCode(t, err, ErrCodeProtocolViolation)
	_, err = DecodeSubscribe(append(subscribeBody, 0x00)) // a trailing byte
	requireCode(t, err, ErrCodeMalformedMessage)
	_, err = DecodeSubscribe(subscribeBody[:len(subscribeBody)-1])
	requireCode(t, err, ErrCodeMalformedMessage)
}

func TestSubscribeEncodeErrors(t *testing.T) {
	_, err := (&Subscribe{Track: FullTrackName{Namespace: bbbVideo.Namespace}}).AppendBody(nil)
	assert.Error(t, err, "empty Track Name")
	_, err = (&Subscribe{Track: bbbVideo, Params: SubscriptionParams{HasTrackNamespacePrefix: true}}).AppendBody(nil)
	assert.Error(t, err, "TRACK_NAMESPACE_PREFIX isn't a SUBSCRIBE parameter")
}

func TestSubscribeOKEncoding(t *testing.T) {
	in := &SubscribeOK{TrackAlias: 7, LargestObject: Location{5, 2}, HasLargestObject: true}
	encoded, err := in.AppendBody(nil)
	require.NoError(t, err)
	assert.Equal(t, []byte{
		0x07,             // Track Alias 7
		0x01,             // 1 parameter
		0x09, 0x05, 0x02, // LARGEST_OBJECT {5,2}
	}, encoded, "no Track Properties: nothing follows")
	out, err := DecodeSubscribeOK(encoded)
	require.NoError(t, err)
	assert.Equal(t, uint64(7), out.TrackAlias)
	assert.Equal(t, Location{5, 2}, out.LargestObject)
	assert.False(t, out.HasExpires)
	assert.Empty(t, out.TrackProperties)
}

func TestSubscribeOKTrackProperties(t *testing.T) {
	properties, err := AppendKeyValues(nil, KeyValues{{Type: 0x04, Value: 2000}, {Type: 0x0D, Bytes: []byte("avcC")}})
	require.NoError(t, err)
	in := &SubscribeOK{TrackAlias: 1, Expires: 30000, HasExpires: true, TrackProperties: properties}
	encoded, err := in.AppendBody(nil)
	require.NoError(t, err)
	out, err := DecodeSubscribeOK(encoded)
	require.NoError(t, err)
	assert.Equal(t, in, out)
}

func TestSubscribeOKDecodeErrors(t *testing.T) {
	_, err := DecodeSubscribeOK([]byte{0x01, 0x01, 0x20, 0x40}) // SUBSCRIBER_PRIORITY
	requireCode(t, err, ErrCodeInvalidParameter)
	_, err = DecodeSubscribeOK([]byte{0x01, 0x00, 0x01, 0x05, 'a'}) // property length 5, 1 byte
	requireCode(t, err, ErrCodeMalformedMessage)
	_, err = DecodeSubscribeOK(nil)
	requireCode(t, err, ErrCodeMalformedMessage)
	_, err = (&SubscribeOK{TrackProperties: []byte{0x01, 0x05}}).AppendBody(nil)
	assert.Error(t, err)
}

// FuzzSubscribe: whatever decodes re-encodes to bytes that decode and
// re-encode to the same bytes.
func FuzzSubscribe(f *testing.F) {
	f.Add(subscribeBody)
	full, err := (&Subscribe{RequestID: 3, Track: bbbVideo, Params: allSubscribeParams()}).AppendBody(nil)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(full)
	f.Fuzz(func(t *testing.T, body []byte) {
		first, err := DecodeSubscribe(body)
		if err != nil {
			return
		}
		encoded, err := first.AppendBody(nil)
		require.NoError(t, err)
		second, err := DecodeSubscribe(encoded)
		require.NoError(t, err)
		again, err := second.AppendBody(nil)
		require.NoError(t, err)
		assert.Equal(t, encoded, again)
	})
}
