package wire

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTrackStatusRoundTrip(t *testing.T) {
	in := &TrackStatus{RequestID: 10, Track: bbbVideo, Params: SubscriptionParams{
		AuthTokens:        [][]byte{{0x01, 0x02}},
		IncludeProperties: false, HasIncludeProperties: true,
	}}
	encoded, err := in.AppendBody(nil)
	require.NoError(t, err)
	out, err := DecodeTrackStatus(encoded)
	require.NoError(t, err)
	assert.Equal(t, in.RequestID, out.RequestID)
	assert.True(t, out.Track.Equal(in.Track))
	assert.Equal(t, in.Params, out.Params)
}

// SUBSCRIBE's layout with type 0xD: Request ID, namespace, name, parameters.
func TestTrackStatusBytes(t *testing.T) {
	encoded, err := (&TrackStatus{RequestID: 4, Track: bbbVideo}).AppendBody(nil)
	require.NoError(t, err)
	assert.Equal(t, []byte{0x04, 0x01, 0x03, 'b', 'b', 'b', 0x05, 'v', 'i', 'd', 'e', 'o', 0x00}, encoded)
	assert.Equal(t, MsgTrackStatus, (&TrackStatus{}).Type())
}

// Delivery parameters aren't allowed: encoding refuses them, and receiving
// one closes the session.
func TestTrackStatusParamsRestricted(t *testing.T) {
	for _, params := range []SubscriptionParams{
		{SubscriberPriority: 1, HasSubscriberPriority: true},
		{LocationFilter: LocationFilter{Type: FilterNextObject}, HasLocationFilter: true},
		{GroupOrder: GroupOrderDescending},
		{Paused: true, HasPaused: true},
	} {
		_, err := (&TrackStatus{Track: bbbVideo, Params: params}).AppendBody(nil)
		assert.Error(t, err, "%+v", params)
		subscribe, err := (&Subscribe{Track: bbbVideo, Params: params}).AppendBody(nil)
		require.NoError(t, err)
		_, err = DecodeTrackStatus(subscribe)
		requireCode(t, err, ErrCodeInvalidParameter)
	}
}

func TestTrackStatusDecodeErrors(t *testing.T) {
	_, err := DecodeTrackStatus([]byte{0x01, 0x01, 0x03, 'b', 'b', 'b', 0x00, 0x00}) // empty Track Name
	requireCode(t, err, ErrCodeProtocolViolation)
	body := []byte{0x04, 0x01, 0x03, 'b', 'b', 'b', 0x05, 'v', 'i', 'd', 'e', 'o', 0x00}
	_, err = DecodeTrackStatus(append(body, 0x00))
	requireCode(t, err, ErrCodeMalformedMessage)
	_, err = DecodeTrackStatus(body[:len(body)-1])
	requireCode(t, err, ErrCodeMalformedMessage)
}
