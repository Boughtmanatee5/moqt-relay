package wire

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every parameter FETCH allows survives a round trip.
func TestFetchRoundTrip(t *testing.T) {
	in := &Fetch{RequestID: 6, Track: bbbVideo, Params: SubscriptionParams{
		AuthTokens:  [][]byte{{0x01, 0x02}},
		FillTimeout: 1500, HasFillTimeout: true,
		SubscriberPriority: 7, HasSubscriberPriority: true,
		LocationFilter: LocationFilter{Type: FilterAbsoluteRange, StartGroup: 10, StartObject: 2, EndGroupDelta: 3, EndObject: 9}, HasLocationFilter: true,
		GroupOrder:        GroupOrderDescending,
		RangeFilters:      []RangeFilter{{Type: ParamSubgroupFilter, Value: []byte{0x00, 0x01, 0x00, 0x05}}},
		IncludeProperties: true, HasIncludeProperties: true,
	}}
	encoded, err := in.AppendBody(nil)
	require.NoError(t, err)
	out, err := DecodeFetch(encoded)
	require.NoError(t, err)
	assert.Equal(t, in.RequestID, out.RequestID)
	assert.True(t, out.Track.Equal(in.Track))
	assert.Equal(t, in.Params, out.Params)
}

// The minimal FETCH, byte for byte: no parameters, so the whole track.
func TestFetchBytes(t *testing.T) {
	encoded, err := (&Fetch{RequestID: 2, Track: bbbVideo}).AppendBody(nil)
	require.NoError(t, err)
	assert.Equal(t, []byte{0x02, 0x01, 0x03, 'b', 'b', 'b', 0x05, 'v', 'i', 'd', 'e', 'o', 0x00}, encoded)
	assert.Equal(t, MsgFetch, (&Fetch{}).Type())
}

func TestFetchParamsRestricted(t *testing.T) {
	for _, params := range []SubscriptionParams{
		{Paused: true, HasPaused: true},
		{ObjectDeliveryTimeout: 100, HasObjectDeliveryTimeout: true},
		{RendezvousTimeout: 100, HasRendezvousTimeout: true},
		{Fill: &SubscriptionParams{}},
		{NewGroupRequest: 1, HasNewGroupRequest: true},
	} {
		_, err := (&Fetch{Track: bbbVideo, Params: params}).AppendBody(nil)
		assert.Error(t, err, "%+v", params)

		// The same parameter arriving in a FETCH closes the session.
		subscribe, err := (&Subscribe{Track: bbbVideo, Params: params}).AppendBody(nil)
		if err != nil {
			continue // not a SUBSCRIBE parameter either
		}
		_, err = DecodeFetch(subscribe)
		requireCode(t, err, ErrCodeInvalidParameter)
	}
}

func TestFetchDecodeErrors(t *testing.T) {
	_, err := DecodeFetch([]byte{0x01, 0x01, 0x03, 'b', 'b', 'b', 0x00, 0x00}) // empty Track Name
	requireCode(t, err, ErrCodeProtocolViolation)
	body := []byte{0x02, 0x01, 0x03, 'b', 'b', 'b', 0x05, 'v', 'i', 'd', 'e', 'o', 0x00}
	_, err = DecodeFetch(append(body, 0x00))
	requireCode(t, err, ErrCodeMalformedMessage)
	_, err = DecodeFetch(body[:len(body)-1])
	requireCode(t, err, ErrCodeMalformedMessage)
}
