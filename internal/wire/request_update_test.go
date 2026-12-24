package wire

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRequestUpdateRoundTrip(t *testing.T) {
	in := &RequestUpdate{RequestID: 5, Params: SubscriptionParams{
		Paused: false, HasPaused: true,
		SubscriberPriority: 10, HasSubscriberPriority: true,
		ObjectDeliveryTimeout: 300, HasObjectDeliveryTimeout: true,
		LocationFilter: LocationFilter{Type: FilterNextObject}, HasLocationFilter: true,
		Fill: &SubscriptionParams{LocationFilter: LocationFilter{Type: FilterRelativeStart, StartGroup: 1}, HasLocationFilter: true},
	}}
	encoded, err := in.AppendBody(nil)
	require.NoError(t, err)
	out, err := DecodeRequestUpdate(encoded)
	require.NoError(t, err)
	assert.Equal(t, in, out)
	assert.NoError(t, out.Validate(MsgSubscribe))
}

func TestRequestUpdateDecodeErrors(t *testing.T) {
	_, err := DecodeRequestUpdate([]byte{0x05, 0x01, 0x22, 0x01}) // GROUP_ORDER can't change
	requireCode(t, err, ErrCodeInvalidParameter)
	_, err = DecodeRequestUpdate([]byte{0x05, 0x01, 0x04, 0x00}) // RENDEZVOUS_TIMEOUT: SUBSCRIBE only
	requireCode(t, err, ErrCodeInvalidParameter)
	_, err = DecodeRequestUpdate([]byte{0x05, 0x01, 0x35, 0x01}) // INCLUDE_PROPERTIES: SUBSCRIBE only
	requireCode(t, err, ErrCodeInvalidParameter)
	_, err = (&RequestUpdate{Params: SubscriptionParams{GroupOrder: GroupOrderAscending}}).AppendBody(nil)
	assert.Error(t, err)
}

func TestRequestUpdateValidate(t *testing.T) {
	priority := SubscriptionParams{SubscriberPriority: 1, HasSubscriberPriority: true}
	paused := SubscriptionParams{Paused: true, HasPaused: true}
	token := SubscriptionParams{AuthTokens: [][]byte{{0x03}}}
	prefix := SubscriptionParams{TrackNamespacePrefix: Namespace{[]byte("bbb")}, HasTrackNamespacePrefix: true}
	trackFilter := SubscriptionParams{RangeFilters: []RangeFilter{{Type: ParamTrackPropertyFilter, Value: []byte{0x00}}}}

	tests := []struct {
		name    string
		request uint64
		params  SubscriptionParams
		code    SessionErrorCode // 0: valid
	}{
		{"subscription: priority", MsgSubscribe, priority, 0},
		{"subscription: paused", MsgSubscribe, paused, 0},
		{"PUBLISH subscription: paused", MsgPublish, paused, 0},
		{"subscription: namespace prefix", MsgSubscribe, prefix, ErrCodeInvalidParameter},
		{"FETCH: priority", MsgFetch, priority, 0},
		{"FETCH: paused", MsgFetch, paused, ErrCodeInvalidParameter},
		{"PUBLISH_NAMESPACE: token", MsgPublishNamespace, token, 0},
		{"PUBLISH_NAMESPACE: priority", MsgPublishNamespace, priority, ErrCodeInvalidParameter},
		{"SUBSCRIBE_NAMESPACE: prefix", MsgSubscribeNamespace, prefix, 0},
		{"SUBSCRIBE_TRACKS: track property filter", MsgSubscribeTracks, trackFilter, 0},
		{"subscription: track property filter", MsgSubscribe, trackFilter, ErrCodeInvalidParameter},
		{"TRACK_STATUS can't be updated", MsgTrackStatus, SubscriptionParams{}, ErrCodeUnexpectedMessage},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := (&RequestUpdate{Params: tc.params}).Validate(tc.request)
			if tc.code == 0 {
				assert.NoError(t, err)
				return
			}
			requireCode(t, err, tc.code)
		})
	}
}

func FuzzRequestUpdate(f *testing.F) {
	f.Add([]byte{0x05, 0x02, 0x11, 0x01, 0x0F, 0x10})
	f.Add([]byte{0x05, 0x01, 0x34, 0x01, 0x03, 'b', 'b', 'b'})
	f.Fuzz(func(t *testing.T, body []byte) {
		first, err := DecodeRequestUpdate(body)
		if err != nil {
			return
		}
		encoded, err := first.AppendBody(nil)
		require.NoError(t, err)
		second, err := DecodeRequestUpdate(encoded)
		require.NoError(t, err)
		again, err := second.AppendBody(nil)
		require.NoError(t, err)
		assert.Equal(t, encoded, again)
	})
}
