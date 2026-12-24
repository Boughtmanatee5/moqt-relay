package wire

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// subscribeWith returns a SUBSCRIBE body for bbb/video, Request ID 1, with
// the given encoded parameters (count included).
func subscribeWith(params ...byte) []byte {
	body := []byte{
		0x01,                      // Request ID 1
		0x01, 0x03, 'b', 'b', 'b', // Track Namespace: 1 field, "bbb"
		0x05, 'v', 'i', 'd', 'e', 'o', // Track Name
	}
	return append(body, params...)
}

// roundTripParams encodes params for set and decodes them again.
func roundTripParams(t *testing.T, params SubscriptionParams, set paramSet) SubscriptionParams {
	t.Helper()
	encoded, err := appendParams(nil, &params, set)
	require.NoError(t, err)
	decoder := NewDecoder(encoded)
	decoded := decodeParams(decoder, set)
	require.NoError(t, decoder.Finish())
	return decoded
}

func TestLocationFilterRoundTrip(t *testing.T) {
	everything := LocationFilter{StartGroup: 7, StartObject: 3, EndGroupDelta: 2, EndObject: 9}
	tests := []struct {
		filterType FilterType
		want       LocationFilter // only the fields the type carries survive
		size       int            // encoded bytes: the type and its fields
	}{
		{FilterNone, LocationFilter{}, 1},
		{FilterRelativeStart, LocationFilter{StartGroup: 7}, 2},
		{FilterAbsoluteStart, LocationFilter{StartGroup: 7, StartObject: 3}, 3},
		{FilterAbsoluteStartGroupEnd, LocationFilter{StartGroup: 7, StartObject: 3, EndGroupDelta: 2}, 4},
		{FilterAbsoluteRange, everything, 5},
		{FilterNextObject, LocationFilter{}, 1},
	}
	for _, tc := range tests {
		t.Run(tc.filterType.String(), func(t *testing.T) {
			filter := everything
			filter.Type = tc.filterType
			encoded, err := appendLocationFilter(nil, filter)
			require.NoError(t, err)
			assert.Len(t, encoded, tc.size)

			decoded := roundTripParams(t, SubscriptionParams{LocationFilter: filter, HasLocationFilter: true}, subscribeParams)
			require.True(t, decoded.HasLocationFilter)
			want := tc.want
			want.Type = tc.filterType
			assert.Equal(t, want, decoded.LocationFilter)
		})
	}
}

func TestLocationFilterErrors(t *testing.T) {
	_, err := DecodeSubscribe(subscribeWith(0x01, 0x21, 0x06)) // type 6
	requireCode(t, err, ErrCodeInvalidParameter)

	overflow := append([]byte{0x01, 0x21, 0x03}, AppendVarint(nil, math.MaxUint64)...)
	overflow = append(overflow, 0x00, 0x01) // StartObject 0, EndGroupDelta 1
	_, err = DecodeSubscribe(subscribeWith(overflow...))
	requireCode(t, err, ErrCodeDeltaEncodingOverflow)

	_, err = appendLocationFilter(nil, LocationFilter{Type: 6})
	assert.Error(t, err)
	_, err = appendLocationFilter(nil, LocationFilter{Type: FilterAbsoluteRange, StartGroup: math.MaxUint64, EndGroupDelta: 1})
	assert.Error(t, err)
}

// allSubscribeParams sets every parameter SUBSCRIBE may carry.
func allSubscribeParams() SubscriptionParams {
	return SubscriptionParams{
		ObjectDeliveryTimeout: 500, HasObjectDeliveryTimeout: true,
		SubgroupDeliveryTimeout: 2000, HasSubgroupDeliveryTimeout: true,
		AuthTokens:        [][]byte{{0x03, 0x01, 'a'}, {0x03, 0x01, 'b'}},
		RendezvousTimeout: 100, HasRendezvousTimeout: true,
		Paused: true, HasPaused: true,
		SubscriberPriority: 64, HasSubscriberPriority: true,
		LocationFilter: LocationFilter{Type: FilterAbsoluteStart, StartGroup: 4, StartObject: 1}, HasLocationFilter: true,
		GroupOrder: GroupOrderDescending,
		Fill: &SubscriptionParams{
			FillTimeout: 0, HasFillTimeout: true,
			SubscriberPriority: 1, HasSubscriberPriority: true,
			LocationFilter: LocationFilter{Type: FilterRelativeStart, StartGroup: 1}, HasLocationFilter: true,
			GroupOrder: GroupOrderAscending,
		},
		RangeFilters: []RangeFilter{
			{Type: ParamSubgroupFilter, Value: []byte{0x00, 0x01, 0x00}},
			{Type: ParamSubgroupFilter, Value: []byte{0x01, 0x05, 0x00}}, // another SetID: may repeat
			{Type: ParamPriorityFilter, Value: []byte{0x00, 0x00, 0x7F}},
		},
		NewGroupRequest: 9, HasNewGroupRequest: true,
		IncludeProperties: false, HasIncludeProperties: true,
	}
}

func TestSubscriptionParamsRoundTrip(t *testing.T) {
	params := allSubscribeParams()
	assert.Equal(t, params, roundTripParams(t, params, subscribeParams))
	assert.Equal(t, SubscriptionParams{}, roundTripParams(t, SubscriptionParams{}, subscribeParams))
}

func TestSubscriptionParamsOrder(t *testing.T) {
	// Range filters out of order are sorted: types must ascend (T§9.19).
	params := SubscriptionParams{RangeFilters: []RangeFilter{
		{Type: ParamPriorityFilter, Value: []byte{0x00}},
		{Type: ParamSubgroupFilter, Value: []byte{0x00}},
	}, SubscriberPriority: 3, HasSubscriberPriority: true}
	encoded, err := appendParams(nil, &params, subscribeParams)
	require.NoError(t, err)
	assert.Equal(t, []byte{
		0x03,       // 3 parameters
		0x20, 0x03, // SUBSCRIBER_PRIORITY 3
		0x05, 0x01, 0x00, // delta 5 -> SUBGROUP_FILTER, length 1
		0x02, 0x01, 0x00, // delta 2 -> PRIORITY_FILTER, length 1
	}, encoded)
}

// FILL_PARAMETERS nest their own parameters, whose type deltas restart at 0.
func TestFillParametersEncoding(t *testing.T) {
	params := SubscriptionParams{Fill: &SubscriptionParams{SubscriberPriority: 5, HasSubscriberPriority: true, LocationFilter: LocationFilter{Type: FilterRelativeStart, StartGroup: 1}, HasLocationFilter: true}}
	encoded, err := appendParams(nil, &params, subscribeParams)
	require.NoError(t, err)
	assert.Equal(t, []byte{
		0x01,       // 1 parameter
		0x23,       // FILL_PARAMETERS
		0x02,       // 2 nested parameters
		0x20, 0x05, // SUBSCRIBER_PRIORITY 5 (delta from 0)
		0x01, 0x01, 0x01, // delta 1 -> LOCATION_FILTER, Relative Start, StartGroup 1
	}, encoded)
}

func TestSubscriptionParamsDecodeErrors(t *testing.T) {
	tests := []struct {
		name   string
		params []byte
		code   SessionErrorCode
	}{
		{"unknown parameter", []byte{0x01, 0x07, 0x00}, ErrCodeInvalidParameter},
		{"LARGEST_OBJECT isn't a SUBSCRIBE parameter", []byte{0x01, 0x09, 0x01, 0x00}, ErrCodeInvalidParameter},
		{"FILL_TIMEOUT only inside FILL_PARAMETERS", []byte{0x01, 0x0A, 0x00}, ErrCodeInvalidParameter},
		{"FILL_PARAMETERS can't nest", []byte{0x01, 0x23, 0x01, 0x23, 0x00}, ErrCodeInvalidParameter},
		{"repeated SUBSCRIBER_PRIORITY", []byte{0x02, 0x20, 0x01, 0x00, 0x02}, ErrCodeInvalidParameter},
		{"PAUSED 2", []byte{0x01, 0x11, 0x02}, ErrCodeInvalidParameter},
		{"GROUP_ORDER 3", []byte{0x01, 0x22, 0x03}, ErrCodeInvalidParameter},
		{"GROUP_ORDER 0", []byte{0x01, 0x22, 0x00}, ErrCodeInvalidParameter},
		{"INCLUDE_PROPERTIES 2", []byte{0x01, 0x35, 0x02}, ErrCodeInvalidParameter},
		{"truncated value", []byte{0x01, 0x20}, ErrCodeMalformedMessage},
		{"truncated range filter", []byte{0x01, 0x25, 0x05, 0x00}, ErrCodeMalformedMessage},
		{"fewer parameters than counted", []byte{0x02, 0x20, 0x01}, ErrCodeMalformedMessage},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeSubscribe(subscribeWith(tc.params...))
			requireCode(t, err, tc.code)
		})
	}
}

func TestSubscriptionParamsRepeats(t *testing.T) {
	m, err := DecodeSubscribe(subscribeWith(0x02, 0x03, 0x01, 'a', 0x00, 0x01, 'b')) // two AUTHORIZATION_TOKENs
	require.NoError(t, err)
	assert.Equal(t, [][]byte{{'a'}, {'b'}}, m.Params.AuthTokens)

	_, err = appendParams(nil, &SubscriptionParams{RangeFilters: []RangeFilter{{Type: ParamSubgroupFilter}, {Type: ParamSubgroupFilter}}}, subscribeParams)
	assert.NoError(t, err, "range filters may repeat")
}

func TestSubscriptionParamsEncodeErrors(t *testing.T) {
	_, err := appendParams(nil, &SubscriptionParams{GroupOrder: 3}, subscribeParams)
	assert.Error(t, err)
	_, err = appendParams(nil, &SubscriptionParams{HasFillTimeout: true}, subscribeParams)
	assert.Error(t, err, "FILL_TIMEOUT outside FILL_PARAMETERS")
	_, err = appendParams(nil, &SubscriptionParams{Fill: &SubscriptionParams{HasPaused: true}}, subscribeParams)
	assert.Error(t, err, "PAUSED inside FILL_PARAMETERS")
	_, err = appendParams(nil, &SubscriptionParams{RangeFilters: []RangeFilter{{Type: ParamTrackPropertyFilter}}}, subscribeParams)
	assert.Error(t, err, "TRACK_PROPERTY_FILTER isn't a SUBSCRIBE parameter")
}
