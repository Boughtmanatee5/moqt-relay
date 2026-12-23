package track

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// encodeProperties encodes pairs, which must be in ascending Type order.
func encodeProperties(t *testing.T, pairs ...wire.KeyValue) []byte {
	t.Helper()
	encoded, err := wire.AppendKeyValues(nil, pairs)
	require.NoError(t, err)
	return encoded
}

// immutableProperties returns an Immutable Properties pair containing inner.
func immutableProperties(t *testing.T, inner ...wire.KeyValue) wire.KeyValue {
	t.Helper()
	return wire.KeyValue{Type: wire.PropImmutableProperties, Bytes: encodeProperties(t, inner...)}
}

func TestParsePropertiesFindsBothLists(t *testing.T) {
	groupGap := wire.KeyValue{Type: wire.PropPriorGroupIDGap, Value: 2}
	objectGap := wire.KeyValue{Type: wire.PropPriorObjectIDGap, Value: 3}
	container := immutableProperties(t, groupGap)

	parsed, err := parseProperties(encodeProperties(t, container, objectGap), scopeObject)
	require.NoError(t, err)
	require.NotNil(t, parsed.priorGroupGap, "found inside Immutable Properties (T§10.7)")
	assert.Equal(t, uint64(2), *parsed.priorGroupGap)
	require.NotNil(t, parsed.priorObjectGap, "found in the mutable list")
	assert.Equal(t, uint64(3), *parsed.priorObjectGap)
	assert.True(t, parsed.hasImmutable)
	assert.Equal(t, container.Bytes, parsed.immutable)

	trackParsed, err := parseProperties(encodeProperties(t,
		immutableProperties(t, wire.KeyValue{Type: wire.PropMaxCacheDuration, Value: 5000})), scopeTrack)
	require.NoError(t, err)
	require.NotNil(t, trackParsed.maxCacheDuration)
	assert.Equal(t, uint64(5000), *trackParsed.maxCacheDuration)
}

// The delivery timeouts are both Track and Object Properties (T§10.1, T§10.2).
func TestParseDeliveryTimeouts(t *testing.T) {
	encoded := encodeProperties(t,
		wire.KeyValue{Type: wire.PropObjectDeliveryTimeout, Value: 100},
		immutableProperties(t, wire.KeyValue{Type: wire.PropSubgroupDeliveryTimeout, Value: 200}))
	for _, scope := range []propertyScope{scopeTrack, scopeObject} {
		parsed, err := parseProperties(encoded, scope)
		require.NoError(t, err, "%v", scope)
		require.NotNil(t, parsed.objectTimeout)
		require.NotNil(t, parsed.subgroupTimeout)
		assert.Equal(t, uint64(100), *parsed.objectTimeout)
		assert.Equal(t, uint64(200), *parsed.subgroupTimeout)
	}
	twice := encodeProperties(t, wire.KeyValue{Type: wire.PropObjectDeliveryTimeout, Value: 1},
		immutableProperties(t, wire.KeyValue{Type: wire.PropObjectDeliveryTimeout, Value: 2}))
	_, err := parseProperties(twice, scopeObject)
	assert.ErrorIs(t, err, ErrMalformedTrack, "twice, counting Immutable Properties")
}

func TestParsePropertiesIgnoresUnknown(t *testing.T) {
	parsed, err := parseProperties(encodeProperties(t,
		wire.KeyValue{Type: 0x10, Value: 64},
		wire.KeyValue{Type: 0x41, Bytes: []byte("opaque")}), scopeObject)
	require.NoError(t, err)
	assert.Equal(t, parsedProperties{}, parsed)

	empty, err := parseProperties(nil, scopeTrack)
	require.NoError(t, err)
	assert.Equal(t, parsedProperties{}, empty)
}

func TestParsePropertiesMalformed(t *testing.T) {
	groupGap := wire.KeyValue{Type: wire.PropPriorGroupIDGap, Value: 2}
	maxCache := wire.KeyValue{Type: wire.PropMaxCacheDuration, Value: 5000}
	tests := []struct {
		name    string
		encoded func(t *testing.T) []byte
		scope   propertyScope
	}{
		{"repeated across the mutable list and Immutable Properties", func(t *testing.T) []byte {
			return encodeProperties(t, immutableProperties(t, groupGap), groupGap)
		}, scopeObject},
		{"Track-only property on an object", func(t *testing.T) []byte {
			return encodeProperties(t, maxCache)
		}, scopeObject},
		{"Object-only property on a track", func(t *testing.T) []byte {
			return encodeProperties(t, groupGap)
		}, scopeTrack},
		{"wrong scope inside Immutable Properties", func(t *testing.T) []byte {
			return encodeProperties(t, immutableProperties(t, maxCache))
		}, scopeObject},
		{"Immutable Properties nested", func(t *testing.T) []byte {
			inner := immutableProperties(t)
			return encodeProperties(t, wire.KeyValue{Type: wire.PropImmutableProperties, Bytes: encodeProperties(t, inner)})
		}, scopeObject},
		{"Immutable Properties contents undecodable", func(t *testing.T) []byte {
			return encodeProperties(t, wire.KeyValue{Type: wire.PropImmutableProperties, Bytes: []byte{0x3C}})
		}, scopeObject},
		{"Immutable Properties twice", func(t *testing.T) []byte {
			return []byte{0x0B, 0x00, 0x00, 0x00} // 0x0B empty, then delta 0 (0x0B again) empty
		}, scopeObject},
		{"undecodable list", func(t *testing.T) []byte { return []byte{0x3C} }, scopeObject},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseProperties(tc.encoded(t), tc.scope)
			assert.ErrorIs(t, err, ErrMalformedTrack)
		})
	}
}
