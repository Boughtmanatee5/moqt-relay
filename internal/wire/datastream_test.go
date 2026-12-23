package wire

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIsSubgroupType(t *testing.T) {
	for streamType := range uint64(0x100) {
		want := streamType < 0x80 && streamType&0x10 != 0 // 0b0XX1XXXX
		assert.Equal(t, want, IsSubgroupType(streamType), "%#x", streamType)
	}
	assert.False(t, IsSubgroupType(StreamTypeFetchHeader))
	assert.False(t, IsSubgroupType(StreamTypePadding))
	assert.False(t, IsSubgroupType(MsgSetup))
}

func TestIsDataStreamType(t *testing.T) {
	for _, streamType := range []uint64{StreamTypeFetchHeader, StreamTypePadding, 0x10, 0x1F, 0x7F} {
		assert.True(t, IsDataStreamType(streamType), "%#x", streamType)
	}
	for _, streamType := range []uint64{MsgSetup, 0x00, 0x0F, 0x80, DatagramTypePadding} {
		assert.False(t, IsDataStreamType(streamType), "%#x", streamType)
	}
}

func TestObjectStatus(t *testing.T) {
	for _, status := range []ObjectStatus{StatusNormal, StatusEndOfGroup, StatusEndOfTrack} {
		assert.True(t, status.Valid(), "%v", status)
	}
	for _, status := range []ObjectStatus{0x1, 0x2, 0x5, 0x7F} {
		assert.False(t, status.Valid(), "%v", status)
	}
	assert.Equal(t, "EndOfGroup", StatusEndOfGroup.String())
	assert.Equal(t, "ObjectStatus(0x1)", ObjectStatus(1).String())
}

func TestCheckObject(t *testing.T) {
	assert.NoError(t, checkObject(StatusNormal, true, true))
	assert.NoError(t, checkObject(StatusNormal, false, false), "an empty Normal object")
	assert.NoError(t, checkObject(StatusEndOfGroup, false, false))
	requireCode(t, checkObject(0x1, false, false), ErrCodeInvalidObjectStatus)
	requireCode(t, checkObject(StatusEndOfTrack, true, false), ErrCodeInvalidObjectStatus)
	requireCode(t, checkObject(StatusEndOfGroup, false, true), ErrCodeInvalidObjectStatus)
}

func TestObjectLimitsDefaults(t *testing.T) {
	limits := ObjectLimits{}.withDefaults()
	assert.Equal(t, uint64(DefaultMaxObjectPayload), limits.MaxPayload)
	assert.Equal(t, uint64(DefaultMaxObjectProperties), limits.MaxProperties)
	custom := ObjectLimits{MaxPayload: 10, MaxProperties: 5}.withDefaults()
	assert.Equal(t, ObjectLimits{MaxPayload: 10, MaxProperties: 5}, custom)
}
