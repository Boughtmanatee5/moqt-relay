package loc

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Each flag's bit in the short form (RFC 9626 §3.1: S E I D B TID, S the
// most significant bit).
func TestFrameMarkingBits(t *testing.T) {
	for _, tc := range []struct {
		name    string
		marking FrameMarking
		want    byte
	}{
		{"none", FrameMarking{}, 0x00},
		{"start", FrameMarking{Start: true}, 0x80},
		{"end", FrameMarking{End: true}, 0x40},
		{"independent", FrameMarking{Independent: true}, 0x20},
		{"discardable", FrameMarking{Discardable: true}, 0x10},
		{"base layer sync", FrameMarking{BaseLayerSync: true}, 0x08},
		{"temporal ID", FrameMarking{TemporalID: 5}, 0x05},
		{"whole keyframe", FrameMarking{Start: true, End: true, Independent: true}, 0xE0},
		{"whole frame", FrameMarking{Start: true, End: true}, 0xC0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := tc.marking.encode()
			require.NoError(t, err)
			assert.Equal(t, []byte{tc.want}, encoded)
			parsed, err := parseFrameMarking(encoded)
			require.NoError(t, err)
			assert.Equal(t, tc.marking, parsed)
		})
	}
}

func TestFrameMarkingErrors(t *testing.T) {
	_, err := FrameMarking{TemporalID: 8}.encode()
	assert.Error(t, err)
	for _, value := range [][]byte{nil, {0xC0, 0x01}, {0xC0, 0x01, 0x02}} {
		_, err := parseFrameMarking(value)
		assert.Error(t, err, "%d bytes", len(value))
	}
}
