package relay

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

func TestResolveFilter(t *testing.T) {
	largest := wire.Location{Group: 10, Object: 4} // Next Object {10,5}, Next Group {11,0}
	endOf := func(group, object uint64) *wire.Location { return &wire.Location{Group: group, Object: object} }
	tests := []struct {
		name       string
		filter     wire.LocationFilter
		largest    wire.Location
		hasLargest bool
		start      wire.Location
		end        *wire.Location
	}{
		{"none: Next Object", wire.LocationFilter{Type: wire.FilterNone}, largest, true, loc(10, 5), nil},
		{"Next Object", wire.LocationFilter{Type: wire.FilterNextObject}, largest, true, loc(10, 5), nil},
		{"empty track: {0,0}", wire.LocationFilter{Type: wire.FilterNextObject}, wire.Location{}, false, loc(0, 0), nil},
		{"Relative Start 0: Next Group", wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 0}, largest, true, loc(11, 0), nil},
		{"Relative Start 1: the current group, so Next Object", wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 1}, largest, true, loc(10, 5), nil},
		{"Relative Start beyond group 0", wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 50}, largest, true, loc(10, 5), nil},
		{"Relative Start on an empty track", wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 0}, wire.Location{}, false, loc(0, 0), nil},
		{"Relative Start 0 at the last Group ID", wire.LocationFilter{Type: wire.FilterRelativeStart}, loc(math.MaxUint64, 0), true, loc(math.MaxUint64, 1), nil},
		{"Absolute Start in the past", wire.LocationFilter{Type: wire.FilterAbsoluteStart, StartGroup: 3, StartObject: 2}, largest, true, loc(10, 5), nil},
		{"Absolute Start in the future", wire.LocationFilter{Type: wire.FilterAbsoluteStart, StartGroup: 12, StartObject: 2}, largest, true, loc(12, 2), nil},
		{"Absolute Start, Group End", wire.LocationFilter{Type: wire.FilterAbsoluteStartGroupEnd, StartGroup: 12, EndGroupDelta: 3}, largest, true,
			loc(12, 0), endOf(15, math.MaxUint64)},
		{"Absolute Range", wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: 12, StartObject: 1, EndGroupDelta: 0, EndObject: 7}, largest, true,
			loc(12, 1), endOf(12, 7)},
		{"Absolute Range entirely in the past", wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: 1, EndGroupDelta: 1, EndObject: 0}, largest, true,
			loc(10, 5), endOf(2, 0)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			start, end, err := resolveFilter(tc.filter, tc.largest, tc.hasLargest)
			require.NoError(t, err)
			assert.Equal(t, tc.start, start)
			assert.Equal(t, tc.end, end)
		})
	}

	_, _, err := resolveFilter(wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: 5, StartObject: 9, EndObject: 3}, largest, true)
	assert.ErrorIs(t, err, errInvalidRange, "ends before it starts")
}

func TestNextObject(t *testing.T) {
	assert.Equal(t, loc(0, 0), nextObject(wire.Location{}, false))
	assert.Equal(t, loc(3, 5), nextObject(loc(3, 4), true))
	assert.Equal(t, loc(4, 0), nextObject(loc(3, math.MaxUint64), true))
}

func TestResolveFill(t *testing.T) {
	largest := loc(10, 4)
	tests := []struct {
		name     string
		filter   wire.LocationFilter
		from, to wire.Location
		ok       bool
	}{
		{"none: the whole track", wire.LocationFilter{Type: wire.FilterNone}, loc(0, 0), largest, true},
		{"Next Object: empty", wire.LocationFilter{Type: wire.FilterNextObject}, wire.Location{}, wire.Location{}, false},
		{"Relative Start 0: empty", wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 0}, wire.Location{}, wire.Location{}, false},
		{"Relative Start 1: the current group", wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 1}, loc(10, 0), largest, true},
		{"Relative Start 3", wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 3}, loc(8, 0), largest, true},
		{"Relative Start beyond group 0", wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 50}, loc(0, 0), largest, true},
		{"Absolute Start", wire.LocationFilter{Type: wire.FilterAbsoluteStart, StartGroup: 4, StartObject: 2}, loc(4, 2), largest, true},
		{"Absolute Start after Largest: empty", wire.LocationFilter{Type: wire.FilterAbsoluteStart, StartGroup: 11}, wire.Location{}, wire.Location{}, false},
		{"Group End before Largest", wire.LocationFilter{Type: wire.FilterAbsoluteStartGroupEnd, StartGroup: 4, EndGroupDelta: 2}, loc(4, 0), loc(6, math.MaxUint64), true},
		{"Group End clamped to Largest", wire.LocationFilter{Type: wire.FilterAbsoluteStartGroupEnd, StartGroup: 9, EndGroupDelta: 5}, loc(9, 0), largest, true},
		{"Absolute Range", wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: 4, EndGroupDelta: 1, EndObject: 3}, loc(4, 0), loc(5, 3), true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			from, to, ok := resolveFill(tc.filter, largest, true)
			assert.Equal(t, tc.ok, ok)
			if tc.ok {
				assert.Equal(t, tc.from, from)
				assert.Equal(t, tc.to, to)
			}
		})
	}
	_, _, ok := resolveFill(wire.LocationFilter{Type: wire.FilterNone}, wire.Location{}, false)
	assert.False(t, ok, "an empty track")
}
