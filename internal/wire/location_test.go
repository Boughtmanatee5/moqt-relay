package wire

import (
	"bytes"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLocationEncoding(t *testing.T) {
	tests := []struct {
		name string
		l    Location
		wire []byte
	}{
		{"zero", Location{0, 0}, []byte{0x00, 0x00}},
		{"small", Location{5, 37}, []byte{0x05, 0x25}},
		{"2-byte group", Location{15293, 1}, []byte{0xbb, 0xbd, 0x01}},
		{"max", Location{math.MaxUint64, math.MaxUint64},
			append(bytes.Repeat([]byte{0xff}, 9), bytes.Repeat([]byte{0xff}, 9)...)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.wire, AppendLocation(nil, tc.l))
			d := NewDecoder(tc.wire)
			assert.Equal(t, tc.l, d.Location())
			require.NoError(t, d.Finish())
		})
	}
}

func TestLocationCompare(t *testing.T) {
	tests := []struct {
		a, b Location
		want int
	}{
		{Location{1, 0}, Location{1, 0}, 0},
		{Location{1, 5}, Location{2, 0}, -1}, // group first, regardless of object
		{Location{2, 0}, Location{1, 99}, 1},
		{Location{3, 1}, Location{3, 2}, -1}, // same group: object decides
		{Location{3, 2}, Location{3, 1}, 1},
		{Location{0, 0}, Location{math.MaxUint64, math.MaxUint64}, -1},
	}
	for _, tc := range tests {
		assert.Equal(t, tc.want, tc.a.Compare(tc.b), "%s vs %s", tc.a, tc.b)
		assert.Equal(t, -tc.want, tc.b.Compare(tc.a), "antisymmetric: %s vs %s", tc.b, tc.a)
		assert.Equal(t, tc.want < 0, tc.a.Less(tc.b))
	}
}

func TestLocationSortAndSearch(t *testing.T) {
	locs := []Location{{2, 1}, {1, 9}, {2, 0}, {0, 3}, {1, 0}}
	slices.SortFunc(locs, Location.Compare)
	assert.Equal(t, []Location{{0, 3}, {1, 0}, {1, 9}, {2, 0}, {2, 1}}, locs)

	i, found := slices.BinarySearchFunc(locs, Location{1, 9}, Location.Compare)
	assert.True(t, found)
	assert.Equal(t, 2, i)
	i, found = slices.BinarySearchFunc(locs, Location{1, 5}, Location.Compare)
	assert.False(t, found)
	assert.Equal(t, 2, i, "insertion point")
}

func TestLocationString(t *testing.T) {
	assert.Equal(t, "{42,7}", Location{42, 7}.String())
}

func FuzzLocation(f *testing.F) {
	f.Add([]byte{0x05, 0x25})
	f.Add([]byte{0x80, 0x05, 0xc0, 0x00, 0x25}) // non-minimal
	f.Fuzz(func(t *testing.T, in []byte) {
		d := NewDecoder(in)
		l := d.Location() // must never panic
		if d.Err() != nil {
			return
		}
		d2 := NewDecoder(AppendLocation(nil, l))
		assert.Equal(t, l, d2.Location())
		require.NoError(t, d2.Finish())
	})
}
