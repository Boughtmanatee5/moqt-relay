package session

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

func TestRequestIDs(t *testing.T) {
	tests := []struct {
		name         string
		peerIsClient bool
		ids          []uint64
		bad          uint64 // used after ids; must be INVALID_REQUEST_ID
	}{
		{"client: odd ID", true, nil, 1},
		{"server: even ID", false, nil, 0},
		{"client: reuse in order", true, []uint64{0, 2}, 2},
		{"client: reuse below floor", true, []uint64{0, 2, 4}, 0},
		{"client: reuse out of order", true, []uint64{4}, 4},
		{"server: reuse", false, []uint64{1, 5, 3}, 5},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := newRequestIDs(tc.peerIsClient)
			for _, id := range tc.ids {
				require.NoError(t, r.use(id), "id %d", id)
			}
			requireCode(t, r.use(tc.bad), wire.ErrCodeInvalidRequestID)
		})
	}
}

func TestRequestIDsOutOfOrderFillsGap(t *testing.T) {
	r := newRequestIDs(true)
	for _, id := range []uint64{4, 8, 2, 0} { // streams can arrive in any order
		require.NoError(t, r.use(id))
	}
	assert.Equal(t, uint64(6), r.floor, "0, 2 and 4 are contiguous; 6 is the gap")
	assert.Equal(t, map[uint64]struct{}{8: {}}, r.above)

	require.NoError(t, r.use(6))
	assert.Equal(t, uint64(10), r.floor)
	assert.Empty(t, r.above, "nothing kept once the gap fills")
}
