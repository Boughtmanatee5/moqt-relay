package relay

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

func TestFills(t *testing.T) {
	fills := NewFills()
	fill := newFill(wire.GroupOrderAscending)
	require.NoError(t, fills.Register(4, fill))
	assert.Error(t, fills.Register(4, newFill(wire.GroupOrderAscending)), "one fill per request")
	found, ok := fills.Lookup(4)
	require.True(t, ok)
	assert.Same(t, fill, found)
	fills.Unregister(4)
	_, ok = fills.Lookup(4)
	assert.False(t, ok)
}

func TestFillQueue(t *testing.T) {
	fill := newFill(wire.GroupOrderAscending)
	assert.True(t, fill.claim())
	assert.False(t, fill.claim(), "one stream per fill")

	next := make(chan FillEntry, 1)
	go func() {
		entry, err := fill.Next(t.Context())
		if err == nil {
			next <- entry
		}
	}()
	time.Sleep(10 * time.Millisecond) // Next is waiting
	fill.push(FillEntry{FetchEntry: objectEntry(1, 0)})
	select {
	case entry := <-next:
		assert.Equal(t, loc(1, 0), entry.Location)
	case <-time.After(time.Second):
		t.Fatal("Next didn't wake")
	}

	fill.push(FillEntry{FetchEntry: objectEntry(1, 1)})
	fill.finish(io.EOF)
	fill.finish(context.Canceled) // only the first counts
	entry, err := fill.Next(t.Context())
	require.NoError(t, err, "entries before the end are still returned")
	assert.Equal(t, loc(1, 1), entry.Location)
	_, err = fill.Next(t.Context())
	assert.ErrorIs(t, err, io.EOF)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = newFill(wire.GroupOrderAscending).Next(ctx)
	assert.ErrorIs(t, err, context.Canceled)
}
