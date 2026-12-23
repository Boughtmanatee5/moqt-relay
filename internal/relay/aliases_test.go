package relay

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/track"
)

func TestAliasesRegisterLookup(t *testing.T) {
	aliases := NewAliases()
	cached := newTrack(t, track.Config{})

	_, ok := aliases.Lookup(testAlias)
	assert.False(t, ok)

	require.NoError(t, aliases.Register(testAlias, cached))
	found, ok := aliases.Lookup(testAlias)
	require.True(t, ok)
	assert.Same(t, cached, found)

	assert.Error(t, aliases.Register(testAlias, newTrack(t, track.Config{})), "an alias in use")

	aliases.Unregister(testAlias)
	_, ok = aliases.Lookup(testAlias)
	assert.False(t, ok)
	assert.NoError(t, aliases.Register(testAlias, cached), "free again after Unregister")
}

func TestAliasesWait(t *testing.T) {
	t.Run("already registered", func(t *testing.T) {
		aliases := NewAliases()
		cached := newTrack(t, track.Config{})
		require.NoError(t, aliases.Register(testAlias, cached))
		found, err := aliases.Wait(t.Context(), testAlias)
		require.NoError(t, err)
		assert.Same(t, cached, found)
	})

	t.Run("registered later", func(t *testing.T) {
		aliases := NewAliases()
		cached := newTrack(t, track.Config{})
		type result struct {
			cached *track.Track
			err    error
		}
		results := make(chan result, 2)
		for range 2 { // two streams waiting for the same alias
			go func() {
				found, err := aliases.Wait(t.Context(), testAlias)
				results <- result{found, err}
			}()
		}
		require.Eventually(t, func() bool { return waiterCount(aliases, testAlias) == 2 }, time.Second, time.Millisecond)

		require.NoError(t, aliases.Register(testAlias, cached))
		for range 2 {
			got := <-results
			require.NoError(t, got.err)
			assert.Same(t, cached, got.cached)
		}
		assert.Empty(t, aliases.waiters)
	})

	t.Run("cancelled", func(t *testing.T) {
		aliases := NewAliases()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer cancel()
		_, err := aliases.Wait(ctx, testAlias)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Empty(t, aliases.waiters, "an alias nobody waits for any more is forgotten")
	})
}

// waiterCount returns how many streams wait for alias.
func waiterCount(aliases *Aliases, alias uint64) int {
	aliases.mu.Lock()
	defer aliases.mu.Unlock()
	if waiter, ok := aliases.waiters[alias]; ok {
		return waiter.count
	}
	return 0
}
