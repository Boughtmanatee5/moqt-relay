package moqtransport_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport/moqtest"
)

func TestStreamErrorCode(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			srv, cli := tr.Pair(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			sent, err := srv.OpenUniStreamSync(ctx)
			require.NoError(t, err)
			_, err = sent.Write([]byte("x"))
			require.NoError(t, err)
			received, err := cli.AcceptUniStream(ctx)
			require.NoError(t, err)
			sent.Reset(0x2) // DELIVERY_TIMEOUT

			_, err = io.ReadAll(received)
			code, remote, ok := moqtransport.StreamErrorCode(err)
			require.True(t, ok, "a reset, got %v", err)
			assert.Equal(t, uint64(0x2), code)
			assert.True(t, remote, "the peer reset it")
		})
	}

	_, _, ok := moqtransport.StreamErrorCode(errors.New("not a stream error"))
	assert.False(t, ok)
	_, _, ok = moqtransport.StreamErrorCode(nil)
	assert.False(t, ok)
}
