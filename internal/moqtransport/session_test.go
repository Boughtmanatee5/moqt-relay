package moqtransport_test

import (
	"context"
	"io"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport/moqtest"
)

// maxCode is the largest close code each transport can carry: QUIC varints
// (RFC 9000) and WebTransport's uint32.
var maxCode = map[string]uint64{"quic": 1<<62 - 1, "webtransport": math.MaxUint32}

func TestSession(t *testing.T) {
	tests := []struct {
		name string
		fn   func(t *testing.T, srv, cli moqtransport.Session, maxCode uint64)
	}{
		{"alpn", testALPNNegotiated},
		{"bidi echo", testBidiEcho},
		{"uni client to server", testUniFromClient},
		{"uni server to client", testUniFromServer},
		{"datagrams", testDatagrams},
		{"reset and stop", testResetStop},
		{"close code", testCloseCode},
		{"close code range", testCloseCodeRange},
	}
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					if tr.Name == "webtransport" && (tc.name == "close code" || tc.name == "close code range") {
						t.Skip("TODO: needs quic-go/webtransport-go#393 (session context close cause)")
					}
					srv, cli := tr.Pair(t)
					tc.fn(t, srv, cli, maxCode[tr.Name])
				})
			}
		})
	}
}

// --- fixtures ---

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

type result[T any] struct {
	v   T
	err error
}

// recv waits for one value from ch, failing the test on timeout.
func recv[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for value")
		panic("unreachable")
	}
}

// waitDone fails the test if ctx is not done within the timeout.
func waitDone(t *testing.T, ctx context.Context, msg string) {
	t.Helper()
	select {
	case <-ctx.Done():
	case <-time.After(3 * time.Second):
		require.FailNow(t, msg)
	}
}

// --- test cases ---

func testALPNNegotiated(t *testing.T, srv, cli moqtransport.Session, _ uint64) {
	assert.Equal(t, moqtest.ALPN, srv.NegotiatedALPN())
	assert.Equal(t, moqtest.ALPN, cli.NegotiatedALPN())
}

func testBidiEcho(t *testing.T, srv, cli moqtransport.Session, _ uint64) {
	ctx := testCtx(t)
	msg := []byte("hello moqt")

	cs, err := cli.OpenStreamSync(ctx)
	require.NoError(t, err)
	_, err = cs.Write(msg) // write before Accept: the peer sees the stream only after data
	require.NoError(t, err)
	require.NoError(t, cs.Close()) // FIN on the send side only

	ss, err := srv.AcceptBidiStream(ctx)
	require.NoError(t, err)
	got, err := io.ReadAll(ss)
	require.NoError(t, err)
	assert.Equal(t, msg, got)

	_, err = ss.Write(got)
	require.NoError(t, err)
	require.NoError(t, ss.Close())

	echo, err := io.ReadAll(cs) // the read side is still open after Close
	require.NoError(t, err)
	assert.Equal(t, msg, echo)
	assert.Equal(t, cs.StreamID(), ss.StreamID())
}

func testUniFromClient(t *testing.T, srv, cli moqtransport.Session, _ uint64) {
	sendUni(t, cli, srv)
}

func testUniFromServer(t *testing.T, srv, cli moqtransport.Session, _ uint64) {
	sendUni(t, srv, cli) // how the relay will send subgroups
}

func sendUni(t *testing.T, from, to moqtransport.Session) {
	t.Helper()
	ctx := testCtx(t)
	msg := []byte("subgroup bytes")

	s, err := from.OpenUniStreamSync(ctx)
	require.NoError(t, err)
	_, err = s.Write(msg)
	require.NoError(t, err)
	require.NoError(t, s.Close())

	r, err := to.AcceptUniStream(ctx)
	require.NoError(t, err)
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	assert.Equal(t, msg, got)
}

func testDatagrams(t *testing.T, srv, cli moqtransport.Session, _ uint64) {
	for _, dir := range []struct {
		name     string
		from, to moqtransport.Session
	}{{"client to server", cli, srv}, {"server to client", srv, cli}} {
		t.Run(dir.name, func(t *testing.T) {
			msg := []byte("datagram " + dir.name)
			got := make(chan result[[]byte], 1)
			go func() {
				b, err := dir.to.ReceiveDatagram(testCtx(t))
				got <- result[[]byte]{b, err}
			}()
			// Datagrams are unreliable, so resend until one arrives.
			var r result[[]byte]
			require.Eventually(t, func() bool {
				_ = dir.from.SendDatagram(msg)
				select {
				case r = <-got:
					return true
				default:
					return false
				}
			}, 3*time.Second, 50*time.Millisecond)
			require.NoError(t, r.err)
			assert.Equal(t, msg, r.v)
		})
	}
}

func testResetStop(t *testing.T, srv, cli moqtransport.Session, _ uint64) {
	ctx := testCtx(t)

	// Reset: the client stops sending with code 7, and the server's Read fails with 7.
	cs, err := cli.OpenStreamSync(ctx)
	require.NoError(t, err)
	_, err = cs.Write([]byte("x"))
	require.NoError(t, err)
	ss, err := srv.AcceptBidiStream(ctx)
	require.NoError(t, err)

	cs.Reset(7)
	_, err = io.ReadAll(ss)
	require.Error(t, err)
	code, ok := moqtest.StreamCode(err)
	require.True(t, ok, "not a stream error: %v", err)
	assert.EqualValues(t, 7, code)

	// Stop: the server stops reading with code 9, and the client's writes eventually fail with 9.
	// Use a fresh stream, since the client's send side above is already reset.
	cs2, err := cli.OpenStreamSync(ctx)
	require.NoError(t, err)
	_, err = cs2.Write([]byte("y"))
	require.NoError(t, err)
	ss2, err := srv.AcceptBidiStream(ctx)
	require.NoError(t, err)

	ss2.Stop(9)
	var werr error
	require.Eventually(t, func() bool {
		_, werr = cs2.Write([]byte("more"))
		return werr != nil
	}, 3*time.Second, 10*time.Millisecond)
	code, ok = moqtest.StreamCode(werr)
	require.True(t, ok, "not a stream error: %v", werr)
	assert.EqualValues(t, 9, code)
}

func testCloseCode(t *testing.T, srv, cli moqtransport.Session, _ uint64) {
	require.NoError(t, srv.CloseWithError(0x10, "bye"))

	waitDone(t, cli.Context(), "client context not cancelled after server close")
	cause := context.Cause(cli.Context())
	code, reason, remote, ok := moqtest.CloseInfo(cause)
	require.True(t, ok, "unexpected close cause: %v", cause)
	assert.EqualValues(t, 0x10, code)
	assert.Equal(t, "bye", reason)
	assert.True(t, remote)
}

func testCloseCodeRange(t *testing.T, srv, cli moqtransport.Session, maxCode uint64) {
	err := srv.CloseWithError(maxCode+1, "too big")

	var rangeErr *moqtransport.CodeRangeError
	require.ErrorAs(t, err, &rangeErr)
	assert.Equal(t, maxCode+1, rangeErr.Code)
	assert.Equal(t, maxCode, rangeErr.Max)
	assert.NoError(t, srv.Context().Err(), "session must stay open after CodeRangeError")
	assert.NoError(t, cli.Context().Err())

	// A code that fits still closes normally.
	require.NoError(t, srv.CloseWithError(0x1, "fallback"))
	waitDone(t, cli.Context(), "client context not cancelled after fallback close")
	cause := context.Cause(cli.Context())
	code, _, _, ok := moqtest.CloseInfo(cause)
	require.True(t, ok, "unexpected close cause: %v", cause)
	assert.EqualValues(t, 0x1, code)
}

// --- helpers for transport-specific errors ---
