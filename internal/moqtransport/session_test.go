package moqtransport

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/devcert"
)

const testALPN = "moqt-23"

var qconf = &quic.Config{EnableDatagrams: true, EnableStreamResetPartialDelivery: true}

type pairFunc func(t *testing.T) (srv, cli Session)

var transports = []struct {
	name    string
	pair    pairFunc
	maxCode uint64
}{
	{"quic", quicPair, maxVarint},
	{"webtransport", webtransportPair, math.MaxUint32},
}

func TestSession(t *testing.T) {
	tests := []struct {
		name string
		fn   func(t *testing.T, srv, cli Session, maxCode uint64)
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
	for _, tr := range transports {
		t.Run(tr.name, func(t *testing.T) {
			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					if tr.name == "webtransport" && (tc.name == "close code" || tc.name == "close code range") {
						t.Skip("TODO: needs quic-go/webtransport-go#393 (session context close cause)")
					}
					srv, cli := tr.pair(t)
					tc.fn(t, srv, cli, tr.maxCode)
				})
			}
		})
	}
}

// --- fixtures ---

func tlsConfigs(t *testing.T) (srv, cli *tls.Config) {
	t.Helper()
	m, err := devcert.New()
	require.NoError(t, err)
	cert, err := m.GetCertificate(nil)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(cert.Leaf)
	return &tls.Config{GetCertificate: m.GetCertificate},
		&tls.Config{RootCAs: pool, ServerName: "localhost"}
}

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

func quicPair(t *testing.T) (Session, Session) {
	srvTLS, cliTLS := tlsConfigs(t)
	srvTLS.NextProtos = []string{testALPN}
	cliTLS.NextProtos = []string{testALPN}

	ln, err := quic.ListenAddr("127.0.0.1:0", srvTLS, qconf)
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })

	accepted := make(chan result[*quic.Conn], 1)
	go func() {
		c, err := ln.Accept(t.Context())
		accepted <- result[*quic.Conn]{c, err} // no require off the test goroutine
	}()

	cc, err := quic.DialAddr(testCtx(t), ln.Addr().String(), cliTLS, qconf)
	require.NoError(t, err)
	r := recv(t, accepted)
	require.NoError(t, r.err)

	t.Cleanup(func() {
		cc.CloseWithError(0, "")
		r.v.CloseWithError(0, "")
	})
	return NewQUICSession(r.v), NewQUICSession(cc)
}

func webtransportPair(t *testing.T) (Session, Session) {
	srvTLS, cliTLS := tlsConfigs(t)
	srvTLS.NextProtos = []string{http3.NextProtoH3} // Server.Serve uses the TLS config as-is

	upgraded :=make(chan result[*webtransport.Session], 1)
	mux := http.NewServeMux()
	s := &webtransport.Server{
		H3:                   &http3.Server{TLSConfig: srvTLS, QUICConfig: qconf, Handler: mux},
		ApplicationProtocols: []string{testALPN},
	}
	webtransport.ConfigureHTTP3Server(s.H3)
	mux.HandleFunc("/moq", func(w http.ResponseWriter, r *http.Request) {
		sess, err := s.Upgrade(w, r)
		upgraded <- result[*webtransport.Session]{sess, err}
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		<-sess.Context().Done() // hold the session open, like main.go
	})

	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	go s.Serve(udp)
	t.Cleanup(func() {
		s.Close()
		udp.Close()
	})

	d := &webtransport.Transport{
		TLSClientConfig:      cliTLS,
		QUICConfig:           qconf,
		ApplicationProtocols: []string{testALPN},
	}
	t.Cleanup(func() { d.Close() })

	url := fmt.Sprintf("https://localhost:%d/moq", udp.LocalAddr().(*net.UDPAddr).Port)
	rsp, cs, err := d.Dial(testCtx(t), url, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, rsp.StatusCode)

	r := recv(t, upgraded)
	require.NoError(t, r.err)
	return NewWebTransportSession(r.v), NewWebTransportSession(cs)
}

// --- test cases ---

func testALPNNegotiated(t *testing.T, srv, cli Session, _ uint64) {
	assert.Equal(t, testALPN, srv.NegotiatedALPN())
	assert.Equal(t, testALPN, cli.NegotiatedALPN())
}

func testBidiEcho(t *testing.T, srv, cli Session, _ uint64) {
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

func testUniFromClient(t *testing.T, srv, cli Session, _ uint64) {
	sendUni(t, cli, srv)
}

func testUniFromServer(t *testing.T, srv, cli Session, _ uint64) {
	sendUni(t, srv, cli) // how the relay will send subgroups
}

func sendUni(t *testing.T, from, to Session) {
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

func testDatagrams(t *testing.T, srv, cli Session, _ uint64) {
	for _, dir := range []struct {
		name     string
		from, to Session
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

func testResetStop(t *testing.T, srv, cli Session, _ uint64) {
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
	code, ok := streamCode(err)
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
	code, ok = streamCode(werr)
	require.True(t, ok, "not a stream error: %v", werr)
	assert.EqualValues(t, 9, code)
}

func testCloseCode(t *testing.T, srv, cli Session, _ uint64) {
	require.NoError(t, srv.CloseWithError(0x10, "bye"))

	waitDone(t, cli.Context(), "client context not cancelled after server close")
	cause := context.Cause(cli.Context())
	code, reason, remote, ok := closeInfo(cause)
	require.True(t, ok, "unexpected close cause: %v", cause)
	assert.EqualValues(t, 0x10, code)
	assert.Equal(t, "bye", reason)
	assert.True(t, remote)
}

func testCloseCodeRange(t *testing.T, srv, cli Session, maxCode uint64) {
	err := srv.CloseWithError(maxCode+1, "too big")

	var rangeErr *CodeRangeError
	require.ErrorAs(t, err, &rangeErr)
	assert.Equal(t, maxCode+1, rangeErr.Code)
	assert.Equal(t, maxCode, rangeErr.Max)
	assert.NoError(t, srv.Context().Err(), "session must stay open after CodeRangeError")
	assert.NoError(t, cli.Context().Err())

	// A code that fits still closes normally.
	require.NoError(t, srv.CloseWithError(0x1, "fallback"))
	waitDone(t, cli.Context(), "client context not cancelled after fallback close")
	cause := context.Cause(cli.Context())
	code, _, _, ok := closeInfo(cause)
	require.True(t, ok, "unexpected close cause: %v", cause)
	assert.EqualValues(t, 0x1, code)
}

// --- helpers for transport-specific errors ---

// streamCode extracts the application error code from a stream reset/stop error.
func streamCode(err error) (uint64, bool) {
	if se, ok := errors.AsType[*quic.StreamError](err); ok {
		return uint64(se.ErrorCode), true
	}
	if se, ok := errors.AsType[*webtransport.StreamError](err); ok {
		return uint64(se.ErrorCode), true
	}
	return 0, false
}

// closeInfo extracts the application close code from a session's close cause.
func closeInfo(err error) (code uint64, reason string, remote, ok bool) {
	if ae, ok := errors.AsType[*quic.ApplicationError](err); ok {
		return uint64(ae.ErrorCode), ae.ErrorMessage, ae.Remote, true
	}
	if se, ok := errors.AsType[*webtransport.SessionError](err); ok {
		return uint64(se.ErrorCode), se.Message, se.Remote, true
	}
	return 0, "", false, false
}
