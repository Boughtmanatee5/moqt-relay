// Package moqtest builds connected moqtransport.Session pairs over real
// loopback transports for tests. It is imported only by _test.go files.
//
// Known issue (parked, see the Phase 12 plan item): under heavy -race load a
// dial occasionally hangs until its timeout. The one qlog capture showed the
// server's replies never reaching the client's wildcard-bound (0.0.0.0)
// socket. Set QLOGDIR to record traces when investigating.
package moqtest

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/quic-go/qlog"
	"github.com/quic-go/webtransport-go"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/devcert"
	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
)

// ALPN is the MOQT version both pairs negotiate.
const ALPN = "moqt-23"

// qconf is shared by both pairs. Set QLOGDIR to record a qlog trace per
// connection (quic-go's default tracer is a no-op when it's unset).
var qconf = &quic.Config{
	EnableDatagrams:                  true,
	EnableStreamResetPartialDelivery: true,
	Tracer:                           qlog.DefaultConnectionTracer,
}

// PairFunc builds a connected (server, client) pair.
type PairFunc func(t testing.TB) (srv, cli moqtransport.Session)

// Transports lists both pair builders by name, for table-driven tests.
var Transports = []struct {
	Name         string
	Pair         PairFunc
	WebTransport bool
}{
	{"quic", QUICPair, false},
	{"webtransport", WebTransportPair, true},
}

// QUICConfig returns a copy of the QUIC config both pairs use, to modify
// for QUICPairConfig.
func QUICConfig() *quic.Config { return qconf.Clone() }

// QUICPair returns a native QUIC (server, client) pair on 127.0.0.1.
func QUICPair(t testing.TB) (moqtransport.Session, moqtransport.Session) {
	return QUICPairConfig(t, qconf)
}

// QUICPairConfig is QUICPair with srvConf as the server's QUIC config, for
// tests that need different flow-control windows.
func QUICPairConfig(t testing.TB, srvConf *quic.Config) (moqtransport.Session, moqtransport.Session) {
	srvTLS, cliTLS := tlsConfigs(t)
	srvTLS.NextProtos = []string{ALPN}
	cliTLS.NextProtos = []string{ALPN}

	ln, err := quic.ListenAddr("127.0.0.1:0", srvTLS, srvConf)
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })

	accepted := make(chan result[*quic.Conn], 1)
	go func() {
		c, err := ln.Accept(t.Context())
		accepted <- result[*quic.Conn]{c, err} // no require off the test goroutine
	}()

	cc, err := quic.DialAddr(timeout(t), ln.Addr().String(), cliTLS, qconf)
	require.NoError(t, err)
	r := recv(t, accepted)
	require.NoError(t, r.err)

	t.Cleanup(func() {
		cc.CloseWithError(0, "")
		r.v.CloseWithError(0, "")
	})
	return moqtransport.NewQUICSession(r.v), moqtransport.NewQUICSession(cc)
}

// WebTransportPair returns a WebTransport (server, client) pair, upgraded at
// /moq the way cmd/relay does it.
func WebTransportPair(t testing.TB) (moqtransport.Session, moqtransport.Session) {
	srvTLS, cliTLS := tlsConfigs(t)
	srvTLS.NextProtos = []string{http3.NextProtoH3} // Server.Serve uses the TLS config as-is

	upgraded := make(chan result[*webtransport.Session], 1)
	mux := http.NewServeMux()
	s := &webtransport.Server{
		H3:                   &http3.Server{TLSConfig: srvTLS, QUICConfig: qconf, Handler: mux},
		ApplicationProtocols: []string{ALPN},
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
		ApplicationProtocols: []string{ALPN},
	}
	t.Cleanup(func() { d.Close() })

	url := fmt.Sprintf("https://localhost:%d/moq", udp.LocalAddr().(*net.UDPAddr).Port)
	rsp, cs, err := d.Dial(timeout(t), url, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, rsp.StatusCode)

	r := recv(t, upgraded)
	require.NoError(t, r.err)
	return moqtransport.NewWebTransportSession(r.v), moqtransport.NewWebTransportSession(cs)
}

// CloseInfo extracts the application close code from a session's close cause.
func CloseInfo(err error) (code uint64, reason string, remote, ok bool) {
	if ae, ok := errors.AsType[*quic.ApplicationError](err); ok {
		return uint64(ae.ErrorCode), ae.ErrorMessage, ae.Remote, true
	}
	if se, ok := errors.AsType[*webtransport.SessionError](err); ok {
		return uint64(se.ErrorCode), se.Message, se.Remote, true
	}
	return 0, "", false, false
}

// StreamCode extracts the application error code from a stream reset/stop error.
func StreamCode(err error) (uint64, bool) {
	if se, ok := errors.AsType[*quic.StreamError](err); ok {
		return uint64(se.ErrorCode), true
	}
	if se, ok := errors.AsType[*webtransport.StreamError](err); ok {
		return uint64(se.ErrorCode), true
	}
	return 0, false
}

func tlsConfigs(t testing.TB) (srv, cli *tls.Config) {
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

func timeout(t testing.TB) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

type result[T any] struct {
	v   T
	err error
}

func recv[T any](t testing.TB, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for value")
		panic("unreachable")
	}
}
