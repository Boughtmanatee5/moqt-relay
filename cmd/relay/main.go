package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"

	"github.com/Boughtmanatee5/moqt-relay/internal/devcert"
	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/session"
)

const (
	Moqt23ALPN = "moqt-23"

	// shutdownTimeout bounds the whole graceful shutdown: HTTP drain plus
	// waiting for session handlers.
	shutdownTimeout = 5 * time.Second
)

func main() {
	if err := run(); err != nil {
		log.Println(err)
		os.Exit(1)
	}
}

func run() error {
	addr := flag.String("addr", ":4443", "UDP address for WebTransport (HTTP/3)")
	httpAddr := flag.String("http-addr", ":4443", "TCP address for the plain HTTP server (dev cert hash, web/ test pages)")
	webDir := flag.String("web-dir", "web", "directory served over plain HTTP (empty to disable)")
	devCert := flag.Bool("dev-cert", false, "generate a short-lived in-memory P-256 certificate and serve its hash at /certificate.sha256")
	certFile := flag.String("tls-cert", "", "TLS certificate file (PEM), used when -dev-cert is not set")
	keyFile := flag.String("tls-key", "", "TLS private key file (PEM), used when -dev-cert is not set")
	flag.Parse()

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Cancelled by a signal, or with a cause when a server fails.
	ctx, cancel := context.WithCancelCause(sigCtx)
	defer cancel(nil)

	tlsConf := &tls.Config{
		NextProtos: []string{http3.NextProtoH3, Moqt23ALPN},
	}
	httpMux := http.NewServeMux()

	switch {
	case *devCert:
		certs, err := devcert.New()
		if err != nil {
			return fmt.Errorf("generating dev certificate: %w", err)
		}
		tlsConf.GetCertificate = certs.GetCertificate
		log.Printf("dev certificate sha-256: %s", certs.Hash())
		go certs.Run(ctx, func(hash string, err error) {
			if err != nil {
				log.Printf("dev certificate rotation failed: %v", err)
				return
			}
			log.Printf("dev certificate rotated, sha-256: %s", hash)
		})
		httpMux.HandleFunc("GET /certificate.sha256", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			fmt.Fprint(w, certs.Hash())
		})
	case *certFile != "" && *keyFile != "":
		cert, err := tls.LoadX509KeyPair(*certFile, *keyFile)
		if err != nil {
			return fmt.Errorf("loading TLS certificate: %w", err)
		}
		tlsConf.Certificates = []tls.Certificate{cert}
	default:
		return errors.New("set -dev-cert, or both -tls-cert and -tls-key")
	}

	if *webDir != "" {
		httpMux.Handle("GET /", http.FileServer(http.Dir(*webDir)))
	}

	udpListenerAddr, resolveErr := net.ResolveUDPAddr("udp", *addr)
	if resolveErr != nil {
		return fmt.Errorf("resolving udp address %s: %w", *addr, resolveErr)
	}
	udpConn, udpErr := net.ListenUDP("udp", udpListenerAddr)
	if udpErr != nil {
		return fmt.Errorf("failed listening on udp %s: %w", *addr, udpErr)
	}
	defer udpConn.Close()

	listener, quicErr := quic.ListenEarly(udpConn, tlsConf, &quic.Config{EnableDatagrams: true, EnableStreamResetPartialDelivery: true})
	if quicErr != nil {
		return fmt.Errorf("failed starting quic early listener: %w", quicErr)
	}
	defer listener.Close()

	// Connections are accepted above and handed over via wt.ServeQUICConn, so the
	// http3.Server needs no address, TLS or QUIC config of its own.
	h3 := &http3.Server{}
	webtransport.ConfigureHTTP3Server(h3)
	wtMux := http.NewServeMux()
	h3.Handler = wtMux

	wt := &webtransport.Server{
		H3: h3,
		// Negotiated via WT-Available-Protocols; read back with NegotiatedALPN().
		ApplicationProtocols: []string{Moqt23ALPN},
	}

	// Tracks every MOQT session (native and WebTransport) and the WebTransport
	// connection servers, so shutdown can wait for them.
	var wg sync.WaitGroup

	wtMux.HandleFunc("/moq", func(w http.ResponseWriter, r *http.Request) {
		if ctx.Err() != nil {
			w.WriteHeader(http.StatusServiceUnavailable) // no new sessions during shutdown
			return
		}
		sess, err := wt.Upgrade(w, r)
		if err != nil {
			log.Printf("webtransport upgrade failed: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		// Block for the life of the session, tracked like native sessions.
		//
		// This Add can run concurrently with wg.Wait during shutdown. WaitGroup
		// only forbids that when the counter is zero, and here it is not: this
		// handler runs on a connection whose wt.ServeQUICConn goroutine is itself
		// in wg. It would need that connection to end between Upgrade and Add,
		// with no other live sessions. If it did, Wait could return early (the
		// session is already closed via ctx) or panic with "WaitGroup misuse".
		// TODO: replace with a mutex-guarded tracker when reworking shutdown.
		wg.Add(1)
		defer wg.Done()
		ms := session.New(ctx, moqtransport.NewWebTransportSession(sess))
		if err := ms.Run(); err != nil {
			log.Printf("session %s: %v", r.RemoteAddr, err)
		}
	})

	// Bind TCP before serving anything so "port in use" fails startup directly.
	httpLn, httpLnErr := net.Listen("tcp", *httpAddr)
	if httpLnErr != nil {
		return fmt.Errorf("listening on tcp %s: %w", *httpAddr, httpLnErr)
	}
	httpSrv := &http.Server{Handler: httpMux}

	go func() {
		log.Printf("http listening on tcp %s", httpLn.Addr())
		if err := httpSrv.Serve(httpLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			cancel(fmt.Errorf("http server: %w", err)) // stops the accept loop
		}
	}()

	log.Printf("quic listening on udp %s (h3 -> /moq, %s -> native)", udpConn.LocalAddr(), Moqt23ALPN)

	for {
		conn, connErr := listener.Accept(ctx)
		if connErr != nil {
			if ctx.Err() == nil {
				cancel(fmt.Errorf("accepting quic connection: %w", connErr))
			}
			break // signal, HTTP failure or accept failure: shut down below
		}

		switch conn.ConnectionState().TLS.NegotiatedProtocol {
		case http3.NextProtoH3:
			wg.Go(func() {
				if err := wt.ServeQUICConn(conn); err != nil && !errors.Is(err, http.ErrServerClosed) {
					log.Printf("webtransport conn %s: %v", conn.RemoteAddr(), err)
				}
			})
		case Moqt23ALPN:
			wg.Go(func() {
				ms := session.New(ctx, moqtransport.NewQUICSession(conn))
				if err := ms.Run(); err != nil {
					log.Printf("session %s: %v", conn.RemoteAddr(), err)
				}
			})
		default:
			_ = conn.CloseWithError(0x0, "unsupported ALPN")
		}
	}

	log.Println("shutting down")
	stop() // a second Ctrl-C now kills the process

	shutdownCtx, done := context.WithTimeout(context.Background(), shutdownTimeout)
	defer done()
	_ = httpSrv.Shutdown(shutdownCtx)   // 1. stop serving the cert hash and pages
	_ = wt.Close()                      // 2. close WebTransport sessions and their QUIC conns
	if !waitTimeout(shutdownCtx, &wg) { // 3. sessions closed via ctx; wait for their handlers
		log.Printf("shutdown: sessions still running after %s, closing socket anyway", shutdownTimeout)
	}
	_ = listener.Close() // 4. QUIC listener
	_ = udpConn.Close()  // 5. socket last, so CONNECTION_CLOSE frames are sent

	// nil for a signal, otherwise the failure that triggered shutdown.
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return nil
}

// waitTimeout waits for wg until ctx is done. It reports whether wg finished.
// On timeout the waiting goroutine is left behind; the process is exiting.
func waitTimeout(ctx context.Context, wg *sync.WaitGroup) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}
