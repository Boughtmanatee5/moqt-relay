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
)

const (
	Moqt23ALPN = "moqt-23"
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

	wt := &webtransport.Server{H3: h3}

	wtMux.HandleFunc("/moq", func(w http.ResponseWriter, r *http.Request) {
		sess, err := wt.Upgrade(w, r)
		if err != nil {
			log.Printf("webtransport upgrade failed: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		log.Printf("webtransport session from %s", r.RemoteAddr)
		// No MOQT yet: hold the session open until the client closes it.
		<-sess.Context().Done()
		log.Printf("webtransport session from %s closed", r.RemoteAddr)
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

	var wg sync.WaitGroup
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
			wg.Go(func() { serveNative(ctx, conn) })
		default:
			_ = conn.CloseWithError(0x0, "unsupported ALPN")
		}
	}

	log.Println("shutting down")
	stop() // a second Ctrl-C now kills the process

	shutdownCtx, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	_ = httpSrv.Shutdown(shutdownCtx) // 1. stop serving the cert hash and pages
	_ = wt.Close()                    // 2. close WebTransport sessions and their QUIC conns
	wg.Wait()                         // 3. native sessions exit on ctx.Done()
	_ = listener.Close()              // 4. QUIC listener
	_ = udpConn.Close()               // 5. socket last, so CONNECTION_CLOSE frames are sent

	// nil for a signal, otherwise the failure that triggered shutdown.
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return nil
}

func serveNative(ctx context.Context, conn *quic.Conn) {
	remote := conn.RemoteAddr()
	log.Printf("native quic session from %s", remote)

	// No MOQT yet: hold the session open until the client closes it or the relay shuts down.
	select {
	case <-conn.Context().Done():
		log.Printf("native quic session from %s closed: %v", remote, context.Cause(conn.Context()))
	case <-ctx.Done():
		_ = conn.CloseWithError(0x0, "relay shutting down") // MOQT NO_ERROR
		log.Printf("native quic session from %s closed by shutdown", remote)
	}
}
