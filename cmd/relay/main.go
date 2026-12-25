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
	"github.com/Boughtmanatee5/moqt-relay/internal/media"
	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/msf"
	"github.com/Boughtmanatee5/moqt-relay/internal/relay"
	"github.com/Boughtmanatee5/moqt-relay/internal/session"
	"github.com/Boughtmanatee5/moqt-relay/internal/synthetic"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
)

const (
	Moqt23ALPN = "moqt-23"

	// Implementation is sent to peers as MOQT_IMPLEMENTATION (T§9.1.5).
	Implementation = "moqt-relay/dev"

	// drainGrace is extra time after the drain timeout for sessions that
	// drainLoop closes right at the timeout to finish closing.
	drainGrace = 500 * time.Millisecond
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
	// Defaults fit Cloud Run, which sends SIGKILL 10 s after SIGTERM.
	drainTimeout := flag.Duration("drain-timeout", 6*time.Second, "on shutdown, how long clients get to move after GOAWAY (also the Timeout sent in it)")
	hardCloseTimeout := flag.Duration("hard-close-timeout", 2*time.Second, "on shutdown, how long to wait for sessions and servers after the drain before giving up")
	goawayURI := flag.String("goaway-uri", "", "New Session URI in the shutdown GOAWAY (empty: clients reconnect to the URI they used, e.g. through a load balancer)")
	counter := flag.Bool("counter", false, "publish the synthetic track moqt-relay/counter (one group per second, ten objects each), for testing with cmd/moqcli")
	mediaDir := flag.String("media", "", "directory of media prepared by cmd/prepmedia: loop it on the tracks bbb/video and bbb/audio (empty to disable)")
	flag.Parse()

	// The cache every session serves from, filled by the publishers below
	// (-counter, -media).
	cache := track.NewCache()

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Cancelled by a signal, or with a cause when a server fails.
	ctx, cancel := context.WithCancelCause(sigCtx)
	defer cancel(nil)

	if *counter {
		counterTrack, err := synthetic.NewCounter(cache, synthetic.CounterConfig{})
		if err != nil {
			return fmt.Errorf("starting the counter track: %w", err)
		}
		log.Printf("publishing %v", counterTrack.Track().Name())
		go func() {
			if err := counterTrack.Run(ctx); err != nil {
				log.Printf("counter track: %v", err)
			}
		}()
	}

	if *mediaDir != "" {
		loaded, err := media.Load(*mediaDir)
		if err != nil {
			return fmt.Errorf("loading media from %s: %w", *mediaDir, err)
		}
		// An MSF broadcast: the catalog, then the media tracks with LOC
		// properties (TIMESTAMP and frame marking on objects, the codec
		// configs on the tracks).
		publisher, err := msf.NewPublisher(loaded, cache, msf.Config{})
		if err != nil {
			return fmt.Errorf("starting the media publisher: %w", err)
		}
		log.Printf("publishing %v, %v, %v from %s (%d GOPs, loop %s)", publisher.Catalog().Name(), publisher.Video().Name(),
			publisher.Audio().Name(), *mediaDir, len(loaded.GOPs), loaded.Duration.Round(time.Millisecond))
		go func() {
			if err := publisher.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				log.Printf("media publisher: %v", err)
			}
		}()
	}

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

	// Flow-control windows are quic-go's defaults (512 KiB initial per
	// stream). The stream window must stay above MaxControlMessageSize plus
	// 18 bytes so a complete control message always fits (T§15.5); see
	// session.Config.MaxControlMessageSize.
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

	// Sessions get their own context, cancelled only after the drain: a
	// signal sends GOAWAY first instead of closing them at once.
	sessCtx, cancelSessions := context.WithCancel(context.Background())
	defer cancelSessions()
	tracker := newSessions() // every MOQT session, native and WebTransport
	// The per-connection goroutines (WebTransport connection servers and
	// native sessions). They're only started by the accept loop, which has
	// stopped before conns is waited on.
	var conns sync.WaitGroup

	wtMux.HandleFunc("/moq", func(w http.ResponseWriter, r *http.Request) {
		if tracker.draining() {
			w.WriteHeader(http.StatusServiceUnavailable) // no new sessions during shutdown
			return
		}
		sess, err := wt.Upgrade(w, r)
		if err != nil {
			log.Printf("webtransport upgrade failed: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		// Blocks for the life of the session.
		transport := moqtransport.NewWebTransportSession(sess)
		ms := session.New(sessCtx, transport, session.Config{
			Role: session.RoleServer, WebTransport: true, Implementation: Implementation, Logf: log.Printf,
		}, newPeer(cache, transport))
		_ = tracker.run(ms) // the session logs how it ended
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
			conns.Go(func() {
				if err := wt.ServeQUICConn(conn); err != nil && !errors.Is(err, http.ErrServerClosed) {
					log.Printf("webtransport conn %s: %v", conn.RemoteAddr(), err)
				}
			})
		case Moqt23ALPN:
			conns.Go(func() {
				transport := moqtransport.NewQUICSession(conn)
				ms := session.New(sessCtx, transport, session.Config{
					Role: session.RoleServer, Implementation: Implementation, Logf: log.Printf,
				}, newPeer(cache, transport))
				_ = tracker.run(ms) // the session logs how it ended
			})
		default:
			_ = conn.CloseWithError(0x0, "unsupported ALPN")
		}
	}

	log.Printf("shutting down: GOAWAY to all sessions, draining for up to %s", *drainTimeout)
	stop() // a second Ctrl-C now kills the process

	// 1. Ask every session to move (T§6.6.1). New sessions are refused from here.
	//    An empty URI means "reconnect to the same URL": on Cloud Run that
	//    reaches another instance.
	tracker.goawayAll(*goawayURI, *drainTimeout)

	// 2. Clients leave, or each session's drainLoop closes it at the timeout.
	drainCtx, drainDone := context.WithTimeout(context.Background(), *drainTimeout+drainGrace)
	if !tracker.wait(drainCtx) {
		log.Printf("shutdown: sessions still open after the drain, closing them")
	}
	drainDone()

	// 3. Hard close of anything left: NO_ERROR "relay shutting down".
	cancelSessions()
	hardCtx, hardDone := context.WithTimeout(context.Background(), *hardCloseTimeout)
	defer hardDone()
	if !tracker.wait(hardCtx) {
		log.Printf("shutdown: sessions still running after %s, closing anyway", *hardCloseTimeout)
	}

	// 4. Servers, then the socket last so CONNECTION_CLOSE frames are sent.
	if err := httpSrv.Shutdown(hardCtx); err != nil {
		_ = httpSrv.Close() // out of time: drop open HTTP connections
	}
	_ = wt.Close() // WebTransport connections and their QUIC conns
	if !waitTimeout(hardCtx, &conns) {
		log.Printf("shutdown: connection goroutines still running, closing socket anyway")
	}
	_ = listener.Close()
	_ = udpConn.Close()

	// nil for a signal, otherwise the failure that triggered shutdown.
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return nil
}

// newPeer returns one session's relay side: it serves SUBSCRIBEs from
// cache and receives the peer's data.
func newPeer(cache *track.Cache, transport moqtransport.Session) *relay.Peer {
	return relay.NewPeer(cache, transport, relay.PeerConfig{Logf: log.Printf})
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
