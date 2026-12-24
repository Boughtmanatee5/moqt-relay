// Command moqcli is a MOQT test subscriber: it connects to a relay over
// native QUIC or WebTransport, subscribes to one track, and prints every
// object it receives.
//
//	go run ./cmd/relay -dev-cert -counter
//	go run ./cmd/moqcli -insecure -track moqt-relay/counter
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/qlog"
	"github.com/quic-go/webtransport-go"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/relay"
	"github.com/Boughtmanatee5/moqt-relay/internal/session"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

const (
	alpn           = "moqt-23"
	implementation = "moqt-relay/moqcli"
	// drainAfterDone is how long objects are still printed after
	// PUBLISH_DONE: data streams closed before it can arrive after it.
	drainAfterDone = 500 * time.Millisecond
	// waitForDone is how long to wait for PUBLISH_DONE after End of Track.
	waitForDone = 2 * time.Second
)

// config is what to subscribe to and how.
type config struct {
	addr         string
	webTransport bool
	path         string
	insecure     bool
	track        wire.FullTrackName
	filter       *wire.LocationFilter // nil: no LOCATION_FILTER
	priority     uint8
	count        int  // stop after this many objects; 0: until the subscription ends
	verbose      bool // also print data stream events
	// fill asks for a fill of the last fillGroups groups (Relative Start:
	// 1 is the current group).
	fill           bool
	fillGroups     uint64
	fillDescending bool
}

func main() {
	addr := flag.String("addr", "localhost:4443", "relay address (host:port)")
	webTransport := flag.Bool("webtransport", false, "connect over WebTransport instead of native QUIC")
	path := flag.String("path", "/moq", "WebTransport path")
	insecure := flag.Bool("insecure", false, "skip certificate verification (for the relay's -dev-cert)")
	trackName := flag.String("track", "moqt-relay/counter", "track: namespace fields and name, separated by /")
	filter := flag.String("filter", "next", "location filter: none, next (Next Object), group (Next Group), absolute:GROUP,OBJECT")
	priority := flag.Uint("priority", 128, "SUBSCRIBER_PRIORITY (0 is highest)")
	count := flag.Int("count", 0, "stop after this many objects (0: until the subscription ends)")
	verbose := flag.Bool("v", false, "also print data stream events (opened, FIN, reset or stopped with its code)")
	fill := flag.Int("fill", -1, "also fill the last N groups from the relay's cache (1: the current group from its start; with -filter next, each object once)")
	fillDescending := flag.Bool("fill-descending", false, "deliver the fill newest group first")
	flag.Parse()

	cfg := config{addr: *addr, webTransport: *webTransport, path: *path, insecure: *insecure, count: *count, verbose: *verbose,
		fill: *fill >= 0, fillDescending: *fillDescending}
	if cfg.fill {
		cfg.fillGroups = uint64(*fill)
	}
	var err error
	if cfg.track, err = parseTrack(*trackName); err != nil {
		log.Fatal(err)
	}
	if cfg.filter, err = parseFilter(*filter); err != nil {
		log.Fatal(err)
	}
	if *priority > 255 {
		log.Fatal("-priority must be 0–255")
	}
	cfg.priority = uint8(*priority)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, os.Stdout); err != nil {
		log.Fatal(err)
	}
}

// run connects and subscribes.
func run(ctx context.Context, cfg config, out io.Writer) error {
	transport, closeTransport, err := dial(ctx, cfg)
	if err != nil {
		return err
	}
	defer closeTransport()
	return subscribe(ctx, transport, cfg, out)
}

// dial connects to the relay. The returned func releases the dialer.
func dial(ctx context.Context, cfg config) (moqtransport.Session, func(), error) {
	tlsConfig := &tls.Config{InsecureSkipVerify: cfg.insecure} // opt-in, for the dev certificate
	// The qlog tracer writes a trace per connection when QLOGDIR is set, and
	// nothing otherwise.
	quicConfig := &quic.Config{EnableDatagrams: true, EnableStreamResetPartialDelivery: true, Tracer: qlog.DefaultConnectionTracer}
	if cfg.webTransport {
		dialer := &webtransport.Transport{TLSClientConfig: tlsConfig, QUICConfig: quicConfig, ApplicationProtocols: []string{alpn}}
		_, wtSession, err := dialer.Dial(ctx, "https://"+cfg.addr+cfg.path, nil)
		if err != nil {
			dialer.Close()
			return nil, nil, fmt.Errorf("webtransport dial %s: %w", cfg.addr, err)
		}
		return moqtransport.NewWebTransportSession(wtSession), func() { dialer.Close() }, nil
	}
	tlsConfig.NextProtos = []string{alpn}
	conn, err := quic.DialAddr(ctx, cfg.addr, tlsConfig, quicConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("quic dial %s: %w", cfg.addr, err)
	}
	return moqtransport.NewQUICSession(conn), func() {}, nil
}

// subscribe runs a client session over transport, subscribes to cfg.track
// and prints each object (and the fill's entries, if asked for), until the
// subscription ends, cfg.count objects have arrived, or ctx ends; then a
// summary.
func subscribe(ctx context.Context, transport moqtransport.Session, cfg config, out io.Writer) error {
	output := newPrinter(out, cfg.verbose, cfg.fillDescending)
	peer := relay.NewPeer(track.NewCache(), transport, relay.PeerConfig{
		Receiver: relay.ReceiverConfig{Events: output.event},
	})
	sessionConfig := session.Config{Role: session.RoleClient, WebTransport: cfg.webTransport, Implementation: implementation}
	if cfg.verbose {
		sessionConfig.Logf = log.Printf // the session's lifecycle, on stderr
	}
	sess := session.New(ctx, transport, sessionConfig, peer)
	runDone := make(chan error, 1)
	go func() { runDone <- sess.Run() }()

	// cursorCtx ends the printing: shortly after PUBLISH_DONE (objects keep
	// arriving for a moment after it), or when we're done.
	cursorCtx, stopCursor := context.WithCancel(ctx)
	var fillPrinter sync.WaitGroup
	subscribed := false
	defer func() {
		stopCursor()
		fillPrinter.Wait()
		sess.CloseWithError(wire.ErrCodeNoError, "done")
		<-runDone
		if subscribed {
			output.summary() // after the session: no more stream events can arrive
		}
	}()

	params := wire.SubscriptionParams{SubscriberPriority: cfg.priority, HasSubscriberPriority: true}
	if cfg.filter != nil {
		params.LocationFilter, params.HasLocationFilter = *cfg.filter, true
	}
	if cfg.fill {
		params.Fill = &wire.SubscriptionParams{
			LocationFilter: wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: cfg.fillGroups}, HasLocationFilter: true,
		}
		if cfg.fillDescending {
			params.Fill.GroupOrder = wire.GroupOrderDescending
		}
	}
	output.begin()
	upstream, err := peer.Subscribe(ctx, sess, cfg.track, params)
	if err != nil {
		return fmt.Errorf("subscribing to %v: %w", cfg.track, err)
	}
	subscribed = true
	output.peer(sess.PeerSetup())
	output.subscribed(cfg.track, upstream)

	go func() {
		select {
		case <-upstream.Done():
			time.Sleep(drainAfterDone)
			stopCursor()
		case <-cursorCtx.Done():
		}
	}()
	if fill := upstream.Fill(); fill != nil {
		fillPrinter.Go(func() {
			for {
				entry, err := fill.Next(cursorCtx)
				if err != nil {
					output.fillEnded(err)
					return
				}
				output.fillEntry(entry)
			}
		})
	}

	cursor := upstream.Track().Cursor(wire.Location{})
	for received := 0; cfg.count == 0 || received < cfg.count; {
		obj, err := cursor.Next(cursorCtx)
		if errors.Is(err, track.ErrTrackEnded) {
			break
		}
		if err != nil {
			if cursorCtx.Err() != nil {
				break // the subscription ended, or we were interrupted
			}
			return err // too far behind, or a malformed track
		}
		output.object(upstream.Track(), obj)
		if obj.Status == track.StatusNormal {
			received++
		}
	}
	if cfg.count > 0 {
		upstream.Cancel()
	}

	select {
	case <-upstream.Done():
	case <-ctx.Done():
		return nil
	case <-time.After(waitForDone):
		output.noPublishDone()
		return nil
	}
	publishDone, err := upstream.Result()
	output.done(publishDone, err, cfg.count > 0)
	if upstream.Fill() != nil && cfg.count == 0 {
		// Let the fill finish printing before the summary.
		fillDone := make(chan struct{})
		go func() { fillPrinter.Wait(); close(fillDone) }()
		select {
		case <-fillDone:
		case <-time.After(drainAfterDone):
		}
	}
	return nil
}

// parseTrack parses "field/field/name" into a Full Track Name.
func parseTrack(s string) (wire.FullTrackName, error) {
	parts := strings.Split(s, "/")
	if len(parts) < 2 {
		return wire.FullTrackName{}, fmt.Errorf("track %q: want namespace/name", s)
	}
	var name wire.FullTrackName
	for _, field := range parts[:len(parts)-1] {
		name.Namespace = append(name.Namespace, []byte(field))
	}
	name.Name = []byte(parts[len(parts)-1])
	if err := name.Validate(); err != nil {
		return wire.FullTrackName{}, fmt.Errorf("track %q: %w", s, err)
	}
	return name, nil
}

// parseFilter parses the -filter flag.
func parseFilter(s string) (*wire.LocationFilter, error) {
	switch s {
	case "none":
		return nil, nil
	case "next":
		return &wire.LocationFilter{Type: wire.FilterNextObject}, nil
	case "group":
		return &wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 0}, nil
	}
	if location, ok := strings.CutPrefix(s, "absolute:"); ok {
		group, object, ok := strings.Cut(location, ",")
		groupID, groupErr := strconv.ParseUint(group, 10, 64)
		objectID, objectErr := strconv.ParseUint(object, 10, 64)
		if ok && groupErr == nil && objectErr == nil {
			return &wire.LocationFilter{Type: wire.FilterAbsoluteStart, StartGroup: groupID, StartObject: objectID}, nil
		}
	}
	return nil, fmt.Errorf("filter %q: want none, next, group or absolute:GROUP,OBJECT", s)
}
