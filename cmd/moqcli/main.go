// Command moqcli is a MOQT test client: it connects to a relay over native
// QUIC or WebTransport and subscribes to one track (the default, or
// "subscribe"), printing every object it receives, fetches a range of one
// ("fetch"), asks for its status ("track-status"), or lists the namespaces
// under a prefix ("namespaces").
//
//	go run ./cmd/relay -dev-cert -counter
//	go run ./cmd/moqcli -insecure -track moqt-relay/counter
//	go run ./cmd/moqcli fetch -insecure -track moqt-relay/counter -from 1798065255,0
//	go run ./cmd/moqcli track-status -insecure -track moqt-relay/counter
//	go run ./cmd/moqcli namespaces -insecure -prefix bbb
package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/url"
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
	groups       bool // print a line per group instead of per object
	msf          bool // decode LOC properties and catalog objects
	// fill asks for a fill of the last fillGroups groups (Relative Start:
	// 1 is the current group).
	fill           bool
	fillGroups     uint64
	fillDescending bool
	// commands, if set, is read a line at a time for commands that send
	// REQUEST_UPDATEs (see parseCommand); stdin in main.
	commands io.Reader
	// followGoaway re-subscribes when the relay sends GOAWAY: on the same
	// session for a request-stream GOAWAY without a URI, otherwise on a new
	// session at the New Session URI (or the current address if empty).
	followGoaway bool
	// dial connects to uri ("": the current address) for followGoaway,
	// returning whether it is WebTransport and a func that releases the
	// dialer. main sets it to dialURI; tests map URIs to loopback pairs.
	dial func(ctx context.Context, uri string) (transport moqtransport.Session, webTransport bool, release func(), err error)

	// fetch makes this a FETCH ("moqcli fetch") of fetchFilter (nil: the
	// whole track), newest group first with fetchDescending.
	fetch           bool
	fetchFilter     *wire.LocationFilter
	fetchDescending bool
	// trackStatus makes this a TRACK_STATUS ("moqcli track-status").
	trackStatus bool
	// namespaces makes this a SUBSCRIBE_NAMESPACE ("moqcli namespaces") for
	// namespacePrefix, printing for namespacesFor (0: until stopped).
	namespaces      bool
	namespacePrefix wire.Namespace
	namespacesFor   time.Duration
}

func main() {
	args := os.Args[1:]
	command := "subscribe"
	if len(args) > 0 && (args[0] == "subscribe" || args[0] == "fetch" || args[0] == "track-status" || args[0] == "namespaces") {
		command, args = args[0], args[1:]
	}
	flags := flag.NewFlagSet("moqcli "+command, flag.ExitOnError)
	addr := flags.String("addr", "localhost:4443", "relay address (host:port)")
	webTransport := flags.Bool("webtransport", false, "connect over WebTransport instead of native QUIC")
	path := flags.String("path", "/moq", "WebTransport path")
	insecure := flags.Bool("insecure", false, "skip certificate verification (for the relay's -dev-cert)")
	trackName := flags.String("track", "moqt-relay/counter", "track: namespace fields and name, separated by /")
	priority := flags.Uint("priority", 128, "SUBSCRIBER_PRIORITY (0 is highest)")
	verbose := flags.Bool("v", false, "also print data stream events (opened, FIN, reset or stopped with its code)")
	msfFlag := flags.Bool("msf", false, "decode MSF/LOC: pretty-print catalog objects (validated), and show media objects' keyframes and latency (arrival − LOC TIMESTAMP; includes clock skew across machines)")
	groups := flags.Bool("groups", false, "print one line per group (objects, bytes, how long it took to arrive, End of Group) instead of one per object; for media tracks")
	// subscribe
	var filter *string
	var count, fill *int
	var fillDescending, followGoaway *bool
	// namespaces
	var prefix *string
	var namespacesFor *time.Duration
	// fetch
	var from, to *string
	var groupEnd *int
	var descending *bool
	switch command {
	case "track-status": // only the shared flags
	case "namespaces":
		prefix = flags.String("prefix", "", "namespace prefix: fields separated by / (empty: all namespaces)")
		namespacesFor = flags.Duration("for", time.Second, "how long to print (there's no end-of-initial-set marker); 0: until interrupted or quit")
	case "fetch":
		from = flags.String("from", "", "start location GROUP,OBJECT (none: {0,0})")
		to = flags.String("to", "", "end location GROUP,OBJECT, inclusive (none: Largest Object)")
		groupEnd = flags.Int("group-end", -1, "with -from G,O: end at the end of group G+N (Absolute Start with group end)")
		descending = flags.Bool("descending", false, "newest group first (objects ascending within each)")
	default:
		filter = flags.String("filter", "next", "location filter: none, next (Next Object), group (Next Group), absolute:GROUP,OBJECT")
		count = flags.Int("count", 0, "stop after this many objects (0: until the subscription ends)")
		fill = flags.Int("fill", -1, "also fill the last N groups from the relay's cache (1: the current group from its start; with -filter next, each object once)")
		fillDescending = flags.Bool("fill-descending", false, "deliver the fill newest group first")
		followGoaway = flags.Bool("follow-goaway", false, "on GOAWAY, re-subscribe from Next Object (on the same session, or reconnecting to the New Session URI), then cancel the old subscription")
	}
	_ = flags.Parse(args) // ExitOnError

	cfg := config{addr: *addr, webTransport: *webTransport, path: *path, insecure: *insecure, verbose: *verbose, groups: *groups, msf: *msfFlag}
	var err error
	if cfg.track, err = parseTrack(*trackName); err != nil {
		log.Fatal(err)
	}
	if *priority > 255 {
		log.Fatal("-priority must be 0–255")
	}
	cfg.priority = uint8(*priority)
	switch command {
	case "track-status":
		cfg.trackStatus = true
	case "namespaces":
		cfg.namespaces, cfg.namespacesFor, cfg.commands = true, *namespacesFor, os.Stdin
		if cfg.namespacePrefix, err = parseNamespace(*prefix); err != nil {
			log.Fatal(err)
		}
	case "fetch":
		cfg.fetch, cfg.fetchDescending = true, *descending
		if cfg.fetchFilter, err = parseFetchRange(*from, *to, *groupEnd); err != nil {
			log.Fatal(err)
		}
	default:
		cfg.count, cfg.commands, cfg.followGoaway = *count, os.Stdin, *followGoaway
		cfg.fill, cfg.fillDescending = *fill >= 0, *fillDescending
		if cfg.fill {
			cfg.fillGroups = uint64(*fill)
		}
		if cfg.filter, err = parseFilter(*filter); err != nil {
			log.Fatal(err)
		}
	}
	cfg.dial = func(ctx context.Context, uri string) (moqtransport.Session, bool, func(), error) {
		return dialURI(ctx, cfg, uri)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, os.Stdout); err != nil {
		log.Fatal(err)
	}
}

// run connects, then subscribes, fetches, asks for the track's status, or
// lists namespaces.
func run(ctx context.Context, cfg config, out io.Writer) error {
	transport, closeTransport, err := dial(ctx, cfg)
	if err != nil {
		return err
	}
	defer closeTransport()
	switch {
	case cfg.namespaces:
		return namespaces(ctx, transport, cfg, out)
	case cfg.trackStatus:
		return trackStatus(ctx, transport, cfg, out)
	case cfg.fetch:
		return fetch(ctx, transport, cfg, out)
	}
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

// dialURI connects to a New Session URI: https://host:port/path over
// WebTransport, moqt://host:port over native QUIC, or "" for the current
// address and transport.
func dialURI(ctx context.Context, cfg config, uri string) (moqtransport.Session, bool, func(), error) {
	if uri != "" {
		parsed, err := url.Parse(uri)
		if err != nil {
			return nil, false, nil, fmt.Errorf("new session URI %q: %w", uri, err)
		}
		switch parsed.Scheme {
		case "https":
			cfg.webTransport, cfg.addr, cfg.path = true, parsed.Host, parsed.EscapedPath()
		case "moqt":
			cfg.webTransport, cfg.addr = false, parsed.Host
		default:
			return nil, false, nil, fmt.Errorf("new session URI %q: want https:// (WebTransport) or moqt:// (QUIC)", uri)
		}
	}
	transport, release, err := dial(ctx, cfg)
	return transport, cfg.webTransport, release, err
}

// subscribe runs a client session over transport, subscribes to cfg.track
// and prints each object (and the fill's entries, if asked for), until the
// subscription ends, cfg.count objects have arrived, or ctx ends; then a
// summary. GOAWAYs are printed and, with followGoaway, followed.
func subscribe(ctx context.Context, transport moqtransport.Session, cfg config, out io.Writer) error {
	output := newPrinter(out, cfg)
	conn := connect(ctx, transport, cfg.webTransport, func() {}, cfg, output, 0) // run releases the first dialer
	connections := []*connection{conn}

	// printCtx ends the fill printers when we're done.
	printCtx, stopPrinting := context.WithCancel(ctx)
	var fillPrinter sync.WaitGroup
	var current *liveSubscription
	var currentMu sync.Mutex // runCommands reads current
	subscribed := false
	defer func() {
		currentMu.Lock()
		if current != nil {
			current.stop()
		}
		currentMu.Unlock()
		stopPrinting()
		fillPrinter.Wait()
		for _, connection := range connections {
			connection.close()
		}
		if subscribed {
			output.summary() // after the sessions: no more stream events can arrive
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
	first, err := subscribeOn(ctx, conn, cfg.track, params)
	if err != nil {
		return fmt.Errorf("subscribing to %v: %w", cfg.track, err)
	}
	current, subscribed = first, true
	output.peer(conn.sess.PeerSetup())
	output.subscribed(cfg.track, first.upstream)

	printFill := func(requestID uint64, tag string, descending bool, fill *relay.Fill) {
		view := output.newFill(requestID, tag, descending)
		fillPrinter.Go(func() {
			for {
				entry, err := fill.Next(printCtx)
				if err != nil {
					output.fillEnded(view, err)
					return
				}
				output.fillEntry(view, entry)
			}
		})
	}
	if fill := first.upstream.Fill(); fill != nil {
		printFill(first.upstream.RequestID(), "fill", cfg.fillDescending, fill)
	}
	quit := make(chan struct{}) // closed by the quit command
	if cfg.commands != nil {
		currentUpstream := func() *relay.Upstream {
			currentMu.Lock()
			defer currentMu.Unlock()
			return current.upstream
		}
		go runCommands(printCtx, cfg.commands, currentUpstream, output, printFill, quit)
	}

	// migrate re-subscribes from Next Object, make-before-break: on conn
	// (newSession false), or on a new session at uri. The old
	// subscription's objects up to the new one's start are still printed.
	migrate := func(uri string, newSession bool) {
		target := conn
		if newSession {
			transport, webTransport, release, err := cfg.dial(ctx, uri)
			if err != nil {
				output.migrationFailed(err)
				return
			}
			target = connect(ctx, transport, webTransport, release, cfg, output, len(connections))
			connections = append(connections, target)
		}
		nextParams := wire.SubscriptionParams{SubscriberPriority: cfg.priority, HasSubscriberPriority: true,
			LocationFilter: wire.LocationFilter{Type: wire.FilterNextObject}, HasLocationFilter: true}
		next, err := subscribeOn(ctx, target, cfg.track, nextParams)
		if err != nil {
			output.migrationFailed(err)
			return
		}
		current.drainUpTo(next.upstream.Reply(), output)
		current.upstream.Cancel()
		current.stop()
		currentMu.Lock()
		current = next
		currentMu.Unlock()
		if newSession {
			conn.close()
			conn = target
		}
		output.setConnection(conn.index)
		output.migrated(uri, newSession, next.upstream)
	}

	received := 0
	cancelled := false
	var drained <-chan time.Time // after PUBLISH_DONE, objects still arriving
loop:
	for cfg.count == 0 || received < cfg.count {
		var requestGoaway, sessionGoaway, done <-chan struct{}
		if !current.goawaySeen {
			requestGoaway = current.upstream.GoawayReceived()
		}
		if !conn.goawaySeen {
			sessionGoaway = conn.sess.PeerGoawayDone()
		}
		if drained == nil {
			done = current.upstream.Done()
		}
		select {
		case result := <-current.objects:
			if errors.Is(result.err, track.ErrTrackEnded) {
				break loop
			}
			if result.err != nil {
				return result.err // too far behind, or a malformed track
			}
			output.object(current.upstream.Track(), result.obj)
			if result.obj.Status == track.StatusNormal {
				received++
			}
		case <-requestGoaway:
			current.goawaySeen = true
			goaway := current.upstream.Goaway()
			output.goaway("subscription", goaway)
			if cfg.followGoaway {
				migrate(goaway.NewSessionURI, goaway.NewSessionURI != "")
			}
		case <-sessionGoaway:
			conn.goawaySeen = true
			goaway := conn.sess.PeerGoaway()
			output.goaway("session", goaway)
			if cfg.followGoaway {
				migrate(goaway.NewSessionURI, true)
			}
		case <-done:
			drained = time.After(drainAfterDone)
		case <-drained:
			break loop
		case <-quit:
			cancelled = true
			break loop
		case <-ctx.Done():
			return nil
		}
	}
	if cfg.count > 0 && received >= cfg.count {
		cancelled = true
	}
	if cancelled {
		current.upstream.Cancel()
	}

	select {
	case <-current.upstream.Done():
	case <-ctx.Done():
		return nil
	case <-time.After(waitForDone):
		output.noPublishDone()
		return nil
	}
	publishDone, err := current.upstream.Result()
	output.done(publishDone, err, cancelled)
	if !cancelled {
		// Let the fills finish printing before the summary.
		fillDone := make(chan struct{})
		go func() { fillPrinter.Wait(); close(fillDone) }()
		select {
		case <-fillDone:
		case <-time.After(drainAfterDone):
		}
	}
	return nil
}

// connection is one session to the relay, with its Peer.
type connection struct {
	index      int // its place in subscribe's list, for the printer's stream counts
	sess       *session.Session
	peer       *relay.Peer
	runDone    chan error
	release    func() // releases the dialer
	goawaySeen bool   // its control-stream GOAWAY was printed
	closeOnce  sync.Once
}

// connect starts a client session over transport; index numbers it for
// the printer.
func connect(ctx context.Context, transport moqtransport.Session, webTransport bool, release func(), cfg config, output *printer, index int) *connection {
	peer := relay.NewPeer(track.NewCache(), transport, relay.PeerConfig{
		Receiver: relay.ReceiverConfig{Events: output.eventsFor(index)},
	})
	sessionConfig := session.Config{Role: session.RoleClient, WebTransport: webTransport, Implementation: implementation}
	if cfg.verbose {
		sessionConfig.Logf = log.Printf // the session's lifecycle, on stderr
	}
	conn := &connection{index: index, sess: session.New(ctx, transport, sessionConfig, peer), peer: peer, runDone: make(chan error, 1), release: release}
	go func() { conn.runDone <- conn.sess.Run() }()
	return conn
}

// close ends the session and releases its dialer.
func (c *connection) close() {
	c.closeOnce.Do(func() {
		c.sess.CloseWithError(wire.ErrCodeNoError, "done")
		<-c.runDone
		c.release()
	})
}

// liveSubscription is one subscription, its objects read by a cursor
// goroutine into objects.
type liveSubscription struct {
	upstream   *relay.Upstream
	objects    chan cursorResult
	stop       context.CancelFunc // ends the cursor goroutine
	goawaySeen bool               // its request-stream GOAWAY was printed
}

type cursorResult struct {
	obj *track.Object
	err error
}

// subscribeOn subscribes to name on conn and starts reading its track.
func subscribeOn(ctx context.Context, conn *connection, name wire.FullTrackName, params wire.SubscriptionParams) (*liveSubscription, error) {
	upstream, err := conn.peer.Subscribe(ctx, conn.sess, name, params)
	if err != nil {
		return nil, err
	}
	cursorCtx, stop := context.WithCancel(ctx)
	live := &liveSubscription{upstream: upstream, objects: make(chan cursorResult), stop: stop}
	go func() {
		cursor := upstream.Track().Cursor(wire.Location{})
		for {
			obj, err := cursor.Next(cursorCtx)
			select {
			case live.objects <- cursorResult{obj, err}:
			case <-cursorCtx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return live, nil
}

// drainUpTo prints this subscription's objects up to where a replacement
// subscription starts (just after its SUBSCRIBE_OK's Largest Object),
// giving them drainAfterDone to arrive, so a migration skips nothing.
func (l *liveSubscription) drainUpTo(reply *wire.SubscribeOK, output *printer) {
	if !reply.HasLargestObject {
		return
	}
	deadline := time.After(drainAfterDone)
	for {
		select {
		case result := <-l.objects:
			if result.err != nil || reply.LargestObject.Less(result.obj.Location) {
				return
			}
			output.object(l.upstream.Track(), result.obj)
			if result.obj.Location == reply.LargestObject {
				return
			}
		case <-deadline:
			return
		}
	}
}

// runCommands reads commands a line at a time and sends each as a
// REQUEST_UPDATE to the current subscription, printing the reply, until the
// input ends, ctx ends, or quit (which closes quit: subscribe then cancels
// the subscription). printFill prints a fill an update asks for.
func runCommands(ctx context.Context, commands io.Reader, currentUpstream func() *relay.Upstream, output *printer,
	printFill func(requestID uint64, tag string, descending bool, fill *relay.Fill), quit chan struct{}) {
	lines := bufio.NewScanner(commands)
	for lines.Scan() {
		if ctx.Err() != nil {
			return
		}
		line := strings.TrimSpace(lines.Text())
		if line == "" {
			continue
		}
		params, isQuit, err := parseCommand(line)
		switch {
		case err != nil:
			output.commandError(err)
			continue
		case isQuit:
			close(quit)
			return
		}
		result, err := currentUpstream().Update(ctx, params)
		output.update(line, result, err)
		if err == nil && result.Fill != nil {
			printFill(result.RequestID, fmt.Sprintf("fill#%d", result.RequestID), params.Fill.GroupOrder == wire.GroupOrderDescending, result.Fill)
		}
	}
}

// parseCommand parses one command into REQUEST_UPDATE parameters:
//
//	pause | resume                PAUSED 1 | 0
//	priority N                    SUBSCRIBER_PRIORITY
//	timeouts OBJECT_MS SUBGROUP_MS the delivery timeouts (0: none)
//	filter none|next|group|absolute:G,O|range:G,O-G,O   LOCATION_FILTER
//	fill N                        FILL_PARAMETERS, the last N groups
//	quit                          cancel the subscription
func parseCommand(line string) (params wire.SubscriptionParams, quit bool, err error) {
	fields := strings.Fields(line)
	argument := func(index int) (uint64, error) {
		if len(fields) <= index {
			return 0, fmt.Errorf("%s: missing argument", fields[0])
		}
		return strconv.ParseUint(fields[index], 10, 64)
	}
	switch fields[0] {
	case "quit":
		return params, true, nil
	case "pause", "resume":
		params.Paused, params.HasPaused = fields[0] == "pause", true
	case "priority":
		priority, err := argument(1)
		if err != nil || priority > 255 {
			return params, false, fmt.Errorf("priority: want 0–255")
		}
		params.SubscriberPriority, params.HasSubscriberPriority = uint8(priority), true
	case "timeouts":
		object, objectErr := argument(1)
		subgroup, subgroupErr := argument(2)
		if objectErr != nil || subgroupErr != nil {
			return params, false, fmt.Errorf("timeouts: want OBJECT_MS SUBGROUP_MS")
		}
		params.ObjectDeliveryTimeout, params.HasObjectDeliveryTimeout = object, true
		params.SubgroupDeliveryTimeout, params.HasSubgroupDeliveryTimeout = subgroup, true
	case "filter":
		if len(fields) < 2 {
			return params, false, fmt.Errorf("filter: missing argument")
		}
		filter, err := parseUpdateFilter(fields[1])
		if err != nil {
			return params, false, err
		}
		params.LocationFilter, params.HasLocationFilter = filter, true
	case "fill":
		groups, err := argument(1)
		if err != nil {
			return params, false, fmt.Errorf("fill: want a number of groups")
		}
		params.Fill = &wire.SubscriptionParams{
			LocationFilter: wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: groups}, HasLocationFilter: true,
		}
	default:
		return params, false, fmt.Errorf("unknown command %q (pause, resume, priority, timeouts, filter, fill, quit)", fields[0])
	}
	return params, false, nil
}

// parseUpdateFilter parses a filter command's argument: parseFilter's forms,
// plus range:G,O-G,O for an Absolute Range.
func parseUpdateFilter(argument string) (wire.LocationFilter, error) {
	if span, ok := strings.CutPrefix(argument, "range:"); ok {
		first, last, ok := strings.Cut(span, "-")
		from, fromErr := parseLocation(first)
		to, toErr := parseLocation(last)
		if !ok || fromErr != nil || toErr != nil || to.Group < from.Group {
			return wire.LocationFilter{}, fmt.Errorf("filter %q: want range:GROUP,OBJECT-GROUP,OBJECT", argument)
		}
		return wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: from.Group, StartObject: from.Object,
			EndGroupDelta: to.Group - from.Group, EndObject: to.Object}, nil
	}
	filter, err := parseFilter(argument)
	if err != nil {
		return wire.LocationFilter{}, err
	}
	if filter == nil {
		return wire.LocationFilter{Type: wire.FilterNone}, nil
	}
	return *filter, nil
}

// parseLocation parses "GROUP,OBJECT".
func parseLocation(s string) (wire.Location, error) {
	group, object, ok := strings.Cut(s, ",")
	groupID, groupErr := strconv.ParseUint(group, 10, 64)
	objectID, objectErr := strconv.ParseUint(object, 10, 64)
	if !ok || groupErr != nil || objectErr != nil {
		return wire.Location{}, fmt.Errorf("location %q: want GROUP,OBJECT", s)
	}
	return wire.Location{Group: groupID, Object: objectID}, nil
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
