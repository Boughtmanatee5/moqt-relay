package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/relay"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// namespaces subscribes to the namespaces under cfg's prefix
// (SUBSCRIBE_NAMESPACE) and prints each NAMESPACE and NAMESPACE_DONE. There
// is no end-of-initial-set marker, so it prints for cfg.namespacesFor (0:
// until interrupted, the relay ends it, or "quit"). Commands on cfg.commands:
// "prefix NS" moves the prefix (REQUEST_UPDATE), "quit" stops.
func namespaces(ctx context.Context, transport moqtransport.Session, cfg config, out io.Writer) error {
	output := newPrinter(out, cfg)
	conn := connect(ctx, transport, cfg.webTransport, func() {}, cfg, output, 0) // run releases the dialer
	defer conn.close()
	output.begin()
	subscription, err := conn.peer.SubscribeNamespace(ctx, conn.sess, cfg.namespacePrefix)
	if err != nil {
		return fmt.Errorf("subscribing to namespaces under %s: %w", describePrefix(cfg.namespacePrefix), err)
	}
	defer subscription.Cancel()
	output.peer(conn.sess.PeerSetup())
	output.namespacesSubscribed(cfg.namespacePrefix)

	events := make(chan relay.NamespaceEvent)
	ended := make(chan error, 1)
	go func() {
		for {
			event, err := subscription.Next(ctx)
			if err != nil {
				ended <- err
				return
			}
			select {
			case events <- event:
			case <-ctx.Done():
				return
			}
		}
	}()
	// Commands are handled here, between events, so an update's reply
	// prints before what follows from it: events wait in the subscription.
	var commandLines chan string
	if cfg.commands != nil {
		commandLines = make(chan string)
		go readLines(ctx, cfg.commands, commandLines)
	}
	var deadline <-chan time.Time
	if cfg.namespacesFor > 0 {
		timer := time.NewTimer(cfg.namespacesFor)
		defer timer.Stop()
		deadline = timer.C
	}
	for {
		select {
		case event := <-events:
			output.namespaceEvent(event)
		case err := <-ended:
			output.namespacesEnded(err)
			output.namespacesSummary()
			return nil
		case <-deadline:
			output.namespacesSummary()
			return nil
		case line, ok := <-commandLines:
			if !ok {
				commandLines = nil // the input ended
				continue
			}
			if quit := namespaceCommand(ctx, line, subscription, output); quit {
				output.namespacesSummary()
				return nil
			}
		case <-ctx.Done():
			output.namespacesSummary()
			return nil
		}
	}
}

// readLines sends each line of input to lines, then closes it.
func readLines(ctx context.Context, input io.Reader, lines chan<- string) {
	defer close(lines)
	scanner := bufio.NewScanner(input)
	for scanner.Scan() {
		select {
		case lines <- scanner.Text():
		case <-ctx.Done():
			return
		}
	}
}

// namespaceCommand runs one command: "prefix NS" moves the subscription's
// prefix and prints the reply; "quit" reports true.
func namespaceCommand(ctx context.Context, line string, subscription *relay.NamespaceSubscription, output *printer) (quit bool) {
	command, argument, _ := strings.Cut(strings.TrimSpace(line), " ")
	switch command {
	case "":
	case "quit":
		return true
	case "prefix":
		prefix, err := parseNamespace(strings.TrimSpace(argument))
		if err != nil {
			output.commandError(err)
			return false
		}
		output.namespaceUpdate(prefix, subscription.UpdatePrefix(ctx, prefix))
	default:
		output.commandError(fmt.Errorf("unknown command %q (want prefix NS or quit)", command))
	}
	return false
}

// parseNamespace parses a namespace: fields separated by "/", "" for none.
func parseNamespace(text string) (wire.Namespace, error) {
	namespace := wire.Namespace{}
	if text == "" {
		return namespace, nil
	}
	for _, field := range strings.Split(text, "/") {
		if field == "" {
			return nil, fmt.Errorf("namespace %q has an empty field", text)
		}
		namespace = append(namespace, []byte(field))
	}
	if len(namespace) > wire.MaxNamespaceFields {
		return nil, fmt.Errorf("namespace %q has more than %d fields", text, wire.MaxNamespaceFields)
	}
	return namespace, nil
}

// describePrefix names a prefix for output: "(all)" when empty.
func describePrefix(prefix wire.Namespace) string {
	if len(prefix) == 0 {
		return "(all)"
	}
	return prefix.String()
}
