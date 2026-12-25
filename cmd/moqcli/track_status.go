package main

import (
	"context"
	"fmt"
	"io"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// trackStatus sends TRACK_STATUS for cfg's track and prints the reply: its
// Largest Object and Track Properties (decoded with -msf). A refusal is
// returned.
func trackStatus(ctx context.Context, transport moqtransport.Session, cfg config, out io.Writer) error {
	output := newPrinter(out, cfg)
	conn := connect(ctx, transport, cfg.webTransport, func() {}, cfg, output, 0) // run releases the dialer
	defer conn.close()
	output.begin()
	reply, err := conn.peer.TrackStatus(ctx, conn.sess, cfg.track, wire.SubscriptionParams{})
	if err != nil {
		return fmt.Errorf("track status for %v: %w", cfg.track, err)
	}
	output.peer(conn.sess.PeerSetup())
	output.trackStatus(cfg.track, reply)
	return nil
}
