package main

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// fetch sends one FETCH for cfg's range and prints the response as it
// arrives (entries, End of Group and End of Range markers; -groups and
// -msf apply), then how it ended and a summary. Interrupting it cancels
// the FETCH.
func fetch(ctx context.Context, transport moqtransport.Session, cfg config, out io.Writer) error {
	output := newPrinter(out, cfg)
	conn := connect(ctx, transport, cfg.webTransport, func() {}, cfg, output, 0) // run releases the dialer
	defer conn.close()

	params := wire.SubscriptionParams{SubscriberPriority: cfg.priority, HasSubscriberPriority: true}
	if cfg.fetchFilter != nil {
		params.LocationFilter, params.HasLocationFilter = *cfg.fetchFilter, true
	}
	if cfg.fetchDescending {
		params.GroupOrder = wire.GroupOrderDescending
	}
	output.begin()
	request, err := conn.peer.Fetch(ctx, conn.sess, cfg.track, params)
	if err != nil {
		return fmt.Errorf("fetching %v: %w", cfg.track, err)
	}
	output.peer(conn.sess.PeerSetup())
	output.fetchAccepted(cfg.track, request)
	view := output.newFill(request.RequestID(), "fetch", cfg.fetchDescending)
	for {
		entry, err := request.Entries().Next(ctx)
		if err != nil {
			if ctx.Err() != nil {
				request.Cancel()
				err = context.Canceled
			}
			output.fillEnded(view, err)
			break
		}
		output.fillEntry(view, entry)
	}
	conn.close() // no more stream events after this
	output.fetchSummary(request.RequestID(), view)
	return nil
}

// parseFetchRange turns moqcli fetch's -from, -to and -group-end into a
// LOCATION_FILTER, or nil for the whole track (no filter):
//   - -from alone: Absolute Start (to Largest Object);
//   - -from and -to: Absolute Range (-to alone starts at {0,0});
//   - -from and -group-end N: to the end of group -from's + N.
func parseFetchRange(from, to string, groupEnd int) (*wire.LocationFilter, error) {
	if from == "" && to == "" {
		if groupEnd >= 0 {
			return nil, errors.New("-group-end needs -from")
		}
		return nil, nil
	}
	var start wire.Location
	if from != "" {
		var err error
		if start, err = parseLocation(from); err != nil {
			return nil, fmt.Errorf("-from: %w", err)
		}
	}
	switch {
	case to != "" && groupEnd >= 0:
		return nil, errors.New("-to and -group-end can't both be set")
	case to != "":
		end, err := parseLocation(to)
		if err != nil {
			return nil, fmt.Errorf("-to: %w", err)
		}
		if end.Less(start) {
			return nil, fmt.Errorf("-to %v is before -from %v", end, start)
		}
		return &wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: start.Group, StartObject: start.Object,
			EndGroupDelta: end.Group - start.Group, EndObject: end.Object}, nil
	case groupEnd >= 0:
		return &wire.LocationFilter{Type: wire.FilterAbsoluteStartGroupEnd, StartGroup: start.Group, StartObject: start.Object,
			EndGroupDelta: uint64(groupEnd)}, nil
	}
	return &wire.LocationFilter{Type: wire.FilterAbsoluteStart, StartGroup: start.Group, StartObject: start.Object}, nil
}
