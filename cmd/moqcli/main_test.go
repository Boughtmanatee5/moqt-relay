package main

import (
	"bytes"
	"context"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport/moqtest"
	"github.com/Boughtmanatee5/moqt-relay/internal/relay"
	"github.com/Boughtmanatee5/moqt-relay/internal/session"
	"github.com/Boughtmanatee5/moqt-relay/internal/synthetic"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// syncBuffer is an io.Writer safe to read while subscribe writes to it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// serveRelay runs a relay-side session with a Peer serving cache over srvT.
func serveRelay(t *testing.T, srvT moqtransport.Session, cache *track.Cache, webTransport bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	srv := session.New(ctx, srvT, session.Config{Role: session.RoleServer, WebTransport: webTransport},
		relay.NewPeer(cache, srvT, relay.PeerConfig{}))
	done := make(chan error, 1)
	go func() { done <- srv.Run() }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// subscribeInBackground runs subscribe and returns its output and result.
func subscribeInBackground(t *testing.T, cliT moqtransport.Session, cfg config) (*syncBuffer, <-chan error) {
	t.Helper()
	out := &syncBuffer{}
	done := make(chan error, 1)
	go func() { done <- subscribe(t.Context(), cliT, cfg, out) }()
	return out, done
}

func waitResult(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("subscribe did not return")
		return nil
	}
}

func waitOutput(t *testing.T, out *syncBuffer, want string) {
	t.Helper()
	require.Eventually(t, func() bool { return strings.Contains(out.String(), want) }, 5*time.Second, time.Millisecond,
		"waiting for %q in:\n%s", want, out.String())
}

// stampedLines returns the output's lines with the "+1.234s " timestamps
// removed.
func stampedLines(output string) []string {
	lines := strings.Split(strings.TrimSpace(output), "\n")
	for index, line := range lines {
		if strings.HasPrefix(line, "+") {
			if _, rest, ok := strings.Cut(line, "s "); ok {
				lines[index] = rest
			}
		}
	}
	return lines
}

// linesWith returns the lines containing substring.
func linesWith(lines []string, substring string) []string {
	var matching []string
	for _, line := range lines {
		if strings.Contains(line, substring) {
			matching = append(matching, line)
		}
	}
	return matching
}

// TestSubscribeCounter is milestone M2: moqcli subscribes to the counter
// track and receives every object in order, then End of Track and
// PUBLISH_DONE, and a summary that agrees.
func TestSubscribeCounter(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			srvT, cliT := tr.Pair(t)
			cache := track.NewCache()
			// Slow enough that each group's stream arrives before the next
			// group's (the cache accepts objects in order).
			counter, err := synthetic.NewCounter(cache, synthetic.CounterConfig{
				Interval: 5 * time.Millisecond, ObjectsPerGroup: 5, StartGroup: 1000, Count: 15})
			require.NoError(t, err)
			serveRelay(t, srvT, cache, tr.WebTransport)

			out, done := subscribeInBackground(t, cliT, config{track: synthetic.CounterTrack, webTransport: tr.WebTransport,
				filter: &wire.LocationFilter{Type: wire.FilterNextObject}, priority: 128})
			waitOutput(t, out, "subscribed to moqt-relay#counter")
			require.NoError(t, counter.Run(t.Context()))
			require.NoError(t, waitResult(t, done))

			lines := stampedLines(out.String())
			require.Len(t, lines, 2+15+3, out.String()) // peer, subscribed, 15 objects, End of Track, PUBLISH_DONE, summary
			assert.True(t, strings.HasPrefix(lines[0], "peer: "), lines[0])
			assert.Contains(t, lines[1], "largest object none, expires none, track properties: none")
			for count := range 15 {
				line := lines[2+count]
				location := wire.Location{Group: 1000 + uint64(count/5), Object: uint64(count % 5)}
				assert.True(t, strings.HasPrefix(line, location.String()+" stream subgroup=0 priority=128"), line)
				assert.Equal(t, count%5 == 0, strings.Contains(line, " first "), line)
				assert.Contains(t, line, `payload="`+strconv.Itoa(count)+`"`)
				assert.Equal(t, count == 0, strings.Contains(line, "Δ—"), line)
			}
			assert.True(t, strings.HasPrefix(lines[17], "{1003,0} EndOfTrack"), lines[17])
			assert.Contains(t, lines[18], "PUBLISH_DONE TRACK_ENDED: 4 streams")
			assert.Contains(t, lines[19], "summary: 15 objects (20 bytes) in 3 groups")
			assert.Contains(t, lines[19], "streams: 4 seen, 4 in PUBLISH_DONE; dropped: 0")
			assert.Empty(t, linesWith(lines, "skipped"))
		})
	}
}

// With -v, every data stream's opening and FIN is printed.
func TestSubscribeVerbose(t *testing.T) {
	srvT, cliT := moqtest.QUICPair(t)
	cache := track.NewCache()
	counter, err := synthetic.NewCounter(cache, synthetic.CounterConfig{Interval: 5 * time.Millisecond, ObjectsPerGroup: 5, StartGroup: 7, Count: 10})
	require.NoError(t, err)
	serveRelay(t, srvT, cache, false)

	out, done := subscribeInBackground(t, cliT, config{track: synthetic.CounterTrack, priority: 128, verbose: true})
	waitOutput(t, out, "subscribed to")
	require.NoError(t, counter.Run(t.Context()))
	require.NoError(t, waitResult(t, done))

	lines := stampedLines(out.String())
	opened := linesWith(lines, "opened:")
	require.Len(t, opened, 3, out.String())
	assert.Contains(t, opened[0], "group 7 subgroup 0 priority 128 FIRST_OBJECT")
	// Streams end on their own goroutines, so the FIN lines can come in any order.
	require.Len(t, linesWith(lines, " FIN after "), 3, out.String())
	assert.Len(t, linesWith(lines, "FIN after 5 objects"), 2, out.String())
	assert.Len(t, linesWith(lines, "FIN after 1 object"), 1, "the End of Track stream")
}

// Skipped IDs are reported with their state: Does Not Exist when the
// publisher signalled it (Prior Object ID Gap), Unknown otherwise.
func TestSubscribeReportsSkippedIDs(t *testing.T) {
	srvT, cliT := moqtest.QUICPair(t)
	cache := track.NewCache()
	source, err := track.New(synthetic.CounterTrack, nil, track.Config{})
	require.NoError(t, err)
	require.NoError(t, cache.Add(source))
	serveRelay(t, srvT, cache, false)

	out, done := subscribeInBackground(t, cliT, config{track: synthetic.CounterTrack, priority: 128})
	waitOutput(t, out, "subscribed to")

	gap, err := wire.AppendKeyValues(nil, wire.KeyValues{{Type: wire.PropPriorObjectIDGap, Value: 2}})
	require.NoError(t, err)
	appendAndWait := func(obj *track.Object) {
		require.NoError(t, source.Append(obj))
		waitOutput(t, out, obj.Location.String())
	}
	appendAndWait(&track.Object{Location: wire.Location{Group: 1, Object: 0}, Priority: 1, Payload: []byte("a")})
	appendAndWait(&track.Object{Location: wire.Location{Group: 1, Object: 3}, Priority: 1, Payload: []byte("b"), Properties: gap})
	appendAndWait(&track.Object{Location: wire.Location{Group: 3, Object: 2}, Priority: 1, Payload: []byte("c")})
	require.NoError(t, source.Append(&track.Object{Location: wire.Location{Group: 3, Object: 3}, Priority: 1, Status: track.StatusEndOfTrack}))
	require.NoError(t, waitResult(t, done))

	lines := stampedLines(out.String())
	skipped := linesWith(lines, "skipped")
	require.Len(t, skipped, 3, out.String())
	assert.Contains(t, skipped[0], "skipped {1,1}..{1,2}: Does Not Exist")
	assert.Contains(t, skipped[1], "skipped {2,0}..{2,end}: Unknown")
	assert.Contains(t, skipped[2], "skipped {3,0}..{3,1}: Unknown")
	assert.Contains(t, linesWith(lines, "{1,3} stream")[0], "props=[0x3e=2]")
}

// -fill 1 with -filter next: the current group's earlier objects arrive on
// the fill, marked "fill", then the rest live; the summary's stream count
// (the subscription's streams plus the fill stream) matches PUBLISH_DONE.
func TestSubscribeWithFill(t *testing.T) {
	srvT, cliT := moqtest.QUICPair(t)
	cache := track.NewCache()
	source, err := track.New(synthetic.CounterTrack, nil, track.Config{})
	require.NoError(t, err)
	require.NoError(t, cache.Add(source))
	for objectID := range uint64(3) { // already published: the fill's
		require.NoError(t, source.Append(&track.Object{Location: wire.Location{Group: 5, Object: objectID}, Priority: 1,
			Payload: []byte("old"), FirstInSubgroup: objectID == 0}))
	}
	serveRelay(t, srvT, cache, false)

	out, done := subscribeInBackground(t, cliT, config{track: synthetic.CounterTrack, priority: 128, verbose: true,
		filter: &wire.LocationFilter{Type: wire.FilterNextObject}, fill: true, fillGroups: 1})
	waitOutput(t, out, "fill complete")
	require.NoError(t, source.Append(&track.Object{Location: wire.Location{Group: 5, Object: 3}, Priority: 1, Payload: []byte("new")}))
	waitOutput(t, out, "{5,3} stream")
	require.NoError(t, source.Append(&track.Object{Location: wire.Location{Group: 5, Object: 4}, Priority: 1, Status: track.StatusEndOfTrack}))
	require.NoError(t, waitResult(t, done))

	lines := stampedLines(out.String())
	fill := linesWith(lines, " fill subgroup=")
	require.Len(t, fill, 3, out.String())
	for objectID, line := range fill {
		assert.True(t, strings.HasPrefix(line, wire.Location{Group: 5, Object: uint64(objectID)}.String()), line)
		assert.Contains(t, line, `payload="old"`)
	}
	assert.Len(t, linesWith(lines, " stream subgroup="), 1, "only {5,3} came on the subscription")
	assert.Len(t, linesWith(lines, "opened: FETCH for request 0"), 1, out.String())
	summary := lines[len(lines)-1]
	assert.Contains(t, summary, "fill: 3 objects")
	assert.Contains(t, summary, "streams: 2 seen, 2 in PUBLISH_DONE")
}

func TestSubscribeUnknownTrack(t *testing.T) {
	srvT, cliT := moqtest.QUICPair(t)
	serveRelay(t, srvT, track.NewCache(), false)
	_, done := subscribeInBackground(t, cliT, config{track: synthetic.CounterTrack, priority: 128})
	err := waitResult(t, done)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "DOES_NOT_EXIST")
}

func TestParseTrack(t *testing.T) {
	name, err := parseTrack("moqt-relay/counter")
	require.NoError(t, err)
	assert.True(t, name.Equal(synthetic.CounterTrack))
	name, err = parseTrack("a/b/c")
	require.NoError(t, err)
	assert.Equal(t, "a/b#c", name.String())
	_, err = parseTrack("nonamespace")
	assert.Error(t, err)
	_, err = parseTrack("ns/")
	assert.Error(t, err, "empty Track Name")
}

func TestParseFilter(t *testing.T) {
	tests := map[string]*wire.LocationFilter{
		"none":          nil,
		"next":          {Type: wire.FilterNextObject},
		"group":         {Type: wire.FilterRelativeStart, StartGroup: 0},
		"absolute:12,3": {Type: wire.FilterAbsoluteStart, StartGroup: 12, StartObject: 3},
	}
	for flagValue, want := range tests {
		got, err := parseFilter(flagValue)
		require.NoError(t, err, flagValue)
		assert.Equal(t, want, got, flagValue)
	}
	for _, bad := range []string{"", "latest", "absolute:12", "absolute:a,b"} {
		_, err := parseFilter(bad)
		assert.Error(t, err, bad)
	}
}
