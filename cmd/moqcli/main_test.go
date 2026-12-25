package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/media"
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

// serveRelay runs a relay-side session with a Peer serving cache over srvT,
// and returns them.
func serveRelay(t *testing.T, srvT moqtransport.Session, cache *track.Cache, webTransport bool) (*session.Session, *relay.Peer) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	peer := relay.NewPeer(cache, srvT, relay.PeerConfig{})
	srv := session.New(ctx, srvT, session.Config{Role: session.RoleServer, WebTransport: webTransport}, peer)
	done := make(chan error, 1)
	go func() { done <- srv.Run() }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return srv, peer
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

// -groups prints a line per group, for the fill and the subscription:
// the fill's part of group 5 (binary payloads, so no previews), the rest of
// it live with End of Group, then group 6 cut short by End of Track.
func TestSubscribeGroups(t *testing.T) {
	srvT, cliT := moqtest.QUICPair(t)
	cache := track.NewCache()
	source, err := track.New(synthetic.CounterTrack, nil, track.Config{})
	require.NoError(t, err)
	require.NoError(t, cache.Add(source))
	appendObject := func(group, object uint64, status track.Status) {
		t.Helper()
		obj := &track.Object{Location: wire.Location{Group: group, Object: object}, Priority: 1, Status: status,
			FirstInSubgroup: object == 0}
		if status == track.StatusNormal {
			obj.Payload = []byte{0x00, 0x01, 0xff}
		}
		require.NoError(t, source.Append(obj))
	}
	for objectID := range uint64(3) { // already published: the fill's
		appendObject(5, objectID, track.StatusNormal)
	}
	serveRelay(t, srvT, cache, false)

	out, done := subscribeInBackground(t, cliT, config{track: synthetic.CounterTrack, priority: 128, groups: true,
		filter: &wire.LocationFilter{Type: wire.FilterNextObject}, fill: true, fillGroups: 1})
	waitOutput(t, out, "fill complete")
	appendObject(5, 3, track.StatusNormal)
	appendObject(5, 4, track.StatusNormal)
	appendObject(5, 5, track.StatusEndOfGroup)
	// Group 6's stream mustn't overtake group 5's: the received track
	// accepts objects in order.
	waitOutput(t, out, "End of Group")
	appendObject(6, 0, track.StatusNormal)
	appendObject(6, 1, track.StatusNormal)
	appendObject(6, 2, track.StatusEndOfTrack)
	require.NoError(t, waitResult(t, done))

	lines := stampedLines(out.String())
	assert.Empty(t, linesWith(lines, "payload="), "binary payloads aren't previewed")
	assert.Empty(t, linesWith(lines, " subgroup="), "no per-object lines")
	fill := linesWith(lines, "fill group ")
	require.Len(t, fill, 1, out.String())
	assert.Regexp(t, `^fill group 5: 3 objects 0\.\.2, 9 bytes over \S+$`, fill[0])
	var live []string
	for _, line := range lines {
		if strings.HasPrefix(line, "group ") {
			live = append(live, line)
		}
	}
	require.Len(t, live, 2, out.String())
	assert.Regexp(t, `^group 5: 2 objects 3\.\.4, 6 bytes over \S+, End of Group$`, live[0])
	assert.Regexp(t, `^group 6: 2 objects 0\.\.1 \(first\), 6 bytes over \S+$`, live[1])
	assert.Len(t, linesWith(lines, "{6,2} EndOfTrack"), 1, out.String())
	assert.Contains(t, lines[len(lines)-1], "summary: 4 objects (12 bytes) in 2 groups")
}

// groupLine is a parsed -groups line.
type groupLine struct {
	fill            bool
	group           uint64
	objects         int
	firstID, lastID uint64
	firstMarked     bool
	endOfGroup      bool
}

var groupLinePattern = regexp.MustCompile(`^(fill )?group (\d+): (\d+) objects? (\d+)(?:\.\.(\d+))?( \(first\))?, .+ over [^,]+(, End of Group)?$`)

// groupLines parses the output's -groups lines.
func groupLines(t *testing.T, output string) []groupLine {
	t.Helper()
	var parsed []groupLine
	for _, line := range stampedLines(output) {
		match := groupLinePattern.FindStringSubmatch(line)
		if match == nil {
			continue
		}
		number := func(s string) uint64 {
			value, err := strconv.ParseUint(s, 10, 64)
			require.NoError(t, err, line)
			return value
		}
		entry := groupLine{fill: match[1] != "", group: number(match[2]), objects: int(number(match[3])),
			firstID: number(match[4]), firstMarked: match[6] != "", endOfGroup: match[7] != ""}
		entry.lastID = entry.firstID
		if match[5] != "" {
			entry.lastID = number(match[5])
		}
		parsed = append(parsed, entry)
	}
	return parsed
}

// The relay's -media tracks, with the real prepared file on the real clock
// (skipped if media/ is missing, or with -short: it waits for two group
// boundaries, up to about 4 s). A subscriber with -fill 1 gets the current
// GOP from its keyframe on the fill and the rest live, then whole GOPs
// starting with a marked object 0 and ending with End of Group; audio
// shares the Group IDs.
func TestSubscribeMediaTracks(t *testing.T) {
	dir := filepath.Join("..", "..", "media")
	if _, err := os.Stat(filepath.Join(dir, media.ManifestFile)); err != nil {
		t.Skip("no prepared media")
	}
	if testing.Short() {
		t.Skip("waits for real GOPs")
	}
	loaded, err := media.Load(dir)
	require.NoError(t, err)
	cache := track.NewCache()
	publisher, err := media.NewPublisher(loaded, cache, media.PublisherConfig{})
	require.NoError(t, err)
	go func() { _ = publisher.Run(t.Context()) }()
	require.Eventually(t, func() bool { // the current GOP is cached at once
		_, hasAudio := publisher.Audio().Largest()
		_, hasVideo := publisher.Video().Largest()
		return hasAudio && hasVideo
	}, 5*time.Second, time.Millisecond)

	type subscriber struct {
		name     string
		commands *io.PipeWriter
		out      *syncBuffer
		done     <-chan error
	}
	var subscribers []*subscriber
	for _, trackName := range []string{"bbb/video", "bbb/audio"} {
		srvT, cliT := moqtest.QUICPair(t)
		serveRelay(t, srvT, cache, false)
		name, err := parseTrack(trackName)
		require.NoError(t, err)
		commandsReader, commands := io.Pipe()
		t.Cleanup(func() { _ = commands.Close() })
		out, done := subscribeInBackground(t, cliT, config{track: name, priority: 128, groups: true, commands: commandsReader,
			filter: &wire.LocationFilter{Type: wire.FilterNextObject}, fill: true, fillGroups: 1})
		subscribers = append(subscribers, &subscriber{name: trackName, commands: commands, out: out, done: done})
	}
	liveGroups := func(sub *subscriber) []groupLine {
		var live []groupLine
		for _, line := range groupLines(t, sub.out.String()) {
			if !line.fill {
				live = append(live, line)
			}
		}
		return live
	}
	for _, sub := range subscribers {
		require.Eventually(t, func() bool { return len(liveGroups(sub)) >= 2 }, 10*time.Second, 10*time.Millisecond,
			"%s: waiting for two groups in:\n%s", sub.name, sub.out.String())
		_, err := io.WriteString(sub.commands, "quit\n")
		require.NoError(t, err)
		require.NoError(t, waitResult(t, sub.done))
	}

	groupsSeen := make([]map[uint64]bool, len(subscribers))
	for index, sub := range subscribers {
		output := sub.out.String()
		parsed := groupLines(t, output)
		live := liveGroups(sub)
		current, next := live[0], live[1]
		assert.True(t, current.endOfGroup, "%s: the current GOP ends with End of Group:\n%s", sub.name, output)
		assert.Equal(t, current.lastID-current.firstID+1, uint64(current.objects), sub.name)

		// The fill is the current GOP from its keyframe up to where the
		// subscription started (none if it started on a boundary).
		var fills []groupLine
		for _, line := range parsed {
			if line.fill {
				fills = append(fills, line)
			}
		}
		if current.firstID == 0 {
			assert.Empty(t, fills, "%s:\n%s", sub.name, output)
		} else {
			require.Len(t, fills, 1, "%s:\n%s", sub.name, output)
			assert.Equal(t, current.group, fills[0].group, sub.name)
			assert.Equal(t, uint64(0), fills[0].firstID, sub.name)
			assert.Equal(t, current.firstID, fills[0].lastID+1, "%s: the fill and the subscription meet", sub.name)
		}

		// The next GOP is whole.
		assert.Equal(t, current.group+1, next.group, sub.name)
		assert.Equal(t, uint64(0), next.firstID, sub.name)
		assert.True(t, next.firstMarked, "%s: object 0 is marked first", sub.name)
		assert.True(t, next.endOfGroup, sub.name)
		assert.Equal(t, next.lastID+1, uint64(next.objects), sub.name)
		gop := loaded.GOPs[next.group%uint64(len(loaded.GOPs))]
		wantObjects := len(gop.Video)
		if sub.name == "bbb/audio" {
			wantObjects = len(gop.Audio)
		}
		assert.Equal(t, wantObjects, next.objects, sub.name)

		assert.Empty(t, linesWith(stampedLines(output), "payload="), sub.name)
		assert.Contains(t, output, "dropped: 0", sub.name)
		groupsSeen[index] = map[uint64]bool{current.group: true, next.group: true}
	}
	shared := false
	for group := range groupsSeen[0] {
		shared = shared || groupsSeen[1][group]
	}
	assert.True(t, shared, "video and audio share Group IDs: %v, %v", groupsSeen[0], groupsSeen[1])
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

func TestParseCommand(t *testing.T) {
	tests := map[string]wire.SubscriptionParams{
		"pause":            {Paused: true, HasPaused: true},
		"resume":           {Paused: false, HasPaused: true},
		"priority 7":       {SubscriberPriority: 7, HasSubscriberPriority: true},
		"timeouts 500 900": {ObjectDeliveryTimeout: 500, HasObjectDeliveryTimeout: true, SubgroupDeliveryTimeout: 900, HasSubgroupDeliveryTimeout: true},
		"filter next":      {LocationFilter: wire.LocationFilter{Type: wire.FilterNextObject}, HasLocationFilter: true},
		"filter none":      {LocationFilter: wire.LocationFilter{Type: wire.FilterNone}, HasLocationFilter: true},
		"filter range:3,1-5,4": {LocationFilter: wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: 3, StartObject: 1, EndGroupDelta: 2, EndObject: 4},
			HasLocationFilter: true},
		"fill 2": {Fill: &wire.SubscriptionParams{LocationFilter: wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 2}, HasLocationFilter: true}},
	}
	for line, want := range tests {
		got, quit, err := parseCommand(line)
		require.NoError(t, err, line)
		assert.False(t, quit)
		assert.Equal(t, want, got, line)
	}
	_, quit, err := parseCommand("quit")
	require.NoError(t, err)
	assert.True(t, quit)
	for _, bad := range []string{"jump", "priority", "priority 300", "timeouts 5", "filter", "filter range:5,0-3,0", "fill x"} {
		_, _, err := parseCommand(bad)
		assert.Error(t, err, bad)
	}
}

// A scripted session: pause, resume, a fill, a bad command, quit.
func TestSubscribeCommands(t *testing.T) {
	srvT, cliT := moqtest.QUICPair(t)
	cache := track.NewCache()
	counter, err := synthetic.NewCounter(cache, synthetic.CounterConfig{Interval: 5 * time.Millisecond, ObjectsPerGroup: 5, StartGroup: 1})
	require.NoError(t, err)
	go func() { _ = counter.Run(t.Context()) }()
	serveRelay(t, srvT, cache, false)

	commands, script := io.Pipe()
	defer script.Close()
	out, done := subscribeInBackground(t, cliT, config{track: synthetic.CounterTrack, priority: 128, commands: commands})
	send := func(line, want string) {
		t.Helper()
		_, err := io.WriteString(script, line+"\n")
		require.NoError(t, err)
		waitOutput(t, out, want)
	}
	waitOutput(t, out, " stream subgroup=")
	send("pause", "update 2 (pause): OK, largest object {")
	send("resume", "update 4 (resume): OK")
	send("fill 1", "update 6 (fill 1): OK")
	waitOutput(t, out, "fill#6 complete")
	send("jump", `command: unknown command "jump"`)
	send("quit", "subscription cancelled")
	require.NoError(t, waitResult(t, done))

	lines := stampedLines(out.String())
	assert.NotEmpty(t, linesWith(lines, " fill#6 subgroup="), out.String())
	assert.Contains(t, lines[len(lines)-1], "fill: ")
}

// --- GOAWAY ---

// A request-stream GOAWAY is printed; without -follow-goaway nothing else
// happens until the relay resets the subscription.
func TestSubscribePrintsGoaway(t *testing.T) {
	srvT, cliT := moqtest.QUICPair(t)
	cache := track.NewCache()
	counter, err := synthetic.NewCounter(cache, synthetic.CounterConfig{Interval: 5 * time.Millisecond, StartGroup: 1})
	require.NoError(t, err)
	go func() { _ = counter.Run(t.Context()) }()
	_, peer := serveRelay(t, srvT, cache, false)

	out, done := subscribeInBackground(t, cliT, config{track: synthetic.CounterTrack, priority: 128})
	waitOutput(t, out, " stream subgroup=")
	peer.MoveSubscriptions("", 100*time.Millisecond)
	waitOutput(t, out, `GOAWAY on the subscription: new session URI "", timeout 100ms`)
	require.NoError(t, waitResult(t, done))
	assert.Contains(t, out.String(), "GOING_AWAY", "the relay reset the subscription at the timeout")
}

// -follow-goaway on a request-stream GOAWAY without a URI: re-subscribe on
// the same session from Next Object, then cancel the old subscription.
func TestSubscribeFollowsRequestGoaway(t *testing.T) {
	srvT, cliT := moqtest.QUICPair(t)
	cache := track.NewCache()
	counter, err := synthetic.NewCounter(cache, synthetic.CounterConfig{Interval: 5 * time.Millisecond, StartGroup: 1})
	require.NoError(t, err)
	go func() { _ = counter.Run(t.Context()) }()
	_, peer := serveRelay(t, srvT, cache, false)

	out, done := subscribeInBackground(t, cliT, config{track: synthetic.CounterTrack, priority: 128, followGoaway: true, count: 40})
	waitOutput(t, out, " stream subgroup=")
	peer.MoveSubscriptions("", time.Hour)
	waitOutput(t, out, "resubscribed on the same session (request 2, track alias 1)")
	require.NoError(t, waitResult(t, done))

	lines := stampedLines(out.String())
	assert.Empty(t, linesWith(lines, "skipped"), "the move skipped nothing:\n%s", out.String())
	assert.Len(t, linesWith(lines, " stream subgroup="), 40)
	requireNoDuplicates(t, linesWith(lines, " stream subgroup="))
}

// -follow-goaway on a session GOAWAY with a New Session URI: dial it, subscribe
// there, then cancel the old subscription and close the old session.
func TestSubscribeFollowsSessionGoaway(t *testing.T) {
	cache := track.NewCache()
	counter, err := synthetic.NewCounter(cache, synthetic.CounterConfig{Interval: 5 * time.Millisecond, StartGroup: 1})
	require.NoError(t, err)
	go func() { _ = counter.Run(t.Context()) }()
	firstSrv, firstCli := moqtest.QUICPair(t)
	secondSrv, secondCli := moqtest.QUICPair(t)
	oldRelay, _ := serveRelay(t, firstSrv, cache, false)
	serveRelay(t, secondSrv, cache, false)

	dial := func(_ context.Context, uri string) (moqtransport.Session, bool, func(), error) {
		if uri != "moqt://relay-b.example:4443" {
			return nil, false, nil, errors.New("unexpected URI " + uri)
		}
		return secondCli, false, func() {}, nil
	}
	out, done := subscribeInBackground(t, firstCli, config{track: synthetic.CounterTrack, priority: 128, followGoaway: true, count: 40, dial: dial})
	waitOutput(t, out, " stream subgroup=")
	oldRelay.Goaway("moqt://relay-b.example:4443", 5*time.Second)
	waitOutput(t, out, "GOAWAY on the session")
	waitOutput(t, out, "reconnected to moqt://relay-b.example:4443 (request 0, track alias 0)")
	require.NoError(t, waitResult(t, done))

	lines := stampedLines(out.String())
	assert.Empty(t, linesWith(lines, "skipped"), "the move skipped nothing:\n%s", out.String())
	requireNoDuplicates(t, linesWith(lines, " stream subgroup="))
	summary := lines[len(lines)-1]
	assert.NotContains(t, summary, "streams: 0 seen", "the new session's streams are counted")
}

// requireNoDuplicates fails if two object lines have the same location.
func requireNoDuplicates(t *testing.T, objectLines []string) {
	t.Helper()
	seen := map[string]bool{}
	for _, line := range objectLines {
		location, _, _ := strings.Cut(line, " ")
		require.False(t, seen[location], "%s printed twice", location)
		seen[location] = true
	}
}
