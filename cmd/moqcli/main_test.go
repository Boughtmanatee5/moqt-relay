package main

import (
	"bytes"
	"context"
	"encoding/json"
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

	"github.com/Boughtmanatee5/moqt-relay/internal/loc"
	"github.com/Boughtmanatee5/moqt-relay/internal/media"
	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport/moqtest"
	"github.com/Boughtmanatee5/moqt-relay/internal/msf"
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
	keys            string        // with -msf: "0" for key@0
	latencyMax      time.Duration // with -msf: the top of the latency (or age) range
}

var groupLinePattern = regexp.MustCompile(`^((?:fill|fetch) )?group (\d+): (\d+) objects? (\d+)(?:\.\.(\d+))?( \(first\))?(?: key@([\d,]+))?, .+ over [^,]+` +
	`(?:, (?:latency|age) -?[\d.]+ms–(-?[\d.]+)ms)?(, End of Group)?$`)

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
			firstID: number(match[4]), firstMarked: match[6] != "", keys: match[7], endOfGroup: match[9] != ""}
		if match[8] != "" {
			millis, err := strconv.ParseFloat(match[8], 64)
			require.NoError(t, err, line)
			entry.latencyMax = time.Duration(millis * float64(time.Millisecond))
		}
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
// shares the Group IDs. With -msf, the video GOP's only keyframe is object 0, and
// latency stays under 500 ms.
func TestSubscribeMediaTracks(t *testing.T) {
	loaded, cache := publishPreparedMedia(t)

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
		out, done := subscribeInBackground(t, cliT, config{track: name, priority: 128, groups: true, msf: true, commands: commandsReader,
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
		if sub.name == "bbb/video" {
			assert.Equal(t, "0", next.keys, "%s: the keyframe is object 0 only", sub.name)
		} else {
			assert.Empty(t, next.keys, "audio has no frame marking")
		}
		assert.Less(t, next.latencyMax, 500*time.Millisecond, "%s: latency from the publisher, in-process", sub.name)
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

// publishPreparedMedia publishes the real prepared file on the real clock,
// as the relay's -media does (msf.NewPublisher: the catalog and the LOC
// media tracks), and returns it with the cache once both media tracks have
// their current GOP. It skips the test
// if media/ is missing, or with -short (the tests wait for real GOPs).
func publishPreparedMedia(t *testing.T) (*media.Media, *track.Cache) {
	t.Helper()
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
	publisher, err := msf.NewPublisher(loaded, cache, msf.Config{})
	require.NoError(t, err)
	go func() { _ = publisher.Run(t.Context()) }()
	require.Eventually(t, func() bool { // the current GOP is cached at once
		_, hasAudio := publisher.Audio().Largest()
		_, hasVideo := publisher.Video().Largest()
		return hasAudio && hasVideo
	}, 5*time.Second, time.Millisecond)
	return loaded, cache
}

// The LOC properties survive the relay: SUBSCRIBE_OK carries the codec
// config as Track Properties, and every received object its TIMESTAMP (the
// wall-clock time it was published, so close to when it arrived) and, on
// video, frame marking with Independent on object 0 only. Read from the
// subscriber's received track, since moqcli prints only byte counts for
// odd-type properties.
func TestSubscribeMediaLOCProperties(t *testing.T) {
	loaded, cache := publishPreparedMedia(t)
	for _, tc := range []struct {
		name  string
		video bool
	}{{"bbb/video", true}, {"bbb/audio", false}} {
		t.Run(tc.name, func(t *testing.T) {
			srvT, cliT := moqtest.QUICPair(t)
			serveRelay(t, srvT, cache, false)
			conn := connect(t.Context(), cliT, false, func() {}, config{}, newPrinter(io.Discard, config{}), 0)
			defer conn.close()
			name, err := parseTrack(tc.name)
			require.NoError(t, err)
			live, err := subscribeOn(t.Context(), conn, name, wire.SubscriptionParams{SubscriberPriority: 128, HasSubscriberPriority: true,
				LocationFilter: wire.LocationFilter{Type: wire.FilterNextObject}, HasLocationFilter: true})
			require.NoError(t, err)
			defer live.stop()

			trackProps, err := loc.ParseTrackProperties(live.upstream.Reply().TrackProperties)
			require.NoError(t, err)
			if tc.video {
				assert.Equal(t, loc.TrackProperties{VideoConfig: loaded.VideoConfig}, trackProps)
			} else {
				assert.Equal(t, loc.TrackProperties{AudioConfig: loaded.AudioConfig}, trackProps)
			}

			// Objects until the next group's object 1, so a keyframe and
			// frames on either side of it are seen.
			sawKeyframe := false
			for done := false; !done; {
				var result cursorResult
				select {
				case result = <-live.objects:
				case <-time.After(5 * time.Second):
					t.Fatal("no object")
				}
				require.NoError(t, result.err)
				obj := result.obj
				if obj.Status != track.StatusNormal {
					assert.Empty(t, obj.Properties, "%v %v", obj.Location, obj.Status)
					continue
				}
				props, err := loc.ParseObjectProperties(obj.Properties)
				require.NoError(t, err, obj.Location)
				require.True(t, props.HasTimestamp, obj.Location)
				published := time.UnixMicro(int64(props.Timestamp))
				assert.WithinDuration(t, obj.Arrived, published, 500*time.Millisecond, "%v", obj.Location)
				if tc.video {
					require.NotNil(t, props.FrameMarking, obj.Location)
					assert.True(t, props.FrameMarking.Start && props.FrameMarking.End, obj.Location)
					assert.Equal(t, obj.Location.Object == 0, props.FrameMarking.Independent, obj.Location)
				} else {
					assert.Nil(t, props.FrameMarking, obj.Location)
				}
				sawKeyframe = sawKeyframe || obj.Location.Object == 0
				done = sawKeyframe && obj.Location.Object == 1
			}
		})
	}
}

// The catalog through a relay, joined as MSF says (Next Object plus a fill
// of the current group): one valid draft-02 catalog object describing
// video and audio, whose initRefs name the codec configs that really are
// in each track's SUBSCRIBE_OK, then End of Group on the fill.
func TestSubscribeMediaCatalog(t *testing.T) {
	_, cache := publishPreparedMedia(t)
	srvT, cliT := moqtest.QUICPair(t)
	serveRelay(t, srvT, cache, false)
	conn := connect(t.Context(), cliT, false, func() {}, config{}, newPrinter(io.Discard, config{}), 0)
	defer conn.close()
	subscribeTo := func(trackName string, fill bool) *liveSubscription {
		t.Helper()
		name, err := parseTrack(trackName)
		require.NoError(t, err)
		params := wire.SubscriptionParams{SubscriberPriority: 0, HasSubscriberPriority: true,
			LocationFilter: wire.LocationFilter{Type: wire.FilterNextObject}, HasLocationFilter: true}
		if fill {
			params.Fill = &wire.SubscriptionParams{
				LocationFilter: wire.LocationFilter{Type: wire.FilterRelativeStart, StartGroup: 1}, HasLocationFilter: true}
		}
		live, err := subscribeOn(t.Context(), conn, name, params)
		require.NoError(t, err)
		t.Cleanup(live.stop)
		return live
	}

	catalogSub := subscribeTo("bbb/catalog", true)
	fill := catalogSub.upstream.Fill()
	require.NotNil(t, fill)
	entry, err := fill.Next(t.Context())
	require.NoError(t, err)
	require.Equal(t, wire.FetchObject, entry.Kind)
	assert.Equal(t, uint64(0), entry.Location.Object)
	assert.Equal(t, uint8(0), entry.Priority)
	var catalog msf.Catalog
	require.NoError(t, json.Unmarshal(entry.Payload, &catalog), string(entry.Payload))
	require.NoError(t, catalog.Validate())
	assert.Equal(t, "draft-02", catalog.Version)
	assert.InDelta(t, time.Now().UnixMilli(), catalog.GeneratedAt, float64(msf.DefaultCatalogInterval.Milliseconds()))
	endOfGroup, err := fill.Next(t.Context())
	require.NoError(t, err)
	assert.Equal(t, wire.FetchEndOfGroup, endOfGroup.Kind)

	initData := make(map[string]msf.InitData)
	for _, entry := range catalog.InitDataList {
		initData[entry.ID] = entry
	}
	require.Len(t, catalog.Tracks, 2)
	for _, described := range catalog.Tracks {
		ref, ok := initData[described.InitRef]
		require.True(t, ok, described.Name)
		assert.Equal(t, msf.InitDataTrackProperty, ref.Type)
		trackProps, err := loc.ParseTrackProperties(subscribeTo("bbb/"+described.Name, false).upstream.Reply().TrackProperties)
		require.NoError(t, err)
		switch described.Role {
		case msf.RoleVideo:
			assert.Equal(t, "0x0D", ref.Data)
			assert.NotEmpty(t, trackProps.VideoConfig)
		case msf.RoleAudio:
			assert.Equal(t, "0x0F", ref.Data)
			assert.NotEmpty(t, trackProps.AudioConfig)
		default:
			t.Errorf("unexpected role %q", described.Role)
		}
	}
}

// -msf on hand-built tracks: media objects show "key" and their latency
// (age on the fill) instead of raw properties, the track properties are
// decoded, -groups lines carry key@ and the latency range, the summary the
// latency totals; catalog objects print whole, validated, even with
// -groups.
func TestSubscribeMSF(t *testing.T) {
	avcC := []byte{0x01, 0x64, 0x00, 0x28, 0xff, 0xe1}
	videoProps, err := loc.AppendTrackProperties(nil, loc.TrackProperties{VideoConfig: avcC})
	require.NoError(t, err)
	videoName := wire.FullTrackName{Namespace: wire.Namespace{[]byte("bbb")}, Name: []byte("video")}
	catalogName := wire.FullTrackName{Namespace: wire.Namespace{[]byte("bbb")}, Name: []byte("catalog")}

	// newSource adds an empty track named name to a new cache and serves
	// it from a relay Peer.
	newSource := func(t *testing.T, name wire.FullTrackName, properties []byte) (*track.Track, moqtransport.Session) {
		t.Helper()
		srvT, cliT := moqtest.QUICPair(t)
		cache := track.NewCache()
		source, err := track.New(name, properties, track.Config{})
		require.NoError(t, err)
		require.NoError(t, cache.Add(source))
		serveRelay(t, srvT, cache, false)
		return source, cliT
	}
	appendFrame := func(t *testing.T, source *track.Track, group, object uint64, key bool) {
		t.Helper()
		props := objectProps(t, loc.ObjectProperties{Timestamp: uint64(time.Now().UnixMicro()), HasTimestamp: true,
			FrameMarking: &loc.FrameMarking{Start: true, End: true, Independent: key}})
		require.NoError(t, source.Append(&track.Object{Location: wire.Location{Group: group, Object: object}, Priority: 1,
			FirstInSubgroup: object == 0, Payload: []byte{0, 0, 1}, Properties: props}))
	}
	appendStatus := func(t *testing.T, source *track.Track, group, object uint64, status track.Status) {
		t.Helper()
		require.NoError(t, source.Append(&track.Object{Location: wire.Location{Group: group, Object: object}, Priority: 1, Status: status}))
	}
	// publishVideo publishes group 5 (objects 0 and 1 before subscribing,
	// so on the fill; 2 live), then group 6's keyframe and End of Track.
	publishVideo := func(t *testing.T, groups bool) []string {
		source, cliT := newSource(t, videoName, videoProps)
		appendFrame(t, source, 5, 0, true)
		appendFrame(t, source, 5, 1, false)
		out, done := subscribeInBackground(t, cliT, config{track: videoName, priority: 128, msf: true, groups: groups,
			filter: &wire.LocationFilter{Type: wire.FilterNextObject}, fill: true, fillGroups: 1})
		waitOutput(t, out, "fill complete")
		appendFrame(t, source, 5, 2, false)
		appendStatus(t, source, 5, 3, track.StatusEndOfGroup)
		waitOutput(t, out, "End") // group 6's stream mustn't overtake group 5's
		appendFrame(t, source, 6, 0, true)
		appendStatus(t, source, 6, 1, track.StatusEndOfTrack)
		require.NoError(t, waitResult(t, done))
		lines := stampedLines(out.String())
		assert.Len(t, linesWith(lines, "track properties: VIDEO_CONFIG avcC avc1.640028 (6 bytes)"), 1, out.String())
		assert.Empty(t, linesWith(lines, "props=["), "LOC properties are decoded")
		assert.Regexp(t, `; latency min/avg/max -?[\d.]+ms/-?[\d.]+ms/-?[\d.]+ms$`, lines[len(lines)-1])
		return lines
	}

	t.Run("objects", func(t *testing.T) {
		lines := publishVideo(t, false)
		for _, want := range []string{
			`^\{5,0\} fill subgroup=0 priority=1 key age=-?[\d.]+ms size=3$`,
			`^\{5,1\} fill subgroup=0 priority=1 age=-?[\d.]+ms size=3$`,
			`^\{5,2\} stream subgroup=0 priority=1 latency=-?[\d.]+ms size=3 Δ\S+$`,
			`^\{6,0\} stream subgroup=0 priority=1 first key latency=-?[\d.]+ms size=3 Δ\S+$`,
		} {
			matched := false
			for _, line := range lines {
				matched = matched || regexp.MustCompile(want).MatchString(line)
			}
			assert.True(t, matched, "no line matching %s in:\n%s", want, strings.Join(lines, "\n"))
		}
	})

	t.Run("groups", func(t *testing.T) {
		lines := publishVideo(t, true)
		assert.Len(t, linesWith(lines, "fill group 5: 2 objects 0..1 key@0, 6 bytes over "), 1, strings.Join(lines, "\n"))
		assert.Regexp(t, `, age -?[\d.]+ms–-?[\d.]+ms$`, linesWith(lines, "fill group 5:")[0])
		var live []string
		for _, line := range lines {
			if strings.HasPrefix(line, "group ") {
				live = append(live, line)
			}
		}
		require.Len(t, live, 2, strings.Join(lines, "\n"))
		assert.Regexp(t, `^group 5: 1 object 2, 3 bytes over 0s, latency -?[\d.]+ms–-?[\d.]+ms, End of Group$`, live[0])
		assert.Regexp(t, `^group 6: 1 object 0 \(first\) key@0, 3 bytes over 0s, latency -?[\d.]+ms–-?[\d.]+ms$`, live[1])
	})

	t.Run("catalog", func(t *testing.T) {
		source, cliT := newSource(t, catalogName, nil)
		catalog := msf.Catalog{Version: msf.CatalogVersion, GeneratedAt: 1_798_065_240_000, Tracks: []msf.Track{
			{Name: "video", Packaging: msf.PackagingLOC, Role: msf.RoleVideo, IsLive: true, Codec: "avc1.640028", Bitrate: 1, Framerate: 24}}}
		payload, err := json.Marshal(catalog)
		require.NoError(t, err)
		require.NoError(t, source.Append(&track.Object{Location: wire.Location{Group: 3}, Priority: 1, Payload: payload, FirstInSubgroup: true}))
		appendStatus(t, source, 3, 1, track.StatusEndOfGroup)

		out, done := subscribeInBackground(t, cliT, config{track: catalogName, priority: 0, msf: true, groups: true,
			filter: &wire.LocationFilter{Type: wire.FilterNextObject}, fill: true, fillGroups: 1})
		waitOutput(t, out, "fill complete")
		require.NoError(t, source.Append(&track.Object{Location: wire.Location{Group: 4}, Priority: 1, Payload: []byte("{oops"), FirstInSubgroup: true}))
		appendStatus(t, source, 4, 1, track.StatusEndOfTrack)
		require.NoError(t, waitResult(t, done))

		output := out.String()
		assert.Contains(t, output, "{3,0} fill subgroup=0 priority=1 size="+strconv.Itoa(len(payload))+
			" catalog draft-02, generated 2026-12-23 22:34:00.000Z, valid\n    {\n")
		assert.Contains(t, output, `    "version": "draft-02",`)
		assert.Regexp(t, `\{4,0\} stream subgroup=0 priority=1 first size=5 Δ\S+ catalog: not JSON: `, output)
		assert.NotContains(t, output, "group 3:", "catalog objects aren't summarised by -groups")
	})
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
