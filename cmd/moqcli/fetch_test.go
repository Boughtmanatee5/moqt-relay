package main

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/media"
	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport"
	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport/moqtest"
	"github.com/Boughtmanatee5/moqt-relay/internal/relay"
	"github.com/Boughtmanatee5/moqt-relay/internal/synthetic"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// fetchInBackground runs fetch and returns its output and result.
func fetchInBackground(t *testing.T, cliT moqtransport.Session, cfg config) (*syncBuffer, <-chan error) {
	t.Helper()
	cfg.fetch = true
	out := &syncBuffer{}
	done := make(chan error, 1)
	go func() { done <- fetch(t.Context(), cliT, cfg, out) }()
	return out, done
}

// moqcli fetch of a hand-built track: groups 5 (objects 0–2, End of Group)
// and 7 (objects 0–1), group 6 never published.
func TestFetch(t *testing.T) {
	newFetchSource := func(t *testing.T) moqtransport.Session {
		t.Helper()
		srvT, cliT := moqtest.QUICPair(t)
		cache := track.NewCache()
		source, err := track.New(synthetic.CounterTrack, nil, track.Config{})
		require.NoError(t, err)
		require.NoError(t, cache.Add(source))
		for _, location := range []wire.Location{{Group: 5}, {Group: 5, Object: 1}, {Group: 5, Object: 2}} {
			require.NoError(t, source.Append(&track.Object{Location: location, Priority: 1, Payload: []byte(location.String()), FirstInSubgroup: location.Object == 0}))
		}
		require.NoError(t, source.Append(&track.Object{Location: wire.Location{Group: 5, Object: 3}, Priority: 1, Status: track.StatusEndOfGroup}))
		for _, location := range []wire.Location{{Group: 7}, {Group: 7, Object: 1}} {
			require.NoError(t, source.Append(&track.Object{Location: location, Priority: 1, Payload: []byte(location.String()), FirstInSubgroup: location.Object == 0}))
		}
		serveRelay(t, srvT, cache, false)
		return cliT
	}

	t.Run("whole track", func(t *testing.T) {
		out, done := fetchInBackground(t, newFetchSource(t), config{track: synthetic.CounterTrack, priority: 128, verbose: true})
		require.NoError(t, waitResult(t, done))
		lines := stampedLines(out.String())
		assert.Len(t, linesWith(lines, "fetching moqt-relay#counter: request 0, largest object {7,1} (inside the range: the response ends there), track properties: none"), 1, out.String())
		fetched := linesWith(lines, " fetch subgroup=")
		require.Len(t, fetched, 5, out.String())
		assert.True(t, strings.HasPrefix(fetched[0], `{5,0} fetch subgroup=0 priority=1 size=5 payload="{5,0}"`), fetched[0])
		assert.True(t, strings.HasPrefix(fetched[4], "{7,1} fetch"), fetched[4])
		assert.Len(t, linesWith(lines, "fetch End of Group"), 1, out.String())
		assert.Len(t, linesWith(lines, "fetch the start..{4,end}: Unknown"), 1, out.String())
		assert.Len(t, linesWith(lines, "fetch {6,0}..{6,end}: Unknown"), 1, out.String())
		assert.Len(t, linesWith(lines, "fetch complete: 5 objects"), 1, out.String())
		assert.Len(t, linesWith(lines, "opened: FETCH for request 0"), 1, out.String())
		assert.Equal(t, "summary: 5 objects (25 bytes) in 2 groups over", lines[len(lines)-1][:len("summary: 5 objects (25 bytes) in 2 groups over")])
		assert.Contains(t, lines[len(lines)-1], "; streams: 1 seen; dropped: 0")
	})

	t.Run("range, descending, groups", func(t *testing.T) {
		filter, err := parseFetchRange("5,1", "7,0", -1)
		require.NoError(t, err)
		out, done := fetchInBackground(t, newFetchSource(t), config{track: synthetic.CounterTrack, priority: 128, groups: true,
			fetchFilter: filter, fetchDescending: true})
		require.NoError(t, waitResult(t, done))
		lines := stampedLines(out.String())
		assert.Len(t, linesWith(lines, "largest object beyond the range"), 1, out.String())
		groupLines := linesWith(lines, "fetch group ")
		require.Len(t, groupLines, 2, out.String())
		assert.True(t, strings.HasPrefix(groupLines[0], "fetch group 7: 1 object 0, 5 bytes over "), groupLines[0])
		assert.True(t, strings.HasPrefix(groupLines[1], "fetch group 5: 2 objects 1..2, 10 bytes over "), groupLines[1])
		assert.True(t, strings.HasSuffix(groupLines[1], ", End of Group"), groupLines[1])
		assert.Len(t, linesWith(lines, "fetch {6,0}..{6,end}: Unknown"), 1, out.String())
	})

	t.Run("refused", func(t *testing.T) {
		filter, err := parseFetchRange("9,0", "", -1)
		require.NoError(t, err)
		_, done := fetchInBackground(t, newFetchSource(t), config{track: synthetic.CounterTrack, priority: 128, fetchFilter: filter})
		err = waitResult(t, done)
		requireRejectedCode(t, err, wire.ReqErrInvalidRange)
	})
}

// moqcli fetch of a whole real GOP (-from G,0 -group-end 0, once the
// publisher has finished group G): every frame, the keyframe at object 0,
// End of Group, with their age shown by -msf.
func TestFetchMediaGOP(t *testing.T) {
	loaded, cache := publishPreparedMedia(t)
	video, ok := cache.Get(wire.FullTrackName{Namespace: media.DefaultNamespace, Name: []byte("video")})
	require.True(t, ok)
	first, _ := video.Largest()
	require.Eventually(t, func() bool { // the first group is complete
		largest, _ := video.Largest()
		return largest.Group > first.Group
	}, 5*time.Second, 10*time.Millisecond)

	srvT, cliT := moqtest.QUICPair(t)
	serveRelay(t, srvT, cache, false)
	filter, err := parseFetchRange(fmt.Sprintf("%d,0", first.Group), "", 0)
	require.NoError(t, err)
	out, done := fetchInBackground(t, cliT, config{track: video.Name(), priority: 128, groups: true, msf: true, fetchFilter: filter})
	require.NoError(t, waitResult(t, done))

	parsed := groupLines(t, out.String())
	require.Len(t, parsed, 1, out.String())
	gop := parsed[0]
	assert.True(t, gop.fill, "tagged fetch")
	assert.Equal(t, first.Group, gop.group)
	assert.Equal(t, len(loaded.GOPs[first.Group%uint64(len(loaded.GOPs))].Video), gop.objects)
	assert.Equal(t, "0", gop.keys)
	assert.True(t, gop.endOfGroup, out.String())
	assert.Contains(t, out.String(), "track properties: VIDEO_CONFIG avcC avc1.640028")
}

// requireRejectedCode checks err is a REQUEST_ERROR with code want.
func requireRejectedCode(t *testing.T, err error, want wire.RequestErrorCode) {
	t.Helper()
	rejected, ok := errors.AsType[*relay.RejectedError](err)
	require.True(t, ok, "want *relay.RejectedError, got %T: %v", err, err)
	assert.Equal(t, want, rejected.RequestError.Code)
}

func TestParseFetchRange(t *testing.T) {
	for _, tc := range []struct {
		from, to string
		groupEnd int
		want     *wire.LocationFilter
		err      string
	}{
		{groupEnd: -1},
		{from: "3,4", groupEnd: -1, want: &wire.LocationFilter{Type: wire.FilterAbsoluteStart, StartGroup: 3, StartObject: 4}},
		{from: "3,4", to: "5,1", groupEnd: -1, want: &wire.LocationFilter{Type: wire.FilterAbsoluteRange, StartGroup: 3, StartObject: 4, EndGroupDelta: 2, EndObject: 1}},
		{to: "2,0", groupEnd: -1, want: &wire.LocationFilter{Type: wire.FilterAbsoluteRange, EndGroupDelta: 2}},
		{from: "3,4", groupEnd: 2, want: &wire.LocationFilter{Type: wire.FilterAbsoluteStartGroupEnd, StartGroup: 3, StartObject: 4, EndGroupDelta: 2}},
		{groupEnd: 1, err: "-group-end needs -from"},
		{from: "3,4", to: "5,1", groupEnd: 0, err: "can't both be set"},
		{from: "3,4", to: "3,3", groupEnd: -1, err: "is before -from"},
		{from: "x", groupEnd: -1, err: "-from"},
		{from: "1,0", to: "y", groupEnd: -1, err: "-to"},
	} {
		got, err := parseFetchRange(tc.from, tc.to, tc.groupEnd)
		if tc.err != "" {
			assert.ErrorContains(t, err, tc.err, "%+v", tc)
			continue
		}
		require.NoError(t, err, "%+v", tc)
		assert.Equal(t, tc.want, got, "%+v", tc)
	}
}
