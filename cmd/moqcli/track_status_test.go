package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/loc"
	"github.com/Boughtmanatee5/moqt-relay/internal/media"
	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport/moqtest"
	"github.com/Boughtmanatee5/moqt-relay/internal/msf"
	"github.com/Boughtmanatee5/moqt-relay/internal/synthetic"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// runTrackStatus runs track-status against cache and returns its output
// and result.
func runTrackStatus(t *testing.T, cache *track.Cache, cfg config) (string, error) {
	t.Helper()
	srvT, cliT := moqtest.QUICPair(t)
	serveRelay(t, srvT, cache, false)
	out := &syncBuffer{}
	err := trackStatus(t.Context(), cliT, cfg, out)
	return out.String(), err
}

func TestTrackStatusCommand(t *testing.T) {
	cache := track.NewCache()
	source, err := track.New(synthetic.CounterTrack, []byte{0x10, 0x05}, track.Config{})
	require.NoError(t, err)
	require.NoError(t, cache.Add(source))

	out, err := runTrackStatus(t, cache, config{track: synthetic.CounterTrack})
	require.NoError(t, err)
	lines := stampedLines(out)
	assert.Equal(t, "track status moqt-relay#counter: largest object none (nothing published yet), expires none, track properties: 0x10=5", lines[len(lines)-1])

	require.NoError(t, source.Append(&track.Object{Location: wire.Location{Group: 3, Object: 2}, Priority: 1, Payload: []byte("x")}))
	out, err = runTrackStatus(t, cache, config{track: synthetic.CounterTrack})
	require.NoError(t, err)
	lines = stampedLines(out)
	assert.Equal(t, "track status moqt-relay#counter: largest object {3,2}, expires none, track properties: 0x10=5", lines[len(lines)-1])

	_, err = runTrackStatus(t, cache, config{track: wire.FullTrackName{Namespace: synthetic.CounterTrack.Namespace, Name: []byte("nope")}})
	requireRejectedCode(t, err, wire.ReqErrDoesNotExist)
	assert.ErrorContains(t, err, "track status for moqt-relay#nope: ")
}

// The real media's tracks with -msf: the codec configs decoded, and the
// catalog with no properties.
func TestTrackStatusMedia(t *testing.T) {
	loaded, cache := publishPreparedMedia(t)
	for _, tc := range []struct {
		name string
		want string
	}{
		{"video", "track properties: " + describeTrackProperties(mustTrackProperties(t, loc.TrackProperties{VideoConfig: loaded.VideoConfig}))},
		{"audio", "track properties: AUDIO_CONFIG AAC-LC (mp4a.40.2) 48000 Hz 2 ch"},
		{msf.CatalogTrackName, "track properties: none"},
	} {
		name := wire.FullTrackName{Namespace: media.DefaultNamespace, Name: []byte(tc.name)}
		out, err := runTrackStatus(t, cache, config{track: name, msf: true})
		require.NoError(t, err)
		assert.Contains(t, out, "track status bbb#"+tc.name+": largest object {", tc.name)
		assert.Contains(t, out, tc.want, tc.name)
	}
}

func mustTrackProperties(t *testing.T, props loc.TrackProperties) []byte {
	t.Helper()
	encoded, err := loc.AppendTrackProperties(nil, props)
	require.NoError(t, err)
	return encoded
}
