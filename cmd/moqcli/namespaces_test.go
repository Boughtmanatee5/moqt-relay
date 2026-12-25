package main

import (
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport/moqtest"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// addNamespaceTrack adds an empty track in namespace to cache.
func addNamespaceTrack(t *testing.T, cache *track.Cache, namespace string) {
	t.Helper()
	fields, err := parseNamespace(namespace)
	require.NoError(t, err)
	created, err := track.New(wire.FullTrackName{Namespace: fields, Name: []byte("video")}, nil, track.Config{})
	require.NoError(t, err)
	require.NoError(t, cache.Add(created))
}

// namespacesInBackground runs namespaces against cache.
func namespacesInBackground(t *testing.T, cache *track.Cache, cfg config) (*syncBuffer, <-chan error) {
	t.Helper()
	srvT, cliT := moqtest.QUICPair(t)
	serveRelay(t, srvT, cache, false)
	cfg.namespaces = true
	out := &syncBuffer{}
	done := make(chan error, 1)
	go func() { done <- namespaces(t.Context(), cliT, cfg, out) }()
	return out, done
}

// The initial set, then a prefix command (with the NAMESPACE_DONE it
// implies printed), a namespace appearing, and quit.
func TestNamespacesCommand(t *testing.T) {
	cache := track.NewCache()
	addNamespaceTrack(t, cache, "live/a")
	addNamespaceTrack(t, cache, "bbb")
	commandsReader, commands := io.Pipe()
	t.Cleanup(func() { _ = commands.Close() })
	out, done := namespacesInBackground(t, cache, config{commands: commandsReader})

	waitOutput(t, out, "NAMESPACE live/a")
	_, err := io.WriteString(commands, "prefix live\n")
	require.NoError(t, err)
	waitOutput(t, out, "NAMESPACE_DONE bbb")
	addNamespaceTrack(t, cache, "live/b")
	addNamespaceTrack(t, cache, "other")
	waitOutput(t, out, "NAMESPACE live/b")
	_, err = io.WriteString(commands, "prefix ./x\n")
	require.NoError(t, err)
	waitOutput(t, out, "the relay ended the namespace subscription")
	require.NoError(t, waitResult(t, done))

	lines := stampedLines(out.String())
	body := lines[1 : len(lines)-1] // without the peer line and the summary
	require.Len(t, body, 8, out.String())
	assert.Equal(t, []string{
		"subscribed to namespaces under (all)",
		"NAMESPACE bbb",
		"NAMESPACE live/a",
		"prefix live: REQUEST_OK",
		"NAMESPACE_DONE bbb", // implied by the REQUEST_OK
		"NAMESPACE live/b",
		`prefix ./x: REQUEST_ERROR DOES_NOT_EXIST "reserved namespace"`,
		"the relay ended the namespace subscription",
	}, body)
	assert.Contains(t, lines[len(lines)-1], "summary: 3 namespaces announced, 2 active, over ")
}

// -for ends it after the initial set; a prefix narrows it, with whole
// namespaces printed; a reserved prefix is refused.
func TestNamespacesFor(t *testing.T) {
	cache := track.NewCache()
	addNamespaceTrack(t, cache, "live/a")
	addNamespaceTrack(t, cache, "bbb")
	prefix, err := parseNamespace("live")
	require.NoError(t, err)
	out, done := namespacesInBackground(t, cache, config{namespacePrefix: prefix, namespacesFor: 100 * time.Millisecond})
	require.NoError(t, waitResult(t, done))
	lines := stampedLines(out.String())
	assert.Equal(t, "subscribed to namespaces under live", lines[1])
	assert.Equal(t, "NAMESPACE live/a", lines[2])
	assert.Contains(t, lines[3], "summary: 1 namespace announced, 1 active")

	reserved, err := parseNamespace(".")
	require.NoError(t, err)
	_, done = namespacesInBackground(t, cache, config{namespacePrefix: reserved, namespacesFor: time.Second})
	requireRejectedCode(t, waitResult(t, done), wire.ReqErrDoesNotExist)
}

func TestParseNamespace(t *testing.T) {
	empty, err := parseNamespace("")
	require.NoError(t, err)
	assert.Empty(t, empty)
	namespace, err := parseNamespace("a/b")
	require.NoError(t, err)
	assert.Equal(t, "a/b", namespace.String())
	_, err = parseNamespace("a//b")
	assert.ErrorContains(t, err, "empty field")
	long := "x"
	for range 32 {
		long += "/x"
	}
	_, err = parseNamespace(long)
	assert.ErrorContains(t, err, "more than 32 fields")
}

// The relay's -media namespace.
func TestNamespacesMedia(t *testing.T) {
	_, cache := publishPreparedMedia(t)
	out, done := namespacesInBackground(t, cache, config{namespacesFor: 100 * time.Millisecond})
	require.NoError(t, waitResult(t, done))
	assert.Equal(t, "NAMESPACE bbb", stampedLines(out.String())[2], out.String())
}
