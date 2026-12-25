package relay

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Boughtmanatee5/moqt-relay/internal/moqtransport/moqtest"
	"github.com/Boughtmanatee5/moqt-relay/internal/track"
	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// namespaceOf parses "a/b" into a namespace ("" is empty).
func namespaceOf(text string) wire.Namespace {
	if text == "" {
		return wire.Namespace{}
	}
	var namespace wire.Namespace
	for _, field := range strings.Split(text, "/") {
		namespace = append(namespace, []byte(field))
	}
	return namespace
}

// addNamedTrack adds an empty track namespace/name to the relay's cache.
func (pp *peerPair) addNamedTrack(t *testing.T, namespace, name string) wire.FullTrackName {
	t.Helper()
	fullName := wire.FullTrackName{Namespace: namespaceOf(namespace), Name: []byte(name)}
	cached, err := track.New(fullName, nil, track.Config{})
	require.NoError(t, err)
	require.NoError(t, pp.cache.Add(cached))
	return fullName
}

// nextNamespace returns the subscription's next event as "+ns (suffix)" or
// "-ns (suffix)", failing if none comes.
func nextNamespace(t *testing.T, subscription *NamespaceSubscription) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	event, err := subscription.Next(ctx)
	require.NoError(t, err)
	sign := "+"
	if event.Done {
		sign = "-"
	}
	return sign + event.Namespace.String() + " (" + event.Suffix.String() + ")"
}

// noNamespaceEvent checks nothing more arrives soon.
func noNamespaceEvent(t *testing.T, subscription *NamespaceSubscription) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	event, err := subscription.Next(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded, "unexpected %+v", event)
}

// The namespaces under a prefix, sorted, with suffixes; an empty prefix
// lists all; then NAMESPACE and NAMESPACE_DONE as tracks come and go.
func TestSubscribeNamespace(t *testing.T) {
	for _, tr := range moqtest.Transports {
		t.Run(tr.Name, func(t *testing.T) {
			pp := newPeerPair(t, tr.Pair, tr.WebTransport)
			pp.addNamedTrack(t, "live/b", "video")
			pp.addNamedTrack(t, "live/a", "video")
			pp.addNamedTrack(t, "live/a", "audio")
			pp.addNamedTrack(t, "bbb", "video")

			everything, err := pp.client.SubscribeNamespace(t.Context(), pp.clientSn, wire.Namespace{})
			require.NoError(t, err)
			assert.Equal(t, "+bbb (bbb)", nextNamespace(t, everything))
			assert.Equal(t, "+live/a (live/a)", nextNamespace(t, everything))
			assert.Equal(t, "+live/b (live/b)", nextNamespace(t, everything))
			noNamespaceEvent(t, everything)

			live, err := pp.client.SubscribeNamespace(t.Context(), pp.clientSn, namespaceOf("live"))
			require.NoError(t, err)
			assert.Equal(t, "+live/a (a)", nextNamespace(t, live))
			assert.Equal(t, "+live/b (b)", nextNamespace(t, live))

			added := pp.addNamedTrack(t, "live/c", "video")
			assert.Equal(t, "+live/c (c)", nextNamespace(t, live))
			assert.Equal(t, "+live/c (live/c)", nextNamespace(t, everything))
			pp.addNamedTrack(t, "other", "x")
			assert.Equal(t, "+other (other)", nextNamespace(t, everything))
			noNamespaceEvent(t, live) // not under live

			pp.cache.Remove(added)
			assert.Equal(t, "-live/c (c)", nextNamespace(t, live))
			pp.cache.Remove(wire.FullTrackName{Namespace: namespaceOf("live/a"), Name: []byte("video")})
			noNamespaceEvent(t, live) // live/a still has its audio track
		})
	}
}

// A prefix update: REQUEST_OK implies NAMESPACE_DONE for advertised
// namespaces no longer matching; newly matching ones are announced, with
// suffixes relative to the new prefix; ones still matching aren't re-sent.
func TestSubscribeNamespaceUpdatePrefix(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	pp.addNamedTrack(t, "live/a", "video")
	pp.addNamedTrack(t, "live/a/x", "video")
	pp.addNamedTrack(t, "live/b", "video")
	pp.addNamedTrack(t, "bbb", "video")

	subscription, err := pp.client.SubscribeNamespace(t.Context(), pp.clientSn, namespaceOf("live"))
	require.NoError(t, err)
	assert.Equal(t, "+live/a (a)", nextNamespace(t, subscription))
	assert.Equal(t, "+live/a/x (a/x)", nextNamespace(t, subscription))
	assert.Equal(t, "+live/b (b)", nextNamespace(t, subscription))

	require.NoError(t, subscription.UpdatePrefix(t.Context(), namespaceOf("live/a")))
	assert.Equal(t, "live/a", subscription.Prefix().String())
	assert.Equal(t, "-live/b ()", nextNamespace(t, subscription), "implied by REQUEST_OK")
	noNamespaceEvent(t, subscription) // live/a and live/a/x still match: not re-sent

	pp.addNamedTrack(t, "live/a/y", "video")
	assert.Equal(t, "+live/a/y (y)", nextNamespace(t, subscription), "suffixes are relative to the new prefix")

	require.NoError(t, subscription.UpdatePrefix(t.Context(), wire.Namespace{}))
	assert.Equal(t, "+bbb (bbb)", nextNamespace(t, subscription))
	assert.Equal(t, "+live/b (live/b)", nextNamespace(t, subscription))
	noNamespaceEvent(t, subscription)

	// A reserved prefix is refused, which ends the request.
	err = subscription.UpdatePrefix(t.Context(), namespaceOf("."))
	requireRejected(t, err, wire.ReqErrDoesNotExist)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err = subscription.Next(ctx)
	assert.ErrorIs(t, err, io.EOF)
}

func TestSubscribeNamespaceReserved(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	_, err := pp.client.SubscribeNamespace(t.Context(), pp.clientSn, namespaceOf("./x"))
	requireRejected(t, err, wire.ReqErrDoesNotExist)
}

// Cancel ends the subscription; the session carries on.
func TestSubscribeNamespaceCancel(t *testing.T) {
	pp := newPeerPair(t, moqtest.QUICPair, false)
	pp.addNamedTrack(t, "bbb", "video")
	subscription, err := pp.client.SubscribeNamespace(t.Context(), pp.clientSn, wire.Namespace{})
	require.NoError(t, err)
	assert.Equal(t, "+bbb (bbb)", nextNamespace(t, subscription))
	subscription.Cancel()
	subscription.Cancel()
	_, err = subscription.Next(t.Context())
	assert.ErrorIs(t, err, context.Canceled)
	assert.ErrorIs(t, subscription.UpdatePrefix(t.Context(), wire.Namespace{}), context.Canceled)

	again, err := pp.client.SubscribeNamespace(t.Context(), pp.clientSn, wire.Namespace{})
	require.NoError(t, err)
	assert.Equal(t, "+bbb (bbb)", nextNamespace(t, again))
}

// The subscriber's checks: NAMESPACE_DONE for a namespace never announced is
// UNEXPECTED_MESSAGE (T§4.2), as is any other message; a repeated NAMESPACE
// (parameters changed, T§9.15) isn't a new event.
func TestNamespaceSubscriptionChecks(t *testing.T) {
	subscription := &NamespaceSubscription{prefix: namespaceOf("live"), advertised: make(map[wire.Key]wire.Namespace), changed: make(chan struct{})}
	body := func(message wire.Message) []byte {
		encoded, err := message.AppendBody(nil)
		require.NoError(t, err)
		return encoded
	}
	err := subscription.handle(wire.MsgNamespaceDone, body(&wire.NamespaceDone{Suffix: namespaceOf("a")}))
	requireProtocolCode(t, err, wire.ErrCodeUnexpectedMessage)

	require.NoError(t, subscription.handle(wire.MsgNamespace, body(&wire.NamespaceMessage{Suffix: namespaceOf("a")})))
	require.NoError(t, subscription.handle(wire.MsgNamespace, body(&wire.NamespaceMessage{Suffix: namespaceOf("a")})))
	require.Len(t, subscription.events, 1)
	assert.Equal(t, "live/a", subscription.events[0].Namespace.String())

	require.NoError(t, subscription.handle(wire.MsgNamespaceDone, body(&wire.NamespaceDone{Suffix: namespaceOf("a")})))
	require.Len(t, subscription.events, 2)
	assert.True(t, subscription.events[1].Done)

	err = subscription.handle(wire.MsgSubscribe, nil)
	requireProtocolCode(t, err, wire.ErrCodeUnexpectedMessage)
}

func requireProtocolCode(t *testing.T, err error, want wire.SessionErrorCode) {
	t.Helper()
	protocolErr, ok := err.(*wire.ProtocolError)
	require.True(t, ok, "want *wire.ProtocolError, got %T: %v", err, err)
	assert.Equal(t, want, protocolErr.Code)
}
