package wire

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var exampleNamespace = Namespace{[]byte("example"), []byte("live")}

func TestSubscribeNamespaceRoundTrip(t *testing.T) {
	for _, prefix := range []Namespace{{}, exampleNamespace} {
		in := &SubscribeNamespace{RequestID: 12, Prefix: prefix, Params: SubscriptionParams{AuthTokens: [][]byte{{0x01}}}}
		encoded, err := in.AppendBody(nil)
		require.NoError(t, err)
		out, err := DecodeSubscribeNamespace(encoded)
		require.NoError(t, err)
		assert.Equal(t, in.RequestID, out.RequestID)
		assert.True(t, out.Prefix.Equal(in.Prefix))
		assert.Equal(t, in.Params, out.Params)
	}
}

// Request ID, Track Namespace Prefix, parameters. An empty prefix is zero fields.
func TestSubscribeNamespaceBytes(t *testing.T) {
	encoded, err := (&SubscribeNamespace{RequestID: 2, Prefix: Namespace{[]byte("bbb")}}).AppendBody(nil)
	require.NoError(t, err)
	assert.Equal(t, []byte{0x02, 0x01, 0x03, 'b', 'b', 'b', 0x00}, encoded)
	encoded, err = (&SubscribeNamespace{RequestID: 2}).AppendBody(nil)
	require.NoError(t, err)
	assert.Equal(t, []byte{0x02, 0x00, 0x00}, encoded)
	assert.Equal(t, MsgSubscribeNamespace, (&SubscribeNamespace{}).Type())
}

func TestSubscribeNamespaceErrors(t *testing.T) {
	_, err := (&SubscribeNamespace{Params: SubscriptionParams{SubscriberPriority: 1, HasSubscriberPriority: true}}).AppendBody(nil)
	assert.Error(t, err)
	// SUBSCRIBER_PRIORITY (0x20, uint8 1) in a SUBSCRIBE_NAMESPACE closes the session.
	_, err = DecodeSubscribeNamespace([]byte{0x02, 0x00, 0x01, 0x20, 0x01})
	requireCode(t, err, ErrCodeInvalidParameter)
	_, err = DecodeSubscribeNamespace([]byte{0x02, 0x01, 0x00, 0x00}) // an empty field
	requireCode(t, err, ErrCodeInvalidTrackNamespace)
	_, err = DecodeSubscribeNamespace([]byte{0x02, 0x00, 0x00, 0x00}) // a trailing byte
	requireCode(t, err, ErrCodeMalformedMessage)
	tooMany := []byte{0x02, 33}
	for range 33 {
		tooMany = append(tooMany, 0x01, 'x')
	}
	_, err = DecodeSubscribeNamespace(append(tooMany, 0x00))
	requireCode(t, err, ErrCodeInvalidTrackNamespace)
}

func TestNamespaceMessages(t *testing.T) {
	encoded, err := (&NamespaceMessage{Suffix: Namespace{[]byte("42")}}).AppendBody(nil)
	require.NoError(t, err)
	assert.Equal(t, []byte{0x01, 0x02, '4', '2', 0x00}, encoded)
	namespace, err := DecodeNamespaceMessage(encoded)
	require.NoError(t, err)
	assert.True(t, namespace.Suffix.Equal(Namespace{[]byte("42")}))
	assert.Equal(t, MsgNamespace, namespace.Type())

	encoded, err = (&NamespaceDone{Suffix: exampleNamespace}).AppendBody(nil)
	require.NoError(t, err)
	assert.Equal(t, []byte{0x02, 0x07, 'e', 'x', 'a', 'm', 'p', 'l', 'e', 0x04, 'l', 'i', 'v', 'e'}, encoded)
	done, err := DecodeNamespaceDone(encoded)
	require.NoError(t, err)
	assert.True(t, done.Suffix.Equal(exampleNamespace))
	assert.Equal(t, MsgNamespaceDone, done.Type())

	// An empty suffix: the namespace equals the prefix.
	encoded, err = (&NamespaceMessage{}).AppendBody(nil)
	require.NoError(t, err)
	assert.Equal(t, []byte{0x00, 0x00}, encoded)
}

func TestNamespaceMessageErrors(t *testing.T) {
	// No parameter may appear in NAMESPACE: AUTHORIZATION_TOKEN (0x03) here closes the session.
	_, err := DecodeNamespaceMessage([]byte{0x00, 0x01, 0x03, 0x01, 0x00})
	requireCode(t, err, ErrCodeInvalidParameter)
	_, err = DecodeNamespaceMessage([]byte{0x01, 0x02, '4'})
	requireCode(t, err, ErrCodeMalformedMessage)
	_, err = DecodeNamespaceDone([]byte{0x00, 0x00}) // NAMESPACE_DONE has no parameters field
	requireCode(t, err, ErrCodeMalformedMessage)
}
