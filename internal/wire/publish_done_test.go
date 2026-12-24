package wire

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPublishDoneEncoding(t *testing.T) {
	in := &PublishDone{Status: DoneTrackEnded, StreamCount: 3, Reason: "end"}
	encoded, err := in.AppendBody(nil)
	require.NoError(t, err)
	assert.Equal(t, []byte{0x02, 0x03, 0x03, 'e', 'n', 'd'}, encoded)
	out, err := DecodePublishDone(encoded)
	require.NoError(t, err)
	assert.Equal(t, in, out)

	unknown := &PublishDone{Status: DoneMalformedTrack, StreamCount: StreamCountUnknown}
	encoded, err = unknown.AppendBody(nil)
	require.NoError(t, err)
	out, err = DecodePublishDone(encoded)
	require.NoError(t, err)
	assert.Equal(t, unknown, out)
}

func TestPublishDoneDecodeErrors(t *testing.T) {
	long := append([]byte{0x02, 0x00}, AppendVarint(nil, MaxReasonPhraseBytes+1)...)
	long = append(long, strings.Repeat("x", MaxReasonPhraseBytes+1)...)
	_, err := DecodePublishDone(long)
	requireCode(t, err, ErrCodeFieldLengthExceeded)
	_, err = DecodePublishDone([]byte{0x02, 0x00})
	requireCode(t, err, ErrCodeMalformedMessage)
	_, err = DecodePublishDone([]byte{0x02, 0x00, 0x00, 0x00})
	requireCode(t, err, ErrCodeMalformedMessage) // a trailing byte
}
