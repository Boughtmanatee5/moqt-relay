package wire

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// REQUEST_ERROR(NOT_SUPPORTED, don't retry, "not supported yet"): Phase 3's
// reply to every request.
var (
	notSupported     = &RequestError{Code: ReqErrNotSupported, Reason: "not supported yet"}
	notSupportedBody = append([]byte{0x03, 0x00, 0x11}, "not supported yet"...)
)

func TestRequestErrorEncoding(t *testing.T) {
	got, err := notSupported.AppendBody(nil)
	require.NoError(t, err)
	assert.Equal(t, notSupportedBody, got)

	m, err := DecodeRequestError(notSupportedBody)
	require.NoError(t, err)
	assert.Equal(t, ReqErrNotSupported, m.Code)
	assert.Zero(t, m.RetryInterval)
	assert.Equal(t, "not supported yet", m.Reason)
	assert.Empty(t, m.Details)
}

func TestRequestErrorWithDetails(t *testing.T) {
	in := &RequestError{
		Code:          ReqErrRedirect,
		RetryInterval: RetryAfter(250 * time.Millisecond),
		Reason:        "moved",
		Details:       KeyValues{{Type: DetailRedirect, Bytes: []byte{0x00}}, {Type: 0x9D, Bytes: []byte("g")}},
	}
	b, err := in.AppendBody(nil)
	require.NoError(t, err)
	out, err := DecodeRequestError(b)
	require.NoError(t, err)
	assert.Equal(t, uint64(251), out.RetryInterval, "250 ms + 1")
	assert.Equal(t, in, out)
}

func TestRequestErrorRedirectNeedsDetail(t *testing.T) {
	b, err := (&RequestError{Code: ReqErrRedirect, Reason: "moved"}).AppendBody(nil)
	require.NoError(t, err)
	_, err = DecodeRequestError(b)
	requireCode(t, err, ErrCodeMalformedMessage)
}

func TestRequestErrorUnknownCodeKept(t *testing.T) {
	b, err := (&RequestError{Code: 0x9D}).AppendBody(nil) // a grease code
	require.NoError(t, err)
	m, err := DecodeRequestError(b)
	require.NoError(t, err, "an unknown code must not fail decoding")
	assert.Equal(t, RequestErrorCode(0x9D), m.Code)
	assert.Equal(t, ReqErrInternalError, m.Code.Canonical())
}

func TestRequestErrorMalformed(t *testing.T) {
	_, err := DecodeRequestError([]byte{0x03, 0x00, 0x05, 'a'}) // reason truncated
	requireCode(t, err, ErrCodeMalformedMessage)
	_, err = DecodeRequestError(nil)
	requireCode(t, err, ErrCodeMalformedMessage)
}

func FuzzRequestError(f *testing.F) {
	f.Add(notSupportedBody)
	f.Fuzz(func(t *testing.T, in []byte) {
		m, err := DecodeRequestError(in) // must never panic
		if err != nil {
			return
		}
		b, err := m.AppendBody(nil)
		require.NoError(t, err)
		again, err := DecodeRequestError(b)
		require.NoError(t, err)
		assert.Equal(t, m, again)
	})
}
