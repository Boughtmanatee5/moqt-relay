package wire

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Golden tables transcribed from the IANA tables in T§16.12 (draft -23),
// independently of the constants, so a typo in either shows up here.

var sessionGolden = map[string]uint64{
	"NO_ERROR": 0x0, "INTERNAL_ERROR": 0x1, "UNAUTHORIZED": 0x2, "PROTOCOL_VIOLATION": 0x3,
	"INVALID_REQUEST_ID": 0x4, "DUPLICATE_TRACK_ALIAS": 0x5, "MALFORMED_KEY_VALUE": 0x6,
	"INVALID_PATH": 0x8, "MALFORMED_PATH": 0x9, "GOAWAY_TIMEOUT": 0x10,
	"CONTROL_MESSAGE_TIMEOUT": 0x11, "DATA_STREAM_TIMEOUT": 0x12, "AUTH_TOKEN_CACHE_OVERFLOW": 0x13,
	"DUPLICATE_AUTH_TOKEN_ALIAS": 0x14, "MALFORMED_AUTH_TOKEN": 0x16, "UNKNOWN_AUTH_TOKEN_ALIAS": 0x17,
	"EXPIRED_AUTH_TOKEN": 0x18, "INVALID_AUTHORITY": 0x19, "MALFORMED_AUTHORITY": 0x1A,
	"TOO_MANY_REQUEST_UPDATES": 0x1B, "INVALID_STREAM_HEADER": 0x200, "MALFORMED_OBJECT": 0x201,
	"INVALID_OBJECT_STATUS": 0x202, "TRUNCATED_OBJECT": 0x203, "MALFORMED_MESSAGE": 0x300,
	"INVALID_FIELD": 0x301, "INVALID_TRACK_NAMESPACE": 0x302, "UNEXPECTED_MESSAGE": 0x303,
	"ROLE_VIOLATION": 0x304, "INVALID_PARAMETER": 0x305, "CLOSED_CONTROL_STREAM": 0x306,
	"DELTA_ENCODING_OVERFLOW": 0x400, "FIELD_LENGTH_EXCEEDED": 0x401,
}

var requestGolden = map[string]uint64{
	"INTERNAL_ERROR": 0x0, "UNAUTHORIZED": 0x1, "TIMEOUT": 0x2, "NOT_SUPPORTED": 0x3,
	"MALFORMED_AUTH_TOKEN": 0x4, "EXPIRED_AUTH_TOKEN": 0x5, "GOING_AWAY": 0x6,
	"EXCESSIVE_LOAD": 0x9, "UNAVAILABLE": 0xA, "DOES_NOT_EXIST": 0x10, "INVALID_RANGE": 0x11,
	"MALFORMED_TRACK": 0x12, "UNINTERESTED": 0x20, "NAMESPACE_TOO_LARGE": 0x31,
	"UNSUPPORTED_EXTENSION": 0x33, "REDIRECT": 0x34, "CONFLICTING_FILTERS": 0x35,
	"INVALID_FILTER": 0x36,
}

var publishDoneGolden = map[string]uint64{
	"INTERNAL_ERROR": 0x0, "UNAUTHORIZED": 0x1, "TRACK_ENDED": 0x2, "GOING_AWAY": 0x4,
	"TOO_FAR_BEHIND": 0x5, "EXPIRED": 0x6, "EXPIRED_AUTH_TOKEN": 0x7, "UPDATE_FAILED": 0x8,
	"EXCESSIVE_LOAD": 0x9, "MALFORMED_TRACK": 0x12,
}

var streamGolden = map[string]uint64{
	"INTERNAL_ERROR": 0x0, "CANCELLED": 0x1, "DELIVERY_TIMEOUT": 0x2, "SESSION_CLOSED": 0x3,
	"GOING_AWAY": 0x4, "TOO_FAR_BEHIND": 0x5, "EXPIRED_AUTH_TOKEN": 0x7, "EXCESSIVE_LOAD": 0x9,
	"MALFORMED_TRACK": 0x12,
}

// checkNames compares a name table against a golden table: same names, same
// values, no duplicates in either direction.
func checkNames[C ~uint64 | ~uint32](t *testing.T, names map[C]string, golden map[string]uint64) {
	t.Helper()
	assert.Len(t, names, len(golden), "name table and draft table differ in size")
	seen := map[string]bool{}
	for code, name := range names {
		assert.False(t, seen[name], "duplicate name %s", name)
		seen[name] = true
		want, ok := golden[name]
		if assert.True(t, ok, "name %s not in the draft table", name) {
			assert.Equal(t, want, uint64(code), "%s", name)
		}
	}
}

func TestErrorCodeTables(t *testing.T) {
	t.Run("session", func(t *testing.T) { checkNames(t, sessionErrorNames, sessionGolden) })
	t.Run("request", func(t *testing.T) { checkNames(t, requestErrorNames, requestGolden) })
	t.Run("publish done", func(t *testing.T) { checkNames(t, publishDoneNames, publishDoneGolden) })
	t.Run("stream", func(t *testing.T) { checkNames(t, streamErrorNames, streamGolden) })
}

func TestErrorCodeConstants(t *testing.T) {
	// Spot-check that constants are wired to the right names and spaces; the
	// overlapping values are the ones a mix-up would hit.
	assert.Equal(t, "INTERNAL_ERROR", ErrCodeInternalError.String())
	assert.Equal(t, SessionErrorCode(0x1), ErrCodeInternalError)
	assert.Equal(t, RequestErrorCode(0x0), ReqErrInternalError)
	assert.Equal(t, PublishDoneCode(0x0), DoneInternalError)
	assert.Equal(t, StreamErrorCode(0x0), StreamErrInternalError)

	assert.Equal(t, "UNAUTHORIZED", ErrCodeUnauthorized.String())
	assert.Equal(t, SessionErrorCode(0x2), ErrCodeUnauthorized)
	assert.Equal(t, RequestErrorCode(0x1), ReqErrUnauthorized)

	assert.Equal(t, "DOES_NOT_EXIST", ReqErrDoesNotExist.String())
	assert.Equal(t, "TRACK_ENDED", DoneTrackEnded.String())
	assert.Equal(t, "CANCELLED", StreamErrCancelled.String())
	assert.Equal(t, "MALFORMED_MESSAGE", ErrCodeMalformedMessage.String())
}

func TestStringUnknownAndGrease(t *testing.T) {
	assert.Equal(t, "UNKNOWN(0x7)", SessionErrorCode(0x7).String())
	assert.Equal(t, "GREASE(0x9d)", RequestErrorCode(0x9D).String())
	assert.Equal(t, "GREASE(0x11c)", PublishDoneCode(0x11C).String())
	assert.Equal(t, "UNKNOWN(0xffffffff)", StreamErrorCode(math.MaxUint32).String())
}

func TestCanonical(t *testing.T) {
	// Known codes are unchanged.
	assert.Equal(t, ErrCodeProtocolViolation, ErrCodeProtocolViolation.Canonical())
	assert.Equal(t, ReqErrDoesNotExist, ReqErrDoesNotExist.Canonical())
	assert.Equal(t, DoneTrackEnded, DoneTrackEnded.Canonical())
	assert.Equal(t, StreamErrCancelled, StreamErrCancelled.Canonical())

	// Unknown and grease codes become INTERNAL_ERROR for their own space (T§13):
	// 0x1 for sessions, 0x0 for the others.
	// 0x7F is unknown in every space (0x7 wouldn't be: it's PUBLISH_DONE's EXPIRED_AUTH_TOKEN).
	for _, c := range []uint64{0x7F, 0x9D, 0x11C, 0x3fffffffffffffde, math.MaxUint64} {
		assert.Equal(t, SessionErrorCode(0x1), SessionErrorCode(c).Canonical(), "%#x", c)
		assert.Equal(t, RequestErrorCode(0x0), RequestErrorCode(c).Canonical(), "%#x", c)
		assert.Equal(t, PublishDoneCode(0x0), PublishDoneCode(c).Canonical(), "%#x", c)
	}
	assert.Equal(t, StreamErrInternalError, StreamErrorCode(0x9D).Canonical())
	assert.Equal(t, StreamErrInternalError, StreamErrorCode(math.MaxUint32).Canonical())
}

func TestIsGrease(t *testing.T) {
	for _, v := range []uint64{0x9D, 0x11C, 0x19B, 0x3fffffffffffffde} {
		assert.True(t, IsGrease(v), "%#x", v)
	}
	for _, v := range []uint64{0x0, 0x9C, 0x9E, 0x11B, 0x11D, 0x300} {
		assert.False(t, IsGrease(v), "%#x", v)
	}
	// No defined code in any space is a grease value.
	for _, golden := range []map[string]uint64{sessionGolden, requestGolden, publishDoneGolden, streamGolden} {
		for name, v := range golden {
			assert.False(t, IsGrease(v), "%s", name)
		}
	}
}

func TestStreamCodesFitTransport(t *testing.T) {
	// moqtransport's Reset/Stop take uint32 (WebTransport's limit).
	for name, v := range streamGolden {
		require.LessOrEqual(t, v, uint64(math.MaxUint32), "%s", name)
	}
}

func TestProtocolErrorString(t *testing.T) {
	err := &ProtocolError{ErrCodeInvalidParameter, "unknown parameter 0x30"}
	assert.Equal(t, "wire: unknown parameter 0x30 (INVALID_PARAMETER 0x305)", err.Error())
}
