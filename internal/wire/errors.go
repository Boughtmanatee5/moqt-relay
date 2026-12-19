package wire

import "fmt"

// MOQT has four separate error-code spaces (T§12). Numbers overlap between
// them (INTERNAL_ERROR is 0x1 for sessions but 0x0 elsewhere), so each space
// has its own type and name prefix.
//
// Unknown codes in any space, including grease values, MUST be treated as
// INTERNAL_ERROR for that space (T§13): use Canonical. An unknown code in
// REQUEST_ERROR or PUBLISH_DONE must never close the session.

// IsGrease reports whether v is a reserved grease value: 0x7f*N + 0x9D (T§13).
func IsGrease(v uint64) bool { return v >= 0x9D && (v-0x9D)%0x7f == 0 }

// codeString formats a code for logs: its registry name, or GREASE/UNKNOWN.
func codeString[C ~uint64 | ~uint32](c C, names map[C]string) string {
	if name, ok := names[c]; ok {
		return name
	}
	if IsGrease(uint64(c)) {
		return fmt.Sprintf("GREASE(%#x)", uint64(c))
	}
	return fmt.Sprintf("UNKNOWN(%#x)", uint64(c))
}

// --- Session termination codes (T§12.2) ---

// SessionErrorCode closes a session. It is sent in CONNECTION_CLOSE (native
// QUIC) or CLOSE_WEBTRANSPORT_SESSION (T§6.6).
type SessionErrorCode uint64

const (
	ErrCodeNoError                 SessionErrorCode = 0x0
	ErrCodeInternalError           SessionErrorCode = 0x1
	ErrCodeUnauthorized            SessionErrorCode = 0x2
	ErrCodeProtocolViolation       SessionErrorCode = 0x3
	ErrCodeInvalidRequestID        SessionErrorCode = 0x4
	ErrCodeDuplicateTrackAlias     SessionErrorCode = 0x5
	ErrCodeMalformedKeyValue       SessionErrorCode = 0x6
	ErrCodeInvalidPath             SessionErrorCode = 0x8
	ErrCodeMalformedPath           SessionErrorCode = 0x9
	ErrCodeGoawayTimeout           SessionErrorCode = 0x10
	ErrCodeControlMessageTimeout   SessionErrorCode = 0x11
	ErrCodeDataStreamTimeout       SessionErrorCode = 0x12
	ErrCodeAuthTokenCacheOverflow  SessionErrorCode = 0x13
	ErrCodeDuplicateAuthTokenAlias SessionErrorCode = 0x14
	ErrCodeMalformedAuthToken      SessionErrorCode = 0x16
	ErrCodeUnknownAuthTokenAlias   SessionErrorCode = 0x17
	ErrCodeExpiredAuthToken        SessionErrorCode = 0x18
	ErrCodeInvalidAuthority        SessionErrorCode = 0x19
	ErrCodeMalformedAuthority      SessionErrorCode = 0x1A
	ErrCodeTooManyRequestUpdates   SessionErrorCode = 0x1B
	// 0x200-0x2FF: data stream and datagram errors
	ErrCodeInvalidStreamHeader SessionErrorCode = 0x200
	ErrCodeMalformedObject     SessionErrorCode = 0x201
	ErrCodeInvalidObjectStatus SessionErrorCode = 0x202
	ErrCodeTruncatedObject     SessionErrorCode = 0x203
	// 0x300-0x3FF: control stream and control message errors
	ErrCodeMalformedMessage      SessionErrorCode = 0x300
	ErrCodeInvalidField          SessionErrorCode = 0x301
	ErrCodeInvalidTrackNamespace SessionErrorCode = 0x302
	ErrCodeUnexpectedMessage     SessionErrorCode = 0x303
	ErrCodeRoleViolation         SessionErrorCode = 0x304
	ErrCodeInvalidParameter      SessionErrorCode = 0x305
	ErrCodeClosedControlStream   SessionErrorCode = 0x306
	// 0x400-0x4FF: errors that can occur in either
	ErrCodeDeltaEncodingOverflow SessionErrorCode = 0x400
	ErrCodeFieldLengthExceeded   SessionErrorCode = 0x401
)

var sessionErrorNames = map[SessionErrorCode]string{
	ErrCodeNoError:                 "NO_ERROR",
	ErrCodeInternalError:           "INTERNAL_ERROR",
	ErrCodeUnauthorized:            "UNAUTHORIZED",
	ErrCodeProtocolViolation:       "PROTOCOL_VIOLATION",
	ErrCodeInvalidRequestID:        "INVALID_REQUEST_ID",
	ErrCodeDuplicateTrackAlias:     "DUPLICATE_TRACK_ALIAS",
	ErrCodeMalformedKeyValue:       "MALFORMED_KEY_VALUE",
	ErrCodeInvalidPath:             "INVALID_PATH",
	ErrCodeMalformedPath:           "MALFORMED_PATH",
	ErrCodeGoawayTimeout:           "GOAWAY_TIMEOUT",
	ErrCodeControlMessageTimeout:   "CONTROL_MESSAGE_TIMEOUT",
	ErrCodeDataStreamTimeout:       "DATA_STREAM_TIMEOUT",
	ErrCodeAuthTokenCacheOverflow:  "AUTH_TOKEN_CACHE_OVERFLOW",
	ErrCodeDuplicateAuthTokenAlias: "DUPLICATE_AUTH_TOKEN_ALIAS",
	ErrCodeMalformedAuthToken:      "MALFORMED_AUTH_TOKEN",
	ErrCodeUnknownAuthTokenAlias:   "UNKNOWN_AUTH_TOKEN_ALIAS",
	ErrCodeExpiredAuthToken:        "EXPIRED_AUTH_TOKEN",
	ErrCodeInvalidAuthority:        "INVALID_AUTHORITY",
	ErrCodeMalformedAuthority:      "MALFORMED_AUTHORITY",
	ErrCodeTooManyRequestUpdates:   "TOO_MANY_REQUEST_UPDATES",
	ErrCodeInvalidStreamHeader:     "INVALID_STREAM_HEADER",
	ErrCodeMalformedObject:         "MALFORMED_OBJECT",
	ErrCodeInvalidObjectStatus:     "INVALID_OBJECT_STATUS",
	ErrCodeTruncatedObject:         "TRUNCATED_OBJECT",
	ErrCodeMalformedMessage:        "MALFORMED_MESSAGE",
	ErrCodeInvalidField:            "INVALID_FIELD",
	ErrCodeInvalidTrackNamespace:   "INVALID_TRACK_NAMESPACE",
	ErrCodeUnexpectedMessage:       "UNEXPECTED_MESSAGE",
	ErrCodeRoleViolation:           "ROLE_VIOLATION",
	ErrCodeInvalidParameter:        "INVALID_PARAMETER",
	ErrCodeClosedControlStream:     "CLOSED_CONTROL_STREAM",
	ErrCodeDeltaEncodingOverflow:   "DELTA_ENCODING_OVERFLOW",
	ErrCodeFieldLengthExceeded:     "FIELD_LENGTH_EXCEEDED",
}

func (c SessionErrorCode) String() string { return codeString(c, sessionErrorNames) }

// Canonical returns c if it is a known code, otherwise INTERNAL_ERROR (T§13).
func (c SessionErrorCode) Canonical() SessionErrorCode {
	if _, ok := sessionErrorNames[c]; ok {
		return c
	}
	return ErrCodeInternalError
}

// --- REQUEST_ERROR codes (T§12.3) ---

// RequestErrorCode is the Error Code in REQUEST_ERROR (T§9.4).
type RequestErrorCode uint64

const (
	ReqErrInternalError        RequestErrorCode = 0x0
	ReqErrUnauthorized         RequestErrorCode = 0x1
	ReqErrTimeout              RequestErrorCode = 0x2
	ReqErrNotSupported         RequestErrorCode = 0x3
	ReqErrMalformedAuthToken   RequestErrorCode = 0x4
	ReqErrExpiredAuthToken     RequestErrorCode = 0x5
	ReqErrGoingAway            RequestErrorCode = 0x6
	ReqErrExcessiveLoad        RequestErrorCode = 0x9
	ReqErrUnavailable          RequestErrorCode = 0xA
	ReqErrDoesNotExist         RequestErrorCode = 0x10
	ReqErrInvalidRange         RequestErrorCode = 0x11
	ReqErrMalformedTrack       RequestErrorCode = 0x12
	ReqErrUninterested         RequestErrorCode = 0x20
	ReqErrNamespaceTooLarge    RequestErrorCode = 0x31
	ReqErrUnsupportedExtension RequestErrorCode = 0x33
	ReqErrRedirect             RequestErrorCode = 0x34
	ReqErrConflictingFilters   RequestErrorCode = 0x35
	ReqErrInvalidFilter        RequestErrorCode = 0x36
)

var requestErrorNames = map[RequestErrorCode]string{
	ReqErrInternalError:        "INTERNAL_ERROR",
	ReqErrUnauthorized:         "UNAUTHORIZED",
	ReqErrTimeout:              "TIMEOUT",
	ReqErrNotSupported:         "NOT_SUPPORTED",
	ReqErrMalformedAuthToken:   "MALFORMED_AUTH_TOKEN",
	ReqErrExpiredAuthToken:     "EXPIRED_AUTH_TOKEN",
	ReqErrGoingAway:            "GOING_AWAY",
	ReqErrExcessiveLoad:        "EXCESSIVE_LOAD",
	ReqErrUnavailable:          "UNAVAILABLE",
	ReqErrDoesNotExist:         "DOES_NOT_EXIST",
	ReqErrInvalidRange:         "INVALID_RANGE",
	ReqErrMalformedTrack:       "MALFORMED_TRACK",
	ReqErrUninterested:         "UNINTERESTED",
	ReqErrNamespaceTooLarge:    "NAMESPACE_TOO_LARGE",
	ReqErrUnsupportedExtension: "UNSUPPORTED_EXTENSION",
	ReqErrRedirect:             "REDIRECT",
	ReqErrConflictingFilters:   "CONFLICTING_FILTERS",
	ReqErrInvalidFilter:        "INVALID_FILTER",
}

func (c RequestErrorCode) String() string { return codeString(c, requestErrorNames) }

// Canonical returns c if it is a known code, otherwise INTERNAL_ERROR (T§13).
func (c RequestErrorCode) Canonical() RequestErrorCode {
	if _, ok := requestErrorNames[c]; ok {
		return c
	}
	return ReqErrInternalError
}

// --- PUBLISH_DONE status codes (T§12.4) ---

// PublishDoneCode is the Status Code in PUBLISH_DONE (T§9.9).
type PublishDoneCode uint64

const (
	DoneInternalError    PublishDoneCode = 0x0
	DoneUnauthorized     PublishDoneCode = 0x1
	DoneTrackEnded       PublishDoneCode = 0x2
	DoneGoingAway        PublishDoneCode = 0x4
	DoneTooFarBehind     PublishDoneCode = 0x5
	DoneExpired          PublishDoneCode = 0x6
	DoneExpiredAuthToken PublishDoneCode = 0x7
	DoneUpdateFailed     PublishDoneCode = 0x8
	DoneExcessiveLoad    PublishDoneCode = 0x9
	DoneMalformedTrack   PublishDoneCode = 0x12
)

var publishDoneNames = map[PublishDoneCode]string{
	DoneInternalError:    "INTERNAL_ERROR",
	DoneUnauthorized:     "UNAUTHORIZED",
	DoneTrackEnded:       "TRACK_ENDED",
	DoneGoingAway:        "GOING_AWAY",
	DoneTooFarBehind:     "TOO_FAR_BEHIND",
	DoneExpired:          "EXPIRED",
	DoneExpiredAuthToken: "EXPIRED_AUTH_TOKEN",
	DoneUpdateFailed:     "UPDATE_FAILED",
	DoneExcessiveLoad:    "EXCESSIVE_LOAD",
	DoneMalformedTrack:   "MALFORMED_TRACK",
}

func (c PublishDoneCode) String() string { return codeString(c, publishDoneNames) }

// Canonical returns c if it is a known code, otherwise INTERNAL_ERROR (T§13).
func (c PublishDoneCode) Canonical() PublishDoneCode {
	if _, ok := publishDoneNames[c]; ok {
		return c
	}
	return DoneInternalError
}

// --- Stream reset codes (T§12.5) ---

// StreamErrorCode resets a stream or sends STOP_SENDING. It is uint32 to
// match moqtransport's Reset/Stop (WebTransport's limit); every defined code
// fits. A larger code received over native QUIC is unknown by definition and
// maps to INTERNAL_ERROR.
type StreamErrorCode uint32

const (
	StreamErrInternalError    StreamErrorCode = 0x0
	StreamErrCancelled        StreamErrorCode = 0x1
	StreamErrDeliveryTimeout  StreamErrorCode = 0x2
	StreamErrSessionClosed    StreamErrorCode = 0x3
	StreamErrGoingAway        StreamErrorCode = 0x4
	StreamErrTooFarBehind     StreamErrorCode = 0x5
	StreamErrExpiredAuthToken StreamErrorCode = 0x7
	StreamErrExcessiveLoad    StreamErrorCode = 0x9
	StreamErrMalformedTrack   StreamErrorCode = 0x12
)

var streamErrorNames = map[StreamErrorCode]string{
	StreamErrInternalError:    "INTERNAL_ERROR",
	StreamErrCancelled:        "CANCELLED",
	StreamErrDeliveryTimeout:  "DELIVERY_TIMEOUT",
	StreamErrSessionClosed:    "SESSION_CLOSED",
	StreamErrGoingAway:        "GOING_AWAY",
	StreamErrTooFarBehind:     "TOO_FAR_BEHIND",
	StreamErrExpiredAuthToken: "EXPIRED_AUTH_TOKEN",
	StreamErrExcessiveLoad:    "EXCESSIVE_LOAD",
	StreamErrMalformedTrack:   "MALFORMED_TRACK",
}

func (c StreamErrorCode) String() string { return codeString(c, streamErrorNames) }

// Canonical returns c if it is a known code, otherwise INTERNAL_ERROR (T§13).
func (c StreamErrorCode) Canonical() StreamErrorCode {
	if _, ok := streamErrorNames[c]; ok {
		return c
	}
	return StreamErrInternalError
}

// --- Protocol errors ---

// ProtocolError is a decode failure that closes the session with Code.
type ProtocolError struct {
	Code   SessionErrorCode
	Reason string
}

func (e *ProtocolError) Error() string {
	return fmt.Sprintf("wire: %s (%v %#x)", e.Reason, e.Code, uint64(e.Code))
}
