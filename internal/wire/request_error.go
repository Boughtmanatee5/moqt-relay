package wire

import (
	"bytes"
	"time"
)

// Error Detail types for REQUEST_ERROR (T§9.4.2, T§16.11).
const (
	DetailRedirect            uint64 = 0x01
	DetailUnsupportedProperty uint64 = 0x02
)

// RequestError is the REQUEST_ERROR message (0x5, T§9.4).
type RequestError struct {
	// Code is kept as received; readers use Code.Canonical() (T§13). An
	// unknown code must never close the session.
	Code RequestErrorCode
	// RetryInterval: 0 = don't retry, 1 = retry immediately, n = retry after
	// n-1 ms. See RetryAfter.
	RetryInterval uint64
	Reason        string
	// Details are Error Details as KVPs filling the rest of the message.
	// Receivers ignore unknown types (T§9.4.2).
	Details KeyValues
}

// RetryAfter returns the Retry Interval for "retry after d": d in ms plus one.
// Use 0 directly for "don't retry".
func RetryAfter(d time.Duration) uint64 { return uint64(d.Milliseconds()) + 1 }

func (*RequestError) Type() uint64 { return MsgRequestError }

func (m *RequestError) AppendBody(b []byte) ([]byte, error) {
	orig := b
	b = AppendVarint(b, uint64(m.Code))
	b = AppendVarint(b, m.RetryInterval)
	b = AppendReasonPhrase(b, m.Reason)
	b, err := AppendKeyValues(b, m.Details)
	if err != nil {
		return orig, err
	}
	return b, nil
}

// DecodeRequestError decodes a REQUEST_ERROR body.
func DecodeRequestError(body []byte) (*RequestError, error) {
	d := NewDecoder(body)
	m := &RequestError{
		Code:          RequestErrorCode(d.Varint()),
		RetryInterval: d.Varint(),
		Reason:        d.ReasonPhrase(),
	}
	details := d.KeyValuesRest()
	if err := d.Finish(); err != nil {
		return nil, MessageError(err)
	}
	for i := range details {
		details[i].Bytes = bytes.Clone(details[i].Bytes)
	}
	m.Details = details
	// T§9.4.2.1: REDIRECT MUST carry a REDIRECT Error Detail.
	if m.Code == ReqErrRedirect {
		if _, ok := m.Details.Get(DetailRedirect); !ok {
			return nil, &ProtocolError{ErrCodeMalformedMessage, "REDIRECT without a REDIRECT error detail"}
		}
	}
	return m, nil
}
