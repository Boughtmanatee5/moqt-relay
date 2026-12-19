package wire

import "fmt"

// MaxNewSessionURIBytes is the longest New Session URI in GOAWAY (T§9.2).
const MaxNewSessionURIBytes = 8192

// Goaway is the GOAWAY message (0x10, T§9.2). On the control stream it asks
// the peer to move the whole session; on a request stream, just that request.
//
// Role rules are the session's job: a client MUST send an empty
// NewSessionURI (a server receiving one closes with ROLE_VIOLATION), and a
// second GOAWAY on the same stream is UNEXPECTED_MESSAGE.
type Goaway struct {
	NewSessionURI string // empty = reconnect to the current URI
	Timeout       uint64 // ms before the sender closes; 0 = no specific timeout
}

func (*Goaway) Type() uint64 { return MsgGoaway }

func (m *Goaway) AppendBody(b []byte) ([]byte, error) {
	if len(m.NewSessionURI) > MaxNewSessionURIBytes {
		return b, fmt.Errorf("wire: New Session URI %d bytes exceeds %d", len(m.NewSessionURI), MaxNewSessionURIBytes)
	}
	b = AppendVarint(b, uint64(len(m.NewSessionURI)))
	b = append(b, m.NewSessionURI...)
	return AppendVarint(b, m.Timeout), nil
}

// DecodeGoaway decodes a GOAWAY body.
func DecodeGoaway(body []byte) (*Goaway, error) {
	d := NewDecoder(body)
	n := d.Varint()
	if d.Err() == nil && n > MaxNewSessionURIBytes {
		return nil, &ProtocolError{ErrCodeFieldLengthExceeded, fmt.Sprintf("New Session URI length %d", n)}
	}
	m := &Goaway{NewSessionURI: string(d.Bytes(n))}
	m.Timeout = d.Varint()
	if err := d.Finish(); err != nil {
		return nil, MessageError(err)
	}
	return m, nil
}
