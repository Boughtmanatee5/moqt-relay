package wire

import (
	"bytes"
	"fmt"
)

// Setup Option types (T§9.1, T§16.4).
const (
	OptPath                  uint64 = 0x01 // odd: bytes; native QUIC client only
	OptAuthorizationToken    uint64 = 0x03 // odd: Token structure; may repeat
	OptMaxAuthTokenCacheSize uint64 = 0x04 // even: varint
	OptAuthority             uint64 = 0x05 // odd: bytes; native QUIC client only
	OptMaxFilterRanges       uint64 = 0x06 // even: varint
	OptImplementation        uint64 = 0x07 // odd: UTF-8 string
	OptMaxRequestUpdates     uint64 = 0x08 // even: varint
	OptMaxControlMessageSize uint64 = 0x09 // odd, but its value is a varint (see below)
)

// Setup is the SETUP message (0x2F00, T§9.1): the first message on each
// endpoint's control stream. Its body is Setup Options as Key-Value-Pairs.
//
// The codec doesn't know the role or transport, so role checks (PATH and
// AUTHORITY only from a native QUIC client) are the session's job, using the
// Has* fields.
type Setup struct {
	Path                  []byte
	HasPath               bool
	Authority             []byte
	HasAuthority          bool
	AuthTokens            [][]byte // raw Token structures (T§8.9), parsed later
	MaxAuthTokenCacheSize uint64   // default 0
	MaxFilterRanges       uint64   // default 0
	Implementation        string
	MaxRequestUpdates     uint64 // default 0 = unlimited
	MaxControlMessageSize uint64 // default and minimum 65535; 0 means "default" when encoding
	Unknown               KeyValues
}

func (*Setup) Type() uint64 { return MsgSetup }

// AppendBody encodes the options in ascending type order. Options at their
// default value are omitted.
func (s *Setup) AppendBody(b []byte) ([]byte, error) {
	if s.MaxControlMessageSize != 0 && s.MaxControlMessageSize < DefaultMaxControlMessageSize {
		return b, fmt.Errorf("wire: MAX_CONTROL_MESSAGE_SIZE %d below minimum %d", s.MaxControlMessageSize, DefaultMaxControlMessageSize)
	}
	var kvs KeyValues
	if s.HasPath {
		kvs = append(kvs, KeyValue{Type: OptPath, Bytes: s.Path})
	}
	for _, tok := range s.AuthTokens {
		kvs = append(kvs, KeyValue{Type: OptAuthorizationToken, Bytes: tok})
	}
	if s.MaxAuthTokenCacheSize != 0 {
		kvs = append(kvs, KeyValue{Type: OptMaxAuthTokenCacheSize, Value: s.MaxAuthTokenCacheSize})
	}
	if s.HasAuthority {
		kvs = append(kvs, KeyValue{Type: OptAuthority, Bytes: s.Authority})
	}
	if s.MaxFilterRanges != 0 {
		kvs = append(kvs, KeyValue{Type: OptMaxFilterRanges, Value: s.MaxFilterRanges})
	}
	if s.Implementation != "" {
		kvs = append(kvs, KeyValue{Type: OptImplementation, Bytes: []byte(s.Implementation)})
	}
	if s.MaxRequestUpdates != 0 {
		kvs = append(kvs, KeyValue{Type: OptMaxRequestUpdates, Value: s.MaxRequestUpdates})
	}
	if s.MaxControlMessageSize != 0 && s.MaxControlMessageSize != DefaultMaxControlMessageSize {
		kvs = append(kvs, KeyValue{Type: OptMaxControlMessageSize, Bytes: AppendVarint(nil, s.MaxControlMessageSize)})
	}
	return AppendKeyValues(b, kvs)
}

// DecodeSetup decodes a SETUP body. Unknown options are kept in Unknown and
// otherwise ignored (T§9.1). A known option sent more than once (other than
// AUTHORIZATION_TOKEN) is ignored after the first: senders MUST NOT repeat
// them, and the first value wins.
func DecodeSetup(body []byte) (*Setup, error) {
	d := NewDecoder(body)
	kvs := d.KeyValuesRest()
	if err := d.Finish(); err != nil {
		return nil, MessageError(err)
	}
	s := &Setup{MaxControlMessageSize: DefaultMaxControlMessageSize}
	seen := map[uint64]bool{}
	for _, kv := range kvs {
		switch kv.Type {
		case OptPath, OptMaxAuthTokenCacheSize, OptAuthority, OptMaxFilterRanges,
			OptImplementation, OptMaxRequestUpdates, OptMaxControlMessageSize:
			if seen[kv.Type] {
				continue // repeat of a known option: first wins
			}
			seen[kv.Type] = true
		}
		switch kv.Type {
		case OptPath:
			s.Path, s.HasPath = bytes.Clone(kv.Bytes), true
		case OptAuthorizationToken:
			s.AuthTokens = append(s.AuthTokens, bytes.Clone(kv.Bytes))
		case OptMaxAuthTokenCacheSize:
			s.MaxAuthTokenCacheSize = kv.Value
		case OptAuthority:
			s.Authority, s.HasAuthority = bytes.Clone(kv.Bytes), true
		case OptMaxFilterRanges:
			s.MaxFilterRanges = kv.Value
		case OptImplementation:
			s.Implementation = string(kv.Bytes)
		case OptMaxRequestUpdates:
			s.MaxRequestUpdates = kv.Value
		case OptMaxControlMessageSize:
			v, err := decodeMaxControlMessageSize(kv.Bytes)
			if err != nil {
				return nil, err
			}
			s.MaxControlMessageSize = v
		default:
			kv.Bytes = bytes.Clone(kv.Bytes)
			s.Unknown = append(s.Unknown, kv)
		}
	}
	return s, nil
}

// decodeMaxControlMessageSize reads MAX_CONTROL_MESSAGE_SIZE. Its type (0x09)
// is odd, so as a KVP its value is length-prefixed bytes, while T§9.1.8 says
// the value is a varint. This reads it as a varint inside those bytes. It's
// kept in one place so it's easy to change if an interop peer disagrees.
func decodeMaxControlMessageSize(b []byte) (uint64, error) {
	d := NewDecoder(b)
	v := d.Varint()
	if err := d.Finish(); err != nil {
		return 0, &ProtocolError{ErrCodeMalformedKeyValue, "MAX_CONTROL_MESSAGE_SIZE is not a single varint"}
	}
	if v < DefaultMaxControlMessageSize {
		return 0, &ProtocolError{ErrCodeProtocolViolation, fmt.Sprintf("MAX_CONTROL_MESSAGE_SIZE %d below minimum %d", v, DefaultMaxControlMessageSize)}
	}
	return v, nil
}
