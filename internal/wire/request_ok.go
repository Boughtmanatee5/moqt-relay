package wire

import (
	"bytes"
	"fmt"
)

// RequestOK is the REQUEST_OK message (0x7, T§9.3): the success reply to
// PUBLISH, FETCH, REQUEST_UPDATE, TRACK_STATUS, SUBSCRIBE_NAMESPACE,
// SUBSCRIBE_TRACKS and PUBLISH_NAMESPACE. Which fields are allowed depends on
// the request it answers; see Validate.
type RequestOK struct {
	Expires          uint64 // EXPIRES, ms
	HasExpires       bool
	LargestObject    Location // LARGEST_OBJECT
	HasLargestObject bool
	// TrackProperties is the rest of the message, kept as raw bytes so a
	// relay forwards it unchanged. Use Properties to decode it.
	TrackProperties []byte
}

func (*RequestOK) Type() uint64 { return MsgRequestOK }

// Properties decodes TrackProperties.
func (m *RequestOK) Properties() (KeyValues, error) {
	d := NewDecoder(m.TrackProperties)
	kvs := d.KeyValuesRest()
	return kvs, d.Finish()
}

func (m *RequestOK) AppendBody(b []byte) ([]byte, error) {
	if _, err := m.Properties(); err != nil {
		return b, fmt.Errorf("wire: invalid Track Properties: %w", err)
	}
	b = appendReplyParams(b, replyParams{m.Expires, m.HasExpires, m.LargestObject, m.HasLargestObject})
	return append(b, m.TrackProperties...), nil
}

// replyParams are the parameters a success reply may carry: EXPIRES and
// LARGEST_OBJECT (REQUEST_OK, SUBSCRIBE_OK; T§9.3, T§9.7).
type replyParams struct {
	expires          uint64
	hasExpires       bool
	largestObject    Location
	hasLargestObject bool
}

func appendReplyParams(b []byte, params replyParams) []byte {
	count := 0
	if params.hasExpires {
		count++
	}
	if params.hasLargestObject {
		count++
	}
	b = AppendVarint(b, uint64(count))
	var prev uint64
	if params.hasExpires {
		b = AppendVarint(b, ParamExpires-prev)
		b, prev = AppendVarint(b, params.expires), ParamExpires
	}
	if params.hasLargestObject {
		b = AppendVarint(b, ParamLargestObject-prev)
		b = AppendLocation(b, params.largestObject)
	}
	return b
}

// decodeReplyParams reads a reply's parameters; any other parameter, or a
// repeat, is INVALID_PARAMETER.
func decodeReplyParams(d *Decoder, message string) replyParams {
	var params replyParams
	count := d.Varint()
	var prev uint64
	for index := uint64(0); index < count && d.Err() == nil; index++ {
		typ := d.ParamType(prev)
		if d.Err() != nil {
			break
		}
		if index > 0 && typ == prev {
			d.Fail(&ProtocolError{ErrCodeInvalidParameter, fmt.Sprintf("duplicate parameter %#x", typ)})
			break
		}
		switch typ {
		case ParamExpires:
			params.expires, params.hasExpires = d.Varint(), true
		case ParamLargestObject:
			params.largestObject, params.hasLargestObject = d.Location(), true
		default:
			d.Fail(&ProtocolError{ErrCodeInvalidParameter, fmt.Sprintf("parameter %#x not allowed in %s", typ, message)})
		}
		prev = typ
	}
	return params
}

// DecodeRequestOK decodes a REQUEST_OK body. It checks the parameters and
// Track Properties are well-formed; whether they're allowed for the request
// being answered is checked by Validate.
func DecodeRequestOK(body []byte) (*RequestOK, error) {
	d := NewDecoder(body)
	params := decodeReplyParams(d, "REQUEST_OK")
	m := &RequestOK{Expires: params.expires, HasExpires: params.hasExpires,
		LargestObject: params.largestObject, HasLargestObject: params.hasLargestObject}
	tp := d.Bytes(uint64(d.Remaining()))
	if err := d.Finish(); err != nil {
		return nil, MessageError(err)
	}
	m.TrackProperties = bytes.Clone(tp)
	if _, err := m.Properties(); err != nil {
		return nil, MessageError(err)
	}
	return m, nil
}

// Validate checks m against the request it answers (T§9.3): which parameters
// may appear, and whether Track Properties must be empty.
func (m *RequestOK) Validate(request uint64) error {
	largestOK, propsOK := false, false
	switch request {
	case MsgFetch, MsgTrackStatus:
		largestOK, propsOK = true, true
	case MsgRequestUpdate:
		largestOK = true
	case MsgSubscribeTracks:
		propsOK = true // T§9.3 doesn't list it among the replies that must be empty
	case MsgPublish, MsgSubscribeNamespace, MsgPublishNamespace:
	default:
		return &ProtocolError{ErrCodeUnexpectedMessage, fmt.Sprintf("REQUEST_OK is not a reply to message %#x", request)}
	}
	if m.HasLargestObject && !largestOK {
		return &ProtocolError{ErrCodeInvalidParameter, fmt.Sprintf("LARGEST_OBJECT not allowed in reply to %#x", request)}
	}
	if len(m.TrackProperties) > 0 && !propsOK {
		return &ProtocolError{ErrCodeInvalidField, fmt.Sprintf("Track Properties not allowed in reply to %#x", request)}
	}
	return nil
}
