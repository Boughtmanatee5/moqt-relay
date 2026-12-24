package wire

import (
	"bytes"
	"fmt"
)

// Subscribe is the SUBSCRIBE message (0x3, T§9.6): a request for a track's
// objects, starting a request stream. The publisher assigns the Track Alias
// in SUBSCRIBE_OK.
type Subscribe struct {
	RequestID uint64
	Track     FullTrackName
	// Params may carry the SUBSCRIBE parameters of T§9.6. Defaults for
	// absent ones (T§9.19): SUBSCRIBER_PRIORITY 128, PAUSED 0, no location
	// filter, the track's group order, INCLUDE_PROPERTIES 1.
	Params SubscriptionParams
}

func (*Subscribe) Type() uint64 { return MsgSubscribe }

func (m *Subscribe) AppendBody(b []byte) ([]byte, error) {
	orig := b
	b = AppendVarint(b, m.RequestID)
	b, err := AppendFullTrackName(b, m.Track)
	if err != nil {
		return orig, err
	}
	if b, err = appendParams(b, &m.Params, subscribeParams); err != nil {
		return orig, err
	}
	return b, nil
}

// DecodeSubscribe decodes a SUBSCRIBE body. Errors close the session: an
// empty Track Name is PROTOCOL_VIOLATION, a bad namespace
// INVALID_TRACK_NAMESPACE, a bad parameter INVALID_PARAMETER, anything
// truncated or left over MALFORMED_MESSAGE.
func DecodeSubscribe(body []byte) (*Subscribe, error) {
	d := NewDecoder(body)
	m := &Subscribe{RequestID: d.Varint(), Track: d.FullTrackName()}
	m.Params = decodeParams(d, subscribeParams)
	if err := d.Finish(); err != nil {
		return nil, MessageError(err)
	}
	return m, nil
}

// SubscribeOK is the SUBSCRIBE_OK message (0x4, T§9.7): the publisher
// accepts a SUBSCRIBE.
type SubscribeOK struct {
	// TrackAlias names the track in this session's data streams and
	// datagrams (T§3.1.3).
	TrackAlias    uint64
	Expires       uint64 // EXPIRES, ms; 0 or absent: none
	HasExpires    bool
	LargestObject Location // LARGEST_OBJECT: required once any object exists (T§9.19.17)
	// HasLargestObject false means no object has been published yet.
	HasLargestObject bool
	// TrackProperties is the rest of the message, possibly empty, kept raw
	// so a relay forwards it unchanged (T§8.4). Use Properties to decode it.
	TrackProperties []byte
}

func (*SubscribeOK) Type() uint64 { return MsgSubscribeOK }

// Properties decodes TrackProperties.
func (m *SubscribeOK) Properties() (KeyValues, error) {
	d := NewDecoder(m.TrackProperties)
	pairs := d.KeyValuesRest()
	return pairs, d.Finish()
}

func (m *SubscribeOK) AppendBody(b []byte) ([]byte, error) {
	if _, err := m.Properties(); err != nil {
		return b, fmt.Errorf("wire: invalid Track Properties: %w", err)
	}
	b = AppendVarint(b, m.TrackAlias)
	b = appendReplyParams(b, replyParams{m.Expires, m.HasExpires, m.LargestObject, m.HasLargestObject})
	return append(b, m.TrackProperties...), nil
}

// DecodeSubscribeOK decodes a SUBSCRIBE_OK body: any parameter but EXPIRES
// and LARGEST_OBJECT is INVALID_PARAMETER, and Track Properties that aren't
// well-formed Key-Value-Pairs are MALFORMED_MESSAGE.
func DecodeSubscribeOK(body []byte) (*SubscribeOK, error) {
	d := NewDecoder(body)
	m := &SubscribeOK{TrackAlias: d.Varint()}
	params := decodeReplyParams(d, "SUBSCRIBE_OK")
	m.Expires, m.HasExpires = params.expires, params.hasExpires
	m.LargestObject, m.HasLargestObject = params.largestObject, params.hasLargestObject
	properties := d.Bytes(uint64(d.Remaining()))
	if err := d.Finish(); err != nil {
		return nil, MessageError(err)
	}
	m.TrackProperties = bytes.Clone(properties)
	if _, err := m.Properties(); err != nil {
		return nil, MessageError(err)
	}
	return m, nil
}
