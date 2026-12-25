package wire

// TrackStatus is the TRACK_STATUS message (0xD, T§9.12): a request for a
// track's status (its Largest Object and Track Properties) without
// subscribing, on a request stream of its own. Its format is SUBSCRIBE's
// without the delivery parameters. The reply is REQUEST_OK
// ("TRACK_STATUS_OK", T§1.5) or REQUEST_ERROR, then FIN; it can't be
// updated.
type TrackStatus struct {
	RequestID uint64
	Track     FullTrackName
	// Params may carry AUTHORIZATION_TOKEN and INCLUDE_PROPERTIES (default
	// 1, T§9.19.22).
	Params SubscriptionParams
}

func (*TrackStatus) Type() uint64 { return MsgTrackStatus }

func (m *TrackStatus) AppendBody(b []byte) ([]byte, error) {
	orig := b
	b = AppendVarint(b, m.RequestID)
	b, err := AppendFullTrackName(b, m.Track)
	if err != nil {
		return orig, err
	}
	if b, err = appendParams(b, &m.Params, trackStatusParams); err != nil {
		return orig, err
	}
	return b, nil
}

// DecodeTrackStatus decodes a TRACK_STATUS body. Errors close the session,
// as for SUBSCRIBE: an empty Track Name is PROTOCOL_VIOLATION, a bad
// namespace INVALID_TRACK_NAMESPACE, any parameter but AUTHORIZATION_TOKEN
// and INCLUDE_PROPERTIES (or a bad value) INVALID_PARAMETER, anything
// truncated or left over MALFORMED_MESSAGE.
func DecodeTrackStatus(body []byte) (*TrackStatus, error) {
	d := NewDecoder(body)
	m := &TrackStatus{RequestID: d.Varint(), Track: d.FullTrackName()}
	m.Params = decodeParams(d, trackStatusParams)
	if err := d.Finish(); err != nil {
		return nil, MessageError(err)
	}
	return m, nil
}

// trackStatusParams: T§9.12.
var trackStatusParams = newParamSet("TRACK_STATUS", ParamAuthorizationToken, ParamIncludeProperties)
