package wire

// Fetch is the FETCH message (0x16, T§9.11): a request for a range of a
// track's objects, delivered on one FETCH stream (T§11.4), starting a
// request stream. There is one form: the range is the LOCATION_FILTER
// parameter, inclusive, with an absent start meaning {0, 0} and an absent
// end Largest Object (T§3.2, T§9.19.9).
type Fetch struct {
	RequestID uint64
	Track     FullTrackName
	// Params may carry the FETCH parameters of T§9.11. Defaults for absent
	// ones (T§9.19): SUBSCRIBER_PRIORITY 128, Ascending group order, the
	// whole track.
	Params SubscriptionParams
}

func (*Fetch) Type() uint64 { return MsgFetch }

func (m *Fetch) AppendBody(b []byte) ([]byte, error) {
	orig := b
	b = AppendVarint(b, m.RequestID)
	b, err := AppendFullTrackName(b, m.Track)
	if err != nil {
		return orig, err
	}
	if b, err = appendParams(b, &m.Params, fetchParams); err != nil {
		return orig, err
	}
	return b, nil
}

// DecodeFetch decodes a FETCH body. Errors close the session, as for
// SUBSCRIBE: an empty Track Name is PROTOCOL_VIOLATION, a bad namespace
// INVALID_TRACK_NAMESPACE, a parameter FETCH doesn't allow (or a bad value)
// INVALID_PARAMETER, anything truncated or left over MALFORMED_MESSAGE.
func DecodeFetch(body []byte) (*Fetch, error) {
	d := NewDecoder(body)
	m := &Fetch{RequestID: d.Varint(), Track: d.FullTrackName()}
	m.Params = decodeParams(d, fetchParams)
	if err := d.Finish(); err != nil {
		return nil, MessageError(err)
	}
	return m, nil
}

// fetchParams: T§9.11.
var fetchParams = newParamSet("FETCH",
	ParamAuthorizationToken, ParamFillTimeout, ParamSubscriberPriority, ParamLocationFilter, ParamGroupOrder,
	ParamSubgroupFilter, ParamObjectIDFilter, ParamPriorityFilter, ParamObjectPropertyFilter, ParamIncludeProperties)
