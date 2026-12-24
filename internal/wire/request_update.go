package wire

import "fmt"

// RequestUpdate is the REQUEST_UPDATE message (0x2, T§9.5): changes to an
// existing request, sent on that request's stream, which is what ties it to
// the request. It takes a new Request ID of its own (T§6.4.2.1). The reply
// is REQUEST_OK or REQUEST_ERROR, one per update, in order.
//
// Parameters are sticky: an absent one keeps its value. FILL_PARAMETERS is
// the exception: it asks for a new fill and is never kept (T§9.19.15).
type RequestUpdate struct {
	RequestID uint64
	Params    SubscriptionParams
}

func (*RequestUpdate) Type() uint64 { return MsgRequestUpdate }

func (m *RequestUpdate) AppendBody(b []byte) ([]byte, error) {
	orig := b
	b = AppendVarint(b, m.RequestID)
	b, err := appendParams(b, &m.Params, requestUpdateParams)
	if err != nil {
		return orig, err
	}
	return b, nil
}

// DecodeRequestUpdate decodes a REQUEST_UPDATE body, accepting any parameter
// a REQUEST_UPDATE may carry for some request; Validate checks them against
// the request being updated.
func DecodeRequestUpdate(body []byte) (*RequestUpdate, error) {
	d := NewDecoder(body)
	m := &RequestUpdate{RequestID: d.Varint()}
	m.Params = decodeParams(d, requestUpdateParams)
	if err := d.Finish(); err != nil {
		return nil, MessageError(err)
	}
	return m, nil
}

// requestUpdateAllowed is which parameters may update each kind of request
// (T§9.5). A subscription is started by SUBSCRIBE or, for the subscriber of
// a PUBLISH, by PUBLISH.
var requestUpdateAllowed = map[uint64]paramSet{
	MsgSubscribe: subscriptionUpdateParams,
	MsgPublish:   subscriptionUpdateParams,
	MsgFetch:     newParamSet("REQUEST_UPDATE for FETCH", ParamAuthorizationToken, ParamSubscriberPriority),
	MsgPublishNamespace: newParamSet("REQUEST_UPDATE for PUBLISH_NAMESPACE",
		ParamAuthorizationToken),
	MsgSubscribeNamespace: newParamSet("REQUEST_UPDATE for SUBSCRIBE_NAMESPACE",
		ParamAuthorizationToken, ParamTrackNamespacePrefix),
	MsgSubscribeTracks: newParamSet("REQUEST_UPDATE for SUBSCRIBE_TRACKS",
		ParamAuthorizationToken, ParamPaused, ParamTrackPropertyFilter, ParamTrackNamespacePrefix),
}

var subscriptionUpdateParams = newParamSet("REQUEST_UPDATE for a subscription",
	ParamObjectDeliveryTimeout, ParamAuthorizationToken, ParamSubgroupDeliveryTimeout,
	ParamPaused, ParamSubscriberPriority, ParamLocationFilter, ParamFillParameters,
	ParamSubgroupFilter, ParamObjectIDFilter, ParamPriorityFilter, ParamObjectPropertyFilter,
	ParamNewGroupRequest)

// Validate checks m against the request it updates, given as that
// request's message type (T§9.5). A parameter the request kind doesn't
// allow is INVALID_PARAMETER; a request that can't be updated (TRACK_STATUS)
// is UNEXPECTED_MESSAGE.
func (m *RequestUpdate) Validate(request uint64) error {
	set, ok := requestUpdateAllowed[request]
	if !ok {
		return &ProtocolError{ErrCodeUnexpectedMessage, fmt.Sprintf("REQUEST_UPDATE for message %#x", request)}
	}
	for _, typ := range m.Params.types() {
		if !set.allowed[typ] {
			return &ProtocolError{ErrCodeInvalidParameter, fmt.Sprintf("parameter %#x not allowed in %s", typ, set.name)}
		}
	}
	return nil
}
