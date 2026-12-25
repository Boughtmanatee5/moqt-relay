package wire

// SubscribeNamespace is the SUBSCRIBE_NAMESPACE message (0x50, T§9.14):
// namespace discovery, on a request stream of its own. The reply is
// REQUEST_OK (SUBSCRIBE_NAMESPACE_OK) followed, on the same stream, by a
// NAMESPACE for each matching namespace the publisher knows, then NAMESPACE
// and NAMESPACE_DONE as that set changes (T§4.2); or REQUEST_ERROR and FIN.
type SubscribeNamespace struct {
	RequestID uint64
	// Prefix selects namespaces by whole fields (T§2.4.2); empty means all.
	Prefix Namespace
	// Params may carry AUTHORIZATION_TOKEN only.
	Params SubscriptionParams
}

func (*SubscribeNamespace) Type() uint64 { return MsgSubscribeNamespace }

func (m *SubscribeNamespace) AppendBody(b []byte) ([]byte, error) {
	orig := b
	b = AppendVarint(b, m.RequestID)
	b, err := AppendNamespace(b, m.Prefix)
	if err != nil {
		return orig, err
	}
	if b, err = appendParams(b, &m.Params, subscribeNamespaceParams); err != nil {
		return orig, err
	}
	return b, nil
}

// DecodeSubscribeNamespace decodes a SUBSCRIBE_NAMESPACE body. Errors close
// the session: a bad prefix (more than 32 fields, an empty field) is
// INVALID_TRACK_NAMESPACE, any parameter but AUTHORIZATION_TOKEN
// INVALID_PARAMETER, anything truncated or left over MALFORMED_MESSAGE.
func DecodeSubscribeNamespace(body []byte) (*SubscribeNamespace, error) {
	d := NewDecoder(body)
	m := &SubscribeNamespace{RequestID: d.Varint(), Prefix: d.Namespace()}
	m.Params = decodeParams(d, subscribeNamespaceParams)
	if err := d.Finish(); err != nil {
		return nil, MessageError(err)
	}
	return m, nil
}

// NamespaceMessage is the NAMESPACE message (0x8, T§9.15): a namespace
// matching a SUBSCRIBE_NAMESPACE's prefix, on that request's stream. It
// carries only the fields after the prefix. No parameter lists NAMESPACE
// among the messages it may appear in (T§9.19), so it carries none, and
// receiving one is INVALID_PARAMETER.
type NamespaceMessage struct {
	Suffix Namespace
}

func (*NamespaceMessage) Type() uint64 { return MsgNamespace }

func (m *NamespaceMessage) AppendBody(b []byte) ([]byte, error) {
	orig := b
	b, err := AppendNamespace(b, m.Suffix)
	if err != nil {
		return orig, err
	}
	return AppendVarint(b, 0), nil // Number of Parameters
}

// DecodeNamespaceMessage decodes a NAMESPACE body. Errors close the
// session: a bad suffix is INVALID_TRACK_NAMESPACE, any parameter
// INVALID_PARAMETER, anything truncated or left over MALFORMED_MESSAGE.
func DecodeNamespaceMessage(body []byte) (*NamespaceMessage, error) {
	d := NewDecoder(body)
	m := &NamespaceMessage{Suffix: d.Namespace()}
	decodeParams(d, namespaceParams)
	if err := d.Finish(); err != nil {
		return nil, MessageError(err)
	}
	return m, nil
}

// NamespaceDone is the NAMESPACE_DONE message (0xE, T§9.16): a namespace a
// NAMESPACE announced is no longer served. It has no parameters field.
type NamespaceDone struct {
	Suffix Namespace
}

func (*NamespaceDone) Type() uint64 { return MsgNamespaceDone }

func (m *NamespaceDone) AppendBody(b []byte) ([]byte, error) {
	return AppendNamespace(b, m.Suffix)
}

// DecodeNamespaceDone decodes a NAMESPACE_DONE body.
func DecodeNamespaceDone(body []byte) (*NamespaceDone, error) {
	d := NewDecoder(body)
	m := &NamespaceDone{Suffix: d.Namespace()}
	if err := d.Finish(); err != nil {
		return nil, MessageError(err)
	}
	return m, nil
}

var (
	// subscribeNamespaceParams: T§9.14.
	subscribeNamespaceParams = newParamSet("SUBSCRIBE_NAMESPACE", ParamAuthorizationToken)
	// namespaceParams: none (T§9.15, T§9.19).
	namespaceParams = newParamSet("NAMESPACE")
)
