package wire

import "math"

// StreamCountUnknown is the Stream Count for "the number of streams is
// unknown" (T§9.9).
const StreamCountUnknown = math.MaxUint64

// PublishDone is the PUBLISH_DONE message (0xB, T§9.9): the publisher ends
// a subscription. It is the last message on the request stream before the
// publisher's FIN, and is sent only once every data stream of the
// subscription is closed.
type PublishDone struct {
	// Status is kept as received; readers use Status.Canonical() (T§13).
	Status PublishDoneCode
	// StreamCount is how many data streams the subscription opened,
	// including empty subgroups and fill streams; StreamCountUnknown if not
	// known.
	StreamCount uint64
	Reason      string
}

func (*PublishDone) Type() uint64 { return MsgPublishDone }

func (m *PublishDone) AppendBody(b []byte) ([]byte, error) {
	b = AppendVarint(b, uint64(m.Status))
	b = AppendVarint(b, m.StreamCount)
	return AppendReasonPhrase(b, m.Reason), nil
}

// DecodePublishDone decodes a PUBLISH_DONE body. A Reason Phrase over 1024
// bytes is FIELD_LENGTH_EXCEEDED.
func DecodePublishDone(body []byte) (*PublishDone, error) {
	d := NewDecoder(body)
	m := &PublishDone{
		Status:      PublishDoneCode(d.Varint()),
		StreamCount: d.Varint(),
		Reason:      d.ReasonPhrase(),
	}
	if err := d.Finish(); err != nil {
		return nil, MessageError(err)
	}
	return m, nil
}
