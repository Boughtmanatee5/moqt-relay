package loc

import "fmt"

// Frame-marking flags in the first byte (RFC 9626 §3.1, §3.2): S is the
// most significant bit.
const (
	markStart         = 0x80
	markEnd           = 0x40
	markIndependent   = 0x20
	markDiscardable   = 0x10
	markBaseLayerSync = 0x08
	markTemporalID    = 0x07
)

// FrameMarking is a VIDEO_FRAME_MARKING value (LOC §2.3.2.2): the RFC 9626
// frame-marking fields, in their one-byte short form. With one frame per
// object, Start and End are both set. The long form (layer ID and
// TL0PICIDX, for spatially scalable streams) isn't supported.
type FrameMarking struct {
	Start         bool  // the object starts a frame
	End           bool  // the object ends a frame
	Independent   bool  // decodable without earlier frames: a keyframe (H.264 IDR)
	Discardable   bool  // the stream stays decodable without this frame
	BaseLayerSync bool  // depends only on the base temporal layer (TemporalID > 0 only)
	TemporalID    uint8 // temporal layer, 0–7; 0 without temporal scalability
}

// encode returns the one-byte short form.
func (m FrameMarking) encode() ([]byte, error) {
	if m.TemporalID > markTemporalID {
		return nil, fmt.Errorf("loc: frame-marking temporal ID %d is above 7", m.TemporalID)
	}
	var b byte
	for _, flag := range []struct {
		set  bool
		mask byte
	}{{m.Start, markStart}, {m.End, markEnd}, {m.Independent, markIndependent}, {m.Discardable, markDiscardable}, {m.BaseLayerSync, markBaseLayerSync}} {
		if flag.set {
			b |= flag.mask
		}
	}
	return []byte{b | m.TemporalID}, nil
}

// parseFrameMarking parses a short-form VIDEO_FRAME_MARKING value. The
// non-scalable form's last four bits are zero, which reads as no B flag and
// temporal layer 0.
func parseFrameMarking(value []byte) (FrameMarking, error) {
	if len(value) != 1 {
		return FrameMarking{}, fmt.Errorf("loc: VIDEO_FRAME_MARKING is %d bytes; only the 1-byte short form is supported", len(value))
	}
	b := value[0]
	return FrameMarking{
		Start:         b&markStart != 0,
		End:           b&markEnd != 0,
		Independent:   b&markIndependent != 0,
		Discardable:   b&markDiscardable != 0,
		BaseLayerSync: b&markBaseLayerSync != 0,
		TemporalID:    b & markTemporalID,
	}, nil
}
