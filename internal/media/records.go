package media

import (
	"encoding/binary"
	"fmt"
	"math"
	"time"
)

// The samples files are records, big-endian:
//
//	video.samples: pts_us u64, keyframe u8, size u32, AVCC payload
//	audio.samples: pts_us u64, size u32, raw AAC payload
const (
	videoRecordHeader = 8 + 1 + 4
	audioRecordHeader = 8 + 4
)

// VideoFrame is one video frame.
type VideoFrame struct {
	PTS      time.Duration
	Keyframe bool
	// Data is the AVCC payload (4-byte NAL length prefixes). It shares the
	// loaded file's memory: never modify it.
	Data []byte
}

// AudioFrame is one audio frame.
type AudioFrame struct {
	PTS time.Duration
	// Data is the raw AAC frame (no ADTS header), shared like VideoFrame's.
	Data []byte
}

// AppendVideoRecord appends one video.samples record.
func AppendVideoRecord(b []byte, ptsUs uint64, keyframe bool, payload []byte) []byte {
	b = binary.BigEndian.AppendUint64(b, ptsUs)
	if keyframe {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(payload)))
	return append(b, payload...)
}

// AppendAudioRecord appends one audio.samples record.
func AppendAudioRecord(b []byte, ptsUs uint64, payload []byte) []byte {
	b = binary.BigEndian.AppendUint64(b, ptsUs)
	b = binary.BigEndian.AppendUint32(b, uint32(len(payload)))
	return append(b, payload...)
}

// parseVideoRecords reads every record in data. Payloads are subslices of
// data.
func parseVideoRecords(data []byte) ([]VideoFrame, error) {
	var frames []VideoFrame
	for offset := 0; offset < len(data); {
		if len(data)-offset < videoRecordHeader {
			return nil, fmt.Errorf("video record %d: truncated header", len(frames)+1)
		}
		pts, err := ptsDuration(binary.BigEndian.Uint64(data[offset:]))
		if err != nil {
			return nil, fmt.Errorf("video record %d: %w", len(frames)+1, err)
		}
		keyframe := data[offset+8] == 1
		size := int(binary.BigEndian.Uint32(data[offset+9:]))
		offset += videoRecordHeader
		if size > len(data)-offset {
			return nil, fmt.Errorf("video record %d: truncated payload (%d of %d bytes)", len(frames)+1, len(data)-offset, size)
		}
		frames = append(frames, VideoFrame{PTS: pts, Keyframe: keyframe, Data: data[offset : offset+size : offset+size]})
		offset += size
	}
	return frames, nil
}

// parseAudioRecords reads every record in data. Payloads are subslices of
// data.
func parseAudioRecords(data []byte) ([]AudioFrame, error) {
	var frames []AudioFrame
	for offset := 0; offset < len(data); {
		if len(data)-offset < audioRecordHeader {
			return nil, fmt.Errorf("audio record %d: truncated header", len(frames)+1)
		}
		pts, err := ptsDuration(binary.BigEndian.Uint64(data[offset:]))
		if err != nil {
			return nil, fmt.Errorf("audio record %d: %w", len(frames)+1, err)
		}
		size := int(binary.BigEndian.Uint32(data[offset+8:]))
		offset += audioRecordHeader
		if size > len(data)-offset {
			return nil, fmt.Errorf("audio record %d: truncated payload (%d of %d bytes)", len(frames)+1, len(data)-offset, size)
		}
		frames = append(frames, AudioFrame{PTS: pts, Data: data[offset : offset+size : offset+size]})
		offset += size
	}
	return frames, nil
}

// ptsDuration converts a PTS in microseconds.
func ptsDuration(ptsUs uint64) (time.Duration, error) {
	if ptsUs > uint64(math.MaxInt64/int64(time.Microsecond)) {
		return 0, fmt.Errorf("PTS %dµs is too large", ptsUs)
	}
	return time.Duration(ptsUs) * time.Microsecond, nil
}
