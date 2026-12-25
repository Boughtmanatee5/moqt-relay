package media

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRecordsRoundTrip(t *testing.T) {
	var video []byte
	video = AppendVideoRecord(video, 0, true, []byte{0, 0, 0, 1, 0x65})
	video = AppendVideoRecord(video, 41666, false, []byte{0, 0, 0, 1, 0x41})
	frames, err := parseVideoRecords(video)
	require.NoError(t, err)
	assert.Equal(t, []VideoFrame{
		{PTS: 0, Keyframe: true, Data: []byte{0, 0, 0, 1, 0x65}},
		{PTS: 41666 * time.Microsecond, Keyframe: false, Data: []byte{0, 0, 0, 1, 0x41}},
	}, frames)
	assert.Equal(t, &video[13], &frames[0].Data[0], "payloads are slices of the file, not copies")

	var audio []byte
	audio = AppendAudioRecord(audio, 0, []byte("aac0"))
	audio = AppendAudioRecord(audio, 21333, []byte("aac1"))
	audioFrames, err := parseAudioRecords(audio)
	require.NoError(t, err)
	assert.Equal(t, []AudioFrame{{PTS: 0, Data: []byte("aac0")}, {PTS: 21333 * time.Microsecond, Data: []byte("aac1")}}, audioFrames)
}

func TestRecordsTruncated(t *testing.T) {
	video := AppendVideoRecord(nil, 0, true, []byte("payload"))
	_, err := parseVideoRecords(video[:5])
	assert.ErrorContains(t, err, "video record 1: truncated header")
	_, err = parseVideoRecords(video[:len(video)-1])
	assert.ErrorContains(t, err, "video record 1: truncated payload")

	audio := AppendAudioRecord(nil, 0, []byte("payload"))
	_, err = parseAudioRecords(audio[:5])
	assert.ErrorContains(t, err, "audio record 1: truncated header")
	_, err = parseAudioRecords(append(audio, audio[:len(audio)-1]...))
	assert.ErrorContains(t, err, "audio record 2: truncated payload")

	_, err = parseVideoRecords(AppendVideoRecord(nil, 1<<63, true, nil))
	assert.ErrorContains(t, err, "too large")
}
