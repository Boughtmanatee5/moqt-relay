package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/Eyevinn/mp4ff/aac"
	"github.com/Eyevinn/mp4ff/mp4"
)

const (
	filePermReadWriteOwner = 0o644

	mp4ffVideoType = "vide"
	mp4ffAudioType = "soun"
)

type VideoMeta struct {
	Codec         string `json:"codec"`
	Width         uint16 `json:"width"`
	Height        uint16 `json:"height"`
	Timescale     uint32 `json:"timescale"`
	FrameDurTicks uint32 `json:"frameDurTicks"` // fps = timescale / frameDurTicks (12288/512 = 24)
	GOPFrames     uint32 `json:"gopFrames"`
	GOPDurationUs uint64 `json:"gopDurationUs"`
	SampleCount   uint32 `json:"sampleCount"`
}

type AudioMeta struct {
	Codec           string `json:"codec"`
	SampleRate      int    `json:"sampleRate"`
	Channels        int    `json:"channels"`
	SamplesPerFrame int    `json:"samplesPerFrame"` // 1024
	SampleCount     uint32 `json:"sampleCount"`
}

type Manifest struct {
	DurationUs uint64    `json:"durationUs"`
	Video      VideoMeta `json:"video"`
	Audio      AudioMeta `json:"audio"`
}

func main() {
	err := innerMain()
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
	os.Exit(0)
}

func innerMain() error {
	args := os.Args[1:]

	if len(args) == 0 {
		return errors.New("Path to file required. go run cmd/prepmedia/main.go media/bbb_1080p.mp4 ./media")
	}

	input := args[0]

	args = args[1:]
	if len(args) == 0 {
		return errors.New("Path to output required. go run cmd/prepmedia/main.go media/bbb_1080p.mp4 ./media")
	}
	outputDir := args[0]

	media, openMediaErr := os.Open(input)
	if openMediaErr != nil {
		return fmt.Errorf("Failed opening file at input %s: %w", input, openMediaErr)
	}

	mp4f, decodeErr := mp4.DecodeFile(media, mp4.WithDecodeMode(mp4.DecModeLazyMdat))
	if decodeErr != nil {
		return fmt.Errorf("error decoding media %w", decodeErr)
	}

	if mp4f.IsFragmented() {
		return errors.New("mp4 is fragmented. progressive mp4 required.")
	}

	var video, audio *mp4.TrakBox
	for _, t := range mp4f.Moov.Traks {
		switch t.Mdia.Hdlr.HandlerType {
		case mp4ffVideoType:
			video = t
		case mp4ffAudioType:
			audio = t
		}
	}

	if video == nil {
		return errors.New("No Video track found")
	}

	// Maybe skip and allow no audio track.
	if audio == nil {
		return errors.New("No Audio track found")
	}

	if bframesErr := errorIfBFramesPresent(video); bframesErr != nil {
		return fmt.Errorf("invalid video %w", bframesErr)
	}

	gopFrames, gopErr := regularGOPFrames(video)
	if gopErr != nil {
		return fmt.Errorf("invalid video %w", gopErr)
	}

	frameDurTicks, frameDurErr := constantSampleDuration(video)
	if frameDurErr != nil {
		return fmt.Errorf("invalid video %w", frameDurErr)
	}

	videoTimescale := video.Mdia.Mdhd.Timescale
	videoMeta := VideoMeta{
		Timescale:     videoTimescale,
		FrameDurTicks: frameDurTicks,
		GOPFrames:     gopFrames,
		GOPDurationUs: uint64(gopFrames) * uint64(frameDurTicks) * 1_000_000 / uint64(videoTimescale),
		SampleCount:   video.GetNrSamples(),
	}
	audioMeta := AudioMeta{}

	smplDesc := video.Mdia.Minf.Stbl.Stsd
	if smplDesc.AvcX == nil || smplDesc.AvcX.AvcC == nil {
		return errors.New("Video not supported. Need avc1/avc3 with an AvcC box")
	}
	decoderConfigRecord := smplDesc.AvcX.AvcC.DecConfRec
	videoMeta.Width = smplDesc.AvcX.Width
	videoMeta.Height = smplDesc.AvcX.Height
	// WebCodecs AVC codec string: avc1.PPCCLL (profile, constraint flags, level) as hex.
	// Always "avc1": the decoder is given video.avcc as the description, so the
	// bitstream is length-prefixed with out-of-band SPS/PPS (avc1 semantics).
	videoMeta.Codec = fmt.Sprintf("avc1.%02x%02x%02x",
		decoderConfigRecord.AVCProfileIndication,
		decoderConfigRecord.ProfileCompatibility,
		decoderConfigRecord.AVCLevelIndication,
	)

	var avcc bytes.Buffer
	if encodeErr := decoderConfigRecord.Encode(&avcc); encodeErr != nil {
		return fmt.Errorf("failed encoding avcc %w", encodeErr)
	}
	//write video
	if writeAvccErr := os.WriteFile(filepath.Join(outputDir, "video.avcc"), avcc.Bytes(), filePermReadWriteOwner); writeAvccErr != nil {
		return fmt.Errorf("failed writing video.avcc %w", writeAvccErr)
	}

	mp4a := audio.Mdia.Minf.Stbl.Stsd.Mp4a
	if mp4a == nil || mp4a.Esds == nil {
		return errors.New("Audio is not mp4a with elementry stream descriptior box")
	}
	audioDecoderConfigDesc := mp4a.Esds.DecConfigDescriptor
	if audioDecoderConfigDesc == nil || audioDecoderConfigDesc.DecSpecificInfo == nil {
		return errors.New("Audio stream descriptior has no DecoderSpecificInfo")
	}
	ascBytes := audioDecoderConfigDesc.DecSpecificInfo.DecConfig

	asc, decodeAudioErr := aac.DecodeAudioSpecificConfig(bytes.NewReader(ascBytes))
	if decodeAudioErr != nil {
		return fmt.Errorf("failed decoding audio specific config %w", decodeAudioErr)
	}

	// Does sampleing frequency and channel configuation matter?
	// Could I just add them the manifest so the moq tracks know their freq and channels
	if asc.ObjectType != aac.AAClc ||
		asc.SamplingFrequency != 48000 ||
		asc.ChannelConfiguration != 2 {
		return fmt.Errorf(
			"want AAC-LC 48 kHz stereo, got ot=%d %d Hz ch=%d",
			asc.ObjectType,
			asc.SamplingFrequency,
			asc.ChannelConfiguration,
		)
	}
	// WebCodecs AAC codec string: mp4a.40.<audioObjectType>, e.g. mp4a.40.2 for AAC-LC.
	audioMeta.Codec = fmt.Sprintf("mp4a.40.%d", asc.ObjectType)
	audioMeta.SampleRate = asc.SamplingFrequency
	audioMeta.Channels = asc.NrChannels()
	audioMeta.SamplesPerFrame = int(asc.CoreSamplesPerFrame())

	audioTimeScale := audio.Mdia.Mdhd.Timescale
	if audioStts := audio.Mdia.Minf.Stbl.Stts; audioStts != nil && len(audioStts.SampleTimeDelta) > 0 &&
		audioTimeScale == uint32(audioMeta.SampleRate) &&
		audioStts.SampleTimeDelta[0] != uint32(audioMeta.SamplesPerFrame) {
		return fmt.Errorf("audio sample duration %d ticks does not match %d samples per frame",
			audioStts.SampleTimeDelta[0], audioMeta.SamplesPerFrame)
	}

	if writeAscErr := os.WriteFile(filepath.Join(outputDir, "audio.asc"), ascBytes, filePermReadWriteOwner); writeAscErr != nil {
		return fmt.Errorf("failed writing audio.asc %w", writeAscErr)
	}

	videoFile, createVideFileErr := os.Create(filepath.Join(outputDir, "video.samples"))
	if createVideFileErr != nil {
		return fmt.Errorf("failed creating video.samples file %w", createVideFileErr)
	}

	videoShift := editShift(video)
	videoWriter := bufio.NewWriter(videoFile)

	writeVideoErr := sampleIterator(media, video, videoShift, func(nr uint32, ptsTicks int64, isSync bool, data []byte) error {
		if ptsTicks < 0 {
			return fmt.Errorf("video sample %d has negative pts", nr)
		}

		if invalidAVCCErr := checkAVCC(data); invalidAVCCErr != nil {
			return fmt.Errorf("invalid video sample %d: %w", nr, invalidAVCCErr)
		}

		var header [13]byte
		binary.BigEndian.PutUint64(header[0:8], ticksToUs(ptsTicks, videoTimescale))
		if isSync {
			header[8] = 1
		}
		binary.BigEndian.PutUint32(header[9:13], uint32(len(data)))
		if _, writeHeaderErr := videoWriter.Write(header[:]); writeHeaderErr != nil {
			return fmt.Errorf("failed writing header %w", writeHeaderErr)
		}
		_, writeErr := videoWriter.Write(data)
		return writeErr
	})
	if writeVideoErr != nil {
		return fmt.Errorf("failed writing video %w", writeVideoErr)
	}
	if writerFlushErr := videoWriter.Flush(); writerFlushErr != nil {
		return fmt.Errorf("failed flushing video writer %w", writerFlushErr)
	}
	if videoCloseErr := videoFile.Close(); videoCloseErr != nil {
		return fmt.Errorf("failed closing video file %w", videoCloseErr)
	}

	audioFile, createAudioSampleErr := os.Create(filepath.Join(outputDir, "audio.samples"))
	if createAudioSampleErr != nil {
		return fmt.Errorf("failed creating audio.samples %w", createAudioSampleErr)
	}
	audioWriter := bufio.NewWriter(audioFile)

	audioShift := editShift(audio)

	writeAudioErr := sampleIterator(media, audio, audioShift, func(nr uint32, ptsTicks int64, isSync bool, data []byte) error {
		if ptsTicks < 0 {
			// ignore priming frames
			return nil
		}

		audioMeta.SampleCount++

		var header [12]byte
		binary.BigEndian.PutUint64(header[0:8], ticksToUs(ptsTicks, audioTimeScale))
		binary.BigEndian.PutUint32(header[8:12], uint32(len(data)))
		if _, writeHeaderErr := audioWriter.Write(header[:]); writeHeaderErr != nil {
			return fmt.Errorf("failed writing audio header %w", writeHeaderErr)
		}
		_, writeErr := audioWriter.Write(data)
		return writeErr
	})
	if writeAudioErr != nil {
		return fmt.Errorf("failed writing audio %w", writeAudioErr)
	}
	if writeAudioFlushErr := audioWriter.Flush(); writeAudioFlushErr != nil {
		return fmt.Errorf("failed flushing audio writer %w", writeAudioFlushErr)
	}
	if closeAudioFileErr := audioFile.Close(); closeAudioFileErr != nil {
		return fmt.Errorf("failed closing audio file %w", closeAudioFileErr)
	}

	manifest := Manifest{
		DurationUs: uint64(videoMeta.SampleCount) * uint64(videoMeta.FrameDurTicks) * 1_000_000 / uint64(videoTimescale),
		Video:      videoMeta,
		Audio:      audioMeta,
	}
	manifestJSON, marshalErr := json.MarshalIndent(manifest, "", "  ")
	if marshalErr != nil {
		return fmt.Errorf("failed marshalling manifest %w", marshalErr)
	}
	if writeManifestErr := os.WriteFile(filepath.Join(outputDir, "manifest.json"), manifestJSON, filePermReadWriteOwner); writeManifestErr != nil {
		return fmt.Errorf("failed writing manifest.json %w", writeManifestErr)
	}

	return nil
}

type sampleFn func(nr uint32, ptsTicks int64, isSync bool, data []byte) error

func sampleIterator(r io.ReaderAt, t *mp4.TrakBox, shift int64, fn sampleFn) error {
	numberOfsamples := t.GetNrSamples()
	meta, getSampleDataErr := t.GetSampleData(1, numberOfsamples)
	if getSampleDataErr != nil {
		return fmt.Errorf("failed getting sample metadata %w", getSampleDataErr)
	}

	var dts int64
	// 1MiB buffer
	buf := make([]byte, 0, 1<<20)
	for i, sample := range meta {
		sampleNumber := uint32(i + 1)
		sampleRange, getSampleRangeErr := t.GetRangesForSampleInterval(sampleNumber, sampleNumber)
		if getSampleRangeErr != nil {
			return fmt.Errorf("failed getting sample range %w", getSampleRangeErr)
		}

		if len(sampleRange) != 1 || sampleRange[0].Size != uint64(sample.Size) {
			return fmt.Errorf("Unexpected range in sample %d: %v", sampleNumber, sampleRange)
		}

		if cap(buf) < int(sample.Size) {
			buf = make([]byte, sample.Size)
		}
		buf = buf[:sample.Size]
		_, readErr := r.ReadAt(buf, int64(sampleRange[0].Offset))
		if readErr != nil {
			return fmt.Errorf("failed reading sample %w", readErr)
		}

		pts := dts + int64(sample.CompositionTimeOffset) - shift
		sampleFnErr := fn(sampleNumber, pts, sample.IsSync(), buf)
		if sampleFnErr != nil {
			return fmt.Errorf("sample function returned err %w", sampleFnErr)
		}
		dts += int64(sample.Dur)
	}

	return nil
}

func editShift(t *mp4.TrakBox) int64 {
	if t.Edts == nil || len(t.Edts.Elst) == 0 {
		return 0
	}

	for _, entry := range t.Edts.Elst[0].Entries {
		// MediaTime is -1 for empty edits or delays
		if entry.MediaTime >= 0 {
			return entry.MediaTime
		}
	}

	return 0
}

func ticksToUs(ticks int64, timescale uint32) uint64 {
	return uint64(ticks) * 1_000_000 / uint64(timescale)
}

func checkAVCC(b []byte) error {
	for len(b) > 0 {
		if len(b) < 4 {
			return errors.New("truncated NAL length")
		}
		n := binary.BigEndian.Uint32(b)

		if uint64(n) > uint64(len(b)-4) {
			return errors.New("NAL length overruns sample")
		}
		b = b[4+n:]
	}
	return nil
}

func errorIfBFramesPresent(v *mp4.TrakBox) error {
	meta, getSampleDataErr := v.GetSampleData(1, v.GetNrSamples())
	if getSampleDataErr != nil {
		return fmt.Errorf("failed getting sample metadata %w", getSampleDataErr)
	}
	for i, s := range meta {
		if s.CompositionTimeOffset != 0 {
			return fmt.Errorf("sample %d has composition offset %d: B-frames present, re-encode with -bf 0", i+1, s.CompositionTimeOffset)
		}
	}
	return nil
}

// regularGOPFrames returns the GOP length in frames, or an error if GOPs are not all the same length.
func regularGOPFrames(v *mp4.TrakBox) (uint32, error) {
	stss := v.Mdia.Minf.Stbl.Stss
	if stss == nil {
		return 1, nil // no stss box means every sample is a keyframe, so GOP = 1
	}
	keyNrs := stss.SampleNumber
	if len(keyNrs) == 0 || keyNrs[0] != 1 {
		return 0, errors.New("first video sample is not a keyframe")
	}
	total := v.GetNrSamples()
	if len(keyNrs) == 1 {
		return total, nil // one GOP covering the whole file
	}
	gop := keyNrs[1] - keyNrs[0]
	for i := 1; i < len(keyNrs); i++ {
		if keyNrs[i]-keyNrs[i-1] != gop {
			return 0, fmt.Errorf("GOP %d is %d frames, expected %d", i, keyNrs[i]-keyNrs[i-1], gop)
		}
	}
	// The final GOP may be shorter than the rest (file ends mid-GOP), but not longer.
	lastKey := keyNrs[len(keyNrs)-1]
	if lastGOP := total - lastKey + 1; lastGOP > gop {
		return 0, fmt.Errorf("last GOP is %d frames, longer than %d", lastGOP, gop)
	}
	return gop, nil
}

// constantSampleDuration returns the single sample duration (in ticks) from stts,
// or an error if the track is not constant frame rate.
func constantSampleDuration(t *mp4.TrakBox) (uint32, error) {
	stts := t.Mdia.Minf.Stbl.Stts
	if stts == nil || len(stts.SampleTimeDelta) == 0 {
		return 0, errors.New("missing stts box")
	}
	dur := stts.SampleTimeDelta[0]
	if dur == 0 {
		return 0, errors.New("sample duration is 0")
	}
	for i, d := range stts.SampleTimeDelta {
		if d != dur {
			return 0, fmt.Errorf("variable frame rate: stts entry %d has duration %d, expected %d", i, d, dur)
		}
	}
	return dur, nil
}
