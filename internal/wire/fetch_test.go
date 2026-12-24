package wire

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func fetchObject(group, object, subgroup uint64, priority uint8, payload string) FetchEntry {
	entry := FetchEntry{Kind: FetchObject, Location: Location{Group: group, Object: object},
		SubgroupID: subgroup, Priority: priority}
	if payload != "" {
		entry.Payload = []byte(payload) // the reader returns nil for an empty payload
	}
	return entry
}

func fetchRange(state RangeState, group, object uint64) FetchEntry {
	return FetchEntry{Kind: FetchEndOfRange, Range: state, Location: Location{Group: group, Object: object}}
}

var (
	fetchEndOfGroup = FetchEntry{Kind: FetchEndOfGroup}
	fetchEndOfTrack = FetchEntry{Kind: FetchEndOfTrack}
)

// writeFetch encodes a whole FETCH stream.
func writeFetch(t testing.TB, requestID uint64, order GroupOrder, entries ...FetchEntry) []byte {
	t.Helper()
	writer, err := NewFetchWriter(requestID, order)
	require.NoError(t, err)
	stream := writer.AppendHeader(nil)
	for _, entry := range entries {
		stream, err = writer.AppendEntry(stream, entry)
		require.NoError(t, err)
	}
	return stream
}

// readFetch reads a whole FETCH stream, from its type to FIN.
func readFetch(t testing.TB, stream []byte, order GroupOrder) (uint64, []FetchEntry) {
	t.Helper()
	r := reader(stream)
	streamType, err := ReadVarint(r)
	require.NoError(t, err)
	require.Equal(t, StreamTypeFetchHeader, streamType)
	fetchReader, err := openFetchReader(r, order, ObjectLimits{})
	require.NoError(t, err)
	var entries []FetchEntry
	for {
		entry, err := fetchReader.Next()
		if err == io.EOF {
			return fetchReader.RequestID(), entries
		}
		require.NoError(t, err)
		entries = append(entries, entry)
	}
}

// readFetchError reads entries after FETCH_HEADER until an error.
func readFetchError(t *testing.T, body []byte, order GroupOrder) error {
	t.Helper()
	fetchReader, err := openFetchReader(reader(append([]byte{0x01}, body...)), order, ObjectLimits{})
	require.NoError(t, err)
	for {
		if _, err := fetchReader.Next(); err != nil {
			return err
		}
	}
}

func TestFetchExample(t *testing.T) {
	entries := []FetchEntry{
		fetchObject(3, 0, 0, 0x80, "a"),
		fetchObject(3, 1, 0, 0x80, "b"),
		fetchObject(3, 4, 0, 0x80, "c"),
		fetchEndOfGroup,
		fetchRange(RangeUnknown, 5, 9),
		fetchObject(6, 0, 0, 0x80, "d"),
		fetchEndOfTrack,
	}
	want := []byte{
		0x05, 0x07, // FETCH_HEADER, Request ID 7
		0x1C, 0x03, 0x00, 0x80, 0x01, 'a', // (3,0): flags 0x04|0x08|0x10, absolute IDs (the first entry)
		0x00, 0x01, 'b', // (3,1): same group, previous+1, same priority, subgroup 0
		0x04, 0x01, 0x01, 'c', // (3,4): Object ID Delta 1 → 1 + 1 + 2
		0x80, 0x80, // End of Group (0x80 is a 2-byte vi64)
		0x81, 0x0C, 0x02, 0x09, // End of Unknown Range to (5,9): Group ID Delta 2, absolute Object ID
		0x0C, 0x00, 0x00, 0x01, 'd', // (6,0): Group ID Delta 0 → 5 + 0 + 1, absolute Object ID, priority inherited
		0x80, 0x81, // End of Track
	}
	stream := writeFetch(t, 7, GroupOrderAscending, entries...)
	assert.Equal(t, want, stream)

	requestID, decoded := readFetch(t, stream, GroupOrderAscending)
	assert.Equal(t, uint64(7), requestID)
	assert.Equal(t, entries, decoded)
}

// TestFetchDeltaRules checks each delta rule against hand-built bytes, in
// both group orders.
func TestFetchDeltaRules(t *testing.T) {
	first := []byte{0x1C, 0x0A, 0x05, 0x80, 0x00} // object (10,5), priority 0x80, empty payload
	tests := []struct {
		name  string
		order GroupOrder
		next  []byte
		want  Location
	}{
		{"object: no Object ID Delta is previous + 1", GroupOrderAscending, []byte{0x00, 0x00}, Location{10, 6}},
		{"object: Object ID Delta d is previous + d + 2", GroupOrderAscending, []byte{0x04, 0x03, 0x00}, Location{10, 10}},
		{"object: Group ID Delta d ascending is previous + d + 1", GroupOrderAscending, []byte{0x0C, 0x00, 0x07, 0x00}, Location{11, 7}},
		{"object: Group ID Delta d descending is previous - (d + 1)", GroupOrderDescending, []byte{0x0C, 0x02, 0x07, 0x00}, Location{7, 7}},
		{"object: new group without Object ID Delta is previous + 1", GroupOrderAscending, []byte{0x08, 0x00, 0x00}, Location{11, 6}},
		{"range: Group ID Delta 0, Object ID is previous + d + 1", GroupOrderAscending, []byte{0x81, 0x0C, 0x00, 0x03}, Location{10, 9}},
		{"range: Group ID Delta d ascending is previous + d", GroupOrderAscending, []byte{0x81, 0x0C, 0x02, 0x04}, Location{12, 4}},
		{"range: Group ID Delta d descending is previous - d", GroupOrderDescending, []byte{0x81, 0x0C, 0x02, 0x04}, Location{8, 4}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fetchReader, err := openFetchReader(reader(append(append([]byte{0x01}, first...), tc.next...)), tc.order, ObjectLimits{})
			require.NoError(t, err)
			_, err = fetchReader.Next()
			require.NoError(t, err)
			entry, err := fetchReader.Next()
			require.NoError(t, err)
			assert.Equal(t, tc.want, entry.Location)
		})
	}
}

func TestFetchRoundTrips(t *testing.T) {
	ascending := []FetchEntry{
		fetchRange(RangeDoesNotExist, 0, 3),
		fetchObject(0, 4, 2, 9, "x"),
		fetchObject(0, 5, 2, 9, "y"), // same subgroup
		fetchObject(0, 6, 3, 9, "z"), // subgroup previous + 1
		fetchObject(0, 9, 70, 1, ""), // explicit subgroup, new priority, empty payload
		{Kind: FetchObject, Location: Location{0, 10}, Datagram: true, Priority: 1, Payload: []byte("dg"),
			Properties: []byte{0x02, 0x40}},
		fetchObject(0, 11, 70, 1, "after datagram"), // previous subgroup still 70
		fetchEndOfGroup,
		fetchRange(RangeGone, 4, 2),
		fetchRange(RangeTimedOut, 4, 8),
		fetchObject(5, 1<<40, 0, 1, "far"),
		fetchEndOfTrack,
	}
	_, decoded := readFetch(t, writeFetch(t, 3, GroupOrderAscending, ascending...), GroupOrderAscending)
	assert.Equal(t, ascending, decoded)

	descending := []FetchEntry{
		fetchObject(9, 0, 0, 5, "a"),
		fetchObject(9, 1, 0, 5, "b"),
		fetchEndOfGroup,
		fetchObject(7, 0, 0, 5, "c"),
		fetchRange(RangeUnknown, 7, 9),
		fetchRange(RangeDoesNotExist, 2, 0),
		fetchObject(0, 3, 1, 6, "d"),
	}
	_, decoded = readFetch(t, writeFetch(t, 3, GroupOrderDescending, descending...), GroupOrderDescending)
	assert.Equal(t, descending, decoded)
}

func TestFetchEmptyStream(t *testing.T) {
	requestID, entries := readFetch(t, writeFetch(t, 12, GroupOrderAscending), GroupOrderAscending)
	assert.Equal(t, uint64(12), requestID)
	assert.Empty(t, entries, "FETCH_HEADER then FIN: nothing exists (T§3.2.1)")
}

func TestFetchInheritsAcrossRange(t *testing.T) {
	// Priority and subgroup come from the last real object, not the range.
	stream := writeFetch(t, 1, GroupOrderAscending,
		fetchObject(1, 0, 4, 0x33, "a"),
		fetchRange(RangeGone, 2, 5),
		fetchObject(2, 6, 4, 0x33, "b"),
	)
	assert.Equal(t, []byte{0x01, 0x01, 'b'}, stream[len(stream)-3:], "flags 0x01: same subgroup, priority and group, previous+1")
	_, decoded := readFetch(t, stream, GroupOrderAscending)
	assert.Equal(t, fetchObject(2, 6, 4, 0x33, "b"), decoded[2])
}

func TestFetchAfterEndOfGroup(t *testing.T) {
	// After End of Group the previous Object ID is 2^64-1, so a new group's
	// object without an Object ID Delta is object 0.
	body := []byte{
		0x1C, 0x02, 0x05, 0x80, 0x01, 'a', // (2,5)
		0x80, 0x80, // End of Group
		0x08, 0x00, 0x01, 'b', // Group ID Delta 0, no Object ID Delta
	}
	fetchReader, err := openFetchReader(reader(append([]byte{0x01}, body...)), GroupOrderAscending, ObjectLimits{})
	require.NoError(t, err)
	var last FetchEntry
	for range 3 {
		last, err = fetchReader.Next()
		require.NoError(t, err)
	}
	assert.Equal(t, Location{3, 0}, last.Location)

	// Without the marker the same form is previous + 1, which overflows at 2^64-1.
	overflowing := append([]byte{0x1C, 0x02}, AppendVarint(nil, MaxVarint)...)
	overflowing = append(overflowing, 0x80, 0x01, 'a', 0x08, 0x00, 0x01, 'b')
	requireCode(t, readFetchError(t, overflowing, GroupOrderAscending), ErrCodeDeltaEncodingOverflow)
}

func TestFetchReadErrors(t *testing.T) {
	first := []byte{0x1C, 0x02, 0x05, 0x80, 0x00} // object (2,5)
	tests := []struct {
		name     string
		order    GroupOrder
		body     []byte
		code     SessionErrorCode
		tooLarge bool
	}{
		{name: "undefined marker", body: append(append([]byte{}, first...), AppendVarint(nil, 0x82)...), code: ErrCodeMalformedObject},
		{name: "first object without Group ID Delta", body: []byte{0x14, 0x05, 0x80, 0x00}, code: ErrCodeMalformedObject},
		{name: "first object without Object ID Delta", body: []byte{0x18, 0x02, 0x80, 0x00}, code: ErrCodeMalformedObject},
		{name: "first object inherits a priority", body: []byte{0x0C, 0x02, 0x05, 0x00}, code: ErrCodeMalformedObject},
		{name: "first object inherits a subgroup", body: []byte{0x1D, 0x02, 0x05, 0x80, 0x00}, code: ErrCodeMalformedObject},
		{name: "End of Group first", body: []byte{0x80, 0x80}, code: ErrCodeMalformedObject},
		{name: "subgroup reference after only a datagram", body: []byte{0x5C, 0x02, 0x05, 0x80, 0x00, 0x01, 0x00}, code: ErrCodeMalformedObject},
		{name: "group below 0, descending", order: GroupOrderDescending, body: append(append([]byte{}, first...), 0x0C, 0x05, 0x00, 0x00), code: ErrCodeDeltaEncodingOverflow},
		{name: "object ID above 2^64-1", body: append(append(append([]byte{}, first...), 0x04), append(AppendVarint(nil, MaxVarint-1), 0x00)...), code: ErrCodeDeltaEncodingOverflow},
		{name: "FIN inside an object", body: []byte{0x1C, 0x02, 0x05, 0x80, 0x03, 'a'}, code: ErrCodeTruncatedObject},
		{name: "FIN inside a range", body: []byte{0x81, 0x0C, 0x02}, code: ErrCodeTruncatedObject},
		{name: "payload over the limit", body: append([]byte{0x1C, 0x02, 0x05, 0x80}, AppendVarint(nil, DefaultMaxObjectPayload+1)...), tooLarge: true},
		{name: "properties over the limit", body: append([]byte{0x3C, 0x02, 0x05, 0x80}, AppendVarint(nil, DefaultMaxObjectProperties+1)...), tooLarge: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			order := tc.order
			if order == 0 {
				order = GroupOrderAscending
			}
			err := readFetchError(t, tc.body, order)
			if tc.tooLarge {
				assert.ErrorIs(t, err, ErrObjectTooLarge)
				return
			}
			requireCode(t, err, tc.code)
		})
	}
}

func TestFetchStreamEnds(t *testing.T) {
	_, err := openFetchReader(reader(nil), GroupOrderAscending, ObjectLimits{})
	requireCode(t, err, ErrCodeTruncatedObject) // inside FETCH_HEADER: the draft names no code

	stream := writeFetch(t, 1, GroupOrderAscending, fetchObject(0, 0, 0, 1, "a"))
	reset := errors.New("stream reset")
	r := bufio.NewReader(io.MultiReader(bytes.NewReader(stream[1:]), iotest.ErrReader(reset)))
	fetchReader, err := openFetchReader(r, GroupOrderAscending, ObjectLimits{})
	require.NoError(t, err)
	_, err = fetchReader.Next()
	require.NoError(t, err)
	_, err = fetchReader.Next()
	assert.ErrorIs(t, err, reset, "a reset passes through")
}

func TestFetchEmptyPropertiesAccepted(t *testing.T) {
	// Properties flag with length 0: forbidden only for datagrams, so accepted.
	err := readFetchError(t, []byte{0x3C, 0x02, 0x05, 0x80, 0x00, 0x01, 'a'}, GroupOrderAscending)
	assert.Equal(t, io.EOF, err)
}

func TestFetchWriterRefuses(t *testing.T) {
	_, err := NewFetchWriter(1, 0)
	assert.Error(t, err, "invalid group order")

	tests := []struct {
		name    string
		order   GroupOrder
		entries []FetchEntry // the last one is refused
	}{
		{"End of Group first", GroupOrderAscending, []FetchEntry{fetchEndOfGroup}},
		{"End of Track first", GroupOrderAscending, []FetchEntry{fetchEndOfTrack}},
		{"object ID doesn't increase", GroupOrderAscending, []FetchEntry{fetchObject(1, 5, 0, 1, "a"), fetchObject(1, 5, 0, 1, "b")}},
		{"group out of order, ascending", GroupOrderAscending, []FetchEntry{fetchObject(2, 0, 0, 1, "a"), fetchObject(1, 0, 0, 1, "b")}},
		{"group out of order, descending", GroupOrderDescending, []FetchEntry{fetchObject(2, 0, 0, 1, "a"), fetchObject(3, 0, 0, 1, "b")}},
		{"object in a group after its End of Group", GroupOrderAscending, []FetchEntry{fetchObject(1, 0, 0, 1, "a"), fetchEndOfGroup, fetchObject(1, 1, 0, 1, "b")}},
		{"range doesn't move forward", GroupOrderAscending, []FetchEntry{fetchObject(1, 5, 0, 1, "a"), fetchRange(RangeUnknown, 1, 5)}},
		{"unknown range state", GroupOrderAscending, []FetchEntry{fetchRange(0x8D, 1, 0)}},
		{"unknown kind", GroupOrderAscending, []FetchEntry{{Kind: 9}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			writer, err := NewFetchWriter(1, tc.order)
			require.NoError(t, err)
			stream := writer.AppendHeader(nil)
			last := len(tc.entries) - 1
			for _, entry := range tc.entries[:last] {
				stream, err = writer.AppendEntry(stream, entry)
				require.NoError(t, err)
			}
			got, err := writer.AppendEntry(stream, tc.entries[last])
			assert.Error(t, err)
			assert.Equal(t, stream, got, "the buffer is returned unchanged")
		})
	}
}

func FuzzFetchReader(f *testing.F) {
	f.Add(byte(GroupOrderAscending), writeFetch(f, 7, GroupOrderAscending,
		fetchObject(3, 0, 0, 0x80, "a"), fetchObject(3, 4, 2, 0x80, "c"), fetchEndOfGroup,
		fetchRange(RangeUnknown, 5, 9), fetchObject(6, 0, 0, 0x80, "d"), fetchEndOfTrack)[1:])
	f.Add(byte(GroupOrderDescending), writeFetch(f, 1, GroupOrderDescending,
		fetchObject(9, 0, 0, 5, "a"), fetchEndOfGroup, fetchObject(7, 0, 3, 5, "c"))[1:])
	f.Fuzz(func(t *testing.T, orderByte byte, stream []byte) {
		order := GroupOrderAscending
		if orderByte%2 == 0 {
			order = GroupOrderDescending
		}
		limits := ObjectLimits{MaxPayload: 1 << 16, MaxProperties: 1 << 12}
		fetchReader, err := openFetchReader(reader(stream), order, limits) // must never panic
		if err != nil {
			return
		}
		var entries []FetchEntry
		for {
			entry, err := fetchReader.Next()
			if err != nil {
				break
			}
			entries = append(entries, entry)
		}
		// Whatever decodes re-encodes and decodes to the same entries. The
		// writer is stricter than the reader (it refuses an End of Range
		// that doesn't move forward, or an entry in a group after its End of
		// Group), so a refusal stops the comparison there.
		writer, err := NewFetchWriter(fetchReader.RequestID(), order)
		require.NoError(t, err)
		encoded := writer.AppendHeader(nil)
		accepted := 0
		for _, entry := range entries {
			if encoded, err = writer.AppendEntry(encoded, entry); err != nil {
				break
			}
			accepted++
		}
		_, decoded := readFetch(t, encoded, order)
		require.Equal(t, normalizeFetch(entries[:accepted]), normalizeFetch(decoded))
	})
}

// normalizeFetch clears the fields a datagram object doesn't carry, and
// turns empty slices into nil, so decoded entries compare equal.
func normalizeFetch(entries []FetchEntry) []FetchEntry {
	normalized := make([]FetchEntry, len(entries))
	for i, entry := range entries {
		if entry.Datagram {
			entry.SubgroupID = 0
		}
		if len(entry.Payload) == 0 {
			entry.Payload = nil
		}
		if len(entry.Properties) == 0 {
			entry.Properties = nil
		}
		normalized[i] = entry
	}
	return normalized
}

// openFetchReader reads a FETCH stream's Request ID (its type already read)
// and returns a reader for its entries.
func openFetchReader(r *bufio.Reader, order GroupOrder, limits ObjectLimits) (*FetchReader, error) {
	requestID, err := ReadFetchRequestID(r)
	if err != nil {
		return nil, err
	}
	return NewFetchReader(r, requestID, order, limits)
}
