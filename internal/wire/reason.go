package wire

import "unicode/utf8"

// MaxReasonPhraseBytes is the longest Reason Phrase value (T§8.5).
const MaxReasonPhraseBytes = 1024

// AppendReasonPhrase appends s, truncated to 1024 bytes at a UTF-8 boundary.
// Reasons are diagnostic, so a long one is shortened instead of failing the reply.
func AppendReasonPhrase(b []byte, s string) []byte {
	s = truncateUTF8(s, MaxReasonPhraseBytes)
	return append(AppendVarint(b, uint64(len(s))), s...)
}

// truncateUTF8 cuts s to at most max bytes without splitting a multi-byte rune.
func truncateUTF8(s string, max int) string {
	if len(s) <= max {
		return s
	}
	for max > 0 && !utf8.RuneStart(s[max]) {
		max--
	}
	return s[:max]
}
