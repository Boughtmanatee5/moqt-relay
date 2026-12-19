package wire

import (
	"bytes"
	"fmt"
	"strings"
)

const (
	// MaxNamespaceFields is the largest number of Track Namespace fields (T§2.4.1).
	MaxNamespaceFields = 32
	// MaxFullTrackNameBytes caps namespace field bytes plus track name bytes,
	// not counting length prefixes (T§8.7).
	MaxFullTrackNameBytes = 4096
)

// Namespace is a Track Namespace: 0–32 fields, each at least 1 byte.
// Decoded namespaces own their bytes (they're kept in subscriptions and the cache).
type Namespace [][]byte

// FullTrackName identifies a track: namespace + name (T§2.4.1).
type FullTrackName struct {
	Namespace Namespace
	Name      []byte // at least 1 byte
}

// Key is a comparable form of a namespace or full track name, for map keys.
// It is the canonical wire encoding, so two keys are equal exactly when the
// names are byte-for-byte equal. A namespace's Key and a full track name's
// Key are different encodings; don't mix them in one map.
type Key string

// Key returns ns's canonical encoding as a map key.
func (ns Namespace) Key() Key {
	return Key(appendNamespaceUnchecked(nil, ns))
}

// Key returns f's canonical encoding as a map key.
func (f FullTrackName) Key() Key {
	b := appendNamespaceUnchecked(nil, f.Namespace)
	return Key(append(AppendVarint(b, uint64(len(f.Name))), f.Name...))
}

// HasPrefix reports whether p's fields equal ns's leading fields, comparing
// whole fields only (T§2.4.2). An empty prefix matches every namespace.
func (ns Namespace) HasPrefix(p Namespace) bool {
	if len(p) > len(ns) {
		return false
	}
	for i := range p {
		if !bytes.Equal(ns[i], p[i]) {
			return false
		}
	}
	return true
}

// Equal reports whether ns and o have the same fields, byte for byte.
func (ns Namespace) Equal(o Namespace) bool { return len(ns) == len(o) && ns.HasPrefix(o) }

// Equal reports whether f and o name the same track, byte for byte.
func (f FullTrackName) Equal(o FullTrackName) bool {
	return f.Namespace.Equal(o.Namespace) && bytes.Equal(f.Name, o.Name)
}

// Reserved reports whether ns is in the reserved "." namespace (T§2.4.3).
// Rejecting it (DOES_NOT_EXIST) is up to the message layer.
func (ns Namespace) Reserved() bool { return len(ns) > 0 && bytes.Equal(ns[0], []byte{'.'}) }

// String is for logs only: fields joined by "/", with "/", "\" and
// non-printable bytes escaped as \xHH. It is not a key.
func (ns Namespace) String() string {
	var sb strings.Builder
	for i, f := range ns {
		if i > 0 {
			sb.WriteByte('/')
		}
		writeEscaped(&sb, f)
	}
	return sb.String()
}

// String is for logs only: namespace, "#", then the escaped name.
func (f FullTrackName) String() string {
	var sb strings.Builder
	sb.WriteString(f.Namespace.String())
	sb.WriteByte('#')
	writeEscaped(&sb, f.Name)
	return sb.String()
}

func writeEscaped(sb *strings.Builder, b []byte) {
	for _, c := range b {
		if c > 0x20 && c < 0x7f && c != '/' && c != '\\' && c != '#' {
			sb.WriteByte(c)
		} else {
			fmt.Fprintf(sb, `\x%02x`, c)
		}
	}
}

func namespaceBytes(ns Namespace) int {
	n := 0
	for _, f := range ns {
		n += len(f)
	}
	return n
}

// --- validation ---

// Validate checks ns against T§2.4.1 and T§8.7.
func (ns Namespace) Validate() error {
	if len(ns) > MaxNamespaceFields {
		return &ProtocolError{ErrCodeInvalidTrackNamespace, fmt.Sprintf("%d namespace fields", len(ns))}
	}
	for i, f := range ns {
		if len(f) == 0 {
			return &ProtocolError{ErrCodeInvalidTrackNamespace, fmt.Sprintf("namespace field %d is empty", i)}
		}
	}
	if namespaceBytes(ns) > MaxFullTrackNameBytes {
		return &ProtocolError{ErrCodeFieldLengthExceeded, "namespace exceeds 4096 bytes"}
	}
	return nil
}

// Validate checks f against T§2.4.1 and T§8.7.
func (f FullTrackName) Validate() error {
	if err := f.Namespace.Validate(); err != nil {
		return err
	}
	if len(f.Name) == 0 {
		return &ProtocolError{ErrCodeProtocolViolation, "empty track name"}
	}
	if namespaceBytes(f.Namespace)+len(f.Name) > MaxFullTrackNameBytes {
		return &ProtocolError{ErrCodeFieldLengthExceeded, "full track name exceeds 4096 bytes"}
	}
	return nil
}

// --- encoding ---

// AppendNamespace validates ns, then appends it.
func AppendNamespace(b []byte, ns Namespace) ([]byte, error) {
	if err := ns.Validate(); err != nil {
		return b, err
	}
	return appendNamespaceUnchecked(b, ns), nil
}

// AppendFullTrackName validates f, then appends the namespace followed by the name.
func AppendFullTrackName(b []byte, f FullTrackName) ([]byte, error) {
	if err := f.Validate(); err != nil {
		return b, err
	}
	b = appendNamespaceUnchecked(b, f.Namespace)
	return append(AppendVarint(b, uint64(len(f.Name))), f.Name...), nil
}

func appendNamespaceUnchecked(b []byte, ns Namespace) []byte {
	b = AppendVarint(b, uint64(len(ns)))
	for _, f := range ns {
		b = AppendVarint(b, uint64(len(f)))
		b = append(b, f...)
	}
	return b
}
