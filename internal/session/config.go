package session

import (
	"time"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// Role is which end of the session this endpoint is.
type Role int

const (
	RoleServer Role = iota // the relay towards players
	RoleClient             // tests now; upstream links later (Phase 11)
)

// Config is what the session needs to know that the transport can't tell it.
type Config struct {
	Role Role
	// WebTransport: PATH and AUTHORITY are forbidden over WebTransport
	// (T§9.1.1, T§9.1.2).
	WebTransport bool
	// Implementation is sent as MOQT_IMPLEMENTATION.
	Implementation string
	// MaxControlMessageSize is ours; 0 means 65535 (T§9.1.8).
	//
	// The transport's stream receive window must be at least this plus 18
	// bytes (the Type and Length vi64s), so a peer can always send a complete
	// message on each stream; otherwise the endpoints can deadlock (T§15.5).
	// quic-go's default initial stream window is 512 KiB.
	MaxControlMessageSize uint64
	// SetupTimeout is how long to wait for the peer's SETUP; 0 means 10 s.
	SetupTimeout time.Duration
	// MaxPendingRequests is how many request streams are held until SETUP
	// completes; 0 means 16.
	MaxPendingRequests int
	// Logf logs the session's lifecycle: connected, the peer's SETUP, and
	// closed (with how long it lasted). nil logs nothing.
	Logf func(format string, args ...any)
}

const (
	defaultSetupTimeout       = 10 * time.Second
	defaultMaxPendingRequests = 16
)

// withDefaults fills zero fields with their defaults.
func (c Config) withDefaults() Config {
	if c.MaxControlMessageSize == 0 {
		c.MaxControlMessageSize = wire.DefaultMaxControlMessageSize
	}
	if c.SetupTimeout == 0 {
		c.SetupTimeout = defaultSetupTimeout
	}
	if c.MaxPendingRequests == 0 {
		c.MaxPendingRequests = defaultMaxPendingRequests
	}
	if c.Logf == nil {
		c.Logf = func(string, ...any) {}
	}
	return c
}
