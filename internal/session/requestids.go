package session

import (
	"fmt"
	"sync"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// requestIDs tracks the Request IDs the peer has used. Clients use even IDs
// and servers odd ones, and an ID is never reused; a violation is
// INVALID_REQUEST_ID ([T§6.4.2.1]).
//
// Request streams are independent, so IDs can arrive out of order. Every ID
// of the peer's parity below floor has been used; used IDs at or above floor
// are kept in above until the gap below them fills.
//
// [T§6.4.2.1]: https://www.ietf.org/archive/id/draft-ietf-moq-transport-23.html#section-6.4.2.1
type requestIDs struct {
	parity uint64 // 0: the peer is a client (even IDs); 1: a server (odd IDs)

	mu    sync.Mutex
	floor uint64
	above map[uint64]struct{}
}

func newRequestIDs(peerIsClient bool) *requestIDs {
	var parity uint64
	if !peerIsClient {
		parity = 1
	}
	return &requestIDs{parity: parity, floor: parity, above: make(map[uint64]struct{})}
}

// use records id as used, or returns INVALID_REQUEST_ID if it has the wrong
// parity or was used before.
func (r *requestIDs) use(id uint64) error {
	if id%2 != r.parity {
		return &wire.ProtocolError{Code: wire.ErrCodeInvalidRequestID, Reason: fmt.Sprintf("request ID %d has the wrong parity", id)}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, seen := r.above[id]; seen || id < r.floor {
		return &wire.ProtocolError{Code: wire.ErrCodeInvalidRequestID, Reason: fmt.Sprintf("request ID %d reused", id)}
	}
	if id != r.floor {
		r.above[id] = struct{}{}
		return nil
	}
	// id fills the gap at floor: advance past it and any IDs already used above it.
	r.floor += 2
	for {
		if _, ok := r.above[r.floor]; !ok {
			return nil
		}
		delete(r.above, r.floor)
		r.floor += 2
	}
}
