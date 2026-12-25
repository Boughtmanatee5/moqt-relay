package track

import (
	"context"
	"errors"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// ErrTooFarBehind: the cursor's next object was evicted (the DVR window or
// MAX_CACHE_DURATION) before it was read.
var ErrTooFarBehind = errors.New("track: cursor fell behind the cache")

// Cursor reads one track forward, pulling objects from the cache. Each
// subscription (Phase 6) owns one and uses it from a single goroutine. The
// publisher never waits for cursors: a slow cursor only delays itself.
//
// A cursor keeps a Location rather than a slice index, so it stays valid
// when eviction (step 3) removes old groups.
type Cursor struct {
	track *Track
	next  wire.Location // the next object returned is the first at or after this
}

// Position returns where the cursor is: its next object is the first at or
// after this Location. Not safe to call concurrently with Next.
func (c *Cursor) Position() wire.Location { return c.next }

// Next returns the next object, waiting until one is appended or ctx is
// done. Once the track has ended and every object has been read, it returns
// ErrTrackEnded. If objects the cursor hasn't read yet were evicted, it
// returns ErrTooFarBehind. Once the track is malformed it returns that
// error (matching ErrMalformedTrack), even to a waiting cursor.
func (c *Cursor) Next(ctx context.Context) (*Object, error) {
	for {
		c.track.evictIfDue()
		c.track.mu.RLock()
		if c.track.malformed != nil {
			err := c.track.malformed
			c.track.mu.RUnlock()
			return nil, err
		}
		if c.track.hasFloor && c.next.Less(c.track.floor) {
			c.track.mu.RUnlock()
			return nil, ErrTooFarBehind
		}
		obj := c.track.firstAtOrAfter(c.next)
		changed, ended := c.track.changed, c.track.ended
		c.track.mu.RUnlock()

		if obj != nil {
			c.next = after(obj.Location)
			return obj, nil
		}
		if ended {
			return nil, ErrTrackEnded
		}
		select {
		case <-changed: // something was appended: look again
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}
