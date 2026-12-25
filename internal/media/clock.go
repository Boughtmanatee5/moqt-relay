package media

import "time"

// Clock is the time the publisher paces itself by. Tests use a virtual
// clock that jumps to each deadline, so hours of publishing take
// milliseconds.
type Clock interface {
	Now() time.Time
	After(d time.Duration) <-chan time.Time
}

// realClock is the system clock: Now carries a monotonic reading, so waits
// aren't disturbed by NTP adjustments.
type realClock struct{}

func (realClock) Now() time.Time                         { return time.Now() }
func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }
