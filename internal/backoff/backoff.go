// Package backoff waits between attempts.
//
// It is one function, in one place, because three callers want it. [iqkvs.Update]
// backs off between compare-and-swap attempts when another writer wins, and the
// retry, breaker and failover wrappers back off between attempts at a backend
// that is unwell. Written three times it would drift three ways, and exported
// from the root it would be public surface this library would then have to keep.
//
// The shape is the one the repository already used: an interval that doubles
// with the attempt number up to a ceiling, of which a random half is taken. The
// randomness is the point rather than a detail. Callers that back off in
// lockstep collide again on the same schedule, and a fleet of them turns a
// backend's brief unavailability into a standing wave of retries arriving
// together.
package backoff

import (
	"context"
	"math/rand/v2"
	"time"
)

// Base is the first interval, before any doubling.
//
// It is small because the first caller of this is a compare-and-swap loop
// contending with another goroutine in the same process, where the contention
// is resolved in microseconds. A caller reaching across a network passes
// something larger: a retry that arrives before the first request could have
// been retransmitted is a second request rather than a second chance.
const Base = 50 * time.Microsecond

// Steps is how many times the interval doubles before it stops growing.
const Steps = 10

// Sleep waits out one attempt's interval, or returns the context's error.
//
// The interval is base doubled attempt times, up to steps doublings, and the
// wait is a uniformly random point in the upper half of it. It returns as soon
// as the context ends, because a caller who has given up is not waiting for
// this.
func Sleep(ctx context.Context, attempt int, base time.Duration, steps int) error {
	timer := time.NewTimer(Interval(attempt, base, steps))
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Interval returns the wait [Sleep] would take for one attempt.
//
// It is separate so that a test can state what a schedule costs without
// sleeping through it, and so that a caller can publish the bound rather than
// describe it.
func Interval(attempt int, base time.Duration, steps int) time.Duration {
	if base <= 0 {
		base = Base
	}
	if attempt < 0 {
		attempt = 0
	}
	window := base << uint(min(attempt, max(steps, 0)))
	return window/2 + time.Duration(rand.Int64N(int64(window/2)+1))
}
