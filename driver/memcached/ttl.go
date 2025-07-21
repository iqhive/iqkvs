package memcached

import (
	"math"
	"time"
)

// expiryNever is the exptime token that means an item does not expire.
//
// Zero, which is also what a caller who passed no expiry means, so the two
// coincide and no translation is needed for the common case.
const expiryNever int64 = 0

// maxRemainingSeconds bounds a remaining expiry read off a reply.
//
// A duration is a count of nanoseconds in a signed sixty-four bit number, so a
// number of seconds above this one cannot be turned into a duration without
// wrapping it into a negative one. No memcached reports such a remaining time,
// and a parser that trusted one would produce an expiry in the past out of an
// expiry in the distant future.
const maxRemainingSeconds = int64(math.MaxInt64) / int64(time.Second)

// secondsToDuration turns a remaining expiry into a duration, refusing one no
// clock could mean.
func secondsToDuration(seconds int64) time.Duration {
	switch {
	case seconds <= 0:
		return 0
	case seconds > maxRemainingSeconds:
		return time.Duration(maxRemainingSeconds) * time.Second
	default:
		return time.Duration(seconds) * time.Second
	}
}
