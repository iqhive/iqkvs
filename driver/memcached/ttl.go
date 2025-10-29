package memcached

import (
	"math"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// expiryNever is the exptime token that means an item does not expire.
//
// Zero, which is also what a caller who passed no expiry means, so the two
// coincide and no translation is needed for the common case.
const expiryNever int64 = 0

// expiry converts a portable duration into the number memcached expects.
//
// It is [driverutil.MemcachedExpiry] with this driver's validation in front of
// it, and the conversion is the reason that function is in the shared toolkit
// rather than here: below the thirty-day boundary memcached reads the number as
// seconds from now, and at or above it as an absolute Unix time. Passing
// 2592001 to mean "a month and a second from now" instead sets an expiry in
// January 1970, which is to say immediately, and nothing in the protocol
// indicates that anything went wrong.
//
// The rounding is up, always: a key that disappears before the caller asked is
// data loss and one that lingers a fraction of a second is untidiness.
func (s *store) expiry(op iqkvs.Operation, ttl time.Duration) (int64, error) {
	switch {
	case ttl < 0:
		return 0, driverutil.Invalid(op, driverName, iqkvs.ErrInvalidTTL)
	case ttl == 0:
		return expiryNever, nil
	}
	return driverutil.MemcachedExpiry(ttl, s.now()), nil
}

// requireTTL converts an expiry for a call that exists to set one, where a zero
// is a mistake rather than the common case.
//
// [iqkvs.TTLWriter.SetTTL] and [iqkvs.Toucher.Touch] both say so: the call is
// spelled differently from an ordinary write precisely because it carries an
// intention, and a zero expiry expresses the opposite intention.
func (s *store) requireTTL(op iqkvs.Operation, ttl time.Duration) (int64, error) {
	if ttl <= 0 {
		return 0, driverutil.Invalid(op, driverName, iqkvs.ErrInvalidTTL)
	}
	return s.expiry(op, ttl)
}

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

// now is the clock this driver reads when it converts an expiry past the
// thirty-day boundary into an absolute time.
//
// It is a field rather than a call to time.Now so that a test can drive the
// conversion at a chosen instant, which is the only way to check the boundary
// without waiting a month.
func (s *store) now() time.Time {
	if s.clock != nil {
		return s.clock()
	}
	return time.Now()
}
