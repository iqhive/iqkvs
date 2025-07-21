package driverutil

import (
	"time"

	"github.com/iqhive/iqkvs"
)

// RoundUpTTL rounds an expiry up to a backend's resolution.
//
// Up, always. A backend that stores expiries in whole seconds and is asked for
// 1500 milliseconds must keep the value for two seconds, not one: a key that
// disappears before the caller asked is data loss, and one that lingers is
// untidiness. Every conversion in this package rounds the same way for the same
// reason.
func RoundUpTTL(ttl, resolution time.Duration) time.Duration {
	if ttl <= 0 || resolution <= 0 {
		return ttl
	}
	if rem := ttl % resolution; rem != 0 {
		ttl += resolution - rem
	}
	return ttl
}

// TTLSeconds converts an expiry to whole seconds, rounding up.
//
// The result is never zero for a positive expiry, because zero means something
// different on every backend that takes seconds, and none of those meanings is
// "expire in less than a second".
func TTLSeconds(ttl time.Duration) int64 {
	if ttl <= 0 {
		return 0
	}
	seconds := int64(ttl / time.Second)
	if ttl%time.Second != 0 {
		seconds++
	}
	if seconds == 0 {
		seconds = 1
	}
	return seconds
}

// TTLMilliseconds converts an expiry to whole milliseconds, rounding up.
func TTLMilliseconds(ttl time.Duration) int64 {
	if ttl <= 0 {
		return 0
	}
	ms := int64(ttl / time.Millisecond)
	if ttl%time.Millisecond != 0 {
		ms++
	}
	if ms == 0 {
		ms = 1
	}
	return ms
}

// MemcachedRelativeLimit is the point beyond which memcached reads an expiry as
// an absolute Unix time rather than a number of seconds from now.
//
// Thirty days. Passing 2592001 to mean "a month and a second from now" instead
// sets an expiry in January 1970, which is to say immediately, and the protocol
// gives no indication that anything went wrong.
const MemcachedRelativeLimit = 60 * 60 * 24 * 30

// MemcachedExpiry converts an expiry into the form memcached expects.
//
// Below the thirty-day boundary it is a number of seconds from now; at or above
// it, an absolute Unix time. Getting this wrong deletes data immediately and
// silently, which is why it is here rather than in the driver.
//
// The absolute time is rounded up to a whole second, as the duration is. It was
// the Unix time of the deadline, which drops the fraction of a second the clock
// was into when it was read, so an expiry past the boundary was set up to a
// second earlier than the caller asked for.
func MemcachedExpiry(ttl time.Duration, now time.Time) int64 {
	seconds := TTLSeconds(ttl)
	if seconds == 0 {
		return 0
	}
	if seconds < MemcachedRelativeLimit {
		return seconds
	}
	deadline := now.Add(time.Duration(seconds) * time.Second)
	stamp := deadline.Unix()
	if deadline.Nanosecond() > 0 {
		stamp++
	}
	return stamp
}

// ExpirationFrom builds the portable expiry report from a remaining duration.
func ExpirationFrom(remaining, precision time.Duration, now time.Time) iqkvs.ExpirationInfo {
	return iqkvs.ExpirationInfo{
		State:     iqkvs.ExpirationScheduled,
		Remaining: remaining,
		ExpiresAt: now.Add(remaining),
		Precision: precision,
	}
}
