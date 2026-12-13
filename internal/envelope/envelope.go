// Package envelope is the record format the embedded drivers store their values
// in.
//
// bbolt and Pebble store bytes under bytes and nothing else. The portable model
// needs three things neither backend has: a version a later write can be
// conditioned on, a version that does not repeat when a key is deleted and
// written again, and an expiry. All three live in a small header in front of
// the value, written once here rather than once per driver, because two
// drivers each writing their own is two formats and one of them wrong.
//
// The layout is fixed-width and big-endian, so a record written on one
// architecture reads on another:
//
//	offset  size  field
//	0       1     format, currently FormatV1
//	1       1     flags: bit 0 set when the record has an expiry
//	2       8     version: the key's write counter, starting at one
//	10      8     birth: a store-unique number assigned when the key was created
//	18      8     expiry: unix milliseconds, signed, meaningful only with bit 0
//	26      n     the value
//
// The expiry has a flag of its own rather than zero meaning none, because zero
// is a moment like any other: 1970 began at it, a clock set before the epoch
// produces negative ones, and the conformance suite runs such a clock on
// purpose.
//
// A version token is birth and version together. The counter alone repeats
// when a key is deleted and created again, and a compare-and-swap holding a
// token from the first life would then succeed against the second, which is
// the ABA defect this repository's driver/file envelope was built to prevent.
// The birth is what a deleted key does not get back.
//
// Decode never panics and never allocates: it returns a Record whose Value
// aliases the input, so a driver copies it out before the backend's buffer is
// released, and a fuzz target holds the decoder to both.
package envelope

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/iqhive/iqkvs"
)

// FormatV1 is the only format there has been.
const FormatV1 byte = 0xE1

// HeaderSize is the number of bytes in front of the value.
const HeaderSize = 1 + 1 + 8 + 8 + 8

// flagExpires marks a record that has an expiry.
const flagExpires byte = 1

// TokenSize is the length of the version token a record issues.
const TokenSize = 16

// Resolution is the granularity of an expiry. An expiry is rounded up to it,
// so a key is never gone before the caller asked.
const Resolution = time.Millisecond

// Record is one stored value and what the model needs to know about it.
type Record struct {
	// Version counts the writes to this key since it was created.
	Version uint64
	// Birth identifies this life of the key, so that a version token from a
	// deleted key never matches the key written again under the same name.
	Birth uint64
	// Expires reports whether the record has an expiry.
	Expires bool
	// ExpiresAt is the expiry in unix milliseconds. It is meaningful only
	// when Expires is set, and is zero otherwise.
	ExpiresAt int64
	// Value is the caller's value. After Decode it aliases the input.
	Value []byte
}

// ErrCorrupt is returned for bytes that are not a record. It wraps
// iqkvs.ErrCorrupt, so a caller's errors.Is on the root sentinel matches.
var ErrCorrupt = fmt.Errorf("envelope: not a record: %w", iqkvs.ErrCorrupt)

// Append encodes r onto dst and returns the extended slice.
func Append(dst []byte, r Record) []byte {
	var header [HeaderSize]byte
	header[0] = FormatV1
	if r.Expires {
		header[1] = flagExpires
		// Two's complement, reversed on read: a moment before the epoch is a
		// negative millisecond and round-trips through the same sixty-four bits.
		binary.BigEndian.PutUint64(header[18:26], uint64(r.ExpiresAt)) //nolint:gosec // the bit pattern is the value; see above.
	}
	binary.BigEndian.PutUint64(header[2:10], r.Version)
	binary.BigEndian.PutUint64(header[10:18], r.Birth)
	dst = append(dst, header[:]...)
	return append(dst, r.Value...)
}

// Encode returns r's encoding in a new slice sized exactly.
func Encode(r Record) []byte {
	return Append(make([]byte, 0, HeaderSize+len(r.Value)), r)
}

// Decode reads a record. The returned Value aliases b.
func Decode(b []byte) (Record, error) {
	if len(b) < HeaderSize {
		return Record{}, fmt.Errorf("%w: %d bytes is shorter than the header", ErrCorrupt, len(b))
	}
	if b[0] != FormatV1 {
		return Record{}, fmt.Errorf("%w: format byte %#x", ErrCorrupt, b[0])
	}
	if b[1]&^flagExpires != 0 {
		return Record{}, fmt.Errorf("%w: flags %#x", ErrCorrupt, b[1])
	}
	r := Record{
		Version:   binary.BigEndian.Uint64(b[2:10]),
		Birth:     binary.BigEndian.Uint64(b[10:18]),
		Expires:   b[1]&flagExpires != 0,
		ExpiresAt: int64(binary.BigEndian.Uint64(b[18:26])), //nolint:gosec // the reverse of Append's conversion.
		Value:     b[HeaderSize:],
	}
	if r.Version == 0 {
		// A version starts at one, so zero is a record nobody wrote.
		return Record{}, fmt.Errorf("%w: version zero", ErrCorrupt)
	}
	if !r.Expires && r.ExpiresAt != 0 {
		// The encoder writes zero when there is no expiry, so anything else is
		// not a record it wrote, and accepting it would make two encodings of
		// one record.
		return Record{}, fmt.Errorf("%w: an expiry with no expiry flag", ErrCorrupt)
	}
	return r, nil
}

// Live reports whether the record has not expired at now.
func (r Record) Live(now time.Time) bool {
	return !r.Expires || now.UnixMilli() < r.ExpiresAt
}

// Token returns the version token for this record: birth then version.
func (r Record) Token() []byte {
	token := make([]byte, TokenSize)
	binary.BigEndian.PutUint64(token[0:8], r.Birth)
	binary.BigEndian.PutUint64(token[8:16], r.Version)
	return token
}

// Matches reports whether a token was issued for exactly this record.
func (r Record) Matches(token []byte) bool {
	return len(token) == TokenSize &&
		binary.BigEndian.Uint64(token[0:8]) == r.Birth &&
		binary.BigEndian.Uint64(token[8:16]) == r.Version
}

// ExpiryFor converts a positive duration to the stored expiry, rounding up so
// that a key is never gone before the caller asked. The caller has already
// refused a duration that is not positive.
func ExpiryFor(now time.Time, ttl time.Duration) int64 {
	ms := int64(ttl / Resolution)
	// Rounded by the remainder rather than by adding to ttl first, which would
	// wrap the longest durations into an expiry already past.
	if ttl%Resolution != 0 {
		ms++
	}
	return now.UnixMilli() + ms
}

// WithExpiry returns r with an expiry at the given unix millisecond.
func (r Record) WithExpiry(at int64) Record {
	r.Expires, r.ExpiresAt = true, at
	return r
}

// WithoutExpiry returns r with no expiry.
func (r Record) WithoutExpiry() Record {
	r.Expires, r.ExpiresAt = false, 0
	return r
}

// Next builds the record a write produces, carrying the version and the birth
// forward from the previous record when there was one.
//
// newBirth is called only when the key is being created, so a driver can take
// its birth from a persistent sequence without spending one on every write.
//
// expires and expiresAt are the new record's expiry, as Record holds them.
func Next(prev Record, found bool, value []byte, expires bool, expiresAt int64,
	newBirth func() (uint64, error),
) (Record, error) {
	if !expires {
		expiresAt = 0
	}
	if found {
		return Record{Version: prev.Version + 1, Birth: prev.Birth, Expires: expires, ExpiresAt: expiresAt, Value: value}, nil
	}
	birth, err := newBirth()
	if err != nil {
		return Record{}, err
	}
	if birth == 0 {
		return Record{}, errors.New("envelope: a birth of zero would make the first life of a key indistinguishable from none")
	}
	return Record{Version: 1, Birth: birth, Expires: expires, ExpiresAt: expiresAt, Value: value}, nil
}
