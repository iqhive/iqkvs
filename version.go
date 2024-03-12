package iqkvs

import (
	"bytes"
	"time"
)

// Version identifies a particular state of a key, so that a later write can be
// made conditional on nothing having changed since a read.
//
// The token is opaque and belongs to the driver and the store instance that
// produced it. That is stricter than it needs to be for some backends and
// exactly right for the portable contract: backends represent versions as
// increasing integers, as opaque tokens, and as expressions with no token at
// all, and a portable type that assumed any one of those would be wrong for the
// others. Stores whose versions genuinely are increasing integers expose that
// separately through [NumericVersion].
type Version struct {
	// Driver names the driver that produced the token, so that a token used
	// with the wrong store is rejected rather than misinterpreted.
	Driver string
	// Token is the driver's own representation. Callers must not interpret it.
	Token []byte
}

// IsZero reports whether v is the zero version.
//
// The zero version never identifies an existing key. That is what lets a caller
// pass one to mean "I expect this key not to exist" without a separate flag.
func (v Version) IsZero() bool { return v.Driver == "" && len(v.Token) == 0 }

// Equal reports whether two versions are the same.
func (v Version) Equal(other Version) bool {
	return v.Driver == other.Driver && bytes.Equal(v.Token, other.Token)
}

// String returns a short representation for diagnostics. It renders the token
// as its length rather than its content: a token can encode backend state, and
// error text travels into logs.
func (v Version) String() string {
	if v.IsZero() {
		return "version(zero)"
	}
	return "version(" + v.Driver + ", " + itoa(uint64(len(v.Token))) + " bytes)"
}

// VersionedValue is a value together with the version it was read at.
//
// It is [TypedVersionedValue] over bytes, so that a typed store of bytes, whose
// versioned read returns a typed value, is a [VersionedReader].
type VersionedValue = TypedVersionedValue[[]byte]

// TypedVersionedValue is a value of type T together with the version it was
// read at.
//
// Over bytes it is [VersionedValue], what every store's versioned read
// returns; a [TypedStore] returns it over its own value type, decoded. The
// version is the store's own either way, because a version identifies a state
// of the key and not the bytes it holds.
type TypedVersionedValue[T any] struct {
	// Value is the value, which belongs to the caller.
	Value T
	// Version identifies this state of the key.
	Version Version
	// ExpiresAt is when the value expires, if the store can report it and the
	// value has an expiry. The zero time means no expiry or not reported.
	ExpiresAt time.Time
}
