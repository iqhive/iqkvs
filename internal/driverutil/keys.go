package driverutil

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"

	"github.com/iqhive/iqkvs"
)

// ValidateKey checks a key against a backend's published limits before any
// work is done.
//
// Before, not after: a driver that discovers an oversized key from the
// backend's reply has spent a round trip to learn something it could have
// known, and on some backends has left a partially written request behind.
func ValidateKey(op iqkvs.Operation, driver, key string, limits iqkvs.Limits, allowEmpty bool) error {
	if key == "" && !allowEmpty {
		return Invalid(op, driver, iqkvs.ErrInvalidKey)
	}
	if limits.MaxKeyBytes > 0 && len(key) > limits.MaxKeyBytes {
		return Invalid(op, driver, iqkvs.ErrKeyTooLarge)
	}
	return nil
}

// ValidateValue checks a value against a backend's published limits.
func ValidateValue(op iqkvs.Operation, driver string, value []byte, limits iqkvs.Limits) error {
	if limits.MaxValueBytes > 0 && len(value) > limits.MaxValueBytes {
		return Invalid(op, driver, iqkvs.ErrValueTooLarge)
	}
	return nil
}

// KeyEncoder makes an arbitrary key acceptable to a backend with strict rules.
type KeyEncoder interface {
	// Encode converts a key into a form the backend accepts.
	Encode(key string) string
	// Decode converts it back, reporting false when it cannot.
	Decode(encoded string) (string, bool)
	// Name identifies the encoding, for the descriptor.
	Name() string
	// Reversible reports whether Decode can recover the original key. A
	// one-way encoder costs the store its enumeration, because a scan cannot
	// return keys it cannot express.
	Reversible() bool
}

// Base64URLKeys encodes keys with URL-safe base64.
//
// It accepts any bytes and is reversible, so enumeration keeps working. It
// makes keys about a third longer, which matters on a backend with a short key
// limit.
func Base64URLKeys() KeyEncoder { return base64Keys{} }

type base64Keys struct{}

// Encode returns the key in base64url, which uses no character a backend
// treats specially.
func (base64Keys) Encode(key string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(key))
}

// Decode recovers the original key.
func (base64Keys) Decode(encoded string) (string, bool) {
	b, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return "", false
	}
	return string(b), true
}

// Name identifies the encoding in a descriptor.
func (base64Keys) Name() string { return "base64url" }

// Reversible reports that enumeration still returns the caller's keys.
func (base64Keys) Reversible() bool { return true }

// SHA256Keys encodes keys as a hash, optionally keeping a readable prefix.
//
// It makes every key the same length, which is how an arbitrarily long key fits
// a backend with a short limit. It is one-way: the store loses enumeration,
// because the original keys cannot be recovered. The readable prefix exists so
// that a person looking at the backend can tell what a key was for, and it must
// not contain anything sensitive, because it is stored in the clear.
func SHA256Keys(prefixBytes int) KeyEncoder {
	if prefixBytes < 0 {
		prefixBytes = 0
	}
	return sha256Keys{prefix: prefixBytes}
}

type sha256Keys struct{ prefix int }

// Encode returns a readable prefix followed by a hash, so a key of any length
// fits a backend's limit.
func (s sha256Keys) Encode(key string) string {
	sum := sha256.Sum256([]byte(key))
	hashed := hex.EncodeToString(sum[:])
	if s.prefix == 0 {
		return hashed
	}
	readable := key
	if len(readable) > s.prefix {
		readable = readable[:s.prefix]
	}
	return readable + ":" + hashed
}

// Decode always fails: a hash cannot be undone, and saying so is what stops a
// store from advertising an enumeration it cannot perform.
func (sha256Keys) Decode(string) (string, bool) { return "", false }

// Name identifies the encoding in a descriptor.
func (sha256Keys) Name() string { return "sha256" }

// Reversible reports that the original keys cannot be recovered.
func (sha256Keys) Reversible() bool { return false }
