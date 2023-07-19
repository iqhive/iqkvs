package iqkvs

import (
	"context"
	"time"
)

// ScanEntry is one entry of an enumeration.
type ScanEntry struct {
	// Key is the entry's key.
	Key string
	// Value is the entry's value when [ScanOptions.Values] was set. It belongs
	// to the caller and stays valid indefinitely: a driver never hands out a
	// buffer whose lifetime is tied to an iterator or a transaction, because
	// such a buffer turns an ordinary-looking read into a use-after-free.
	Value []byte
	// Version identifies this state of the key, when the store has versions.
	Version Version
	// ExpiresAt is when the entry expires, when the store reports it.
	ExpiresAt time.Time
}

// SeqIter adapts an [Iterator] to a sequence, so that a store implementing one
// iteration style offers both.
//
// The iterator is closed when iteration ends, including when the consumer
// breaks out early, which is the case that leaks resources when it is
// forgotten.
func SeqIter(ctx context.Context, it Iterator) PairVisitor[ScanEntry, error] {
	return func(yield func(ScanEntry, error) bool) {
		defer it.Close() //nolint:errcheck // the iteration's own error is more informative
		for it.Next(ctx) {
			entry := ScanEntry{
				Key:     it.Key(),
				Value:   it.Value(),
				Version: it.Version(),
			}
			if !yield(entry, nil) {
				return
			}
		}
		if err := it.Err(); err != nil {
			yield(ScanEntry{}, err)
		}
	}
}

// Collect gathers up to limit entries from a sequence.
//
// It takes its own limit rather than trusting the sequence to be bounded,
// because collecting into memory is exactly where an unbounded enumeration
// stops being slow and starts being fatal. A non-positive limit is an error.
func Collect(seq PairVisitor[ScanEntry, error], limit int) ([]ScanEntry, error) {
	if limit <= 0 {
		return nil, newErr(OpScan, "", KindInvalid,
			wrapf(ErrInvalidArgument, "Collect requires a positive limit"))
	}
	capacity := limit
	if capacity > 1024 {
		capacity = 1024
	}
	out := make([]ScanEntry, 0, capacity)

	var scanErr error
	seq(func(entry ScanEntry, err error) bool {
		if err != nil {
			scanErr = err
			return false
		}
		out = append(out, entry)
		return len(out) < limit
	})
	return out, scanErr
}

// CollectKeys gathers up to limit keys from a key sequence.
func CollectKeys(seq PairVisitor[string, error], limit int) ([]string, error) {
	if limit <= 0 {
		return nil, newErr(OpScan, "", KindInvalid,
			wrapf(ErrInvalidArgument, "CollectKeys requires a positive limit"))
	}
	capacity := limit
	if capacity > 1024 {
		capacity = 1024
	}
	out := make([]string, 0, capacity)

	var scanErr error
	seq(func(key string, err error) bool {
		if err != nil {
			scanErr = err
			return false
		}
		out = append(out, key)
		return len(out) < limit
	})
	return out, scanErr
}

// scanError returns a sequence that yields nothing but the given error. Stores
// use it to report an invalid option, which a sequence cannot otherwise do
// before iteration starts.
func scanError(err error) PairVisitor[ScanEntry, error] {
	return func(yield func(ScanEntry, error) bool) {
		yield(ScanEntry{}, err)
	}
}

// keyScanError is scanError for key-only enumerations.
func keyScanError(err error) PairVisitor[string, error] {
	return func(yield func(string, error) bool) {
		yield("", err)
	}
}

// ScanError returns a scan sequence that yields only err.
//
// It is exported for driver authors: an invalid [ScanOptions] must be reported,
// and a sequence has no way to report anything before its first element.
func ScanError(err error) PairVisitor[ScanEntry, error] { return scanError(err) }

// KeyScanError returns a key sequence that yields only err.
func KeyScanError(err error) PairVisitor[string, error] { return keyScanError(err) }
