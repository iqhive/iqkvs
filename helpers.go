package iqkvs

import (
	"context"
	"errors"
	"math/rand"
	"time"
)

// Close closes a store if it owns resources, and does nothing otherwise.
//
// It exists so that a caller holding a [Store] can release it without a type
// assertion, and so that `defer iqkvs.Close(store)` is correct whatever the
// store turns out to be.
func Close(store Store) error {
	if m, ok := store.(ManagedStore); ok {
		return m.Close()
	}
	return nil
}

// GetErr reads a value and reports a missing key as [ErrNotFound].
//
// Both shapes exist because both have real users: the three-value return makes
// a miss impossible to confuse with a failure, and the error shape composes
// with errors.Is in code that is already error-driven. The sentinel is returned
// unwrapped, so the comparison is exact.
func GetErr(ctx context.Context, store Store, key string) ([]byte, error) {
	value, found, err := store.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrNotFound
	}
	return value, nil
}

// GetOr reads a value, returning fallback when the key is absent.
//
// The fallback is returned as given, not copied. A caller that mutates it
// afterwards changes what later calls return.
func GetOr(ctx context.Context, store Store, key string, fallback []byte) ([]byte, error) {
	value, found, err := store.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if !found {
		return fallback, nil
	}
	return value, nil
}

// GetOrSet reads a value, storing and returning fallback when the key is
// absent.
//
// It is not atomic: between the read and the write another writer may store a
// different value, and this will overwrite it. A caller that needs the
// first-writer-wins semantics wants [ConditionalWriter.Create], which is atomic
// where the backend supports it, and this helper says so rather than pretending.
func GetOrSet(ctx context.Context, store Store, key string, fallback []byte) ([]byte, error) {
	value, found, err := store.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if found {
		return value, nil
	}
	if err := store.Set(ctx, key, fallback); err != nil {
		return nil, err
	}
	return fallback, nil
}

// GetMap reads several keys into a map of the ones that were found.
//
// It requires a store with a batch read and returns [ErrUnsupported] otherwise,
// rather than looping. Looping would work and would be a lie: on a remote store
// it turns one round trip into one per key, and the caller who chose a batch
// call chose it for that reason. A caller who does want the loop wraps the
// store with an explicit wrapper that records the weakening.
func GetMap(ctx context.Context, store Store, keys []string) (map[string][]byte, error) {
	br, ok := FeaturesOf(store).BatchReader()
	if !ok {
		return nil, &OpError{
			Operation: OpGetMany,
			Driver:    Inspect(store).Driver,
			Kind:      KindUnsupported,
			Retry:     RetryNever,
			Err:       wrapf(ErrUnsupported, "this store has no batch read; an explicit per-key loop is required"),
		}
	}

	results, err := br.GetMany(ctx, keys, make([]GetResult, 0, len(keys)))
	if err != nil {
		return nil, err
	}
	out := make(map[string][]byte, len(results))
	var failures []int
	var firstErr error
	for i, r := range results {
		switch {
		case r.Err != nil:
			failures = append(failures, i)
			if firstErr == nil {
				firstErr = r.Err
			}
		case r.Found:
			out[r.Key] = r.Value
		}
	}
	if len(failures) > 0 {
		return out, &BatchError{Indexes: failures, Partial: len(out) > 0, Err: firstErr}
	}
	return out, nil
}

// Update applies fn to a key's value and stores the result, retrying while
// another writer gets there first.
//
// This is the safe read-modify-write, and it needs the store to support
// compare-and-swap: without it, the read and the write are separate operations
// and a concurrent writer's change is silently overwritten. A store that cannot
// do it returns [ErrUnsupported] rather than performing the unsafe version.
//
// fn receives the current value and whether the key exists, and returns the
// value to store. It may be called several times and must not have side
// effects. Returning [ErrSkipUpdate] leaves the key unchanged.
//
// Retries are bounded and jittered: unbounded optimistic retry under contention
// is an infinite loop that presents as a hang.
func Update(ctx context.Context, store Store, key string, fn func(current []byte, found bool) ([]byte, error), o TxnOptions) error {
	f := FeaturesOf(store)
	vr, hasVR := f.VersionedReader()
	cas, hasCAS := f.CompareAndSwapper()
	if !hasVR || !hasCAS {
		return &OpError{
			Operation: OpCompareAndSwap,
			Driver:    Inspect(store).Driver,
			Kind:      KindUnsupported,
			Retry:     RetryNever,
			Err: wrapf(ErrUnsupported,
				"Update needs versioned reads and compare-and-swap; without them a read-modify-write silently loses concurrent changes"),
		}
	}

	attempts := o.MaxAttempts
	if attempts <= 0 {
		attempts = DefaultTxnMaxAttempts
	}

	count := attempts
	for attempt := 0; attempt < count; attempt++ {

		vv, found, err := vr.GetVersioned(ctx, key)
		if err != nil {
			return err
		}

		next, err := fn(vv.Value, found)
		if err != nil {
			if errors.Is(err, ErrSkipUpdate) {
				return nil
			}
			return err
		}

		swapped, _, err := cas.CompareAndSwap(ctx, key, vv.Version, next, WriteOptions{})
		if err != nil {
			return err
		}
		if swapped {
			return nil
		}

		// Someone else won. Back off with jitter so that contending callers do
		// not retry in lockstep and collide again.
		if err := sleepWithJitter(ctx, attempt); err != nil {
			return err
		}

	}

	return &OpError{
		Operation: OpCompareAndSwap,
		Driver:    Inspect(store).Driver,
		Kind:      KindConflict,
		Retry:     RetryBackoff,
		Err:       wrapf(ErrConflict, "Update gave up after "+itoa(uint64(attempts))+" attempts"),
	}
}

// ErrSkipUpdate is returned by an [Update] function to leave the key unchanged.
// It is not a failure and [Update] returns nil.
var ErrSkipUpdate = errors.New("iqkvs: update skipped")

// sleepWithJitter waits a short, randomised time that grows with the attempt
// number, and returns early if the context ends.
func sleepWithJitter(ctx context.Context, attempt int) error {
	shift := attempt
	if shift > 10 {
		shift = 10
	}
	base := time.Duration(1<<shift) * 50 * time.Microsecond
	delay := base/2 + time.Duration(rand.Int63n(int64(base/2)+1))

	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ValidatePortableKey checks a key against the portable rules, which are the
// intersection of what every supported backend accepts.
//
// A key that passes works everywhere. A key that fails may still be fine for a
// particular store, and drivers apply their own rules as well: some are
// stricter, and some accept more. This function is what a caller uses when the
// backend might change.
//
// The rules are: between 1 and 250 bytes, no ASCII control characters, and no
// spaces or line breaks. They come from the strictest widely used backend,
// where a space in a key is a protocol error rather than a stored key.
func ValidatePortableKey(key string) error {
	switch {
	case len(key) == 0:
		return wrapf(ErrInvalidKey, "the key is empty; a store may permit this through its own option")
	case len(key) > MaxPortableKeyBytes:
		return wrapf(ErrKeyTooLarge, "the key is "+itoa(uint64(len(key)))+" bytes; the portable limit is "+
			itoa(MaxPortableKeyBytes))
	}

	count2 := len(key)
	for i := 0; i < count2; i++ {

		c := key[i]
		switch {
		case c <= 0x20:
			// Control characters and the space. Named individually because
			// "invalid byte" sends the reader hunting through a hex dump.
			switch c {
			case ' ':
				return wrapf(ErrInvalidKey, "the key contains a space at byte "+itoa(uint64(i)))
			case '\n':
				return wrapf(ErrInvalidKey, "the key contains a line feed at byte "+itoa(uint64(i)))
			case '\r':
				return wrapf(ErrInvalidKey, "the key contains a carriage return at byte "+itoa(uint64(i)))
			case '\t':
				return wrapf(ErrInvalidKey, "the key contains a tab at byte "+itoa(uint64(i)))
			default:
				return wrapf(ErrInvalidKey, "the key contains a control character at byte "+itoa(uint64(i)))
			}
		case c == 0x7f:
			return wrapf(ErrInvalidKey, "the key contains a delete character at byte "+itoa(uint64(i)))
		}

	}

	return nil
}

// MaxPortableKeyBytes is the longest key that every supported backend accepts.
const MaxPortableKeyBytes = 250

// ValidateTTL checks an expiry for a call that requires one.
//
// Zero is rejected. Backends disagreed about whether zero meant "no expiry",
// "expire immediately" or "leave unchanged", and the disagreement was silent,
// so the portable contract refuses it and makes the caller say which they mean.
func ValidateTTL(ttl time.Duration) error {
	if ttl <= 0 {
		return wrapf(ErrInvalidTTL,
			"a time-to-live must be strictly positive; use Set for a persistent write, or WriteOptions.PreserveTTL to keep an existing expiry")
	}
	return nil
}
