package pebble

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/envelope"
)

// Get returns a key's value, copied out of Pebble's buffer.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.enter(ctx, iqkvs.OpGet); err != nil {
		return nil, false, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}
	rec, found, err := s.load(iqkvs.OpGet, key, s.now())
	if err != nil || !found {
		return nil, false, err
	}
	return rec.Value, true, nil
}

// GetString returns a key's value as a string.
func (s *Store) GetString(ctx context.Context, key string) (string, bool, error) {
	var out string
	found, err := s.View(ctx, key, func(v []byte) error { out = string(v); return nil })
	return out, found, err
}

// Append appends a key's value to dst.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	found, err := s.View(ctx, key, func(v []byte) error { dst = append(dst, v...); return nil })
	return dst, found, err
}

// View calls fn with the value in Pebble's own buffer, which is released when
// fn returns. Retaining the slice is a use-after-free.
func (s *Store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	if err := s.enter(ctx, iqkvs.OpGet); err != nil {
		return false, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return false, err
	}
	var fnErr error
	found, err := s.withRaw(iqkvs.OpGet, key, s.now(), func(rec envelope.Record) error {
		fnErr = fn(rec.Value)
		return nil
	})
	if err != nil {
		return false, err
	}
	return found, fnErr
}

// Exists reports whether a key is present.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	if err := s.enter(ctx, iqkvs.OpExists); err != nil {
		return false, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpExists, key); err != nil {
		return false, err
	}
	return s.withRaw(iqkvs.OpExists, key, s.now(), func(envelope.Record) error { return nil })
}

// Set writes a key.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	return s.write(ctx, iqkvs.OpSet, key, value, iqkvs.WriteOptions{})
}

// SetString writes a key from a string.
func (s *Store) SetString(ctx context.Context, key, value string) error {
	return s.Set(ctx, key, []byte(value))
}

// SetTTL writes a key with an expiry, which must be positive.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if ttl <= 0 {
		return driverutil.Invalid(iqkvs.OpSet, driverName,
			fmt.Errorf("%w: pebble: SetTTL needs a positive expiry, got %v", iqkvs.ErrInvalidTTL, ttl))
	}
	return s.write(ctx, iqkvs.OpSet, key, value, iqkvs.WriteOptions{TTL: ttl})
}

// write is the one path every unconditional write takes. It reads the previous
// record under the key's lock, because the version and the key's life carry
// forward, and a read and a write that interleaved with another writer's would
// lose that writer's version.
func (s *Store) write(ctx context.Context, op iqkvs.Operation, key string, value []byte, o iqkvs.WriteOptions) error {
	if err := s.enterWrite(ctx, op); err != nil {
		return err
	}
	defer s.leave()
	if err := s.validateWrite(op, key, value, o.TTL); err != nil {
		return err
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	rec, err := s.nextFor(op, key, value, o, s.now())
	if err != nil {
		return err
	}
	return s.put(op, key, rec)
}

// nextFor reads a key's current record and builds the one a write replaces it
// with. A record that fails to decode is overwritten rather than defended.
func (s *Store) nextFor(op iqkvs.Operation, key string, value []byte, o iqkvs.WriteOptions, now time.Time) (envelope.Record, error) {
	prev, found, err := s.load(op, key, now)
	if err != nil {
		prev, found = envelope.Record{}, false
	}
	return s.next(prev, found, value, o, now)
}

// Delete removes a key. Deleting a key that is not there is not an error.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.enterWrite(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpDelete, key); err != nil {
		return err
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	return s.remove(iqkvs.OpDelete, key)
}

// Touch resets a key's expiry.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		return false, driverutil.Invalid(iqkvs.OpTouch, driverName,
			fmt.Errorf("%w: pebble: Touch needs a positive expiry, got %v", iqkvs.ErrInvalidTTL, ttl))
	}
	return s.retime(ctx, iqkvs.OpTouch, key, func(rec envelope.Record, now time.Time) envelope.Record {
		return rec.WithExpiry(envelope.ExpiryFor(now, ttl))
	})
}

// Persist removes a key's expiry.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	return s.retime(ctx, iqkvs.OpPersist, key, func(rec envelope.Record, _ time.Time) envelope.Record {
		return rec.WithoutExpiry()
	})
}

func (s *Store) retime(ctx context.Context, op iqkvs.Operation, key string,
	change func(envelope.Record, time.Time) envelope.Record,
) (bool, error) {
	if err := s.enterWrite(ctx, op); err != nil {
		return false, err
	}
	defer s.leave()
	if err := s.validateKey(op, key); err != nil {
		return false, err
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	now := s.now()
	rec, found, err := s.load(op, key, now)
	if err != nil || !found {
		return false, err
	}
	rec = change(rec, now)
	rec.Version++
	return true, s.put(op, key, rec)
}

// GetAndTouch returns a value and resets its expiry under the key's lock.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	if ttl <= 0 {
		return nil, false, driverutil.Invalid(iqkvs.OpGetAndTouch, driverName,
			fmt.Errorf("%w: pebble: GetAndTouch needs a positive expiry, got %v", iqkvs.ErrInvalidTTL, ttl))
	}
	if err := s.enterWrite(ctx, iqkvs.OpGetAndTouch); err != nil {
		return nil, false, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpGetAndTouch, key); err != nil {
		return nil, false, err
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	now := s.now()
	rec, found, err := s.load(iqkvs.OpGetAndTouch, key, now)
	if err != nil || !found {
		return nil, false, err
	}
	value := rec.Value
	rec = rec.WithExpiry(envelope.ExpiryFor(now, ttl))
	rec.Version++
	if err := s.put(iqkvs.OpGetAndTouch, key, rec); err != nil {
		return nil, false, err
	}
	return bytes.Clone(value), true, nil
}

// Expiration reports what the store knows about a key's expiry.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if err := s.enter(ctx, iqkvs.OpExpiration); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpExpiration, key); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	now := s.now()
	rec, found, err := s.load(iqkvs.OpExpiration, key, now)
	switch {
	case err != nil:
		return iqkvs.ExpirationInfo{}, err
	case !found:
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationMissing}, nil
	case !rec.Expires:
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationPersistent}, nil
	}
	at := time.UnixMilli(rec.ExpiresAt)
	return iqkvs.ExpirationInfo{
		State:     iqkvs.ExpirationScheduled,
		Remaining: at.Sub(now),
		ExpiresAt: at,
		Precision: envelope.Resolution,
	}, nil
}

// Create writes a key only if it is absent.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return s.conditional(ctx, iqkvs.OpCreate, key, value, o, func(found bool) bool { return !found })
}

// Replace writes a key only if it is present.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return s.conditional(ctx, iqkvs.OpReplace, key, value, o, func(found bool) bool { return found })
}

func (s *Store) conditional(ctx context.Context, op iqkvs.Operation, key string, value []byte,
	o iqkvs.WriteOptions, ok func(found bool) bool,
) (bool, error) {
	if err := s.enterWrite(ctx, op); err != nil {
		return false, err
	}
	defer s.leave()
	if err := s.validateWrite(op, key, value, o.TTL); err != nil {
		return false, err
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	now := s.now()
	prev, found, err := s.load(op, key, now)
	if err != nil {
		return false, err
	}
	if !ok(found) {
		return false, nil
	}
	rec, err := s.next(prev, found, value, o, now)
	if err != nil {
		return false, err
	}
	return true, s.put(op, key, rec)
}

// GetVersioned returns a value with the token a later write can be conditioned
// on.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	if err := s.enter(ctx, iqkvs.OpGet); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	rec, found, err := s.load(iqkvs.OpGet, key, s.now())
	if err != nil || !found {
		return iqkvs.VersionedValue{}, false, err
	}
	out := iqkvs.VersionedValue{Value: rec.Value, Version: versionOf(rec)}
	if rec.Expires {
		out.ExpiresAt = time.UnixMilli(rec.ExpiresAt)
	}
	return out, true, nil
}

// Revision returns the key's write counter.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	if err := s.enter(ctx, iqkvs.OpGet); err != nil {
		return 0, false, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return 0, false, err
	}
	rec, found, err := s.load(iqkvs.OpGet, key, s.now())
	return rec.Version, found, err
}

// CompareAndSwap replaces a value only if its version is unchanged.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version,
	replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	if err := s.enterWrite(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, iqkvs.Version{}, err
	}
	defer s.leave()
	if err := s.validateWrite(iqkvs.OpCompareAndSwap, key, replacement, o.TTL); err != nil {
		return false, iqkvs.Version{}, err
	}
	if err := s.checkVersion(iqkvs.OpCompareAndSwap, expected); err != nil {
		return false, iqkvs.Version{}, err
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	now := s.now()
	prev, found, err := s.load(iqkvs.OpCompareAndSwap, key, now)
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	if expected.IsZero() == found || (found && !prev.Matches(expected.Token)) {
		return false, iqkvs.Version{}, nil
	}
	rec, err := s.next(prev, found, replacement, o, now)
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	if err := s.put(iqkvs.OpCompareAndSwap, key, rec); err != nil {
		return false, iqkvs.Version{}, err
	}
	return true, versionOf(rec), nil
}

// CompareAndDelete removes a key only if its version is unchanged.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	if err := s.enterWrite(ctx, iqkvs.OpCompareAndDelete); err != nil {
		return false, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpCompareAndDelete, key); err != nil {
		return false, err
	}
	if err := s.checkVersion(iqkvs.OpCompareAndDelete, expected); err != nil {
		return false, err
	}
	if expected.IsZero() {
		return false, nil
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	prev, found, err := s.load(iqkvs.OpCompareAndDelete, key, s.now())
	if err != nil || !found || !prev.Matches(expected.Token) {
		return false, err
	}
	return true, s.remove(iqkvs.OpCompareAndDelete, key)
}

// CompareAndSwapValue replaces a value only if it currently equals old.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	if err := s.enterWrite(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, err
	}
	defer s.leave()
	if err := s.validateWrite(iqkvs.OpCompareAndSwap, key, replacement, o.TTL); err != nil {
		return false, err
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	now := s.now()
	prev, found, err := s.load(iqkvs.OpCompareAndSwap, key, now)
	if err != nil || !found || !bytes.Equal(prev.Value, old) {
		return false, err
	}
	rec, err := s.next(prev, found, replacement, o, now)
	if err != nil {
		return false, err
	}
	return true, s.put(iqkvs.OpCompareAndSwap, key, rec)
}

// Swap writes a value and returns the previous one.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if err := s.enterWrite(ctx, iqkvs.OpSwap); err != nil {
		return nil, false, err
	}
	defer s.leave()
	if err := s.validateWrite(iqkvs.OpSwap, key, value, o.TTL); err != nil {
		return nil, false, err
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	now := s.now()
	prev, found, err := s.load(iqkvs.OpSwap, key, now)
	if err != nil {
		return nil, false, err
	}
	rec, err := s.next(prev, found, value, o, now)
	if err != nil {
		return nil, false, err
	}
	if err := s.put(iqkvs.OpSwap, key, rec); err != nil {
		return nil, false, err
	}
	if !found {
		return nil, false, nil
	}
	return prev.Value, true, nil
}

// Increment adds to a decimal counter, creating it at the delta if it is
// absent. The expiry applies only when the counter is created.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := s.enterWrite(ctx, iqkvs.OpIncrement); err != nil {
		return 0, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpIncrement, key); err != nil {
		return 0, err
	}
	if ttl < 0 {
		return 0, driverutil.Invalid(iqkvs.OpIncrement, driverName,
			fmt.Errorf("%w: pebble: the expiry is %v", iqkvs.ErrInvalidTTL, ttl))
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	now := s.now()
	prev, found, err := s.load(iqkvs.OpIncrement, key, now)
	if err != nil {
		return 0, err
	}
	current := int64(0)
	if found {
		if current, err = driverutil.ParseCounter(prev.Value); err != nil {
			return 0, driverutil.Invalid(iqkvs.OpIncrement, driverName, err)
		}
	}
	next, err := driverutil.AddChecked(current, delta)
	if err != nil {
		return 0, driverutil.Invalid(iqkvs.OpIncrement, driverName, err)
	}
	o := iqkvs.WriteOptions{PreserveTTL: true}
	if !found {
		o = iqkvs.WriteOptions{TTL: ttl}
	}
	rec, err := s.next(prev, found, driverutil.FormatCounter(next), o, now)
	if err != nil {
		return 0, err
	}
	if err := s.put(iqkvs.OpIncrement, key, rec); err != nil {
		return 0, err
	}
	return next, nil
}
