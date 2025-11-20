package bbolt

import (
	"bytes"
	"context"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/envelope"
)

// Get returns a key's value. The returned slice was copied out of the
// transaction and belongs to the caller.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return nil, false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}
	var value []byte
	var found bool
	err := s.view(iqkvs.OpGet, func(b *bolt.Bucket) error {
		rec, ok, err := s.load(b, []byte(key), s.now())
		if err != nil || !ok {
			return err
		}
		value, found = clone(rec.Value), true
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return value, found, nil
}

// GetString returns a key's value as a string.
func (s *Store) GetString(ctx context.Context, key string) (string, bool, error) {
	var out string
	found, err := s.View(ctx, key, func(v []byte) error { out = string(v); return nil })
	return out, found, err
}

// Append appends a key's value to dst, copying it out of the transaction.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	found, err := s.View(ctx, key, func(v []byte) error { dst = append(dst, v...); return nil })
	return dst, found, err
}

// View calls fn with the value inside the read transaction. The slice is
// bbolt's own page and is valid only for the call: retaining it is a
// use-after-free once the transaction ends, which is the restriction the
// interface states and here it is not a formality.
func (s *Store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return false, err
	}
	var found bool
	var fnErr error
	err := s.view(iqkvs.OpGet, func(b *bolt.Bucket) error {
		rec, ok, err := s.load(b, []byte(key), s.now())
		if err != nil || !ok {
			return err
		}
		found = true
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
	if err := s.check(ctx, iqkvs.OpExists); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpExists, key); err != nil {
		return false, err
	}
	var found bool
	err := s.view(iqkvs.OpExists, func(b *bolt.Bucket) error {
		_, ok, err := s.load(b, []byte(key), s.now())
		found = ok
		return err
	})
	return found, err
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
			fmt.Errorf("%w: bbolt: SetTTL needs a positive expiry, got %v", iqkvs.ErrInvalidTTL, ttl))
	}
	return s.write(ctx, iqkvs.OpSet, key, value, iqkvs.WriteOptions{TTL: ttl})
}

// write is the one path every unconditional write takes.
func (s *Store) write(ctx context.Context, op iqkvs.Operation, key string, value []byte, o iqkvs.WriteOptions) error {
	if err := s.checkWrite(ctx, op); err != nil {
		return err
	}
	if err := s.validateWrite(op, key, value, o.TTL); err != nil {
		return err
	}
	return s.update(op, func(b *bolt.Bucket) error {
		return s.put(b, key, value, o, s.now())
	})
}

// put writes one key inside a transaction, carrying its life forward. A record
// that fails to decode is overwritten rather than defended: the caller is
// replacing the value, and refusing would leave a key nothing can repair.
func (s *Store) put(b *bolt.Bucket, key string, value []byte, o iqkvs.WriteOptions, now time.Time) error {
	k := []byte(key)
	prev, found, err := s.load(b, k, now)
	if err != nil {
		prev, found = envelope.Record{}, false
	}
	rec, err := s.next(b, prev, found, value, o, now)
	if err != nil {
		return err
	}
	return s.store(b, k, rec)
}

// Delete removes a key. Deleting a key that is not there is not an error.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.checkWrite(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	if err := s.validateKey(iqkvs.OpDelete, key); err != nil {
		return err
	}
	return s.update(iqkvs.OpDelete, func(b *bolt.Bucket) error { return b.Delete([]byte(key)) })
}

// Touch resets a key's expiry.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		return false, driverutil.Invalid(iqkvs.OpTouch, driverName,
			fmt.Errorf("%w: bbolt: Touch needs a positive expiry, got %v", iqkvs.ErrInvalidTTL, ttl))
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
	if err := s.checkWrite(ctx, op); err != nil {
		return false, err
	}
	if err := s.validateKey(op, key); err != nil {
		return false, err
	}
	var found bool
	err := s.update(op, func(b *bolt.Bucket) error {
		now := s.now()
		rec, ok, err := s.load(b, []byte(key), now)
		if err != nil || !ok {
			return err
		}
		found = true
		rec = change(rec, now)
		rec.Version++
		rec.Value = bytes.Clone(rec.Value)
		return s.store(b, []byte(key), rec)
	})
	return found, err
}

// GetAndTouch returns a value and resets its expiry in one transaction.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	if ttl <= 0 {
		return nil, false, driverutil.Invalid(iqkvs.OpGetAndTouch, driverName,
			fmt.Errorf("%w: bbolt: GetAndTouch needs a positive expiry, got %v", iqkvs.ErrInvalidTTL, ttl))
	}
	if err := s.checkWrite(ctx, iqkvs.OpGetAndTouch); err != nil {
		return nil, false, err
	}
	if err := s.validateKey(iqkvs.OpGetAndTouch, key); err != nil {
		return nil, false, err
	}
	var value []byte
	var found bool
	err := s.update(iqkvs.OpGetAndTouch, func(b *bolt.Bucket) error {
		now := s.now()
		rec, ok, err := s.load(b, []byte(key), now)
		if err != nil || !ok {
			return err
		}
		value, found = clone(rec.Value), true
		rec.Value = value
		rec = rec.WithExpiry(envelope.ExpiryFor(now, ttl))
		rec.Version++
		return s.store(b, []byte(key), rec)
	})
	if err != nil {
		return nil, false, err
	}
	return value, found, nil
}

// Expiration reports what the store knows about a key's expiry.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if err := s.check(ctx, iqkvs.OpExpiration); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	if err := s.validateKey(iqkvs.OpExpiration, key); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	var info iqkvs.ExpirationInfo
	err := s.view(iqkvs.OpExpiration, func(b *bolt.Bucket) error {
		now := s.now()
		rec, ok, err := s.load(b, []byte(key), now)
		switch {
		case err != nil:
			return err
		case !ok:
			info = iqkvs.ExpirationInfo{State: iqkvs.ExpirationMissing}
		case !rec.Expires:
			info = iqkvs.ExpirationInfo{State: iqkvs.ExpirationPersistent}
		default:
			at := time.UnixMilli(rec.ExpiresAt)
			info = iqkvs.ExpirationInfo{
				State:     iqkvs.ExpirationScheduled,
				Remaining: at.Sub(now),
				ExpiresAt: at,
				Precision: envelope.Resolution,
			}
		}
		return nil
	})
	return info, err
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
	if err := s.checkWrite(ctx, op); err != nil {
		return false, err
	}
	if err := s.validateWrite(op, key, value, o.TTL); err != nil {
		return false, err
	}
	var written bool
	err := s.update(op, func(b *bolt.Bucket) error {
		now := s.now()
		prev, found, err := s.load(b, []byte(key), now)
		if err != nil {
			return err
		}
		if !ok(found) {
			return nil
		}
		rec, err := s.next(b, prev, found, value, o, now)
		if err != nil {
			return err
		}
		written = true
		return s.store(b, []byte(key), rec)
	})
	return written, err
}

// GetVersioned returns a value with the token a later write can be conditioned
// on.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	var out iqkvs.VersionedValue
	var found bool
	err := s.view(iqkvs.OpGet, func(b *bolt.Bucket) error {
		rec, ok, err := s.load(b, []byte(key), s.now())
		if err != nil || !ok {
			return err
		}
		found = true
		out = iqkvs.VersionedValue{Value: clone(rec.Value), Version: versionOf(rec)}
		if rec.Expires {
			out.ExpiresAt = time.UnixMilli(rec.ExpiresAt)
		}
		return nil
	})
	if err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	return out, found, nil
}

// Revision returns the key's write counter, which is monotonic for a key that
// exists continuously and starts again at one when it is written after a
// deletion.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return 0, false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return 0, false, err
	}
	var rev uint64
	var found bool
	err := s.view(iqkvs.OpGet, func(b *bolt.Bucket) error {
		rec, ok, err := s.load(b, []byte(key), s.now())
		rev, found = rec.Version, ok
		return err
	})
	return rev, found, err
}

// CompareAndSwap replaces a value only if its version is unchanged. The zero
// version means the key is expected not to exist.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version,
	replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	if err := s.checkWrite(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, iqkvs.Version{}, err
	}
	if err := s.validateWrite(iqkvs.OpCompareAndSwap, key, replacement, o.TTL); err != nil {
		return false, iqkvs.Version{}, err
	}
	if err := s.checkVersion(iqkvs.OpCompareAndSwap, expected); err != nil {
		return false, iqkvs.Version{}, err
	}
	var swapped bool
	var version iqkvs.Version
	err := s.update(iqkvs.OpCompareAndSwap, func(b *bolt.Bucket) error {
		now := s.now()
		prev, found, err := s.load(b, []byte(key), now)
		if err != nil {
			return err
		}
		if expected.IsZero() == found || (found && !prev.Matches(expected.Token)) {
			return nil
		}
		rec, err := s.next(b, prev, found, replacement, o, now)
		if err != nil {
			return err
		}
		if err := s.store(b, []byte(key), rec); err != nil {
			return err
		}
		swapped, version = true, versionOf(rec)
		return nil
	})
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	return swapped, version, nil
}

// CompareAndDelete removes a key only if its version is unchanged.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	if err := s.checkWrite(ctx, iqkvs.OpCompareAndDelete); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpCompareAndDelete, key); err != nil {
		return false, err
	}
	if err := s.checkVersion(iqkvs.OpCompareAndDelete, expected); err != nil {
		return false, err
	}
	if expected.IsZero() {
		return false, nil
	}
	var deleted bool
	err := s.update(iqkvs.OpCompareAndDelete, func(b *bolt.Bucket) error {
		prev, found, err := s.load(b, []byte(key), s.now())
		if err != nil || !found || !prev.Matches(expected.Token) {
			return err
		}
		deleted = true
		return b.Delete([]byte(key))
	})
	return deleted, err
}

// CompareAndSwapValue replaces a value only if it currently equals old. An
// absent key matches no old value, including an empty one.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	if err := s.checkWrite(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, err
	}
	if err := s.validateWrite(iqkvs.OpCompareAndSwap, key, replacement, o.TTL); err != nil {
		return false, err
	}
	var swapped bool
	err := s.update(iqkvs.OpCompareAndSwap, func(b *bolt.Bucket) error {
		now := s.now()
		prev, found, err := s.load(b, []byte(key), now)
		if err != nil || !found || !bytes.Equal(prev.Value, old) {
			return err
		}
		rec, err := s.next(b, prev, found, replacement, o, now)
		if err != nil {
			return err
		}
		swapped = true
		return s.store(b, []byte(key), rec)
	})
	return swapped, err
}

// Swap writes a value and returns the previous one.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if err := s.checkWrite(ctx, iqkvs.OpSwap); err != nil {
		return nil, false, err
	}
	if err := s.validateWrite(iqkvs.OpSwap, key, value, o.TTL); err != nil {
		return nil, false, err
	}
	var previous []byte
	var found bool
	err := s.update(iqkvs.OpSwap, func(b *bolt.Bucket) error {
		now := s.now()
		prev, ok, err := s.load(b, []byte(key), now)
		if err != nil {
			return err
		}
		if ok {
			previous, found = clone(prev.Value), true
		}
		rec, err := s.next(b, prev, ok, value, o, now)
		if err != nil {
			return err
		}
		return s.store(b, []byte(key), rec)
	})
	if err != nil {
		return nil, false, err
	}
	return previous, found, nil
}

// Increment adds to a decimal counter, creating it at the delta if it is
// absent. The expiry applies only when the counter is created.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := s.checkWrite(ctx, iqkvs.OpIncrement); err != nil {
		return 0, err
	}
	if err := s.validateKey(iqkvs.OpIncrement, key); err != nil {
		return 0, err
	}
	if ttl < 0 {
		return 0, driverutil.Invalid(iqkvs.OpIncrement, driverName,
			fmt.Errorf("%w: bbolt: the expiry is %v", iqkvs.ErrInvalidTTL, ttl))
	}
	var result int64
	err := s.update(iqkvs.OpIncrement, func(b *bolt.Bucket) error {
		now := s.now()
		prev, found, err := s.load(b, []byte(key), now)
		if err != nil {
			return err
		}
		current := int64(0)
		if found {
			if current, err = driverutil.ParseCounter(prev.Value); err != nil {
				return driverutil.Invalid(iqkvs.OpIncrement, driverName, err)
			}
		}
		next, err := driverutil.AddChecked(current, delta)
		if err != nil {
			return driverutil.Invalid(iqkvs.OpIncrement, driverName, err)
		}
		o := iqkvs.WriteOptions{PreserveTTL: true}
		if !found {
			o = iqkvs.WriteOptions{TTL: ttl}
		}
		rec, err := s.next(b, prev, found, driverutil.FormatCounter(next), o, now)
		if err != nil {
			return err
		}
		result = next
		return s.store(b, []byte(key), rec)
	})
	return result, err
}
