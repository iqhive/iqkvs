package bbolt

import (
	"bytes"
	"context"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/envelope"
	bolt "go.etcd.io/bbolt"
	"iter"
	"time"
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

// Txn runs fn inside bbolt's read-write transaction.
//
// bbolt has one writer at a time, so the transaction is serializable by
// construction and never conflicts: fn runs once, and there is nothing to
// retry. A function that returns an error rolls everything back, and a context
// cancelled before the commit does too.
//
// fn must reach the store only through the Tx it is given. bbolt's writer lock
// is not reentrant, so a call to this store's own methods from inside fn waits
// for the transaction fn is part of, and never returns. That is bbolt's rule
// and is stated here because nothing can detect it: a goroutine has no identity
// a lock could be taken against.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	if err := s.checkWrite(ctx, iqkvs.OpTxn); err != nil {
		return err
	}
	return s.update(iqkvs.OpTxn, func(b *bolt.Bucket) error {
		tx := &txn{s: s, b: b, now: s.now()}
		if err := fn(tx); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return driverutil.Wrap(iqkvs.OpTxn, driverName, err, driverutil.Classify(err, true, false))
		}
		return nil
	})
}

// txn is the handle inside a transaction. Its reads see its own writes because
// they are reads of the same bbolt transaction.
type txn struct {
	s   *Store
	b   *bolt.Bucket
	now time.Time
}

// Get reads a key inside the transaction.
func (t *txn) Get(key string) ([]byte, bool, error) {
	if err := t.s.validateKey(iqkvs.OpTxn, key); err != nil {
		return nil, false, err
	}
	rec, found, err := t.s.load(t.b, []byte(key), t.now)
	if err != nil || !found {
		return nil, false, t.s.classify(iqkvs.OpTxn, err)
	}
	return clone(rec.Value), true, nil
}

// Set writes a key inside the transaction.
func (t *txn) Set(key string, value []byte, o iqkvs.WriteOptions) error {
	if err := t.s.validateWrite(iqkvs.OpTxn, key, value, o.TTL); err != nil {
		return err
	}
	return t.s.put(t.b, key, value, o, t.now)
}

// Delete removes a key inside the transaction.
func (t *txn) Delete(key string) error {
	if err := t.s.validateKey(iqkvs.OpTxn, key); err != nil {
		return err
	}
	return t.b.Delete([]byte(key))
}

// GetMany reads several keys in one read transaction, so the results describe
// one moment rather than as many as there are keys.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.check(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}
	out := dst[:0]
	err := s.view(iqkvs.OpGetMany, func(b *bolt.Bucket) error {
		now := s.now()
		for _, key := range keys {
			result := iqkvs.GetResult{Key: key}
			switch err := s.validateKey(iqkvs.OpGetMany, key); {
			case err != nil:
				result.Err = err
			default:
				switch rec, found, err := s.load(b, []byte(key), now); {
				case err != nil:
					result.Err = s.classify(iqkvs.OpGetMany, err)
				default:
					if found {
						result.Value, result.Found = clone(rec.Value), true
					}
				}
			}
			out = append(out, result)
		}
		return nil
	})
	if err != nil {
		return out, err
	}
	errs := make([]error, len(out))
	for i := range out {
		errs[i] = out[i].Err
	}
	return out, driverutil.CollectBatchErrors(errs)
}

// SetMany writes several keys in one transaction. An item that fails
// validation is reported by position and the rest are written; the write of
// the rest is one transaction, so a crash leaves all of them or none.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.checkWrite(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	errs := make([]error, len(items))
	for i, item := range items {
		errs[i] = s.validateWrite(iqkvs.OpSetMany, item.Key, item.Value, item.TTL)
	}
	err := s.update(iqkvs.OpSetMany, func(b *bolt.Bucket) error {
		now := s.now()
		for i, item := range items {
			if errs[i] != nil {
				continue
			}
			if err := s.put(b, item.Key, item.Value, iqkvs.WriteOptions{TTL: item.TTL}, now); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		for i := range errs {
			if errs[i] == nil {
				errs[i] = err
			}
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// DeleteMany removes several keys in one transaction.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if err := s.checkWrite(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	errs := make([]error, len(keys))
	for i, key := range keys {
		errs[i] = s.validateKey(iqkvs.OpDeleteMany, key)
	}
	err := s.update(iqkvs.OpDeleteMany, func(b *bolt.Bucket) error {
		for i, key := range keys {
			if errs[i] != nil {
				continue
			}
			if err := b.Delete([]byte(key)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		for i := range errs {
			if errs[i] == nil {
				errs[i] = err
			}
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// AtomicSetMany writes every item or none. An invalid item refuses the whole
// batch before anything is written.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.checkWrite(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	for _, item := range items {
		if err := s.validateWrite(iqkvs.OpSetMany, item.Key, item.Value, item.TTL); err != nil {
			return err
		}
	}
	return s.update(iqkvs.OpSetMany, func(b *bolt.Bucket) error {
		now := s.now()
		for _, item := range items {
			if err := s.put(b, item.Key, item.Value, iqkvs.WriteOptions{TTL: item.TTL}, now); err != nil {
				return err
			}
		}
		return nil
	})
}

// AtomicDeleteMany removes every key or none.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	if err := s.checkWrite(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
	}
	return s.update(iqkvs.OpDeleteMany, func(b *bolt.Bucket) error {
		for _, key := range keys {
			if err := b.Delete([]byte(key)); err != nil {
				return err
			}
		}
		return nil
	})
}

// defaultPage is how many entries one read transaction visits before the scan
// lets it go and opens the next one.
//
// A scan is paged rather than one long transaction for a reason bbolt's own
// documentation gives: a read-write transaction may need to remap the file,
// and it cannot while any read transaction is open, so a caller who writes to
// the store from inside the loop over a scan would deadlock against their own
// read. Each page is a consistent read; the scan as a whole is not a snapshot,
// and the descriptor says so. Because a page resumes from the last key it
// yielded, in key order, a key present for the whole scan is never missed and
// never yielded twice.
const defaultPage = 256

// Scan enumerates entries in key order, forwards or backwards, bounded by
// Prefix, Start and End.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		s.walk(ctx, o, func(key []byte, rec envelope.Record) bool {
			entry := iqkvs.ScanEntry{Key: string(key), Version: versionOf(rec)}
			if o.Values {
				entry.Value = clone(rec.Value)
			}
			return yield(entry, nil)
		}, func(err error) { yield(iqkvs.ScanEntry{}, err) })
	}
}

// Keys enumerates keys without their values.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield("", err)
			return
		}
		o.Values = false
		s.walk(ctx, o, func(key []byte, _ envelope.Record) bool { return yield(string(key), nil) },
			func(err error) { yield("", err) })
	}
}

// checkScan refuses what a paged cursor cannot honour.
func (s *Store) checkScan(ctx context.Context, o iqkvs.ScanOptions) error {
	if err := s.check(ctx, iqkvs.OpScan); err != nil {
		return err
	}
	if err := o.Validate(); err != nil {
		return err
	}
	if o.Consistent {
		return fmt.Errorf("%w: bbolt: a consistent enumeration would hold one read transaction across the caller's loop, "+
			"which deadlocks a write made from inside it", driverutil.Unsupported(iqkvs.OpScan, driverName))
	}
	if o.Cursor != "" {
		return fmt.Errorf("%w: bbolt: a scan is not resumable from a cursor; resume with Start instead",
			driverutil.Unsupported(iqkvs.OpScan, driverName))
	}
	return nil
}

// bounds returns the half-open key range a scan covers, [lo, hi), with a nil
// hi meaning no upper bound.
func bounds(o iqkvs.ScanOptions) (lo, hi []byte) {
	lo = []byte(o.Prefix)
	if o.Start > o.Prefix {
		lo = []byte(o.Start)
	}
	hi = prefixEnd([]byte(o.Prefix))
	if o.End != "" && (hi == nil || bytes.Compare([]byte(o.End), hi) < 0) {
		hi = []byte(o.End)
	}
	return lo, hi
}

// prefixEnd returns the smallest key greater than every key with the prefix,
// or nil when there is none.
func prefixEnd(prefix []byte) []byte {
	end := bytes.Clone(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

// walk visits live records in order, a page per read transaction.
func (s *Store) walk(ctx context.Context, o iqkvs.ScanOptions,
	visit func([]byte, envelope.Record) bool, fail func(error),
) {
	lo, hi := bounds(o)
	prefix := []byte(o.Prefix)
	if hi != nil && bytes.Compare(lo, hi) >= 0 {
		return
	}
	page := o.BatchSize
	if page <= 0 {
		page = defaultPage
	}
	reverse := o.Direction == iqkvs.Reverse
	yielded := 0
	var last []byte

	for {
		if err := ctx.Err(); err != nil {
			fail(driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, false)))
			return
		}
		type item struct {
			key []byte
			rec envelope.Record
		}
		var batch []item
		exhausted := false
		err := s.view(iqkvs.OpScan, func(b *bolt.Bucket) error {
			now := s.now()
			c := b.Cursor()
			var k, v []byte
			switch {
			case !reverse && last == nil:
				k, v = c.Seek(lo)
			case !reverse:
				k, v = c.Seek(last)
				if k != nil && bytes.Equal(k, last) {
					k, v = c.Next()
				}
			case last == nil && hi == nil:
				k, v = c.Last()
			case last == nil:
				k, _ = c.Seek(hi)
				switch {
				case k != nil:
					k, v = c.Prev()
				default:
					k, v = c.Last()
				}
			default:
				k, _ = c.Seek(last)
				switch {
				case k != nil:
					k, v = c.Prev()
				default:
					k, v = c.Last()
				}
			}
			for ; k != nil; k, v = step(c, reverse) {
				if !reverse && hi != nil && bytes.Compare(k, hi) >= 0 {
					exhausted = true
					return nil
				}
				if reverse && bytes.Compare(k, lo) < 0 {
					exhausted = true
					return nil
				}
				if !bytes.HasPrefix(k, prefix) {
					exhausted = true
					return nil
				}
				if len(batch) == page {
					return nil
				}
				last = bytes.Clone(k)
				rec, err := envelope.Decode(v)
				if err != nil {
					return err
				}
				if !rec.Live(now) {
					continue
				}
				rec.Value = bytes.Clone(rec.Value)
				batch = append(batch, item{key: last, rec: rec})
			}
			exhausted = true
			return nil
		})
		if err != nil {
			fail(err)
			return
		}
		for _, it := range batch {
			if !o.Unbounded && yielded >= o.Limit {
				return
			}
			yielded++
			if !visit(it.key, it.rec) {
				return
			}
		}
		if exhausted || (!o.Unbounded && yielded >= o.Limit) {
			return
		}
	}
}

func step(c *bolt.Cursor, reverse bool) ([]byte, []byte) {
	if reverse {
		return c.Prev()
	}
	return c.Next()
}

// NewIterator returns a cursor-shaped enumeration over the same walk.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := s.checkScan(ctx, o); err != nil {
		return nil, err
	}
	next, stop := iter.Pull2(s.Scan(ctx, o))
	return &iterator{next: next, stop: stop}, nil
}

type iterator struct {
	next  func() (iqkvs.ScanEntry, error, bool)
	stop  func()
	entry iqkvs.ScanEntry
	err   error
	done  bool
}

// Next advances to the next entry and reports whether there is one.
func (it *iterator) Next(context.Context) bool {
	if it.done {
		return false
	}
	entry, err, ok := it.next()
	if !ok || err != nil {
		it.err, it.done = err, true
		it.stop()
		return false
	}
	it.entry = entry
	return true
}

// Key returns the current entry's key.
func (it *iterator) Key() string { return it.entry.Key }

// Value returns the current entry's value.
func (it *iterator) Value() []byte { return it.entry.Value }

// Version returns the current entry's version.
func (it *iterator) Version() iqkvs.Version { return it.entry.Version }

// Err returns the error that ended the iteration, if one did.
func (it *iterator) Err() error { return it.err }

// Close releases the iterator.
func (it *iterator) Close() error {
	if !it.done {
		it.done = true
		it.stop()
	}
	return nil
}

// Len counts the live keys. It reads every record, because an expired record
// is still in the file until a sweep removes it and is not a key a caller has.
func (s *Store) Len(ctx context.Context) (int64, error) {
	n, _, err := s.measure(ctx, iqkvs.OpLen, "")
	return n, err
}

// Bytes sums the live values' lengths.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	_, n, err := s.measure(ctx, iqkvs.OpBytes, "")
	return n, err
}

// LenPrefix counts the live keys beginning with prefix.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	n, _, err := s.measure(ctx, iqkvs.OpLen, prefix)
	return n, err
}

func (s *Store) measure(ctx context.Context, op iqkvs.Operation, prefix string) (entries, size int64, err error) {
	if err := s.check(ctx, op); err != nil {
		return 0, 0, err
	}
	err = s.view(op, func(b *bolt.Bucket) error {
		now := s.now()
		c := b.Cursor()
		for k, v := c.Seek([]byte(prefix)); k != nil && bytes.HasPrefix(k, []byte(prefix)); k, v = c.Next() {
			rec, err := envelope.Decode(v)
			if err != nil {
				return err
			}
			if rec.Live(now) {
				entries++
				size += int64(len(rec.Value))
			}
		}
		return nil
	})
	return entries, size, err
}

// DeletePrefix removes every key beginning with prefix in one transaction.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	if err := s.checkWrite(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	return s.deleteWhere(iqkvs.OpDelete, []byte(prefix), func(envelope.Record, bool) bool { return true })
}

// Clear removes every key in this store's bucket and nothing outside it.
//
// It deletes the keys rather than dropping and recreating the bucket, because
// the bucket's sequence is where every key's birth comes from, and a sequence
// that restarted would reissue births: a version token taken before Clear could
// then match a key written after it.
func (s *Store) Clear(ctx context.Context) error {
	if err := s.checkWrite(ctx, iqkvs.OpClear); err != nil {
		return err
	}
	return s.deleteWhere(iqkvs.OpClear, nil, func(envelope.Record, bool) bool { return true })
}

// Sweep removes expired records, which reads treat as absent but which occupy
// the file until something removes them. It returns how many it removed. Nothing
// runs it on a schedule: a goroutine nobody asked for is a goroutine nobody
// stops.
func (s *Store) Sweep(ctx context.Context) (int, error) {
	if err := s.checkWrite(ctx, iqkvs.OpDelete); err != nil {
		return 0, err
	}
	removed := 0
	now := s.now()
	err := s.deleteWhere(iqkvs.OpDelete, nil, func(rec envelope.Record, ok bool) bool {
		if ok && !rec.Live(now) {
			removed++
			return true
		}
		return false
	})
	return removed, err
}

// deleteWhere removes the records under prefix that match, in one transaction.
// A record that does not decode is passed to match with ok false.
func (s *Store) deleteWhere(op iqkvs.Operation, prefix []byte,
	match func(rec envelope.Record, ok bool) bool,
) error {
	return s.update(op, func(b *bolt.Bucket) error {
		var doomed [][]byte
		c := b.Cursor()
		for k, v := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, v = c.Next() {
			rec, err := envelope.Decode(v)
			if match(rec, err == nil) {
				doomed = append(doomed, bytes.Clone(k))
			}
		}
		for _, k := range doomed {
			if err := b.Delete(k); err != nil {
				return err
			}
		}
		return nil
	})
}

// Flush forces the file to disk. With NoSync off every commit has already done
// so; with it on, this is how a caller asks for the durability the setting
// gave up.
func (s *Store) Flush(ctx context.Context) error {
	if err := s.checkWrite(ctx, iqkvs.OpFlush); err != nil {
		return err
	}
	if err := s.db.Sync(); err != nil {
		return driverutil.Wrap(iqkvs.OpFlush, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
	}
	return nil
}
