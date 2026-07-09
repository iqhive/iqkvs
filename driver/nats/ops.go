package nats

import (
	"bytes"
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Get returns the key's last value.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return nil, false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}
	r, err := s.read(ctx, iqkvs.OpGet, key)
	if err != nil || !r.found {
		return nil, false, err
	}
	return r.value, true, nil
}

// Set stores value with no expiry, replacing any the key had.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	return s.write(ctx, iqkvs.OpSet, key, value, 0)
}

// SetTTL stores value to expire after ttl, rounded up to a whole second. The
// server removes it; nothing here checks expiry on read.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := s.validateExpiry(iqkvs.OpSet, ttl); err != nil {
		return err
	}
	return s.write(ctx, iqkvs.OpSet, key, value, ttl)
}

func (s *Store) write(ctx context.Context, op iqkvs.Operation, key string, value []byte, ttl time.Duration) error {
	if err := s.check(ctx, op); err != nil {
		return err
	}
	if err := s.validateWrite(op, key, value, ttl); err != nil {
		return err
	}
	_, err := s.publish(ctx, op, key, value, nil, ttl)
	return err
}

// Delete removes the key by writing a tombstone, which is how a bucket
// records a deletion in the key's history.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.check(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	if err := s.validateKey(iqkvs.OpDelete, key); err != nil {
		return err
	}
	if err := s.kv.Delete(ctx, s.token(key)); err != nil {
		return s.wrap(iqkvs.OpDelete, err, true, true)
	}
	return nil
}

// ttlFor is the expiry a conditional write gives the value it writes: the one
// asked for, or, with PreserveTTL, what is left of the one the key had.
func ttlFor(o iqkvs.WriteOptions, r record) time.Duration {
	if o.PreserveTTL && r.found {
		return remaining(r)
	}
	return o.TTL
}

// remaining is what is left of a record's expiry, never less than the
// smallest the server keeps, so that carrying it forward cannot turn into no
// expiry at all.
func remaining(r record) time.Duration {
	if r.ttl == 0 {
		return 0
	}
	return max(time.Until(r.at.Add(r.ttl)), time.Second)
}

// cas runs a read and a conditional publish until the publish is accepted or
// decide says to stop. decide sees the key as read and returns what to
// write, its expiry, and whether to write at all. The publish names the
// revision the read saw, so a write made in between is refused by the server
// and the loop reads again.
func (s *Store) cas(ctx context.Context, op iqkvs.Operation, key string,
	decide func(r record) (value []byte, ttl time.Duration, write bool, err error),
) (record, bool, error) {
	for range s.cfg.CASAttempts {
		r, err := s.read(ctx, op, key)
		if err != nil {
			return record{}, false, err
		}
		value, ttl, write, err := decide(r)
		if err != nil || !write {
			return r, false, err
		}
		_, err = s.publish(ctx, op, key, value, &r.rev, ttl)
		if errors.Is(err, errMismatch) {
			continue
		}
		if err != nil {
			return r, false, err
		}
		return r, true, nil
	}
	return record{}, false, s.conflict(op)
}

// Create stores value only if the key holds none. A deleted key's tombstone is
// its last message, and the publish names it, so a key deleted and created
// again is created rather than refused.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCreate, key, value, o.TTL); err != nil {
		return false, err
	}
	_, wrote, err := s.cas(ctx, iqkvs.OpCreate, key, func(r record) ([]byte, time.Duration, bool, error) {
		return value, o.TTL, !r.found, nil
	})
	return wrote, err
}

// Replace stores value only if the key holds one.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpReplace, key, value, o.TTL); err != nil {
		return false, err
	}
	_, wrote, err := s.cas(ctx, iqkvs.OpReplace, key, func(r record) ([]byte, time.Duration, bool, error) {
		return value, ttlFor(o, r), r.found, nil
	})
	return wrote, err
}

func (s *Store) guardWrite(ctx context.Context, op iqkvs.Operation, key string, value []byte, ttl time.Duration) error {
	if err := s.check(ctx, op); err != nil {
		return err
	}
	return s.validateWrite(op, key, value, ttl)
}

// GetVersioned returns the value and its revision as a version.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	r, err := s.read(ctx, iqkvs.OpGet, key)
	if err != nil || !r.found {
		return iqkvs.VersionedValue{}, false, err
	}
	return iqkvs.VersionedValue{Value: r.value, Version: versionOf(r.rev)}, true, nil
}

// Revision returns the key's revision, the stream sequence of its last
// message, which increases with every write to the bucket.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return 0, false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return 0, false, err
	}
	r, err := s.read(ctx, iqkvs.OpGet, key)
	if err != nil || !r.found {
		return 0, false, err
	}
	return r.rev, true, nil
}

// CompareAndSwap writes replacement only if the key is at expected, or, for
// the zero version, holds nothing. The server makes the comparison: the
// publish names the revision and is refused if the key has moved.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCompareAndSwap, key, replacement, o.TTL); err != nil {
		return false, iqkvs.Version{}, err
	}
	var want uint64
	if !expected.IsZero() {
		rev, err := revisionOf(iqkvs.OpCompareAndSwap, expected)
		if err != nil {
			return false, iqkvs.Version{}, err
		}
		want = rev
	}
	r, err := s.read(ctx, iqkvs.OpCompareAndSwap, key)
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	if expected.IsZero() == r.found || (r.found && r.rev != want) {
		return false, iqkvs.Version{}, nil
	}
	rev, err := s.publish(ctx, iqkvs.OpCompareAndSwap, key, replacement, &r.rev, ttlFor(o, r))
	if errors.Is(err, errMismatch) {
		return false, iqkvs.Version{}, nil
	}
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	return true, versionOf(rev), nil
}

// CompareAndDelete deletes the key only if it is at expected.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	if err := s.check(ctx, iqkvs.OpCompareAndDelete); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpCompareAndDelete, key); err != nil {
		return false, err
	}
	if expected.IsZero() {
		return false, nil
	}
	rev, err := revisionOf(iqkvs.OpCompareAndDelete, expected)
	if err != nil {
		return false, err
	}
	r, err := s.read(ctx, iqkvs.OpCompareAndDelete, key)
	if err != nil || !r.found || r.rev != rev {
		return false, err
	}
	if err := s.kv.Delete(ctx, s.token(key), jetstream.LastRevision(rev)); err != nil {
		if wrongLastSequence(err) {
			return false, nil
		}
		return false, s.wrap(iqkvs.OpCompareAndDelete, err, true, true)
	}
	return true, nil
}

// CompareAndSwapValue writes replacement only if the key holds exactly old.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCompareAndSwap, key, replacement, o.TTL); err != nil {
		return false, err
	}
	_, wrote, err := s.cas(ctx, iqkvs.OpCompareAndSwap, key, func(r record) ([]byte, time.Duration, bool, error) {
		return replacement, ttlFor(o, r), r.found && bytes.Equal(r.value, old), nil
	})
	return wrote, err
}

// Increment adds delta to a decimal counter. An expiry applies only when the
// increment creates the key; a later one keeps what is left of it.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := s.check(ctx, iqkvs.OpIncrement); err != nil {
		return 0, err
	}
	if err := s.validateKey(iqkvs.OpIncrement, key); err != nil {
		return 0, err
	}
	if err := s.validateTTL(iqkvs.OpIncrement, ttl); err != nil {
		return 0, err
	}
	var next int64
	_, _, err := s.cas(ctx, iqkvs.OpIncrement, key, func(r record) ([]byte, time.Duration, bool, error) {
		var current int64
		expiry := ttl
		if r.found {
			n, err := driverutil.ParseCounter(r.value)
			if err != nil {
				return nil, 0, false, driverutil.Wrap(iqkvs.OpIncrement, driverName, err,
					driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
			}
			current, expiry = n, remaining(r)
		}
		n, err := driverutil.AddChecked(current, delta)
		if err != nil {
			return nil, 0, false, driverutil.Wrap(iqkvs.OpIncrement, driverName, err,
				driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
		}
		next = n
		return driverutil.FormatCounter(n), expiry, true, nil
	})
	return next, err
}

// Swap writes value and returns the one it replaced.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpSwap, key, value, o.TTL); err != nil {
		return nil, false, err
	}
	r, _, err := s.cas(ctx, iqkvs.OpSwap, key, func(r record) ([]byte, time.Duration, bool, error) {
		return value, ttlFor(o, r), true, nil
	})
	if err != nil || !r.found {
		return nil, false, err
	}
	return r.value, true, nil
}

// Touch gives the key a new expiry by writing its value again with it, which
// gives the key a new revision too: a bucket's message cannot be changed in
// place.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	_, found, err := s.touch(ctx, iqkvs.OpTouch, key, ttl)
	return found, err
}

// GetAndTouch is Touch returning the value.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	return s.touch(ctx, iqkvs.OpGetAndTouch, key, ttl)
}

func (s *Store) touch(ctx context.Context, op iqkvs.Operation, key string, ttl time.Duration) ([]byte, bool, error) {
	if err := s.check(ctx, op); err != nil {
		return nil, false, err
	}
	if err := s.validateKey(op, key); err != nil {
		return nil, false, err
	}
	if err := s.validateExpiry(op, ttl); err != nil {
		return nil, false, err
	}
	r, _, err := s.cas(ctx, op, key, func(r record) ([]byte, time.Duration, bool, error) {
		return r.value, ttl, r.found, nil
	})
	if err != nil || !r.found {
		return nil, false, err
	}
	return r.value, true, nil
}

// Persist removes the key's expiry, writing its value again without one.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	if err := s.check(ctx, iqkvs.OpPersist); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpPersist, key); err != nil {
		return false, err
	}
	if !s.ttl {
		return false, unsupported(iqkvs.OpPersist, "this bucket cannot expire a key")
	}
	r, _, err := s.cas(ctx, iqkvs.OpPersist, key, func(r record) ([]byte, time.Duration, bool, error) {
		return r.value, 0, r.found && r.ttl != 0, nil
	})
	return r.found, err
}

// Expiration reports the key's expiry, from the TTL header of its last
// message and the time the server stored it.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if err := s.check(ctx, iqkvs.OpExpiration); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	if err := s.validateKey(iqkvs.OpExpiration, key); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	if !s.ttl {
		return iqkvs.ExpirationInfo{}, unsupported(iqkvs.OpExpiration, "this bucket cannot expire a key")
	}
	r, err := s.read(ctx, iqkvs.OpExpiration, key)
	switch {
	case err != nil:
		return iqkvs.ExpirationInfo{}, err
	case !r.found:
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationMissing}, nil
	case r.ttl == 0:
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationPersistent}, nil
	}
	at := r.at.Add(r.ttl)
	return iqkvs.ExpirationInfo{
		State:     iqkvs.ExpirationScheduled,
		Remaining: max(time.Until(at), 0),
		ExpiresAt: at,
		Precision: time.Second,
	}, nil
}
