package memory

import (
	"context"
	"strconv"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errutil"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// Set stores value under key, without an expiry.
//
// The value is copied before this returns, so the caller may reuse their
// buffer. It is copied into a string, which is what makes it safe to hand back
// later without copying again.
func (s *store) Set(ctx context.Context, key string, value []byte) error {
	return s.set(ctx, key, string(value), iqkvs.WriteOptions{})
}

// SetString stores value under key, without an expiry.
func (s *store) SetString(ctx context.Context, key, value string) error {
	return s.set(ctx, key, value, iqkvs.WriteOptions{})
}

// StoreString is the context-free form of [store.SetString].
func (s *store) StoreString(key, value string) error {
	return s.set(context.Background(), key, value, iqkvs.WriteOptions{})
}

// SetTTL stores value under key with an expiry.
func (s *store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := iqkvs.ValidateTTL(ttl); err != nil {
		return err
	}
	return s.set(ctx, key, string(value), iqkvs.WriteOptions{TTL: ttl})
}

// set is the one write path. Every unconditional write funnels through it, so
// validation, capacity admission, expiry handling and notification happen once.
func (s *store) set(ctx context.Context, key, value string, o iqkvs.WriteOptions) error {
	const op = iqkvs.OpSet
	if err := s.check(ctx, op); err != nil {
		return err
	}
	if err := s.validateString(op, key, value); err != nil {
		return err
	}
	if o.TTL < 0 {
		return iqkvs.ValidateTTL(o.TTL)
	}

	exp := s.expiryFor(o.TTL)
	if exp != 0 {
		s.markExpiryInUse()
	}

	res, err := s.update(key, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		if err := s.admit(op, !found); err != nil {
			return engine.Record{}, engine.ActionNone, err
		}
		next := engine.Record{Val: value, Exp: exp}
		if o.TTL == 0 && o.PreserveTTL && found {
			next.Exp = cur.Exp
		}
		return next, engine.ActionSet, nil
	})
	if err != nil {
		return err
	}
	s.recordSet(res)
	return nil
}

func (s *store) validateString(op iqkvs.Operation, key, value string) error {
	if s.cfg.MaxKeyBytes > 0 && len(key) > s.cfg.MaxKeyBytes {
		return s.err(op, iqkvs.KindInvalid, iqkvs.ErrKeyTooLarge)
	}
	if s.cfg.MaxValueBytes > 0 && len(value) > s.cfg.MaxValueBytes {
		return s.err(op, iqkvs.KindInvalid, iqkvs.ErrValueTooLarge)
	}
	return nil
}

// update applies fn to one key and publishes whatever it did.
func (s *store) update(key string, fn engine.UpdateFunc) (engine.Result, error) {
	h := s.table.Hash(key)
	res, err := s.table.Update(h, key, s.nowIfNeeded(), fn)
	if err != nil {
		return res, err
	}
	s.notify(key, res)
	return res, nil
}

// notify publishes an event for a completed change, if anything is listening.
//
// The check comes first so that a store with no subscribers, which is the usual
// case, pays one relaxed load rather than building an event nobody wants.
func (s *store) notify(key string, res engine.Result) {
	switch res.Action {
	case engine.ActionSet:
		s.entriesDelta(res, +1)
	case engine.ActionDelete:
		s.entriesDelta(res, -1)
	case engine.ActionNone:
		return
	}

	if !s.hub.hasSubscribers() {
		return
	}

	e := iqkvs.Event{Key: key, Time: time.Unix(0, s.clock.NowNanos())}
	switch res.Action {
	case engine.ActionSet:
		e.Type = iqkvs.EventPut
		e.Value = []byte(res.Next.Val)
		e.Version = s.version(res.Next.Ver)
	case engine.ActionDelete:
		e.Type = iqkvs.EventDelete
	case engine.ActionNone:
		return
	}
	if res.PrevFound {
		e.Prev = []byte(res.Prev.Val)
	}
	s.hub.publish(e)
}

func (s *store) entriesDelta(res engine.Result, sign int64) {
	switch {
	case sign > 0 && !res.PrevFound:
		s.entries.Add(1)
	case sign < 0 && res.PrevFound:
		s.entries.Add(-1)
	}
}

func (s *store) recordSet(res engine.Result) {
	if res.Action == engine.ActionSet {
		s.sets.Add(1)
	}
}

// Delete removes key. Deleting a key that is not there is not an error.
func (s *store) Delete(ctx context.Context, key string) error {
	if err := s.check(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	res, err := s.update(key, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		return err
	}
	if res.PrevFound {
		s.deletes.Add(1)
	}
	return nil
}

// Remove is the context-free form of [store.Delete].
func (s *store) Remove(key string) error { return s.Delete(context.Background(), key) }

// Create stores value only if the key does not exist.
func (s *store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return s.conditional(ctx, iqkvs.OpCreate, key, string(value), o, func(found bool) bool { return !found })
}

// Replace stores value only if the key already exists.
func (s *store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return s.conditional(ctx, iqkvs.OpReplace, key, string(value), o, func(found bool) bool { return found })
}

// conditional performs a write whose condition is evaluated inside the table's
// critical section, so that the check and the write are one indivisible step.
func (s *store) conditional(ctx context.Context, op iqkvs.Operation, key, value string, o iqkvs.WriteOptions, want func(found bool) bool) (bool, error) {
	if err := s.check(ctx, op); err != nil {
		return false, err
	}
	if err := s.validateString(op, key, value); err != nil {
		return false, err
	}
	if o.TTL < 0 {
		return false, iqkvs.ValidateTTL(o.TTL)
	}

	exp := s.expiryFor(o.TTL)
	if exp != 0 {
		s.markExpiryInUse()
	}

	res, err := s.update(key, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		if !want(found) {
			// The condition not holding is an outcome, not a failure.
			return engine.Record{}, engine.ActionNone, nil
		}
		if err := s.admit(op, !found); err != nil {
			return engine.Record{}, engine.ActionNone, err
		}
		next := engine.Record{Val: value, Exp: exp}
		if o.TTL == 0 && o.PreserveTTL && found {
			next.Exp = cur.Exp
		}
		return next, engine.ActionSet, nil
	})
	if err != nil {
		return false, err
	}
	s.recordSet(res)
	return res.Action == engine.ActionSet, nil
}

// Swap stores value and returns the previous one.
func (s *store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if err := s.check(ctx, iqkvs.OpSwap); err != nil {
		return nil, false, err
	}
	str := string(value)
	if err := s.validateString(iqkvs.OpSwap, key, str); err != nil {
		return nil, false, err
	}
	if o.TTL < 0 {
		return nil, false, iqkvs.ValidateTTL(o.TTL)
	}

	exp := s.expiryFor(o.TTL)
	if exp != 0 {
		s.markExpiryInUse()
	}

	res, err := s.update(key, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		if err := s.admit(iqkvs.OpSwap, !found); err != nil {
			return engine.Record{}, engine.ActionNone, err
		}
		next := engine.Record{Val: str, Exp: exp}
		if o.TTL == 0 && o.PreserveTTL && found {
			next.Exp = cur.Exp
		}
		return next, engine.ActionSet, nil
	})
	if err != nil {
		return nil, false, err
	}
	s.recordSet(res)
	if !res.PrevFound {
		return nil, false, nil
	}
	return []byte(res.Prev.Val), true, nil
}

// CompareAndSwap replaces the value if the version matches.
func (s *store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	if err := s.check(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, iqkvs.Version{}, err
	}
	rev, err := s.parseVersion(expected)
	if err != nil {
		return false, iqkvs.Version{}, s.err(iqkvs.OpCompareAndSwap, iqkvs.KindInvalid, err)
	}
	str := string(replacement)
	if err := s.validateString(iqkvs.OpCompareAndSwap, key, str); err != nil {
		return false, iqkvs.Version{}, err
	}
	if o.TTL < 0 {
		return false, iqkvs.Version{}, iqkvs.ValidateTTL(o.TTL)
	}

	exp := s.expiryFor(o.TTL)
	if exp != 0 {
		s.markExpiryInUse()
	}

	res, err := s.update(key, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		// The zero version means "I expect this key not to exist".
		if expected.IsZero() {
			if found {
				return engine.Record{}, engine.ActionNone, nil
			}
		} else if !found || cur.Ver != rev {
			return engine.Record{}, engine.ActionNone, nil
		}
		if err := s.admit(iqkvs.OpCompareAndSwap, !found); err != nil {
			return engine.Record{}, engine.ActionNone, err
		}
		next := engine.Record{Val: str, Exp: exp}
		if o.TTL == 0 && o.PreserveTTL && found {
			next.Exp = cur.Exp
		}
		return next, engine.ActionSet, nil
	})
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	if res.Action != engine.ActionSet {
		return false, iqkvs.Version{}, nil
	}
	s.recordSet(res)
	return true, s.version(res.Next.Ver), nil
}

// CompareAndDelete removes the key if the version matches.
func (s *store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	if err := s.check(ctx, iqkvs.OpCompareAndDelete); err != nil {
		return false, err
	}
	rev, err := s.parseVersion(expected)
	if err != nil {
		return false, s.err(iqkvs.OpCompareAndDelete, iqkvs.KindInvalid, err)
	}

	res, err := s.update(key, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		if !found || cur.Ver != rev || expected.IsZero() {
			return engine.Record{}, engine.ActionNone, nil
		}
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		return false, err
	}
	if res.Action == engine.ActionDelete {
		s.deletes.Add(1)
		return true, nil
	}
	return false, nil
}

// CompareAndSwapValue replaces the value if the current value matches.
func (s *store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.check(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, err
	}
	oldStr, newStr := string(old), string(replacement)
	if err := s.validateString(iqkvs.OpCompareAndSwap, key, newStr); err != nil {
		return false, err
	}
	if o.TTL < 0 {
		return false, iqkvs.ValidateTTL(o.TTL)
	}

	exp := s.expiryFor(o.TTL)
	if exp != 0 {
		s.markExpiryInUse()
	}

	res, err := s.update(key, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		// An absent key matches no old value, including an empty one:
		// otherwise "replace the empty value" would silently create keys.
		if !found || cur.Val != oldStr {
			return engine.Record{}, engine.ActionNone, nil
		}
		next := engine.Record{Val: newStr, Exp: exp}
		if o.TTL == 0 && o.PreserveTTL {
			next.Exp = cur.Exp
		}
		return next, engine.ActionSet, nil
	})
	if err != nil {
		return false, err
	}
	s.recordSet(res)
	return res.Action == engine.ActionSet, nil
}

// Increment adds delta to the value under key.
func (s *store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := s.check(ctx, iqkvs.OpIncrement); err != nil {
		return 0, err
	}
	if ttl < 0 {
		return 0, iqkvs.ValidateTTL(ttl)
	}

	exp := s.expiryFor(ttl)
	if exp != 0 {
		s.markExpiryInUse()
	}

	var result int64
	res, err := s.update(key, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		var current int64
		if found {
			parsed, err := parseCounter(cur.Val)
			if err != nil {
				return engine.Record{}, engine.ActionNone, err
			}
			current = parsed
		} else if err := s.admit(iqkvs.OpIncrement, true); err != nil {
			return engine.Record{}, engine.ActionNone, err
		}

		next, err := addChecked(current, delta)
		if err != nil {
			// The counter it failed to advance is left exactly as it was.
			return engine.Record{}, engine.ActionNone, err
		}
		result = next

		out := engine.Record{Val: strconv.FormatInt(next, 10)}
		switch {
		case found:
			// An expiry passed to Increment applies only on creation, so an
			// existing counter keeps whatever expiry it had. Refreshing it on
			// every increment is Touch, and conflating the two makes a counter
			// immortal.
			out.Exp = cur.Exp
		default:
			out.Exp = exp
		}
		return out, engine.ActionSet, nil
	})
	if err != nil {
		kind := iqkvs.KindInvalid
		if isCapacity(err) {
			kind = iqkvs.KindCapacity
		}
		return 0, s.err(iqkvs.OpIncrement, kind, err)
	}
	s.recordSet(res)
	return result, nil
}

// isCapacity reports whether an error came from the capacity limit, so that a
// rejected write is classified as capacity rather than as a bad argument.
func isCapacity(err error) bool {
	opErr, ok := errutil.AsType[*iqkvs.OpError](err)
	return ok && opErr.Kind == iqkvs.KindCapacity
}

// Touch sets a new expiry on an existing key.
func (s *store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if err := s.check(ctx, iqkvs.OpTouch); err != nil {
		return false, err
	}
	if err := iqkvs.ValidateTTL(ttl); err != nil {
		return false, err
	}
	exp := s.expiryFor(ttl)
	s.markExpiryInUse()

	res, err := s.update(key, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		if !found {
			return engine.Record{}, engine.ActionNone, nil
		}
		cur.Exp = exp
		return cur, engine.ActionSet, nil
	})
	if err != nil {
		return false, err
	}
	return res.Action == engine.ActionSet, nil
}

// Persist removes a key's expiry.
func (s *store) Persist(ctx context.Context, key string) (bool, error) {
	if err := s.check(ctx, iqkvs.OpPersist); err != nil {
		return false, err
	}
	res, err := s.update(key, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		if !found {
			return engine.Record{}, engine.ActionNone, nil
		}
		cur.Exp = 0
		return cur, engine.ActionSet, nil
	})
	if err != nil {
		return false, err
	}
	return res.Action == engine.ActionSet, nil
}

// GetAndTouch reads a value and sets a new expiry.
func (s *store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	if err := s.check(ctx, iqkvs.OpGetAndTouch); err != nil {
		return nil, false, err
	}
	if err := iqkvs.ValidateTTL(ttl); err != nil {
		return nil, false, err
	}
	exp := s.expiryFor(ttl)
	s.markExpiryInUse()

	res, err := s.update(key, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		if !found {
			return engine.Record{}, engine.ActionNone, nil
		}
		cur.Exp = exp
		return cur, engine.ActionSet, nil
	})
	if err != nil {
		return nil, false, err
	}
	if res.Action != engine.ActionSet {
		return nil, false, nil
	}
	return []byte(res.Next.Val), true, nil
}

// Expiration returns the key's expiry state.
func (s *store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if err := s.check(ctx, iqkvs.OpExpiration); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	r, ok := s.lookup(key)
	if !ok {
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationMissing}, nil
	}
	if r.Exp == 0 {
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationPersistent}, nil
	}
	now := s.clock.NowNanos()
	return iqkvs.ExpirationInfo{
		State:     iqkvs.ExpirationScheduled,
		Remaining: time.Duration(r.Exp - now),
		ExpiresAt: time.Unix(0, r.Exp),
		Precision: s.clock.Resolution(),
	}, nil
}

// GetVersioned returns the value with its version.
func (s *store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	r, ok := s.lookup(key)
	if !ok {
		return iqkvs.VersionedValue{}, false, nil
	}
	vv := iqkvs.VersionedValue{Value: []byte(r.Val), Version: s.version(r.Ver)}
	if r.Exp != 0 {
		vv.ExpiresAt = time.Unix(0, r.Exp)
	}
	return vv, true, nil
}

// Revision returns the key's revision, without the allocation a version token
// costs.
func (s *store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return 0, false, err
	}
	r, ok := s.lookup(key)
	if !ok {
		return 0, false, nil
	}
	return r.Ver, true, nil
}
