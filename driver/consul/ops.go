package consul

import (
	"bytes"
	"context"
	"time"

	"github.com/hashicorp/consul/api"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

func (s *Store) get(ctx context.Context, op iqkvs.Operation, key string) (*api.KVPair, error) {
	pair, _, err := s.kv.Get(s.path(key), s.read(ctx))
	if err != nil {
		return nil, s.wrap(op, err, false)
	}
	return pair, nil
}

func value(pair *api.KVPair) []byte {
	if pair.Value == nil {
		return []byte{}
	}
	return pair.Value
}

func (s *Store) guard(ctx context.Context, op iqkvs.Operation, key string) error {
	if err := s.check(ctx, op); err != nil {
		return err
	}
	return s.validateKey(op, key)
}

func (s *Store) guardWrite(ctx context.Context, op iqkvs.Operation, key string, v []byte, o iqkvs.WriteOptions) error {
	if err := s.check(ctx, op); err != nil {
		return err
	}
	return s.validateWrite(op, key, v, o)
}

// Get returns the key's value.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}
	pair, err := s.get(ctx, iqkvs.OpGet, key)
	if err != nil || pair == nil {
		return nil, false, err
	}
	return value(pair), true, nil
}

// Set stores value.
func (s *Store) Set(ctx context.Context, key string, v []byte) error {
	if err := s.guardWrite(ctx, iqkvs.OpSet, key, v, iqkvs.WriteOptions{}); err != nil {
		return err
	}
	if _, err := s.kv.Put(&api.KVPair{Key: s.path(key), Value: v}, write(ctx)); err != nil {
		return s.wrap(iqkvs.OpSet, err, true)
	}
	return nil
}

// Delete removes the key.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.guard(ctx, iqkvs.OpDelete, key); err != nil {
		return err
	}
	if _, err := s.kv.Delete(s.path(key), write(ctx)); err != nil {
		return s.wrap(iqkvs.OpDelete, err, true)
	}
	return nil
}

// cas is one check-and-set at index, zero meaning "absent", in a transaction
// that also reads the key back, so a successful write returns its new index.
func (s *Store) cas(ctx context.Context, op iqkvs.Operation, key string, v []byte, index uint64) (bool, uint64, error) {
	ok, resp, err := s.txn(api.KVTxnOps{
		{Verb: api.KVCAS, Key: s.path(key), Value: v, Index: index},
		{Verb: api.KVGet, Key: s.path(key)},
	}, s.read(ctx))
	if err != nil {
		return false, 0, s.wrap(op, err, true)
	}
	if !ok || resp == nil || len(resp.Results) < 2 {
		return false, 0, nil
	}
	return true, resp.Results[1].ModifyIndex, nil
}

// Create stores value only if the key is absent: a check-and-set at index
// zero, which the agent refuses for a key that exists.
func (s *Store) Create(ctx context.Context, key string, v []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCreate, key, v, o); err != nil {
		return false, err
	}
	ok, _, err := s.cas(ctx, iqkvs.OpCreate, key, v, 0)
	return ok, err
}

// loop reads the key and writes what decide returns, conditioned on the
// index read, until the agent accepts the write or decide says not to.
func (s *Store) loop(ctx context.Context, op iqkvs.Operation, key string,
	decide func(pair *api.KVPair) (v []byte, write bool, err error),
) (*api.KVPair, bool, error) {
	for range s.cfg.CASAttempts {
		pair, err := s.get(ctx, op, key)
		if err != nil {
			return nil, false, err
		}
		v, doWrite, err := decide(pair)
		if err != nil || !doWrite {
			return pair, false, err
		}
		var index uint64
		if pair != nil {
			index = pair.ModifyIndex
		}
		ok, _, err := s.cas(ctx, op, key, v, index)
		if err != nil {
			return nil, false, err
		}
		if ok {
			return pair, true, nil
		}
	}
	return nil, false, s.conflict(op)
}

// Replace stores value only if the key exists.
func (s *Store) Replace(ctx context.Context, key string, v []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpReplace, key, v, o); err != nil {
		return false, err
	}
	_, ok, err := s.loop(ctx, iqkvs.OpReplace, key, func(pair *api.KVPair) ([]byte, bool, error) {
		return v, pair != nil, nil
	})
	return ok, err
}

// GetVersioned returns the value and its modify index as a version.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet, key); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	pair, err := s.get(ctx, iqkvs.OpGet, key)
	if err != nil || pair == nil {
		return iqkvs.VersionedValue{}, false, err
	}
	return iqkvs.VersionedValue{Value: value(pair), Version: versionOf(pair.ModifyIndex)}, true, nil
}

// Revision returns the key's modify index.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet, key); err != nil {
		return 0, false, err
	}
	pair, err := s.get(ctx, iqkvs.OpGet, key)
	if err != nil || pair == nil {
		return 0, false, err
	}
	return pair.ModifyIndex, true, nil
}

// CompareAndSwap writes replacement only if the key is at expected, or, for
// the zero version, absent: one check-and-set, which the agent decides.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCompareAndSwap, key, replacement, o); err != nil {
		return false, iqkvs.Version{}, err
	}
	var index uint64
	if !expected.IsZero() {
		i, err := indexOf(iqkvs.OpCompareAndSwap, expected)
		if err != nil {
			return false, iqkvs.Version{}, err
		}
		if i == 0 {
			return false, iqkvs.Version{}, nil
		}
		index = i
	}
	ok, next, err := s.cas(ctx, iqkvs.OpCompareAndSwap, key, replacement, index)
	if err != nil || !ok {
		return false, iqkvs.Version{}, err
	}
	return true, versionOf(next), nil
}

// CompareAndDelete deletes the key only if it is at expected.
//
// It is a transaction that checks the index and then deletes, not the agent's
// own delete-cas, which answers true for a key that does not exist: two
// callers holding one version would each be told that they had deleted it.
// The index check fails on an absent key, and the transaction with it.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	if err := s.guard(ctx, iqkvs.OpCompareAndDelete, key); err != nil {
		return false, err
	}
	if expected.IsZero() {
		return false, nil
	}
	index, err := indexOf(iqkvs.OpCompareAndDelete, expected)
	if err != nil || index == 0 {
		return false, err
	}
	ok, _, err := s.txn(api.KVTxnOps{
		{Verb: api.KVCheckIndex, Key: s.path(key), Index: index},
		{Verb: api.KVDelete, Key: s.path(key)},
	}, s.read(ctx))
	if err != nil {
		return false, s.wrap(iqkvs.OpCompareAndDelete, err, true)
	}
	return ok, nil
}

// CompareAndSwapValue writes replacement only if the key holds exactly old.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCompareAndSwap, key, replacement, o); err != nil {
		return false, err
	}
	_, ok, err := s.loop(ctx, iqkvs.OpCompareAndSwap, key, func(pair *api.KVPair) ([]byte, bool, error) {
		return replacement, pair != nil && bytes.Equal(value(pair), old), nil
	})
	return ok, err
}

// Swap writes value and returns the one it replaced.
func (s *Store) Swap(ctx context.Context, key string, v []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpSwap, key, v, o); err != nil {
		return nil, false, err
	}
	prev, _, err := s.loop(ctx, iqkvs.OpSwap, key, func(*api.KVPair) ([]byte, bool, error) { return v, true, nil })
	if err != nil || prev == nil {
		return nil, false, err
	}
	return value(prev), true, nil
}

// Increment adds delta to a decimal counter.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := s.guard(ctx, iqkvs.OpIncrement, key); err != nil {
		return 0, err
	}
	if err := refuseTTL(iqkvs.OpIncrement, ttl); err != nil {
		return 0, err
	}
	var next int64
	_, _, err := s.loop(ctx, iqkvs.OpIncrement, key, func(pair *api.KVPair) ([]byte, bool, error) {
		var current int64
		if pair != nil {
			n, err := driverutil.ParseCounter(value(pair))
			if err != nil {
				return nil, false, driverutil.Wrap(iqkvs.OpIncrement, driverName, err,
					driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
			}
			current = n
		}
		n, err := driverutil.AddChecked(current, delta)
		if err != nil {
			return nil, false, driverutil.Wrap(iqkvs.OpIncrement, driverName, err,
				driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
		}
		next = n
		return driverutil.FormatCounter(n), true, nil
	})
	return next, err
}
