package consul

import (
	"context"
	"slices"

	"github.com/hashicorp/consul/api"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// GetMany reads with transactions of get-or-empty operations, sixty-four keys
// each, so each chunk is read at one index. A key that is absent comes back
// with index zero, which no key that exists has.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.check(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}
	base := len(dst)
	out := slices.Grow(dst, len(keys))
	var valid []int
	for i, key := range keys {
		err := s.validateKey(iqkvs.OpGetMany, key)
		out = append(out, iqkvs.GetResult{Key: key, Err: err})
		if err == nil {
			valid = append(valid, i)
		}
	}
	for _, c := range driverutil.Chunk(len(valid), maxTxnOps) {
		ops := make(api.KVTxnOps, 0, c[1]-c[0])
		for _, i := range valid[c[0]:c[1]] {
			ops = append(ops, &api.KVTxnOp{Verb: api.KVGetOrEmpty, Key: s.path(keys[i])})
		}
		ok, resp, err := s.txn(ops, s.read(ctx))
		if err != nil {
			return out, s.wrap(iqkvs.OpGetMany, err, false)
		}
		if !ok || resp == nil || len(resp.Results) != len(ops) {
			return out, s.wrap(iqkvs.OpGetMany, errShortTxn, false)
		}
		for j, i := range valid[c[0]:c[1]] {
			if pair := resp.Results[j]; pair != nil && pair.ModifyIndex != 0 {
				out[base+i].Value, out[base+i].Found = value(pair), true
			}
		}
	}
	return out, nil
}

// SetMany writes with transactions of sixty-four sets. Each transaction is
// atomic and the batch as a whole is not.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.check(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	errs := make([]error, len(items))
	var ops api.KVTxnOps
	var pos []int
	for i, it := range items {
		if errs[i] = s.validateWrite(iqkvs.OpSetMany, it.Key, it.Value, iqkvs.WriteOptions{TTL: it.TTL}); errs[i] == nil {
			ops = append(ops, &api.KVTxnOp{Verb: api.KVSet, Key: s.path(it.Key), Value: it.Value})
			pos = append(pos, i)
		}
	}
	s.txnChunks(ctx, iqkvs.OpSetMany, ops, pos, errs)
	return driverutil.CollectBatchErrors(errs)
}

// DeleteMany removes keys with transactions of sixty-four deletes.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if err := s.check(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	errs := make([]error, len(keys))
	var ops api.KVTxnOps
	var pos []int
	for i, key := range keys {
		if errs[i] = s.validateKey(iqkvs.OpDeleteMany, key); errs[i] == nil {
			ops = append(ops, &api.KVTxnOp{Verb: api.KVDelete, Key: s.path(key)})
			pos = append(pos, i)
		}
	}
	s.txnChunks(ctx, iqkvs.OpDeleteMany, ops, pos, errs)
	return driverutil.CollectBatchErrors(errs)
}

func (s *Store) txnChunks(ctx context.Context, op iqkvs.Operation, ops api.KVTxnOps, pos []int, errs []error) {
	for _, c := range driverutil.Chunk(len(ops), maxTxnOps) {
		ok, _, err := s.txn(ops[c[0]:c[1]], s.read(ctx))
		if err == nil && !ok {
			err = errShortTxn
		}
		if err != nil {
			wrapped := s.wrap(op, err, true)
			for i := c[0]; i < c[1]; i++ {
				errs[pos[i]] = wrapped
			}
		}
	}
}

// AtomicSetMany writes every item or none, in one transaction.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.check(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	ops := make(api.KVTxnOps, 0, len(items))
	for _, it := range items {
		if err := s.validateWrite(iqkvs.OpSetMany, it.Key, it.Value, iqkvs.WriteOptions{TTL: it.TTL}); err != nil {
			return err
		}
		ops = append(ops, &api.KVTxnOp{Verb: api.KVSet, Key: s.path(it.Key), Value: it.Value})
	}
	return s.atomic(ctx, iqkvs.OpSetMany, ops)
}

// AtomicDeleteMany removes every key or none, in one transaction.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	if err := s.check(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	ops := make(api.KVTxnOps, 0, len(keys))
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
		ops = append(ops, &api.KVTxnOp{Verb: api.KVDelete, Key: s.path(key)})
	}
	return s.atomic(ctx, iqkvs.OpDeleteMany, ops)
}

func (s *Store) atomic(ctx context.Context, op iqkvs.Operation, ops api.KVTxnOps) error {
	if len(ops) == 0 {
		return nil
	}
	if len(ops) > maxTxnOps {
		return driverutil.Invalid(op, driverName, errTooMany)
	}
	ok, _, err := s.txn(ops, s.read(ctx))
	if err == nil && !ok {
		err = errShortTxn
	}
	if err != nil {
		return s.wrap(op, err, true)
	}
	return nil
}
