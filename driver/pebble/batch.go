package pebble

import (
	"context"
	"errors"
	"slices"

	pdb "github.com/cockroachdb/pebble/v2"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/envelope"
)

// lockKeys takes the locks of every key's stripe, in stripe order so that two
// batches over overlapping keys cannot each hold one lock the other wants, and
// returns the function that releases them.
func (s *Store) lockKeys(keys []string) func() {
	idx := make([]uint64, 0, len(keys))
	for _, k := range keys {
		idx = append(idx, s.stripeOf(k))
	}
	slices.Sort(idx)
	idx = slices.Compact(idx)
	for _, i := range idx {
		s.mu[i].Lock()
	}
	return func() {
		for _, i := range idx {
			s.mu[i].Unlock()
		}
	}
}

// lockAll takes every stripe, for the operations that touch keys they cannot
// name in advance: DeletePrefix, Clear and Sweep.
func (s *Store) lockAll() func() {
	for i := range s.mu {
		s.mu[i].Lock()
	}
	return func() {
		for i := range s.mu {
			s.mu[i].Unlock()
		}
	}
}

// GetMany reads several keys from one snapshot, so the results describe one
// moment rather than as many as there are keys.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.enter(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}
	defer s.leave()
	snap := s.db.NewSnapshot()
	defer snap.Close()
	now := s.now()
	out := dst[:0]
	errs := make([]error, len(keys))
	for i, key := range keys {
		result := iqkvs.GetResult{Key: key}
		switch err := s.validateKey(iqkvs.OpGetMany, key); {
		case err != nil:
			result.Err = err
		default:
			raw, closer, err := snap.Get(dataKey(key))
			switch {
			case errors.Is(err, pdb.ErrNotFound):
			case err != nil:
				result.Err = s.classify(iqkvs.OpGetMany, err)
			default:
				rec, derr := envelope.Decode(raw)
				switch {
				case derr != nil:
					result.Err = s.classify(iqkvs.OpGetMany, derr)
				case rec.Live(now):
					result.Value, result.Found = clone(rec.Value), true
				}
				_ = closer.Close()
			}
		}
		errs[i] = result.Err
		out = append(out, result)
	}
	return out, driverutil.CollectBatchErrors(errs)
}

// SetMany writes several keys in one Pebble batch, which Pebble commits
// atomically. An item that fails validation is reported by position and the
// rest are written.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.enterWrite(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	defer s.leave()
	errs := make([]error, len(items))
	var valid []iqkvs.SetItem
	var indexes []int
	for i, item := range items {
		if errs[i] = s.validateWrite(iqkvs.OpSetMany, item.Key, item.Value, item.TTL); errs[i] == nil {
			valid = append(valid, item)
			indexes = append(indexes, i)
		}
	}
	if err := s.writeBatch(iqkvs.OpSetMany, valid); err != nil {
		for _, i := range indexes {
			errs[i] = err
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// writeBatch writes items in one atomic batch, carrying each key's life
// forward under its lock.
func (s *Store) writeBatch(op iqkvs.Operation, items []iqkvs.SetItem) error {
	if len(items) == 0 {
		return nil
	}
	keys := make([]string, len(items))
	for i, item := range items {
		keys[i] = item.Key
	}
	unlock := s.lockKeys(keys)
	defer unlock()

	now := s.now()
	b := s.db.NewBatch()
	// A key named twice in one batch takes the later value, and its version
	// has to count both writes, so the records built so far are what a later
	// item reads rather than what Pebble holds.
	pending := map[string]envelope.Record{}
	for _, item := range items {
		prev, found := pending[item.Key]
		if !found {
			var err error
			if prev, found, err = s.load(op, item.Key, now); err != nil {
				prev, found = envelope.Record{}, false
			}
		}
		rec, err := s.next(prev, found, item.Value, iqkvs.WriteOptions{TTL: item.TTL}, now)
		if err != nil {
			_ = b.Close()
			return err
		}
		pending[item.Key] = rec
		if err := b.Set(dataKey(item.Key), envelope.Encode(rec), nil); err != nil {
			_ = b.Close()
			return s.classify(op, err)
		}
	}
	return s.commit(op, b)
}

// DeleteMany removes several keys in one atomic batch.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if err := s.enterWrite(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	defer s.leave()
	errs := make([]error, len(keys))
	var valid []string
	var indexes []int
	for i, key := range keys {
		if errs[i] = s.validateKey(iqkvs.OpDeleteMany, key); errs[i] == nil {
			valid = append(valid, key)
			indexes = append(indexes, i)
		}
	}
	if err := s.deleteBatch(iqkvs.OpDeleteMany, valid); err != nil {
		for _, i := range indexes {
			errs[i] = err
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

func (s *Store) deleteBatch(op iqkvs.Operation, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	unlock := s.lockKeys(keys)
	defer unlock()
	b := s.db.NewBatch()
	for _, key := range keys {
		if err := b.Delete(dataKey(key), nil); err != nil {
			_ = b.Close()
			return s.classify(op, err)
		}
	}
	return s.commit(op, b)
}

// AtomicSetMany writes every item or none. An invalid item refuses the whole
// batch before anything is written.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.enterWrite(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	defer s.leave()
	for _, item := range items {
		if err := s.validateWrite(iqkvs.OpSetMany, item.Key, item.Value, item.TTL); err != nil {
			return err
		}
	}
	return s.writeBatch(iqkvs.OpSetMany, items)
}

// AtomicDeleteMany removes every key or none.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	if err := s.enterWrite(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	defer s.leave()
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
	}
	return s.deleteBatch(iqkvs.OpDeleteMany, keys)
}
