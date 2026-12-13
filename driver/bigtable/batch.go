package bigtable

import (
	"context"

	bt "cloud.google.com/go/bigtable"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// GetMany reads several keys with ReadRows over a row list, a chunk of
// BulkChunk keys per request.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.check(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}
	out := dst
	valid := make([]string, 0, len(keys))
	for _, key := range keys {
		err := s.validateKey(iqkvs.OpGetMany, key)
		out = append(out, iqkvs.GetResult{Key: key, Err: err})
		if err == nil {
			valid = append(valid, key)
		}
	}
	found := make(map[string][]byte, len(valid))
	for _, c := range driverutil.Chunk(len(valid), s.cfg.BulkChunk) {
		err := s.table.ReadRows(ctx, bt.RowList(valid[c[0]:c[1]]), func(row bt.Row) bool {
			if v, ok := s.pick(row); ok {
				found[row.Key()] = v
			}
			return true
		}, bt.RowFilter(s.either))
		if err != nil {
			return out, s.wrap(iqkvs.OpGetMany, err, false)
		}
	}
	added := out[len(dst):]
	for i := range added {
		if added[i].Err != nil {
			continue
		}
		if v, ok := found[added[i].Key]; ok {
			added[i].Value, added[i].Found = v, true
		}
	}
	return out, nil
}

// SetMany writes several keys with ApplyBulk. Each row is atomic and the
// batch is not: a failure is reported by position in a BatchError, and the
// rows that succeeded stay written.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.check(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	errs := make([]error, len(items))
	keys := make([]string, 0, len(items))
	muts := make([]*bt.Mutation, 0, len(items))
	pos := make([]int, 0, len(items))
	for i, item := range items {
		if errs[i] = s.validateWrite(iqkvs.OpSetMany, item.Key, item.Value); errs[i] == nil {
			errs[i] = refuseTTL(iqkvs.OpSetMany, item.TTL)
		}
		if errs[i] == nil {
			keys, muts, pos = append(keys, item.Key), append(muts, s.setMutation(item.Value)), append(pos, i)
		}
	}
	s.bulk(ctx, iqkvs.OpSetMany, keys, muts, pos, errs)
	return driverutil.CollectBatchErrors(errs)
}

// DeleteMany removes several keys with ApplyBulk, reported as SetMany is.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if err := s.check(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	errs := make([]error, len(keys))
	rows := make([]string, 0, len(keys))
	muts := make([]*bt.Mutation, 0, len(keys))
	pos := make([]int, 0, len(keys))
	for i, key := range keys {
		if errs[i] = s.validateKey(iqkvs.OpDeleteMany, key); errs[i] == nil {
			rows, muts, pos = append(rows, key), append(muts, s.deleteMutation()), append(pos, i)
		}
	}
	s.bulk(ctx, iqkvs.OpDeleteMany, rows, muts, pos, errs)
	return driverutil.CollectBatchErrors(errs)
}

// bulk applies mutations a chunk at a time and records each row's failure at
// its position in the caller's batch.
//
// Over a connection the caller lent, the rows go one request each: nothing can
// stop the client library from sending a whole ApplyBulk again there, and it
// does not send a single row's mutation again.
func (s *Store) bulk(ctx context.Context, op iqkvs.Operation, keys []string, muts []*bt.Mutation, pos []int, errs []error) {
	if !s.bulkOnce {
		for i, key := range keys {
			errs[pos[i]] = s.wrap(op, s.table.Apply(ctx, key, muts[i]), true)
		}
		return
	}
	ctx = context.WithValue(ctx, sendOnceKey{}, &sendOnce{})
	for _, c := range driverutil.Chunk(len(keys), s.cfg.BulkChunk) {
		rowErrs, err := s.table.ApplyBulk(ctx, keys[c[0]:c[1]], muts[c[0]:c[1]])
		if err != nil {
			// The request as a whole failed, so any row of it may or may
			// not have been applied.
			wrapped := s.wrap(op, err, true)
			for i := c[0]; i < c[1]; i++ {
				errs[pos[i]] = wrapped
			}
			continue
		}
		for j, rowErr := range rowErrs {
			if rowErr != nil {
				errs[pos[c[0]+j]] = s.wrap(op, rowErr, true)
			}
		}
	}
}
