package file

import (
	"context"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// GetMany reads several keys.
//
// Each key is read separately: there is no batch read of a filesystem, and
// pretending otherwise would only hide the cost. What the batch buys is one
// call instead of many, and per-key errors that do not discard the results
// that succeeded.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.check(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}

	out := dst
	errs := make([]error, len(keys))
	for i, key := range keys {
		value, found, err := s.Get(ctx, key)
		errs[i] = err
		out = append(out, iqkvs.GetResult{Key: key, Value: value, Found: found, Err: err})
		// A cancelled context stops the batch: continuing would spend the
		// caller's time on work they have said they no longer want.
		if ctx.Err() != nil {
			for j := i + 1; j < len(keys); j++ {
				cancelErr := driverutil.Wrap(iqkvs.OpGetMany, driverName, ctx.Err(),
					driverutil.Classify(ctx.Err(), false, false))
				errs[j] = cancelErr
				out = append(out, iqkvs.GetResult{Key: keys[j], Err: cancelErr})
			}
			break
		}
	}
	return out, driverutil.CollectBatchErrors(errs)
}

// SetMany writes several keys.
//
// It is not atomic. A failure part way through leaves the keys written before
// it written, and the returned error names the positions that failed, so the
// caller can decide rather than guess.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.checkWrite(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}

	errs := make([]error, len(items))
	for i, item := range items {
		errs[i] = s.write(ctx, iqkvs.OpSetMany, item.Key, item.Value, iqkvs.WriteOptions{TTL: item.TTL})
		if ctx.Err() != nil {
			for j := i + 1; j < len(items); j++ {
				errs[j] = driverutil.Wrap(iqkvs.OpSetMany, driverName, ctx.Err(),
					driverutil.Classify(ctx.Err(), true, false))
			}
			break
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// DeleteMany removes several keys, and flushes each directory it removed from
// once, after the last of them.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if err := s.checkWrite(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}

	errs := make([]error, len(keys))
	removed := removals{}
	for i, key := range keys {
		ok, err := s.deleteWith(ctx, key, s.unlinkFile)
		errs[i] = err
		if ok {
			removed.add(s, key, i)
		}
		if ctx.Err() != nil {
			for j := i + 1; j < len(keys); j++ {
				errs[j] = driverutil.Wrap(iqkvs.OpDeleteMany, driverName, ctx.Err(),
					driverutil.Classify(ctx.Err(), true, false))
			}
			break
		}
	}
	s.flushRemovals(iqkvs.OpDeleteMany, removed, errs)
	return driverutil.CollectBatchErrors(errs)
}
