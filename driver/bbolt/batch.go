package bbolt

import (
	"context"

	bolt "go.etcd.io/bbolt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// GetMany reads several keys in one read transaction, so the results describe
// one moment rather than as many as there are keys.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.check(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}
	out := dst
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
	// A batch error names positions in keys, so what dst already held is not
	// counted.
	added := out[len(dst):]
	errs := make([]error, len(added))
	for i := range added {
		errs[i] = added[i].Err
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
