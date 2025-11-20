package bbolt

import (
	"bytes"
	"context"
	"fmt"
	"iter"

	bolt "go.etcd.io/bbolt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/envelope"
)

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
