package pebble

import (
	"bytes"
	"context"
	"fmt"
	"iter"
	"time"

	pdb "github.com/cockroachdb/pebble/v2"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/envelope"
)

// Scan enumerates entries in key order, forwards or backwards, bounded by
// Prefix, Start and End.
//
// A consistent scan reads every page from one Pebble snapshot taken before the
// first, so it sees the store as it was when it began however long the
// caller's loop takes; any other scan reads each page from the store as it is
// then, which misses nothing present throughout. Either way a write made from
// inside the loop is not blocked by it.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		src, release, err := s.source(o.Consistent)
		if err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		defer release()
		s.walk(ctx, s.admit(src), s.now(), o, o.Values, func(key []byte, rec envelope.Record, _ int) bool {
			return yield(iqkvs.ScanEntry{Key: string(key), Value: rec.Value, Version: versionOf(rec)}, nil)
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
		src, release, err := s.source(o.Consistent)
		if err != nil {
			yield("", err)
			return
		}
		defer release()
		s.walk(ctx, s.admit(src), s.now(), o, false, func(key []byte, _ envelope.Record, _ int) bool { return yield(string(key), nil) },
			func(err error) { yield("", err) })
	}
}

func (s *Store) checkScan(ctx context.Context, o iqkvs.ScanOptions) error {
	if err := s.precheck(ctx, iqkvs.OpScan); err != nil {
		return err
	}
	if err := o.Validate(); err != nil {
		return err
	}
	if o.Cursor != "" {
		return fmt.Errorf("%w: pebble: a scan is not resumable from a cursor; resume with Start instead",
			driverutil.Unsupported(iqkvs.OpScan, driverName))
	}
	return nil
}

// source returns what a scan reads from: a snapshot for a consistent scan, the
// database for any other, and what to call when the scan is over.
func (s *Store) source(consistent bool) (pdb.Reader, func(), error) {
	if !consistent {
		return s.db, func() {}, nil
	}
	snap, err := s.snapshot(iqkvs.OpScan)
	if err != nil {
		return nil, nil, err
	}
	return snap, func() { s.release(snap) }, nil
}

// bounds returns the Pebble key range a scan covers, [lo, hi), in the data
// keyspace.
func bounds(o iqkvs.ScanOptions) (lo, hi []byte) {
	loKey := max(o.Start, o.Prefix)
	lo = dataKey(loKey)
	hi = prefixEnd(dataKey(o.Prefix))
	if o.End != "" {
		if end := dataKey(o.End); bytes.Compare(end, hi) < 0 {
			hi = end
		}
	}
	return lo, hi
}

// prefixEnd returns the smallest key greater than every key with the prefix.
// Every data key starts with the data prefix byte, which is less than 0xff, so
// there is always one.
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

// admission admits one page read, returning what to read it from and what
// to call when the read is over, or why it cannot happen. A page is read
// between the two and nothing else is.
type admission func() (pdb.Reader, func(), error)

// admit is the admission of a scan of the store: the store's read lock, so
// that Close waits for the page and a page after Close is refused.
func (s *Store) admit(src pdb.Reader) admission {
	return func() (pdb.Reader, func(), error) {
		if err := s.enter(context.Background(), iqkvs.OpScan); err != nil {
			return nil, nil, err
		}
		return src, s.leave, nil
	}
}

// page is how many live records one iterator reads before it is closed and
// they are handed to the caller.
const page = 256

// entry is one record of a page: its Pebble key, prefix and all, its record
// with the value copied out of Pebble's buffer or dropped, and the value's
// length, which Bytes needs when the value is dropped.
type entry struct {
	key  []byte
	rec  envelope.Record
	size int
}

// walk visits the live records o selects, in order, a page at a time.
//
// No iterator is open while visit runs. Pebble requires every iterator to be
// closed before the database is, and visit is the caller's loop body: it may
// take as long as it likes, and it may close the store. So each page is read
// under the store's read lock by an iterator that is closed before the page is
// handed over, and the next page is bounded past the last key of this one.
// Liveness is judged at now, for every page, so a record does not expire
// halfway through the scan that is reporting it.
func (s *Store) walk(ctx context.Context, admit admission, now time.Time, o iqkvs.ScanOptions, values bool,
	visit func(key []byte, rec envelope.Record, size int) bool, fail func(error),
) {
	lo, hi := bounds(o)
	reverse := o.Direction == iqkvs.Reverse
	yielded := 0
	var buf []entry
	for bytes.Compare(lo, hi) < 0 {
		want := page
		if !o.Unbounded {
			if left := o.Limit - yielded; left < want {
				want = left
			}
			if want <= 0 {
				return
			}
		}
		var more bool
		var err error
		buf, more, err = s.readPage(admit, lo, hi, reverse, now, want, values, buf[:0])
		if err != nil {
			fail(err)
			return
		}
		for _, e := range buf {
			if err := ctx.Err(); err != nil {
				fail(driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, false)))
				return
			}
			yielded++
			if !visit(e.key[1:], e.rec, e.size) {
				return
			}
		}
		if !more {
			return
		}
		last := buf[len(buf)-1].key
		switch {
		case reverse:
			hi = last
		default:
			// The smallest key after last, built in a slice of its own rather
			// than in whatever capacity last's clone happens to have.
			lo = append(bytes.Clone(last), 0)
		}
	}
}

// readPage reads up to want live records from [lo, hi) in one iterator,
// appending them to buf, and reports whether there are more to read.
func (s *Store) readPage(admit admission, lo, hi []byte, reverse bool, now time.Time, want int, values bool,
	buf []entry,
) (_ []entry, more bool, err error) {
	src, leave, err := admit()
	if err != nil {
		return buf, false, err
	}
	defer leave()
	it, err := src.NewIter(&pdb.IterOptions{LowerBound: lo, UpperBound: hi})
	if err != nil {
		return buf, false, s.classify(iqkvs.OpScan, err)
	}
	defer func() {
		if cerr := it.Close(); cerr != nil && err == nil {
			err = s.classify(iqkvs.OpScan, cerr)
		}
	}()
	var ok bool
	switch {
	case reverse:
		ok = it.Last()
	default:
		ok = it.First()
	}
	for ; ok && len(buf) < want; ok = step(it, reverse) {
		raw, err := it.ValueAndErr()
		if err != nil {
			return buf, false, s.classify(iqkvs.OpScan, err)
		}
		rec, err := envelope.Decode(raw)
		if err != nil {
			return buf, false, s.classify(iqkvs.OpScan, err)
		}
		if !rec.Live(now) {
			continue
		}
		// The key and the value are Pebble's until the iterator moves, so
		// both are copied before the iterator does.
		size := len(rec.Value)
		switch {
		case values:
			rec.Value = bytes.Clone(rec.Value)
		default:
			rec.Value = nil
		}
		buf = append(buf, entry{key: bytes.Clone(it.Key()), rec: rec, size: size})
	}
	if err := it.Error(); err != nil {
		return buf, false, s.classify(iqkvs.OpScan, err)
	}
	return buf, ok, nil
}

func step(it *pdb.Iterator, reverse bool) bool {
	if reverse {
		return it.Prev()
	}
	return it.Next()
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

// Len counts the live keys.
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
	if err := s.precheck(ctx, op); err != nil {
		return 0, 0, err
	}
	s.walk(ctx, s.admit(s.db), s.now(), iqkvs.ScanOptions{Prefix: prefix, Unbounded: true}, false,
		func(_ []byte, _ envelope.Record, n int) bool {
			entries++
			size += int64(n)
			return true
		},
		func(e error) { err = e })
	return entries, size, err
}

// DeletePrefix removes every key beginning with prefix, with one range
// deletion, which Pebble applies atomically. It takes every key's lock first,
// because a compare-and-swap that read a key before the deletion and wrote it
// after would bring the key back.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	if err := s.enterWrite(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	defer s.leave()
	unlock := s.lockAll()
	defer unlock()
	start := dataKey(prefix)
	if err := s.db.DeleteRange(start, prefixEnd(start), s.wo); err != nil {
		return s.classify(iqkvs.OpDelete, err)
	}
	return nil
}

// Clear removes every key the caller wrote and nothing of the driver's own.
func (s *Store) Clear(ctx context.Context) error {
	if err := s.enterWrite(ctx, iqkvs.OpClear); err != nil {
		return err
	}
	defer s.leave()
	unlock := s.lockAll()
	defer unlock()
	if err := s.db.DeleteRange([]byte{dataPrefix}, []byte{dataPrefix + 1}, s.wo); err != nil {
		return s.classify(iqkvs.OpClear, err)
	}
	return nil
}

// Sweep removes expired records and returns how many it removed. Reads treat
// them as absent already; this is what reclaims their space, and nothing runs
// it on a schedule.
func (s *Store) Sweep(ctx context.Context) (int, error) {
	if err := s.enterWrite(ctx, iqkvs.OpDelete); err != nil {
		return 0, err
	}
	defer s.leave()
	unlock := s.lockAll()
	defer unlock()
	it, err := s.db.NewIter(&pdb.IterOptions{LowerBound: []byte{dataPrefix}, UpperBound: []byte{dataPrefix + 1}})
	if err != nil {
		return 0, s.classify(iqkvs.OpDelete, err)
	}
	now := s.now()
	b := s.db.NewBatch()
	removed := 0
	for ok := it.First(); ok; ok = it.Next() {
		raw, verr := it.ValueAndErr()
		if verr != nil {
			continue
		}
		if rec, derr := envelope.Decode(raw); derr == nil && !rec.Live(now) {
			if err := b.Delete(bytes.Clone(it.Key()), nil); err != nil {
				_ = it.Close()
				_ = b.Close()
				return 0, s.classify(iqkvs.OpDelete, err)
			}
			removed++
		}
	}
	if err := it.Close(); err != nil {
		_ = b.Close()
		return 0, s.classify(iqkvs.OpDelete, err)
	}
	if err := s.commit(iqkvs.OpDelete, b); err != nil {
		return 0, err
	}
	return removed, nil
}

// Flush forces the write-ahead log to disk. With NoSync off every write has
// already done so; with it on, this is how a caller asks for the durability the
// setting gave up.
func (s *Store) Flush(ctx context.Context) error {
	if err := s.enterWrite(ctx, iqkvs.OpFlush); err != nil {
		return err
	}
	defer s.leave()
	if err := s.db.LogData(nil, pdb.Sync); err != nil {
		return driverutil.Wrap(iqkvs.OpFlush, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
	}
	return nil
}
