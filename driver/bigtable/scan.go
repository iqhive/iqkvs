package bigtable

import (
	"context"
	"fmt"
	"iter"

	bt "cloud.google.com/go/bigtable"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Scan enumerates keys in row-key order, forwards or backwards, bounded by
// Prefix, Start and End, a page of ScanPage rows per request.
//
// It is not a snapshot. Each page is a read of the table as it is then, so a
// row written or deleted during the scan may or may not be seen, which the
// descriptor says with MayMiss; a row present throughout is always seen,
// because each page resumes after the last key of the one before.
//
// A prefix is a row range rather than a row-key regular expression, so there
// is nothing in it to escape and no key the range could match that does not
// begin with the prefix.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		s.walk(ctx, o, o.Values, func(key string, value []byte) bool {
			return yield(iqkvs.ScanEntry{Key: key, Value: value}, nil)
		}, func(err error) { yield(iqkvs.ScanEntry{}, err) })
	}
}

// Keys enumerates keys without their values, which the server strips.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield("", err)
			return
		}
		s.walk(ctx, o, false, func(key string, _ []byte) bool { return yield(key, nil) },
			func(err error) { yield("", err) })
	}
}

func (s *Store) checkScan(ctx context.Context, o iqkvs.ScanOptions) error {
	if err := s.check(ctx, iqkvs.OpScan); err != nil {
		return err
	}
	if err := o.Validate(); err != nil {
		return err
	}
	if o.Consistent {
		return fmt.Errorf("%w: bigtable: a read of several rows is not a snapshot, and Bigtable offers none",
			driverutil.Unsupported(iqkvs.OpScan, driverName))
	}
	if o.Cursor != "" {
		return fmt.Errorf("%w: bigtable: a scan is not resumable from a cursor; resume with Start instead",
			driverutil.Unsupported(iqkvs.OpScan, driverName))
	}
	return nil
}

// bounds returns the scan's row range [lo, hi), where an empty hi is the end
// of the table.
func bounds(o iqkvs.ScanOptions) (lo, hi string) {
	lo = max(o.Start, o.Prefix)
	hi = prefixEnd(o.Prefix)
	if o.End != "" && (hi == "" || o.End < hi) {
		hi = o.End
	}
	return lo, hi
}

// prefixEnd returns the smallest string greater than every string with the
// prefix, or the empty string when there is none, which a row range reads as
// the end of the table.
func prefixEnd(prefix string) string {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return string(b[:i+1])
		}
	}
	return ""
}

type scanned struct {
	key   string
	value []byte
}

// walk visits the rows o selects, a page at a time, with no request open
// while visit runs.
func (s *Store) walk(ctx context.Context, o iqkvs.ScanOptions, values bool,
	visit func(key string, value []byte) bool, fail func(error),
) {
	lo, hi := bounds(o)
	filter := s.either
	if !values {
		filter = bt.ChainFilters(s.either, bt.StripValueFilter())
	}
	reverse := o.Direction == iqkvs.Reverse
	yielded := 0
	page := make([]scanned, 0, s.cfg.ScanPage)
	for hi == "" || lo < hi {
		want := s.cfg.ScanPage
		if !o.Unbounded {
			want = min(want, o.Limit-yielded)
			if want <= 0 {
				return
			}
		}
		opts := []bt.ReadOption{bt.RowFilter(filter), bt.LimitRows(int64(want))}
		if reverse {
			opts = append(opts, bt.ReverseScan())
		}
		page = page[:0]
		err := s.table.ReadRows(ctx, bt.NewRange(lo, hi), func(row bt.Row) bool {
			if v, ok := s.pick(row); ok {
				if !values {
					v = nil
				}
				page = append(page, scanned{key: row.Key(), value: v})
			}
			return true
		}, opts...)
		if err != nil {
			fail(s.wrap(iqkvs.OpScan, err, false))
			return
		}
		for _, e := range page {
			if err := ctx.Err(); err != nil {
				fail(driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, false)))
				return
			}
			yielded++
			if !visit(e.key, e.value) {
				return
			}
		}
		if len(page) < want {
			return
		}
		last := page[len(page)-1].key
		switch {
		case reverse:
			hi = last
		default:
			lo = last + "\x00"
		}
	}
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
func (it *iterator) Version() iqkvs.Version { return iqkvs.Version{} }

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
