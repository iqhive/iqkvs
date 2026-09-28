package firestore

import (
	"context"
	"iter"
	"math"
	"slices"
	"time"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// readWindowGuard is how old a scan may grow before the driver ends it.
// Firestore reads at a read time for an hour; the guard ends a scan five
// minutes earlier rather than wait for the server's own refusal, whose code
// on production is not verified.
const readWindowGuard = 55 * time.Minute

// Scan enumerates keys in byte order, forwards or backwards, bounded by
// Prefix, Start and End, a page at a time.
//
// Every page reads at the read time the first page was answered at, so a
// scan observes one point in time whether or not the caller asked for one:
// nothing written after it began is seen, and a key present then is seen once.
// Each page is read whole before any of it is yielded, so no request is open
// while the caller's code runs, and a page is bounded in value bytes as well as
// in documents. A key that has lapsed is left out, so a page can yield fewer
// entries than it read.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		s.walk(ctx, o, o.Values, func(e iqkvs.ScanEntry) bool { return yield(e, nil) },
			func(err error) { yield(iqkvs.ScanEntry{}, err) })
	}
}

// Keys enumerates keys without their values, which the server leaves out.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield("", err)
			return
		}
		s.walk(ctx, o, false, func(e iqkvs.ScanEntry) bool { return yield(e.Key, nil) },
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
	if o.Cursor != "" {
		return unsupported(iqkvs.OpScan, "a scan is not resumable from a cursor; resume with Start instead")
	}
	if s.reverse == ReverseScanRefuse && (o.Direction == iqkvs.Reverse || o.Start != "" || o.End != "") {
		return unsupported(iqkvs.OpScan, "this store is configured with reverse=refuse, so it offers no ordered scan, "+
			"and a range or a reverse walk needs one")
	}
	return nil
}

// walker is one enumeration's state.
type walker struct {
	s       *Store
	ctx     context.Context //nolint:containedctx // one enumeration's context, held for its pages
	o       iqkvs.ScanOptions
	values  bool
	lo, hi  string
	span    span
	size    int
	pinned  *timestamppb.Timestamp
	started time.Time
	pages   int
	last    string
}

// walk visits the documents o selects, a page at a time.
func (s *Store) walk(ctx context.Context, o iqkvs.ScanOptions, values bool, visit func(iqkvs.ScanEntry) bool, fail func(error)) {
	r := s.keys.bounds(o)
	if r.empty {
		return
	}
	w := &walker{s: s, ctx: ctx, o: o, values: values, lo: r.lo, hi: r.hi, span: r, size: s.cfg.ScanPage, started: time.Now()}
	if o.BatchSize > 0 {
		w.size = min(o.BatchSize, maxScanPage)
	}
	reverse := o.Direction == iqkvs.Reverse
	yielded := 0
	for {
		if s.isClosed() {
			fail(driverutil.Closed(iqkvs.OpScan, driverName))
			return
		}
		if w.pages > 0 && s.elapsed(w.started) > readWindowGuard {
			fail(readWindowError())
			return
		}
		want := w.size
		if !o.Unbounded {
			want = min(want, o.Limit-yielded)
			if want <= 0 {
				return
			}
		}
		var docs []*pb.Document
		var more bool
		var err error
		switch {
		case !reverse:
			docs, more, err = w.ordered(want, false)
		case s.reverse == ReverseScanNative:
			docs, more, err = w.ordered(want, true)
		default:
			docs, more, err = w.offset(want)
		}
		if err != nil {
			fail(err)
			return
		}
		w.pages++
		now := s.now()
		for _, d := range docs {
			if err := ctx.Err(); err != nil {
				fail(driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, false)))
				return
			}
			e, use, past, err := s.entry(d, values, now, w.span, reverse)
			switch {
			case err != nil:
				fail(err)
				return
			case past:
				// A walk that has passed its range, going up or going
				// down, is over.
				return
			case !use:
				continue
			}
			yielded++
			if !visit(e) {
				return
			}
		}
		if !more {
			return
		}
	}
}

// entry turns a document of the key space into a scan entry. use says the
// entry is yielded: its key is live and in the span's key range. past says the
// key is beyond the range in the walk's direction, above it going up or below
// it going down, which only a raw bound longer than any key, widened on the
// server, lets a page hold. A key outside the range is dropped before its
// document is judged, so a document outside the range never fails the scan.
func (s *Store) entry(d *pb.Document, values bool, now time.Time, r span, reverse bool) (e iqkvs.ScanEntry, use, past bool, err error) {
	id := d.GetName()
	if len(id) <= len(s.collection)+1 {
		return iqkvs.ScanEntry{}, false, false, corrupt(iqkvs.OpScan)
	}
	key, ok := s.keys.decode(id[len(s.collection)+1:])
	if !ok {
		return iqkvs.ScanEntry{}, false, false, corrupt(iqkvs.OpScan)
	}
	if in, past := r.admits(key, reverse); !in {
		return iqkvs.ScanEntry{}, false, past, nil
	}
	st, ok := parse(d, values, s.keys.tag())
	if !ok {
		return iqkvs.ScanEntry{}, false, false, corrupt(iqkvs.OpScan)
	}
	if !st.live(now) {
		return iqkvs.ScanEntry{}, false, false, nil
	}
	e = iqkvs.ScanEntry{Key: key, Version: s.versionOf(key, st.update, st.expiry), ExpiresAt: st.expiry}
	if values {
		e.Value = st.value
	}
	return e, true, false, nil
}

// query is the page query over the walker's range: ordered by name, the
// layout's fields and no others, the value left out when it is not wanted,
// and a document limit. A raw document can carry fields other software put
// in it, which a scan has no use for.
func (w *walker) query(lo, hi string, desc bool, limit int) *pb.StructuredQuery {
	q := ordered(w.s.rangeQuery(lo, hi), desc)
	switch {
	case w.values:
		project(q, maskAll...)
	default:
		project(q, maskExpiry...)
	}
	q.Limit = wrapInt(limit)
	return q
}

// ordered reads the next page of a walk in name order, ascending or
// descending, resuming after the last name the walk read. It reports whether
// another page may follow.
func (w *walker) ordered(want int, desc bool) ([]*pb.Document, bool, error) {
	q := w.query(w.lo, w.hi, desc, want)
	if w.last != "" {
		q.StartAt = &pb.Cursor{Values: []*pb.Value{w.s.ref(w.last)}, Before: false}
	}
	pg, err := w.s.runQuery(w.ctx, q, w.pinned)
	if err != nil {
		return nil, false, w.fault(err, desc)
	}
	w.pin(pg.readTime)
	if len(pg.docs) == 0 {
		return nil, false, nil
	}
	w.last = idOf(w.s, pg.docs[len(pg.docs)-1])
	return pg.docs, pg.cut || len(pg.docs) == want, nil
}

// offset reads the next page of a reverse walk on a database without a
// descending key scan: it counts the range at the walk's read time, reads the
// range's last page ascending with an offset at the same time, and turns it
// round. The next page's range ends where this one began.
//
// A page cut short by the byte bound is the bottom of what was asked for, and
// a reverse walk needs the top, so it is asked for again, smaller, until it
// fits; a page of one document always fits.
func (w *walker) offset(want int) ([]*pb.Document, bool, error) {
	n, readTime, err := w.s.count(w.ctx, w.s.rangeQuery(w.lo, w.hi), w.pinned)
	if err != nil {
		return nil, false, w.fault(err, false)
	}
	w.pin(readTime)
	if n == 0 {
		return nil, false, nil
	}
	size := want
	for {
		skip := max(0, int(n)-size)
		q := w.query(w.lo, w.hi, false, size)
		q.Offset = int32(min(skip, math.MaxInt32))
		pg, err := w.s.runQuery(w.ctx, q, w.pinned)
		if err != nil {
			return nil, false, w.fault(err, false)
		}
		if pg.cut && len(pg.docs) < size {
			size = len(pg.docs)
			continue
		}
		if len(pg.docs) == 0 {
			return nil, false, nil
		}
		w.hi = idOf(w.s, pg.docs[0])
		slices.Reverse(pg.docs)
		return pg.docs, skip > 0, nil
	}
}

// pin records the walk's read time from its first answer.
func (w *walker) pin(readTime *timestamppb.Timestamp) {
	if w.pinned == nil && readTime != nil {
		w.pinned = readTime
	}
}

// fault classifies a page's failure by where it happened: a failed
// precondition on a read at the walk's read time is the read window closing,
// and on a descending query it is the database refusing descending key scans.
// It is never decided by the server's text.
func (w *walker) fault(err error, desc bool) error {
	if code, ok := grpcCode(err); ok && code == codes.FailedPrecondition {
		switch {
		case w.pages > 0:
			return readWindowError()
		case desc:
			return unsupported(iqkvs.OpScan, "this database refuses descending key scans; on production they need a __name__ descending index for the collection group")
		}
	}
	return w.s.wrap(iqkvs.OpScan, err, false)
}

// idOf is a document's ID within the store's collection.
func idOf(s *Store, d *pb.Document) string {
	name := d.GetName()
	if len(name) > len(s.collection)+1 {
		return name[len(s.collection)+1:]
	}
	return name
}

// wrapInt is a query limit; every limit the driver sends is at most a scan
// page, far inside an int32.
func wrapInt(n int) *wrapperspb.Int32Value {
	return wrapperspb.Int32(int32(min(n, math.MaxInt32))) //nolint:gosec // clamped to the int32 range on the line it is converted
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
