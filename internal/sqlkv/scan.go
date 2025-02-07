package sqlkv

import (
	"context"
	"fmt"
	"iter"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// scanState is the enumerations' per-store state, embedded in Store.
type scanState struct{}

// stopScan stops whatever the enumerations started, which is nothing.
func (s *Store) stopScan() { _ = s.scanState }

// defaultScanPage is the rows per page when neither the caller nor the
// configuration names a number.
const defaultScanPage = 256

// Scan enumerates live entries in bytewise key order, forwards or backwards,
// bounded by Prefix, Start and End. It is keyset paged: each page is one
// statement on a connection held only while the page is read, so no
// connection, snapshot or lock is held across the caller's loop. A page
// resumes after the last key yielded, so a key present for the whole walk is
// yielded once.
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

// Keys enumerates live keys as Scan does, without their values.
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

// checkScan refuses what a walk does not offer: a consistent walk where the
// store withdraws it, and a cursor.
func (s *Store) checkScan(ctx context.Context, o iqkvs.ScanOptions) error {
	if !s.Has(StmtScanFwd, StmtScanFwdOpen, StmtScanRev, StmtScanRevOpen,
		StmtKeysFwd, StmtKeysFwdOpen, StmtKeysRev, StmtKeysRevOpen) {
		return driverutil.Unsupported(iqkvs.OpScan, s.spec.Driver)
	}
	if err := s.guardCtx(ctx, iqkvs.OpScan); err != nil {
		return err
	}
	if err := o.Validate(); err != nil {
		return err
	}
	if o.Consistent && !s.ConsistentScanReady() {
		return fmt.Errorf("%w: %s: this store does not offer a consistent walk; its descriptor lists consistent_scan as unsupported",
			driverutil.Unsupported(iqkvs.OpScan, s.spec.Driver), s.spec.Driver)
	}
	if o.Cursor != "" {
		return fmt.Errorf("%w: %s: a walk is not resumable from a cursor; resume with Start instead",
			driverutil.Unsupported(iqkvs.OpScan, s.spec.Driver), s.spec.Driver)
	}
	return nil
}

// scanBounds is a walk's half-open range [lo, hi); open means no upper
// bound.
func scanBounds(o iqkvs.ScanOptions) (lo, hi []byte, open bool) {
	lo = []byte(o.Prefix)
	if o.Start > o.Prefix {
		lo = []byte(o.Start)
	}
	hi, bounded := PrefixSuccessor([]byte(o.Prefix))
	if o.End != "" && (!bounded || o.End < string(hi)) {
		hi, bounded = []byte(o.End), true
	}
	return lo, hi, !bounded
}

// walk visits live entries a page at a time: each page on a reader of its
// own, or, for a consistent walk, every page on one reader inside one
// snapshot.
func (s *Store) walk(ctx context.Context, o iqkvs.ScanOptions, values bool,
	visit func(iqkvs.ScanEntry) bool, fail func(error),
) {
	if o.Consistent {
		s.consistentWalk(ctx, o, values, visit, fail)
		return
	}
	s.pages(o, values, func(fn func(c Conn, at Instant) error) error {
		return s.read(ctx, iqkvs.OpScan, fn)
	}, visit, fail)
}

// pages visits live entries a page at a time, each page read by run and
// read completely before any of it is visited.
//
// A page is bounded in rows, by BatchSize or the tuning's ScanPage, and in
// the bytes of the values it holds, by the tuning's ScanPageBytes: a row
// whose value would take the page past that bound is left for the next
// page, unless the page holds nothing yet, so a page always holds at least
// one row and a value larger than the bound is read alone. The rows a page
// asks the server for shrink to what the last page cut short held, so that
// a run of large values is not sent only to be dropped, and grow back,
// doubling, as pages fill again.
func (s *Store) pages(o iqkvs.ScanOptions, values bool, run func(fn func(c Conn, at Instant) error) error,
	visit func(iqkvs.ScanEntry) bool, fail func(error),
) {
	lo, hi, open := scanBounds(o)
	if !open && string(lo) >= string(hi) {
		return
	}
	page := o.BatchSize
	if page <= 0 {
		page = s.tuning.ScanPage
	}
	if page <= 0 {
		page = defaultScanPage
	}
	reverse := o.Direction == iqkvs.Reverse
	budget := s.tuning.ScanPageBytes
	if !values {
		budget = 0
	}
	yielded, rows := 0, page
	var (
		batch []iqkvs.ScanEntry
		mem   arena
	)
	for {
		limit := rows
		if !o.Unbounded && o.Limit-yielded < limit {
			limit = o.Limit - yielded
		}
		r := s.table.Lookup(scanStmt(values, reverse, open))
		batch = batch[:0]
		cut := false
		err := run(func(c Conn, at Instant) error {
			batch, cut = batch[:0], false
			st, err := c.Stmt(r)
			if err != nil {
				return err
			}
			st.BindBlob(ParamLo, lo)
			if !open {
				st.BindBlob(ParamHi, hi)
			}
			st.BindInt64(ParamLimit, int64(limit))
			s.bindClock(st, at)
			if err := st.Query(); err != nil {
				_ = st.Close()
				return err
			}
			var held int64
			for st.Next() {
				if budget > 0 {
					n := int64(len(st.ColumnRaw(1)))
					if len(batch) > 0 && held+n > budget {
						cut = true
						break
					}
					held += n
				}
				batch = append(batch, scanEntry(s, st, values, &mem))
			}
			err = st.Err()
			if cerr := st.Close(); err == nil {
				err = cerr
			}
			return err
		})
		if err != nil {
			fail(err)
			return
		}
		for _, e := range batch {
			yielded++
			if !visit(e) {
				return
			}
		}
		if (len(batch) < limit && !cut) || (!o.Unbounded && yielded >= o.Limit) {
			return
		}
		switch {
		case cut:
			rows = len(batch)
		case len(batch) == limit && rows < page:
			rows = min(page, 2*rows)
		}
		switch {
		case reverse:
			hi, open = []byte(batch[len(batch)-1].Key), false
		default:
			// The next page starts at the least key after the last one yielded.
			lo = append([]byte(batch[len(batch)-1].Key), 0)
		}
	}
}

// scanEntry reads one row of a page: the key, the value when the statement
// carries one, then the life, the write counter and the deadline. Its bytes
// come from the page's arena, copied once out of the row the executor lends.
func scanEntry(s *Store, st Stmt, values bool, mem *arena) iqkvs.ScanEntry {
	e := iqkvs.ScanEntry{Key: mem.string(st.ColumnRaw(0))}
	col := 1
	if values {
		e.Value = mem.copy(st.ColumnRaw(1))
		col = 2
	}
	e.Version = iqkvs.Version{
		Driver: s.spec.Driver,
		Token:  AppendToken(mem.grab(tokenLen)[:0], s.tag, st.ColumnInt64(col), st.ColumnInt64(col+1)),
	}
	e.ExpiresAt = expiresAt(st, col+2)
	return e
}

// scanStmt chooses a page's statement.
func scanStmt(values, reverse, open bool) StmtID {
	ids := [2][2][2]StmtID{
		{{StmtKeysFwd, StmtKeysFwdOpen}, {StmtKeysRev, StmtKeysRevOpen}},
		{{StmtScanFwd, StmtScanFwdOpen}, {StmtScanRev, StmtScanRevOpen}},
	}
	return ids[b2i(values)][b2i(reverse)][b2i(open)]
}

// b2i is 1 for true.
func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// Len counts the live entries. It reads every live row's index entry, so it
// is O(n).
func (s *Store) Len(ctx context.Context) (int64, error) {
	n, _, err := s.measure(ctx, iqkvs.OpLen)
	return n, err
}

// Bytes sums the live entries' key and value lengths, O(n) as Len is.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	_, b, err := s.measure(ctx, iqkvs.OpBytes)
	return b, err
}

// measure runs StmtLen, which returns the live rows' count and their keys'
// and values' bytes.
func (s *Store) measure(ctx context.Context, op iqkvs.Operation) (n, size int64, err error) {
	r, err := s.stmt(op, StmtLen)
	if err != nil {
		return 0, 0, err
	}
	if err := s.guardCtx(ctx, op); err != nil {
		return 0, 0, err
	}
	err = s.read(ctx, op, func(c Conn, at Instant) error {
		st, err := c.Stmt(r)
		if err != nil {
			return err
		}
		s.bindClock(st, at)
		_, err = one(st, func(st Stmt) { n, size = st.ColumnInt64(0), st.ColumnInt64(1) })
		return err
	})
	return n, size, err
}

// LenPrefix counts the live entries whose keys begin with prefix, in one
// statement over the range [prefix, successor) that the primary key serves;
// it reads every row in the range. The empty prefix counts every key.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	op := iqkvs.OpLen
	if !s.Has(StmtLenRange, StmtLenFrom) {
		return 0, driverutil.Unsupported(op, s.spec.Driver)
	}
	if err := s.guardCtx(ctx, op); err != nil {
		return 0, err
	}
	lo := keyBytes(prefix)
	hi, bounded := PrefixSuccessor(lo)
	id := StmtLenFrom
	if bounded {
		id = StmtLenRange
	}
	var n int64
	err := s.read(ctx, op, func(c Conn, at Instant) error {
		st, err := c.Stmt(s.table.Lookup(id))
		if err != nil {
			return err
		}
		st.BindBlob(ParamLo, lo)
		if bounded {
			st.BindBlob(ParamHi, hi)
		}
		s.bindClock(st, at)
		_, err = one(st, func(st Stmt) { n = st.ColumnInt64(0) })
		return err
	})
	return n, err
}

// Clear deletes every row in the store's table, lapsed or not.
func (s *Store) Clear(ctx context.Context) error {
	r, err := s.stmt(iqkvs.OpClear, StmtClear)
	if err != nil {
		return err
	}
	if err := s.guardCtx(ctx, iqkvs.OpClear); err != nil {
		return err
	}
	return s.write(ctx, iqkvs.OpClear, func(c Conn, at Instant) error {
		st, err := c.Stmt(r)
		if err != nil {
			return err
		}
		s.bindClock(st, at)
		return execOnce(st)
	})
}

// DeletePrefix deletes every row whose key begins with prefix, in one
// statement over the range [prefix, successor). The empty prefix is every
// key, as it is for every driver here.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	if !s.Has(StmtDeleteRange, StmtDeleteFrom) {
		return driverutil.Unsupported(iqkvs.OpDelete, s.spec.Driver)
	}
	if err := s.guardCtx(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	lo := []byte(prefix)
	hi, bounded := PrefixSuccessor(lo)
	id := StmtDeleteFrom
	if bounded {
		id = StmtDeleteRange
	}
	return s.write(ctx, iqkvs.OpDelete, func(c Conn, at Instant) error {
		st, err := c.Stmt(s.table.Lookup(id))
		if err != nil {
			return err
		}
		st.BindBlob(ParamLo, lo)
		if bounded {
			st.BindBlob(ParamHi, hi)
		}
		s.bindClock(st, at)
		return execOnce(st)
	})
}
