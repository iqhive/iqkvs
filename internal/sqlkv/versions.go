package sqlkv

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// versionState is the versioned writes' per-store state, embedded in Store.
type versionState struct {
	// counterFallbacks counts the Increments the guarded statement refused
	// and the composed path then ran, for the differential test that holds
	// the guard to ParseCounter.
	counterFallbacks atomic.Int64
}

// CounterFallbacks reports how many Increments the single guarded statement
// refused, so that the composed path ran to say why: a value that is not a
// counter, or a sum that would overflow. A guard that refused a counter it
// should have served would show here, and nowhere else.
func (s *Store) CounterFallbacks() int64 { return s.counterFallbacks.Load() }

// stopVersions stops whatever the versioned writes started, which is nothing.
func (s *Store) stopVersions() {}

// defaultRMWAttempts bounds a composed read-modify-write that lost an insert
// race or a lock to a deadlock, when the tuning names no bound.
const defaultRMWAttempts = 8

// GetVersioned reads a live key's value with the token a later write can be
// conditioned on.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	r, err := s.stmt(iqkvs.OpGet, StmtGetVersioned)
	if err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	if err := s.guard(ctx, iqkvs.OpGet, key); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	var (
		out   iqkvs.VersionedValue
		found bool
	)
	err = s.read(ctx, iqkvs.OpGet, func(c Conn, at Instant) error {
		st, err := c.Stmt(r)
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		s.bindClock(st, at)
		found, err = one(st, func(st Stmt) {
			out.Value = st.ColumnBlob(0, nil)
			out.Version = s.version(st.ColumnInt64(1), st.ColumnInt64(2))
			out.ExpiresAt = expiresAt(st, 3)
		})
		return err
	})
	if err != nil || !found {
		return iqkvs.VersionedValue{}, false, err
	}
	if out.Value == nil {
		out.Value = []byte{}
	}
	return out, true, nil
}

// Revision reads a live key's write counter. It is one when the key is
// created, and again when it is written after a delete or a lapse, which
// draws a fresh life; every write to a live key moves it by one, Touch and
// Persist included.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	r, err := s.stmt(iqkvs.OpGet, StmtRevision)
	if err != nil {
		return 0, false, err
	}
	if err := s.guard(ctx, iqkvs.OpGet, key); err != nil {
		return 0, false, err
	}
	var (
		ver   int64
		found bool
	)
	err = s.read(ctx, iqkvs.OpGet, func(c Conn, at Instant) error {
		st, err := c.Stmt(r)
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		s.bindClock(st, at)
		found, err = one(st, func(st Stmt) { ver = st.ColumnInt64(0) })
		return err
	})
	if err != nil || !found {
		return 0, false, err
	}
	if ver < 1 {
		return 0, false, driverutil.Wrap(iqkvs.OpGet, s.spec.Driver,
			fmt.Errorf("%w: %s: a row's write counter is below one", iqkvs.ErrCorrupt, s.spec.Driver),
			driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever})
	}
	return uint64(ver), true, nil
}

// Create writes a key only if no live row holds it. A lapsed row counts as
// absent and is reclaimed with a fresh life and a write counter of one.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	if !s.Has(StmtCreate) && !s.Has(StmtInsert, StmtDeleteLapsed, StmtExists) {
		return false, driverutil.Unsupported(iqkvs.OpCreate, s.spec.Driver)
	}
	if err := s.guardWrite(ctx, iqkvs.OpCreate, key, value); err != nil {
		return false, err
	}
	mode, ms, err := s.writeMode(iqkvs.OpCreate, o)
	if err != nil {
		return false, err
	}
	if mode != ExpTTL {
		ms = 0
	}
	created, _, err := s.create(ctx, iqkvs.OpCreate, key, value, ms)
	return created, err
}

// create is Create after its guard, returning the life it wrote.
//
// SQLite and PostgreSQL run one statement: an insert whose conflict arm
// reclaims only a lapsed row, so one row affected means created. MySQL has
// no such statement whose rows-affected count means the same whatever the
// connection's clientFoundRows says, so it inserts, and on a duplicate key
// deletes the row only if it has lapsed and inserts again; it reports false
// only after seeing a live row, and gives up as a conflict after
// RMWAttempts rounds. A deadlock between racing inserts and reclaims, which
// rolled its one statement back, runs the round again too.
func (s *Store) create(ctx context.Context, op iqkvs.Operation, key string, value []byte, ttlMS int64) (bool, int64, error) {
	life := s.newLife()
	if r := s.table.Lookup(StmtCreate); r != nil {
		var created bool
		err := s.write(ctx, op, func(c Conn, at Instant) error {
			n, err := s.execInsert(c, r, at, key, value, life, ttlMS)
			created = n == 1
			return err
		})
		return created && err == nil, life, err
	}
	for range s.rmwAttempts() {
		var dup bool
		err := s.write(ctx, op, func(c Conn, at Instant) error {
			_, err := s.execInsert(c, s.table.Lookup(StmtInsert), at, key, value, life, ttlMS)
			if err != nil && s.isUniqueViolation(err) {
				dup, err = true, nil
			}
			return err
		})
		if retryable(err) {
			// A deadlock between racing inserts and reclaims rolled this
			// statement back whole: run the round again.
			continue
		}
		if err != nil || !dup {
			return err == nil, life, err
		}
		var reclaimed bool
		err = s.write(ctx, op, func(c Conn, at Instant) error {
			st, err := c.Stmt(s.table.Lookup(StmtDeleteLapsed))
			if err != nil {
				return err
			}
			st.BindBlob(ParamKey, keyBytes(key))
			s.bindClock(st, at)
			n, err := st.Exec()
			if cerr := st.Close(); err == nil {
				err = cerr
			}
			reclaimed = n > 0
			return err
		})
		if retryable(err) {
			continue
		}
		if err != nil {
			return false, life, err
		}
		if reclaimed {
			continue
		}
		live, err := s.Exists(ctx, key)
		if err != nil || live {
			return false, life, err
		}
	}
	return false, life, s.exhausted(op)
}

// execInsert runs an insert of one key with a write counter of one and
// reports the rows it changed.
func (s *Store) execInsert(c Conn, r *Rendered, at Instant, key string, value []byte, life, ttlMS int64) (int64, error) {
	st, err := c.Stmt(r)
	if err != nil {
		return 0, err
	}
	st.BindBlob(ParamKey, keyBytes(key))
	st.BindBlob(ParamValue, value)
	st.BindInt64(ParamLife, life)
	st.BindInt64(ParamTTL, ttlMS)
	s.bindClock(st, at)
	n, err := st.Exec()
	if cerr := st.Close(); err == nil {
		err = cerr
	}
	return n, err
}

// Replace writes a key only if a live row holds it.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	r, err := s.stmt(iqkvs.OpReplace, StmtReplace)
	if err != nil {
		return false, err
	}
	if err := s.guardWrite(ctx, iqkvs.OpReplace, key, value); err != nil {
		return false, err
	}
	mode, ms, err := s.writeMode(iqkvs.OpReplace, o)
	if err != nil {
		return false, err
	}
	return s.updateLive(ctx, iqkvs.OpReplace, r, key, func(st Stmt) {
		st.BindBlob(ParamValue, value)
		st.BindInt64(ParamExpMode, int64(mode))
		st.BindInt64(ParamTTL, ms)
	})
}

// CompareAndSwap writes a key only if its live row carries the expected
// version; the zero version expects no live row, and creates one. The new
// version is the old life with the next write counter, so nothing is read
// back.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version,
	replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	op := iqkvs.OpCompareAndSwap
	r, err := s.stmt(op, StmtCompareAndSwap)
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	if err := s.guardWrite(ctx, op, key, replacement); err != nil {
		return false, iqkvs.Version{}, err
	}
	mode, ms, err := s.writeMode(op, o)
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	if expected.IsZero() {
		if mode != ExpTTL {
			ms = 0
		}
		created, life, err := s.create(ctx, op, key, replacement, ms)
		if err != nil || !created {
			return false, iqkvs.Version{}, err
		}
		return true, s.version(life, 1), nil
	}
	life, ver, err := ParseToken(s.tag, expected, s.spec.Driver)
	if err != nil {
		return false, iqkvs.Version{}, driverutil.Invalid(op, s.spec.Driver, err)
	}
	swapped, err := s.updateLive(ctx, op, r, key, func(st Stmt) {
		st.BindBlob(ParamValue, replacement)
		st.BindInt64(ParamLife, life)
		st.BindInt64(ParamVer, ver)
		st.BindInt64(ParamExpMode, int64(mode))
		st.BindInt64(ParamTTL, ms)
	})
	if err != nil || !swapped {
		return false, iqkvs.Version{}, err
	}
	return true, s.version(life, ver+1), nil
}

// CompareAndSwapValue writes a key only if its live row holds old, compared
// byte for byte in the statement's WHERE: one conditional UPDATE. An absent
// or lapsed key matches no old value, the empty one included. It moves the
// write counter as every write does.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	op := iqkvs.OpCompareAndSwap
	r, err := s.stmt(op, StmtCompareAndSwapValue)
	if err != nil {
		return false, err
	}
	if err := s.guardWrite(ctx, op, key, replacement); err != nil {
		return false, err
	}
	mode, ms, err := s.writeMode(op, o)
	if err != nil {
		return false, err
	}
	return s.updateLive(ctx, op, r, key, func(st Stmt) {
		st.BindBlob(ParamOld, old)
		st.BindBlob(ParamValue, replacement)
		st.BindInt64(ParamExpMode, int64(mode))
		st.BindInt64(ParamTTL, ms)
	})
}

// CompareAndDelete deletes a key only if its live row carries the expected
// version. The zero version deletes nothing.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	op := iqkvs.OpCompareAndDelete
	r, err := s.stmt(op, StmtCompareAndDelete)
	if err != nil {
		return false, err
	}
	if err := s.guard(ctx, op, key); err != nil {
		return false, err
	}
	if expected.IsZero() {
		return false, nil
	}
	life, ver, err := ParseToken(s.tag, expected, s.spec.Driver)
	if err != nil {
		return false, driverutil.Invalid(op, s.spec.Driver, err)
	}
	return s.updateLive(ctx, op, r, key, func(st Stmt) {
		st.BindInt64(ParamLife, life)
		st.BindInt64(ParamVer, ver)
	})
}

// Increment adds delta to a decimal counter, creating it at delta, with an
// expiry of ttl when ttl is positive, if no live row holds the key. A live
// counter keeps its deadline.
//
// Under CounterGuarded it is one statement: an upsert whose guard accepts a
// live value only when it is canonical decimal text of an int64 and the sum
// is an int64 too, exactly what ParseCounter and AddChecked accept. A value
// the guard refuses is left alone, and the composed path runs to say why.
// The composed path is the arithmetic in Go, checked against overflow,
// inside one write transaction that holds the row: BEGIN IMMEDIATE on
// SQLite, and READ COMMITTED with SELECT ... FOR UPDATE elsewhere, where an
// insert that lost a race to another is retried.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	op := iqkvs.OpIncrement
	if !s.Has(StmtRowForUpdate, StmtRowRewrite, StmtInsert) {
		return 0, driverutil.Unsupported(op, s.spec.Driver)
	}
	if err := s.guard(ctx, op, key); err != nil {
		return 0, err
	}
	if ttl < 0 {
		return 0, driverutil.Invalid(op, s.spec.Driver,
			fmt.Errorf("%w: %s: the expiry is %v", iqkvs.ErrInvalidTTL, s.spec.Driver, ttl))
	}
	var ttlMS int64
	if ttl > 0 {
		ttlMS = driverutil.TTLMilliseconds(ttl)
	}
	if s.spec.Versions.Counter == CounterGuarded {
		result, done, err := s.incrementGuarded(ctx, key, delta, ttlMS)
		if err != nil || done {
			return result, err
		}
		s.counterFallbacks.Add(1)
	}
	var result int64
	err := s.retryRMW(ctx, op, func(c Conn, at Instant) error {
		row, err := s.lockRow(c, at, key)
		if err != nil {
			return err
		}
		current := int64(0)
		if row.live {
			if current, err = driverutil.ParseCounter(row.value); err != nil {
				return driverutil.Invalid(op, s.spec.Driver, err)
			}
		}
		next, err := driverutil.AddChecked(current, delta)
		if err != nil {
			return driverutil.Invalid(op, s.spec.Driver, err)
		}
		result = next
		value := driverutil.FormatCounter(next)
		switch {
		case row.live:
			return s.rewrite(c, at, key, value, row.life, row.ver+1, ExpPreserve, 0)
		case row.found:
			return s.rewrite(c, at, key, value, s.newLife(), 1, expModeFor(ttlMS), ttlMS)
		default:
			_, err := s.execInsert(c, s.table.Lookup(StmtInsert), at, key, value, s.newLife(), ttlMS)
			return err
		}
	})
	return result, err
}

// incrementGuarded runs Increment's single guarded statement. done is false
// when the guard refused the live value, which is then unchanged.
func (s *Store) incrementGuarded(ctx context.Context, key string, delta, ttlMS int64) (result int64, done bool, err error) {
	op := iqkvs.OpIncrement
	var buf [20]byte
	text := driverutil.AppendCounter(buf[:0], delta)
	bind := func(st Stmt, at Instant) {
		st.BindBlob(ParamKey, keyBytes(key))
		st.BindBlob(ParamValue, text)
		st.BindInt64(ParamLife, s.newLife())
		st.BindInt64(ParamDelta, delta)
		st.BindInt64(ParamTTL, ttlMS)
		s.bindClock(st, at)
	}
	if r := s.table.Lookup(StmtIncrementReturning); r != nil {
		var got [24]byte
		value := got[:0]
		err = s.write(ctx, op, func(c Conn, at Instant) error {
			st, err := c.Stmt(r)
			if err != nil {
				return err
			}
			bind(st, at)
			done, err = drained(st, func(st Stmt) { value = st.ColumnBlob(0, value[:0]) })
			return err
		})
		if err != nil || !done {
			return 0, false, err
		}
		n, perr := driverutil.ParseCounter(value)
		if perr != nil {
			// The statement writes only canonical text; anything else read
			// back is not what it wrote.
			return 0, false, driverutil.Wrap(op, s.spec.Driver,
				fmt.Errorf("%w: %s: the counter statement returned a value that is not a counter", iqkvs.ErrCorrupt, s.spec.Driver),
				driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever})
		}
		return n, true, nil
	}
	r := s.table.Lookup(StmtIncrementInsertID)
	if r == nil {
		return 0, false, nil
	}
	err = s.write(ctx, op, func(c Conn, at Instant) error {
		st, err := c.Stmt(r)
		if err != nil {
			return err
		}
		bind(st, at)
		n, err := st.Exec()
		if err == nil {
			switch n {
			case 1:
				result, done = delta, true
			case 2:
				if ider, ok := st.(InsertIDer); ok {
					result, done = ider.LastInsertID()
				}
			}
		}
		if cerr := st.Close(); err == nil {
			err = cerr
		}
		if err != nil && s.spec.Classify(err) == ClassNumericOverflow {
			// The guard's refusal: the statement failed before it changed
			// anything, and the composed path says why.
			return nil
		}
		return err
	})
	if err != nil {
		return 0, false, err
	}
	return result, done, nil
}

// drained runs a statement that returns at most one row, as one does, and
// reads every row before it resets the statement: a write with RETURNING
// that is reset before its rows are drained may not have finished its
// write.
func drained(st Stmt, read func(st Stmt)) (found bool, err error) {
	if err := st.Query(); err != nil {
		_ = st.Close()
		return false, err
	}
	for st.Next() {
		if !found {
			read(st)
		}
		found = true
	}
	err = st.Err()
	if cerr := st.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return false, err
	}
	return found, nil
}

// Swap writes a key and returns the live value it replaced. A lapsed row is
// absent: it is reclaimed with a fresh life and a write counter of one, and
// PreserveTTL keeps no deadline from it. The strategy is the engine's:
//
//   - SwapReturningOld (PostgreSQL 18) is Set's upsert returning the row it
//     replaced, one statement;
//   - SwapLockedUpdateThenInsert (PostgreSQL 15 to 17) rewrites an existing
//     row locked by a FOR UPDATE subquery, returning what it replaced, and
//     when there is no row inserts with StmtCreate; an insert that loses to
//     another runs the round again, up to RMWAttempts;
//   - SwapGoRMW (SQLite) and SwapLockingRMW (MySQL) read the row, locked,
//     and write it in one write transaction.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	op := iqkvs.OpSwap
	if !s.canSwap() {
		return nil, false, driverutil.Unsupported(op, s.spec.Driver)
	}
	if err := s.guardWrite(ctx, op, key, value); err != nil {
		return nil, false, err
	}
	mode, ms, err := s.writeMode(op, o)
	if err != nil {
		return nil, false, err
	}
	var (
		prev  []byte
		found bool
	)
	switch s.spec.Versions.Swap {
	case SwapReturningOld:
		err = s.write(ctx, op, func(c Conn, at Instant) error {
			var err error
			prev, found, _, err = s.swapStatement(c, at, StmtSwap, key, value, mode, ms)
			return err
		})
	case SwapLockedUpdateThenInsert:
		prev, found, err = s.swapLocked(ctx, key, value, mode, ms)
	default:
		err = s.retryRMW(ctx, op, func(c Conn, at Instant) error {
			prev, found = nil, false
			row, err := s.lockRow(c, at, key)
			if err != nil {
				return err
			}
			if row.live {
				prev, found = row.value, true
				return s.rewrite(c, at, key, value, row.life, row.ver+1, mode, ms)
			}
			fresh := mode
			if fresh == ExpPreserve {
				fresh = ExpPersistent
			}
			if row.found {
				return s.rewrite(c, at, key, value, s.newLife(), 1, fresh, ms)
			}
			_, err = s.execInsert(c, s.table.Lookup(StmtInsert), at, key, value, s.newLife(), ms)
			return err
		})
	}
	if err != nil || !found {
		return nil, false, err
	}
	if prev == nil {
		prev = []byte{}
	}
	return prev, true, nil
}

// canSwap reports whether the engine supplies what its swap strategy needs.
func (s *Store) canSwap() bool {
	switch s.spec.Versions.Swap {
	case SwapReturningOld:
		return s.Has(StmtSwap)
	case SwapLockedUpdateThenInsert:
		return s.Has(StmtSwapLocked, StmtCreate)
	case SwapGoRMW, SwapLockingRMW:
		return s.Has(StmtRowForUpdate, StmtRowRewrite, StmtInsert)
	default:
		return false
	}
}

// swapStatement runs StmtSwap or StmtSwapLocked, which return the replaced
// row's value and whether it was live; row is false when the statement
// returned none, which StmtSwapLocked does for a key with no row.
func (s *Store) swapStatement(c Conn, at Instant, id StmtID, key string, value []byte, mode ExpMode, ms int64,
) (prev []byte, found, row bool, err error) {
	st, err := c.Stmt(s.table.Lookup(id))
	if err != nil {
		return nil, false, false, err
	}
	st.BindBlob(ParamKey, keyBytes(key))
	st.BindBlob(ParamValue, value)
	st.BindInt64(ParamLife, s.newLife())
	st.BindInt64(ParamExpMode, int64(mode))
	st.BindInt64(ParamTTL, ms)
	s.bindClock(st, at)
	row, err = one(st, func(st Stmt) {
		if found = st.ColumnInt64(1) != 0; found {
			prev = st.ColumnBlob(0, nil)
		}
	})
	return prev, found, row, err
}

// swapLocked is SwapLockedUpdateThenInsert: the locked rewrite of an existing
// row, else an insert, each in its own statement, until one of them lands.
func (s *Store) swapLocked(ctx context.Context, key string, value []byte, mode ExpMode, ms int64) ([]byte, bool, error) {
	op := iqkvs.OpSwap
	insertMS := ms
	if mode != ExpTTL {
		insertMS = 0
	}
	for range s.rmwAttempts() {
		var (
			prev       []byte
			found, row bool
		)
		err := s.write(ctx, op, func(c Conn, at Instant) error {
			var err error
			prev, found, row, err = s.swapStatement(c, at, StmtSwapLocked, key, value, mode, ms)
			return err
		})
		if err != nil || row {
			return prev, found, err
		}
		var created bool
		err = s.write(ctx, op, func(c Conn, at Instant) error {
			n, err := s.execInsert(c, s.table.Lookup(StmtCreate), at, key, value, s.newLife(), insertMS)
			created = n == 1
			return err
		})
		if err != nil || created {
			return nil, false, err
		}
	}
	return nil, false, s.exhausted(op)
}

// expModeFor is the mode of a write whose expiry is ttlMS, zero meaning none.
func expModeFor(ttlMS int64) ExpMode {
	if ttlMS > 0 {
		return ExpTTL
	}
	return ExpPersistent
}

// lockedRow is what StmtRowForUpdate found.
type lockedRow struct {
	found, live bool
	value       []byte
	life, ver   int64
}

// lockRow reads a key's row, lapsed or not, locking it where the engine
// locks rows.
func (s *Store) lockRow(c Conn, at Instant, key string) (lockedRow, error) {
	var row lockedRow
	st, err := c.Stmt(s.table.Lookup(StmtRowForUpdate))
	if err != nil {
		return row, err
	}
	st.BindBlob(ParamKey, keyBytes(key))
	s.bindClock(st, at)
	row.found, err = one(st, func(st Stmt) {
		row.value = st.ColumnBlob(0, nil)
		row.life, row.ver = st.ColumnInt64(1), st.ColumnInt64(2)
		row.live = st.ColumnInt64(3) != 0
	})
	return row, err
}

// rewrite writes a row lockRow found.
func (s *Store) rewrite(c Conn, at Instant, key string, value []byte, life, ver int64, mode ExpMode, ttlMS int64) error {
	st, err := c.Stmt(s.table.Lookup(StmtRowRewrite))
	if err != nil {
		return err
	}
	st.BindBlob(ParamKey, keyBytes(key))
	st.BindBlob(ParamValue, value)
	st.BindInt64(ParamLife, life)
	st.BindInt64(ParamVer, ver)
	st.BindInt64(ParamExpMode, int64(mode))
	st.BindInt64(ParamTTL, ttlMS)
	s.bindClock(st, at)
	return execOnce(st)
}

// retryRMW runs fn in a write transaction, again while it fails as a
// conflict that left nothing applied (a lost insert race, a deadlock or a
// serialization failure), up to RMWAttempts times.
func (s *Store) retryRMW(ctx context.Context, op iqkvs.Operation, fn func(c Conn, at Instant) error) error {
	var err error
	for range s.rmwAttempts() {
		err = s.writeTx(ctx, op, fn)
		if !retryable(err) {
			return err
		}
	}
	return err
}

// retryable reports an error a read-modify-write may run again after.
func retryable(err error) bool {
	var oe *iqkvs.OpError
	ok := errors.As(err, &oe)
	return ok && !oe.Ambiguous && errors.Is(err, iqkvs.ErrConflict)
}

// writeTx runs fn inside one read-write transaction: under WriteImmediate the
// write path's own, and otherwise one at READ COMMITTED, committed here.
func (s *Store) writeTx(ctx context.Context, op iqkvs.Operation, fn func(c Conn, at Instant) error) error {
	if s.spec.Write == WriteImmediate {
		return s.write(ctx, op, fn)
	}
	return s.write(ctx, op, func(c Conn, at Instant) error {
		if err := c.Begin(TxReadWrite); err != nil {
			return err
		}
		if err := fn(c, at); err != nil {
			return err
		}
		if cerr := ctx.Err(); cerr != nil {
			return &ExecError{Phase: PhaseCommit, NotSent: true, Err: cerr}
		}
		return c.Commit()
	})
}

// rmwAttempts is the bound on a composed write's rounds.
func (s *Store) rmwAttempts() int {
	if s.tuning.RMWAttempts > 0 {
		return s.tuning.RMWAttempts
	}
	return defaultRMWAttempts
}

// exhausted is the error of a composed write that ran out of rounds.
func (s *Store) exhausted(op iqkvs.Operation) error {
	return driverutil.Wrap(op, s.spec.Driver,
		fmt.Errorf("%w: %s: still contended after %d attempts", iqkvs.ErrConflict, s.spec.Driver, s.rmwAttempts()),
		driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate})
}

// isUniqueViolation reports an engine error that is a duplicate key.
func (s *Store) isUniqueViolation(err error) bool {
	return s.spec.Classify(err) == ClassUniqueViolation
}

// guardWrite is guard and then the value.
func (s *Store) guardWrite(ctx context.Context, op iqkvs.Operation, key string, value []byte) error {
	if err := s.guard(ctx, op, key); err != nil {
		return err
	}
	return s.guardValue(op, value)
}
