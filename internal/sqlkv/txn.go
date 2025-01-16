package sqlkv

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/backoff"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"iter"
	"maps"
	"math"
	"slices"
	"time"
)

// txnState is the transaction group's per-store state, embedded in Store. A
// transaction keeps everything it needs on its handle.
type txnState struct{}

// stopTxn stops whatever the transaction group started, which is nothing.
func (s *Store) stopTxn() { _ = s.txnState }

const (
	txnBackoffBase  = time.Millisecond
	txnBackoffSteps = 6
)

// noDeadline is the smallest deadline of a transaction that has read no key
// that has one.
const noDeadline = math.MaxInt64

// txnMarker is the context key that marks a context as a running
// transaction's.
//
// It is a named exception to the house rule that a context carries only trace
// identifiers and telemetry, kept by the maintainer's decision: nothing but the
// context can tell a nested call to Txn from a concurrent one, and without the
// marker a nested transaction would no longer be refused.
type txnMarker struct{}

// lapsedError is the conflict a flush raises when a key the transaction read
// live has lapsed by the flush's clock: committing would publish writes
// decided on a read that is no longer true. It is retried as any conflict is,
// and the next attempt reads the key absent.
type lapsedError struct{}

// Error says what happened, without the key.
func (lapsedError) Error() string {
	return "sqlkv: a key the transaction read live had lapsed by the time it was to commit"
}

// fnPanicked is what a connection is released with when fn panicked.
type fnPanicked struct{}

// Error says what happened.
func (fnPanicked) Error() string { return "sqlkv: the transaction's function panicked" }

// fnError carries the error fn returned, which Txn returns unchanged.
type fnError struct{ err error }

// Error is fn's error's.
func (e *fnError) Error() string { return e.err.Error() }

// Unwrap returns fn's error.
func (e *fnError) Unwrap() error { return e.err }

// TxnReady reports whether the spec and the engine's statements give Txn
// everything it runs: a mode, a read with its statement, a flush lock with
// its statement and the flush's writes.
func (s *Store) TxnReady() bool {
	t := s.spec.Txn
	if t.Begin == 0 || t.Isolation == iqkvs.TxnNone || !s.Has(StmtSetTTL, StmtReplace) {
		return false
	}
	switch t.Reads {
	case ReadsPlain:
		if !s.Has(StmtGetVersioned) {
			return false
		}
	case ReadsLocking:
		if !s.Has(StmtTxnGetLocking) {
			return false
		}
	default:
		return false
	}
	switch t.FlushLock {
	case FlushLockNone:
		return s.spec.Clock == ClockBoundNow || s.Has(StmtClock)
	case FlushLockSelectForUpdate:
		return s.spec.Arrays != ArrayNone && s.Has(StmtTxnLock)
	default:
		return false
	}
}

// Txn runs fn in a transaction with the store's default attempt bound,
// Tuning.TxnAttempts, or iqkvs.DefaultTxnMaxAttempts when that is zero.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	return s.TxnWithOptions(ctx, iqkvs.TxnOptions{}, fn)
}

// TxnWithOptions runs fn in a transaction, as many times as a conflict
// requires and o.MaxAttempts allows.
//
// One attempt is: a writer connection, BEGIN in TxnSpec.Begin's mode, the
// clock read after it, then fn. fn's reads go to the engine (TxnSpec.Reads)
// unless the transaction has written the key, and are remembered, so a key
// read twice reads the same; its writes are buffered. When fn returns nil
// the flush locks what TxnSpec.FlushLock says, learns the engine's clock,
// fails the attempt as a conflict when a key fn read live has lapsed by that
// clock, and applies the buffer in ascending key order, each write stamped
// by its own statement's clock; then the caller's context is checked and
// COMMIT runs uninterruptibly.
//
// Only a conflict is retried: the engine's (Class conflict: a serialization
// failure or a deadlock) wherever in the attempt it arose, and a lapse the
// flush found. An attempt that conflicts is rolled back and its connection
// released, and the next begins after a jittered pause. fn is never run
// again after anything else: an error fn returns is returned unchanged, and
// an engine error is the caller's by the store's error rules, ambiguous only
// at a COMMIT that may have applied a write. When every attempt has
// conflicted the result is ErrConflict, definitely not applied.
//
// fn must reach the store only through its Tx. The handle carries a context,
// marked as a transaction's, for a caller who needs one inside fn (through an
// interface{ Context() context.Context } assertion); a Txn started under it
// is refused as nested. A call to the store's own methods from inside fn is
// not detected: on SQLite, whose one writer the transaction holds, a write
// waits for the writer until its own context ends.
func (s *Store) TxnWithOptions(ctx context.Context, o iqkvs.TxnOptions, fn func(iqkvs.Tx) error) error {
	const op = iqkvs.OpTxn
	if err := s.guardCtx(ctx, op); err != nil {
		return err
	}
	if fn == nil {
		return driverutil.Invalid(op, s.spec.Driver,
			fmt.Errorf("%w: sqlkv: a transaction needs a function to run", iqkvs.ErrInvalidArgument))
	}
	if marked, _ := ctx.Value(txnMarker{}).(bool); marked {
		return driverutil.Invalid(op, s.spec.Driver, fmt.Errorf(
			"%w: sqlkv: a transaction cannot be started inside another: its writes would commit on their own and its reads would wait for the outer one",
			iqkvs.ErrInvalidArgument))
	}
	if !s.TxnReady() {
		return driverutil.Unsupported(op, s.spec.Driver)
	}
	attempts := o.MaxAttempts
	if attempts <= 0 {
		attempts = s.tuning.TxnAttempts
	}
	if attempts <= 0 {
		attempts = iqkvs.DefaultTxnMaxAttempts
	}
	inner := context.WithValue(ctx, txnMarker{}, true)
	var last error
	for attempt := range attempts {
		if attempt > 0 {
			if err := backoff.Sleep(ctx, attempt-1, txnBackoffBase, txnBackoffSteps); err != nil {
				return s.wrap(ctx, op, false, &ExecError{Phase: PhaseBegin, NotSent: true, Err: err})
			}
		}
		retry, err := s.txnAttempt(ctx, inner, fn)
		if !retry {
			return err
		}
		last = err
	}
	return &iqkvs.OpError{
		Operation: op, Driver: s.spec.Driver, Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate,
		Err: &causeError{
			sentinel: fmt.Errorf("%w: sqlkv: the transaction conflicted on every one of its %d attempts", iqkvs.ErrConflict, attempts),
			cause:    s.txnCause(last),
		},
	}
}

// txnCause is the last conflict as an error's text carries it: the lapse, or
// the engine's class and code, never its message.
func (s *Store) txnCause(err error) error {
	if errors.As(err, new(lapsedError)) {
		return err
	}
	return engineError(&s.spec, s.spec.Classify(err), "", err)
}

// txnAttempt runs one attempt. retry says it conflicted, and err is then the
// conflict as the engine reported it; otherwise err is the caller's.
func (s *Store) txnAttempt(ctx, inner context.Context, fn func(iqkvs.Tx) error) (retry bool, err error) {
	const op = iqkvs.OpTxn
	if err := s.enter(op); err != nil {
		return false, err
	}
	defer s.leave()
	c, err := s.exec.Acquire(ctx, RoleWrite)
	if err != nil {
		return false, s.wrap(ctx, op, false, err)
	}
	c.SetContext(ctx)
	tx := &txn{s: s, c: c, call: ctx, ctx: inner, minExp: noDeadline}
	defer func() {
		// fn is the caller's code and may panic. The transaction is then
		// rolled back and its connection released before the panic goes
		// on, or the connection would be held for ever: on SQLite every
		// later write would wait for it.
		if r := recover(); r != nil {
			tx.done = true
			if c.InTxn() {
				_ = c.Rollback()
			}
			c.Release(fnPanicked{})
			panic(r)
		}
	}()
	err = c.Begin(s.spec.Txn.Begin)
	if err == nil {
		tx.at = s.instant()
		err = s.runTxn(ctx, tx, fn)
	}
	tx.done = true
	if err != nil && c.InTxn() {
		_ = c.Rollback()
	}
	c.Release(err)

	var fe *fnError
	switch {
	case err == nil:
		return false, nil
	case errors.As(err, &fe):
		return false, fe.err
	case s.conflicted(err):
		return true, err
	default:
		return false, s.wrap(ctx, op, len(tx.writes) > 0, err)
	}
}

// runTxn is an attempt's body inside its transaction: fn, then the checks,
// the flush and COMMIT.
func (s *Store) runTxn(ctx context.Context, tx *txn, fn func(iqkvs.Tx) error) error {
	ferr := fn(tx)
	tx.done = true
	switch {
	case tx.raw != nil && s.conflicted(tx.raw):
		// The engine ended the attempt under fn, whatever fn made of it:
		// retried, because nothing of it can commit.
		return tx.raw
	case ferr != nil:
		return &fnError{ferr}
	case tx.fail != nil:
		// A refusal fn was given and did not return: the transaction is
		// not what fn meant, and does not commit.
		return tx.fail
	case s.closed.Load():
		return driverutil.Closed(iqkvs.OpTxn, s.spec.Driver)
	}
	if err := ctx.Err(); err != nil {
		return &ExecError{Phase: PhaseCommit, NotSent: true, Err: err}
	}
	if len(tx.writes) > 0 {
		// A transaction that wrote nothing has nothing to publish, so a
		// key it read lapsing since does not matter: its reads were true
		// when it made them.
		if err := s.flushTxn(tx); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return &ExecError{Phase: PhaseCommit, NotSent: true, Err: err}
		}
	}
	return tx.c.Commit()
}

// conflicted reports a failure Txn retries: the engine's conflict class, at
// any statement or at COMMIT, or a lapse the flush found. A refusal the core
// made itself is never one.
func (s *Store) conflicted(err error) bool {
	if errors.As(err, new(lapsedError)) {
		return true
	}
	if errors.As(err, new(*iqkvs.OpError)) {
		return false
	}
	return s.spec.Classify(err) == ClassConflict
}

// flushTxn learns the flush's instant by the spec's FlushLockStrategy, holds
// the transaction's reads to it, and applies the buffered writes in key
// order, every one of them judging liveness and counting its deadline at
// that instant. Txn is linearized at its flush: the instant is read once
// every key the flush writes is locked, and a write that read the clock for
// itself, later, could judge a key the transaction read live at the instant
// lapsed by the time the write reached it, and give it a fresh life or drop
// its deadline.
func (s *Store) flushTxn(tx *txn) error {
	c := tx.c
	keys := slices.Sorted(maps.Keys(tx.writes))
	at := s.instant()
	var now int64
	switch {
	case s.spec.Txn.FlushLock == FlushLockSelectForUpdate:
		st, err := c.Stmt(s.table.Lookup(StmtTxnLock))
		if err != nil {
			return err
		}
		st.BindBlobs(ParamKeys, keyArray(keys))
		s.bindClock(st, at)
		if now, err = s.clockRow(st, "txn_lock", 1); err != nil {
			return err
		}
	case s.spec.Clock == ClockBoundNow:
		// The store's clock, under the lock BEGIN took; never earlier than
		// the reads' own, so that a key they judged lapsed is lapsed at the
		// flush too.
		now = max(at.NowMS, tx.at.NowMS)
	default:
		// The engine's clock, read once every key the flush writes is
		// locked: a key the transaction read is locked since it read it, and
		// a key it only writes is locked here.
		if s.spec.Txn.Reads == ReadsLocking {
			for _, k := range keys {
				if _, read := tx.reads[k]; read {
					continue
				}
				if err := s.lockKey(c, at, k); err != nil {
					return err
				}
			}
		}
		var err error
		if now, err = s.engineNow(c, at); err != nil {
			return err
		}
	}
	if tx.minExp <= now {
		return lapsedError{}
	}
	flushAt := Instant{NowMS: now}
	for _, k := range keys {
		if err := s.flushWrite(c, flushAt, k, tx.writes[k]); err != nil {
			return err
		}
	}
	return nil
}

// lockKey locks a key's row, or the gap where it would be, with the
// transaction's locking read, and discards what it read.
func (s *Store) lockKey(c Conn, at Instant, key string) error {
	st, err := c.Stmt(s.table.Lookup(StmtTxnGetLocking))
	if err != nil {
		return err
	}
	st.BindBlob(ParamKey, keyBytes(key))
	s.bindClock(st, at)
	_, err = one(st, func(Stmt) {})
	return err
}

// engineNow runs StmtClock: the engine's clock, or @now when it is bound.
func (s *Store) engineNow(c Conn, at Instant) (int64, error) {
	st, err := c.Stmt(s.table.Lookup(StmtClock))
	if err != nil {
		return 0, err
	}
	s.bindClock(st, at)
	return s.clockRow(st, "clock", 0)
}

// clockRow runs a statement whose one row carries the clock in column col.
func (s *Store) clockRow(st Stmt, name string, col int) (int64, error) {
	var now int64
	found, err := one(st, func(st Stmt) { now = st.ColumnInt64(col) })
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, &ExecError{Phase: PhaseStatement, InTxn: true, Err: fmt.Errorf(
			"%w: sqlkv: the %s statement returned no clock", iqkvs.ErrCorrupt, name)}
	}
	return now, nil
}

// flushWrite applies one buffered write: a delete; a write with an expiry
// or none, which reclaims a lapsed row as Set does; or, under PreserveTTL, a
// Replace that keeps a live row's deadline, and a Set when there is no live
// row to keep one of.
func (s *Store) flushWrite(c Conn, at Instant, key string, w txnWrite) error {
	switch {
	case w.del:
		st, err := c.Stmt(s.del)
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		s.bindClock(st, at)
		return execOnce(st)
	case w.mode == ExpTTL:
		return s.execPut(c, s.table.Lookup(StmtSetTTL), at, key, w.value, w.ttl)
	case w.mode == ExpPreserve:
		st, err := c.Stmt(s.table.Lookup(StmtReplace))
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		st.BindBlob(ParamValue, w.value)
		st.BindInt64(ParamExpMode, int64(ExpPreserve))
		st.BindInt64(ParamTTL, 0)
		s.bindClock(st, at)
		n, err := st.Exec()
		if cerr := st.Close(); err == nil {
			err = cerr
		}
		if err != nil || n > 0 {
			return err
		}
	}
	return s.execPut(c, s.set, at, key, w.value, 0)
}

// txn is the handle fn is given. It is confined to the goroutine running fn,
// as the portable interface requires, and holds no lock.
type txn struct {
	s *Store
	c Conn
	// call is the caller's context, which governs every statement and
	// classifies every error; ctx is the same marked as a transaction's,
	// for Context.
	call, ctx context.Context //nolint:containedctx // the transaction's context governs its handle, whose methods take none
	// at is the attempt's clock, read after BEGIN: every read's now.
	at Instant
	// reads are the keys read from the engine, with what each read said.
	reads map[string]txnRead
	// writes are the buffered writes, the last for each key standing.
	writes map[string]txnWrite
	// minExp is the smallest deadline of the keys read live.
	minExp int64
	// fail is the first failure a method returned, as fn was given it, and
	// raw the engine's error behind it, nil for a refusal made before any
	// input or output.
	fail, raw error
	// done is set when fn has returned.
	done bool
}

// txnRead is what a read of a key said.
type txnRead struct {
	value []byte
	found bool
}

// txnWrite is a buffered write.
type txnWrite struct {
	value []byte
	del   bool
	mode  ExpMode
	ttl   int64
}

// Context returns the transaction's context, the caller's marked as a
// transaction's: a Txn started under it is refused as nested rather than
// waiting for this one.
func (t *txn) Context() context.Context { return t.ctx }

// usable refuses a method after fn returned, after a failure, and on a
// closed store.
func (t *txn) usable() error {
	switch {
	case t.done:
		return driverutil.Invalid(iqkvs.OpTxn, t.s.spec.Driver, fmt.Errorf(
			"%w: sqlkv: a transaction's handle was used after its function returned", iqkvs.ErrInvalidArgument))
	case t.fail != nil:
		return t.fail
	case t.s.closed.Load():
		return t.failed(driverutil.Closed(iqkvs.OpTxn, t.s.spec.Driver), nil)
	default:
		return nil
	}
}

// failed records a method's first failure and returns it.
func (t *txn) failed(err, raw error) error {
	if t.fail == nil {
		t.fail, t.raw = err, raw
	}
	return err
}

// Get returns the value under key: the transaction's own write of it when
// there is one, what an earlier read of it said, or the engine's live row.
func (t *txn) Get(key string) ([]byte, bool, error) {
	if err := t.usable(); err != nil {
		return nil, false, err
	}
	if err := driverutil.ValidateKey(iqkvs.OpTxn, t.s.spec.Driver, key, t.s.spec.Limits, true); err != nil {
		return nil, false, t.failed(err, nil)
	}
	if w, ok := t.writes[key]; ok {
		if w.del {
			return nil, false, nil
		}
		return append([]byte{}, w.value...), true, nil
	}
	r, ok := t.reads[key]
	if !ok {
		var err error
		if r, err = t.read(key); err != nil {
			return nil, false, t.failed(t.s.wrap(t.call, iqkvs.OpTxn, false, err), err)
		}
	}
	if !r.found {
		return nil, false, nil
	}
	return append([]byte{}, r.value...), true, nil
}

// read reads a key from the engine and remembers what it said, and its
// deadline.
func (t *txn) read(key string) (txnRead, error) {
	id, expCol := StmtGetVersioned, 3
	if t.s.spec.Txn.Reads == ReadsLocking {
		id, expCol = StmtTxnGetLocking, 1
	}
	st, err := t.c.Stmt(t.s.table.Lookup(id))
	if err != nil {
		return txnRead{}, err
	}
	st.BindBlob(ParamKey, keyBytes(key))
	t.s.bindClock(st, t.at)
	var (
		r   txnRead
		exp = int64(noDeadline)
	)
	r.found, err = one(st, func(st Stmt) {
		r.value = st.ColumnBlob(0, []byte{})
		if !st.ColumnNull(expCol) {
			exp = st.ColumnInt64(expCol)
		}
	})
	if err != nil {
		return txnRead{}, err
	}
	if r.found {
		t.minExp = min(t.minExp, exp)
	}
	if t.reads == nil {
		t.reads = make(map[string]txnRead)
	}
	t.reads[key] = r
	return r, nil
}

// Set buffers a write of key, with the expiry o names: o.TTL from the
// flush's instant, the live row's own deadline under o.PreserveTTL, or none.
func (t *txn) Set(key string, value []byte, o iqkvs.WriteOptions) error {
	if err := t.usable(); err != nil {
		return err
	}
	if err := driverutil.ValidateKey(iqkvs.OpTxn, t.s.spec.Driver, key, t.s.spec.Limits, true); err != nil {
		return t.failed(err, nil)
	}
	if err := t.s.guardValue(iqkvs.OpTxn, value); err != nil {
		return t.failed(err, nil)
	}
	mode, ttl, err := t.s.writeMode(iqkvs.OpTxn, o)
	if err != nil {
		return t.failed(err, nil)
	}
	t.buffer(key, txnWrite{value: append([]byte{}, value...), mode: mode, ttl: ttl})
	return nil
}

// Delete buffers a delete of key.
func (t *txn) Delete(key string) error {
	if err := t.usable(); err != nil {
		return err
	}
	if err := driverutil.ValidateKey(iqkvs.OpTxn, t.s.spec.Driver, key, t.s.spec.Limits, true); err != nil {
		return t.failed(err, nil)
	}
	t.buffer(key, txnWrite{del: true})
	return nil
}

// buffer records a write, replacing any earlier one of the key. A write
// under PreserveTTL that replaces an earlier write of the transaction keeps
// that write's expiry, not the stored row's: its mode and ttl, or none after
// a delete, which left nothing to preserve. Only a key the transaction has
// not yet written is left to the flush, which keeps the stored row's own.
func (t *txn) buffer(key string, w txnWrite) {
	if t.writes == nil {
		t.writes = make(map[string]txnWrite)
	}
	if prev, ok := t.writes[key]; ok && !w.del && w.mode == ExpPreserve {
		w.mode, w.ttl = prev.mode, prev.ttl
		if prev.del {
			w.mode, w.ttl = ExpPersistent, 0
		}
	}
	t.writes[key] = w
}

// DefaultConsistentScanTimeout bounds how long a consistent walk holds its
// snapshot when the configuration names no bound.
const DefaultConsistentScanTimeout = 30 * time.Second

// ConsistentScanReady reports whether a consistent walk runs here: the
// engine module allows it (Tuning.ConsistentScan, which it sets only when a
// walk holding one connection leaves the caller another), and a networked
// engine supplies the clock statement every page is judged by.
func (s *Store) ConsistentScanReady() bool {
	return s.tuning.ConsistentScan && (s.spec.Clock == ClockBoundNow || s.Has(StmtClock))
}

// consistentWalk visits live entries as of one point in time: every page is
// read on one reader inside one read-only snapshot transaction (SQLite's
// deferred BEGIN on a WAL reader, REPEATABLE READ READ ONLY on PostgreSQL
// and MySQL), and liveness is judged by one clock reading taken inside it.
// Each page is still read completely before any of it is visited, but the
// connection and its snapshot are held across the caller's loop, for at most
// Tuning.ConsistentScanTimeout: a page asked for after that fails with
// ErrTimeout. While it is held the engine keeps every row version the
// snapshot can see, holding back SQLite's checkpoint, PostgreSQL's vacuum and
// InnoDB's purge.
func (s *Store) consistentWalk(ctx context.Context, o iqkvs.ScanOptions, values bool,
	visit func(iqkvs.ScanEntry) bool, fail func(error),
) {
	const op = iqkvs.OpScan
	if err := s.enter(op); err != nil {
		fail(err)
		return
	}
	defer s.leave()
	timeout := s.tuning.ConsistentScanTimeout
	if timeout <= 0 {
		timeout = DefaultConsistentScanTimeout
	}
	wctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	// wrap is the store's, but a walk that outlived its own bound, and not
	// the caller's context, says so as ErrTimeout naming the bound.
	wrap := func(err error) error {
		if ctx.Err() == nil && errors.Is(wctx.Err(), context.DeadlineExceeded) {
			return driverutil.Wrap(op, s.spec.Driver,
				fmt.Errorf("%w: %s: a consistent scan held its snapshot for longer than its bound of %v",
					iqkvs.ErrTimeout, s.spec.Driver, timeout),
				driverutil.Classification{Kind: iqkvs.KindTimeout, Retry: iqkvs.RetryBackoff})
		}
		return s.wrap(wctx, op, false, err)
	}
	c, err := s.exec.Acquire(wctx, RoleRead)
	if err != nil {
		fail(wrap(err))
		return
	}
	c.SetContext(wctx)
	var held error
	defer func() {
		// The caller's loop may stop the walk, or panic in it; either way
		// the snapshot ends and the connection goes back here.
		if c.InTxn() {
			held = errors.Join(held, c.Rollback())
		}
		c.Release(held)
	}()
	if held = c.Begin(TxReadSnapshot); held != nil {
		fail(wrap(held))
		return
	}
	at := s.instant()
	if at.Server {
		now, err := s.engineNow(c, at)
		if err != nil {
			held = err
			fail(wrap(err))
			return
		}
		at = Instant{NowMS: now}
	}
	s.pages(o, values, func(fn func(c Conn, at Instant) error) error {
		if err := wctx.Err(); err != nil {
			held = &ExecError{Phase: PhaseStatement, NotSent: true, Err: err}
			return wrap(held)
		}
		if err := fn(c, at); err != nil {
			held = err
			return wrap(err)
		}
		return nil
	}, visit, fail)
}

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
