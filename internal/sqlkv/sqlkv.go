package sqlkv

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Tuning is the engine-independent configuration the groups read.
type Tuning struct {
	// ScanPage is the rows per scan page when the caller sets no BatchSize.
	ScanPage int
	// ScanPageBytes bounds a page's value bytes; a page always holds at
	// least one row. Zero or less leaves pages bounded in rows alone.
	ScanPageBytes int64
	// MaxBatchOps bounds a batch's items.
	MaxBatchOps int
	// MaxBatchBytes bounds a batch's bytes.
	MaxBatchBytes int64
	// TxnAttempts is Txn's default attempt bound.
	TxnAttempts int
	// RMWAttempts bounds the named emulated-strong loops.
	RMWAttempts int
	// SweepBatch is how many rows a background sweep removes per tick.
	SweepBatch int
	// SweepGrace is how long past its deadline a row is kept before a sweep
	// may remove it.
	SweepGrace time.Duration
	// SweepInterval starts a background sweeper when positive.
	SweepInterval time.Duration
	// ConsistentScan allows a consistent walk. The engine module sets it
	// only when a walk holding one reader leaves the caller another: more
	// than one reader on SQLite, more than one connection in a pool.
	ConsistentScan bool
	// ConsistentScanTimeout bounds how long a consistent walk holds its
	// snapshot; zero selects DefaultConsistentScanTimeout.
	ConsistentScanTimeout time.Duration
}

// Options is everything New needs.
type Options struct {
	// Spec is the engine's description.
	Spec Spec
	// Exec is where statements run. The store closes it at Close, always:
	// the executor decides whether that closes its pool (SQLDBOptions.Owned
	// for the database/sql executor), and closes what it prepared on a pool
	// it borrowed either way.
	Exec Executor
	// StoreTag is the store's tag, from its meta row.
	StoreTag StoreTag
	// Clock is the store's clock. Nil is the system clock.
	Clock clock.Clock
	// Logger receives lifecycle lines, and nothing else; nil logs nothing.
	Logger *slog.Logger
	// Name identifies the store in its descriptor.
	Name string
	// Tuning is what the groups read.
	Tuning Tuning
	// OnClosed runs once, after Close, when the last operation has released
	// its connection: the sidecar lock and an in-memory database are
	// released there, and not while a statement may still be using them.
	OnClosed func()
}

// Store is the engine-independent store. An engine module wraps it, forwards
// the operations its descriptor advertises and adds what is its own.
//
// Every operation is a guard (the context, the store's state and the
// arguments, before any input or output), then one of three paths that hold
// a connection for exactly as long as the operation runs:
//
//   - read acquires a reader and runs its statements;
//   - readTx does the same inside a read-only snapshot transaction;
//   - write acquires the writer and, under WriteImmediate, runs its
//     statements inside BEGIN IMMEDIATE with the clock read after the lock
//     is taken, checks the caller's context and commits uninterruptibly;
//     under WriteAutocommit it runs them as they are.
//
// Each path rolls back an open transaction on failure, releases the
// connection and turns the error into the caller's by the rules of plan
// the ownership contract. Nothing loops on an error here; Txn and the named emulated-strong
// loops, which may, live in their groups' files.
type Store struct {
	spec     Spec
	table    Table
	exec     Executor
	tag      StoreTag
	clock    clock.Clock
	sysClock bool
	logger   *slog.Logger
	name     string
	tuning   Tuning
	onClosed func()

	// closed is set by Close. ops counts operations between enter and
	// leave; execDone is set once Close has closed the executor. OnClosed
	// runs when all three say the last connection is gone, exactly once.
	closed      atomic.Bool
	ops         atomic.Int64
	execDone    atomic.Bool
	ranOnClosed atomic.Bool

	ping, get, set, del *Rendered

	ttlState
	versionState
	scanState
	batchState
	txnState
	durabilityState
}

// New builds a store over an executor. It renders the engine's statements
// against the catalogue and refuses a spec it cannot run, or one that lacks
// a statement every store needs. It performs no input or output.
func New(o Options) (*Store, error) {
	if err := o.Spec.validate(); err != nil {
		return nil, err
	}
	if o.Exec == nil {
		return nil, fmt.Errorf("%w: sqlkv: no executor", iqkvs.ErrInvalidArgument)
	}
	table, err := Render(o.Spec.Dialect(), o.Spec.Names, o.Spec.SQL)
	if err != nil {
		return nil, err
	}
	s := &Store{
		spec: o.Spec, table: table, exec: o.Exec, tag: o.StoreTag,
		clock: o.Clock, logger: o.Logger, name: o.Name, tuning: o.Tuning, onClosed: o.OnClosed,
	}
	if s.clock == nil {
		s.clock = clock.System{}
	}
	_, s.sysClock = s.clock.(clock.System)
	for _, need := range []struct {
		id  StmtID
		dst **Rendered
	}{{StmtPing, &s.ping}, {StmtGet, &s.get}, {StmtSet, &s.set}, {StmtDelete, &s.del}} {
		*need.dst = table.Lookup(need.id)
		if *need.dst == nil {
			return nil, fmt.Errorf("%w: sqlkv: the engine supplies no text for statement %d, which every store needs",
				iqkvs.ErrInvalidArgument, need.id)
		}
	}
	if o.Tuning.SweepInterval < 0 || o.Tuning.SweepBatch < 0 || o.Tuning.SweepGrace < 0 {
		return nil, fmt.Errorf("%w: sqlkv: a sweep setting is negative", iqkvs.ErrInvalidArgument)
	}
	if o.Tuning.SweepInterval > 0 {
		if !s.Has(StmtSweep) {
			return nil, fmt.Errorf("%w: sqlkv: SweepInterval starts a sweeper, and the engine supplies no sweep",
				iqkvs.ErrInvalidArgument)
		}
		s.startSweeper()
	}
	return s, nil
}

// validate reports a Spec the core cannot run.
func (s *Spec) validate() error {
	switch {
	case s.Engine != EngineSQLite && s.Engine != EnginePostgres && s.Engine != EngineMySQL:
		return fmt.Errorf("%w: sqlkv: the spec names no engine", iqkvs.ErrInvalidArgument)
	case s.Driver == "":
		return fmt.Errorf("%w: sqlkv: the spec names no driver", iqkvs.ErrInvalidArgument)
	case s.BindStyle != BindDollar && s.BindStyle != BindQuestion && s.BindStyle != BindQuestionPositional:
		return fmt.Errorf("%w: sqlkv: the spec names no bind style", iqkvs.ErrInvalidArgument)
	case s.Quote != QuoteDouble && s.Quote != QuoteBacktick:
		return fmt.Errorf("%w: sqlkv: the spec names no quote style", iqkvs.ErrInvalidArgument)
	case (s.Quote == QuoteBacktick) != (s.Engine == EngineMySQL):
		return fmt.Errorf("%w: sqlkv: backtick quoting goes with MySQL and only with MySQL", iqkvs.ErrInvalidArgument)
	case s.Engine == EngineMySQL && s.BindStyle != BindQuestionPositional:
		return fmt.Errorf("%w: sqlkv: MySQL's placeholders are positional", iqkvs.ErrInvalidArgument)
	case s.Engine == EnginePostgres && s.BindStyle != BindDollar:
		return fmt.Errorf("%w: sqlkv: PostgreSQL's placeholders are $n", iqkvs.ErrInvalidArgument)
	case s.Write != WriteImmediate && s.Write != WriteAutocommit:
		return fmt.Errorf("%w: sqlkv: the spec names no write strategy", iqkvs.ErrInvalidArgument)
	case s.Clock != ClockBoundNow && s.Clock != ClockServerOffset:
		return fmt.Errorf("%w: sqlkv: the spec names no clock strategy", iqkvs.ErrInvalidArgument)
	case s.Classify == nil:
		return fmt.Errorf("%w: sqlkv: the spec has no error classifier", iqkvs.ErrInvalidArgument)
	case s.Code == nil:
		return fmt.Errorf("%w: sqlkv: the spec has no error code reader", iqkvs.ErrInvalidArgument)
	}
	return s.Names.ValidateFor(s.Quote)
}

// Close closes the store. It is idempotent and safe to call concurrently,
// including from inside an operation's callback, and it never waits for a
// busy connection: it stops the groups' goroutines and closes the executor,
// which closes what it prepared and, when it owns its pool, idle
// connections now and busy ones as they are released; every later
// operation returns ErrClosed. A pool the caller lent stays open, and keeps
// none of the store's prepared statements. OnClosed runs after the last
// connection has gone.
func (s *Store) Close() error {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	s.stopGroups()
	err := s.exec.Close()
	s.execDone.Store(true)
	s.maybeOnClosed()
	if s.logger != nil {
		s.logger.Info("closed a store", "driver", s.spec.Driver)
	}
	if err != nil {
		return driverutil.Wrap(iqkvs.OpClose, s.spec.Driver, err,
			driverutil.Classification{Kind: iqkvs.KindUnknown, Retry: iqkvs.RetryNever})
	}
	return nil
}

// stopGroups stops whatever each group started. Each group's stop is a
// no-op until that group starts something.
func (s *Store) stopGroups() {
	s.stopTTL()
	s.stopVersions()
	s.stopScan()
	s.stopBatch()
	s.stopTxn()
	s.stopDurability()
}

// enter counts an operation in, refusing it on a closed store.
func (s *Store) enter(op iqkvs.Operation) error {
	s.ops.Add(1)
	if s.closed.Load() {
		s.leave()
		return driverutil.Closed(op, s.spec.Driver)
	}
	return nil
}

// leave counts an operation out, running OnClosed when it was the last one
// on a closed store.
func (s *Store) leave() {
	if s.ops.Add(-1) == 0 && s.closed.Load() {
		s.maybeOnClosed()
	}
}

// maybeOnClosed runs OnClosed once, when the store is closed, the executor
// has been closed and no operation holds a connection. Close and the last
// operation's leave both call it, and whichever sees all three conditions
// second runs it.
func (s *Store) maybeOnClosed() {
	if s.onClosed == nil || !s.closed.Load() || !s.execDone.Load() || s.ops.Load() != 0 {
		return
	}
	if s.ranOnClosed.CompareAndSwap(false, true) {
		s.onClosed()
	}
}

// IsClosed reports whether Close has been called.
func (s *Store) IsClosed() bool { return s.closed.Load() }

// OpenConnections reports the executor's open connections.
func (s *Store) OpenConnections() int { return s.exec.OpenConnections() }

// Table returns the rendered statements.
func (s *Store) Table() Table { return s.table }

// Spec returns the spec the store was built from.
func (s *Store) Spec() Spec { return s.spec }

// Tag returns the store's tag.
func (s *Store) Tag() StoreTag { return s.tag }

// Name returns the store's name, for its descriptor.
func (s *Store) Name() string { return s.name }

// Tuning returns the configuration the groups read.
func (s *Store) Tuning() Tuning { return s.tuning }

// guardCtx is the guard every operation runs first, in the order section
// 7 gives: a nil context, then a closed store, then the context's own
// state. Nothing is sent when it refuses.
func (s *Store) guardCtx(ctx context.Context, op iqkvs.Operation) error {
	if ctx == nil {
		return driverutil.Invalid(op, s.spec.Driver,
			fmt.Errorf("%w: sqlkv: the context is nil", iqkvs.ErrInvalidArgument))
	}
	if s.closed.Load() {
		return driverutil.Closed(op, s.spec.Driver)
	}
	if err := ctx.Err(); err != nil {
		return driverutil.Wrap(op, s.spec.Driver, err, driverutil.Classify(err, false, false))
	}
	return nil
}

// guard is guardCtx and then the key against the store's limits. The empty
// key is a key: every SQL engine here stores it.
func (s *Store) guard(ctx context.Context, op iqkvs.Operation, key string) error {
	if err := s.guardCtx(ctx, op); err != nil {
		return err
	}
	return driverutil.ValidateKey(op, s.spec.Driver, key, s.spec.Limits, true)
}

// guardValue checks a value against the store's limits, before any input or
// output.
func (s *Store) guardValue(op iqkvs.Operation, value []byte) error {
	return driverutil.ValidateValue(op, s.spec.Driver, value, s.spec.Limits)
}

// wrap preserves operation identity and uncertainty about sent writes.
func (s *Store) wrap(ctx context.Context, op iqkvs.Operation, write bool, err error) error {
	return wrapError(ctx, &s.spec, op, write, s.closed.Load(), err)
}

// read runs fn on a reader. The clock is read just before fn.
func (s *Store) read(ctx context.Context, op iqkvs.Operation, fn func(c Conn, at Instant) error) error {
	if err := s.enter(op); err != nil {
		return err
	}
	defer s.leave()
	c, err := s.exec.Acquire(ctx, RoleRead)
	if err != nil {
		return s.wrap(ctx, op, false, err)
	}
	c.SetContext(ctx)
	err = fn(c, s.instant())
	c.Release(err)
	return s.wrap(ctx, op, false, err)
}

// readTx runs fn on a reader inside a read-only snapshot transaction, so
// that several statements see one state. The transaction is rolled back
// afterwards: it wrote nothing.
func (s *Store) readTx(ctx context.Context, op iqkvs.Operation, fn func(c Conn, at Instant) error) error {
	if err := s.enter(op); err != nil {
		return err
	}
	defer s.leave()
	c, err := s.exec.Acquire(ctx, RoleRead)
	if err != nil {
		return s.wrap(ctx, op, false, err)
	}
	c.SetContext(ctx)
	if err = c.Begin(TxReadSnapshot); err == nil {
		err = fn(c, s.instant())
		if c.InTxn() {
			err = errors.Join(err, c.Rollback())
		}
	}
	c.Release(err)
	return s.wrap(ctx, op, false, err)
}

// write runs fn on the writer, by the spec's write strategy. Under
// WriteImmediate it begins IMMEDIATE, reads the clock after the write lock
// is held, runs fn, checks the caller's context (a cancellation before
// COMMIT is a definite failure) and commits uninterruptibly. On any failure
// an open transaction is rolled back, and the error reported is fn's or
// COMMIT's own, never the rollback's.
func (s *Store) write(ctx context.Context, op iqkvs.Operation, fn func(c Conn, at Instant) error) error {
	if err := s.enter(op); err != nil {
		return err
	}
	defer s.leave()
	c, err := s.exec.Acquire(ctx, RoleWrite)
	if err != nil {
		return s.wrap(ctx, op, true, err)
	}
	c.SetContext(ctx)
	err = s.runWrite(ctx, c, fn)
	c.Release(err)
	return s.wrap(ctx, op, true, err)
}

// runWrite is write's body, between Acquire and Release.
func (s *Store) runWrite(ctx context.Context, c Conn, fn func(c Conn, at Instant) error) error {
	immediate := s.spec.Write == WriteImmediate
	if immediate {
		if err := c.Begin(TxImmediate); err != nil {
			return err
		}
	}
	err := fn(c, s.instant())
	if err == nil && immediate {
		switch cerr := ctx.Err(); {
		case cerr != nil:
			err = &ExecError{Phase: PhaseCommit, NotSent: true, Err: cerr}
		default:
			err = c.Commit()
		}
	}
	if err != nil && c.InTxn() {
		_ = c.Rollback()
	}
	return err
}

// newLife draws a key's life: 63 random bits, never zero, so that a token
// taken before a key was deleted or lapsed matches the key written again
// only by a 2^-63 collision.
func (s *Store) newLife() int64 {
	for {
		if v := rand.Int64(); v != 0 {
			return v
		}
	}
}

// version builds the token for a row's life and write counter.
func (s *Store) version(life, ver int64) iqkvs.Version {
	return iqkvs.Version{Driver: s.spec.Driver, Token: AppendToken(make([]byte, 0, tokenLen), s.tag, life, ver)}
}

// one runs a statement that returns at most one row, hands the row to read,
// and resets the statement before reporting. A statement that ended without
// a row reports not found only after Err and Close have said nothing failed,
// so a cut connection is never mistaken for an absent key.
func one(st Stmt, read func(st Stmt)) (found bool, err error) {
	if err := st.Query(); err != nil {
		_ = st.Close()
		return false, err
	}
	found = st.Next()
	if found {
		read(st)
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

// execOnce runs a statement that returns no rows and resets it. A caller
// that needs the rows affected uses Exec and Close itself.
func execOnce(st Stmt) error {
	_, err := st.Exec()
	if cerr := st.Close(); err == nil {
		err = cerr
	}
	return err
}
