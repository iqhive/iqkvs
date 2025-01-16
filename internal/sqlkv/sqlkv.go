package sqlkv

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/unsafeutil"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"time"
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

// keyBytes is a key as the bytes a statement binds. The executors copy what
// they bind before returning, so the bytes are only read; under the
// iqkvs_unsafe build they alias the string, which is never written.
func keyBytes(key string) []byte { return unsafeutil.Bytes(key) }

// Ping runs the engine's liveness statement on a reader.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.guardCtx(ctx, iqkvs.OpPing); err != nil {
		return err
	}
	return s.read(ctx, iqkvs.OpPing, func(c Conn, _ Instant) error {
		st, err := c.Stmt(s.ping)
		if err != nil {
			return err
		}
		_, err = one(st, func(Stmt) {})
		return err
	})
}

// Get reads a live key. A found empty value is an empty slice, never nil,
// because nil is what a miss looks like.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}
	var (
		value []byte
		found bool
	)
	err := s.read(ctx, iqkvs.OpGet, func(c Conn, at Instant) error {
		st, err := c.Stmt(s.get)
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		s.bindClock(st, at)
		found, err = one(st, func(st Stmt) { value = st.ColumnBlob(0, nil) })
		return err
	})
	if err != nil || !found {
		return nil, false, err
	}
	if value == nil {
		value = []byte{}
	}
	return value, true, nil
}

// View calls fn with a live key's value as the executor lends it, without a
// copy: SQLite's column memory, pgconn's receive buffer or the
// sql.RawBytes go-sql-driver fills from its own. The slice is valid only
// while fn runs, because the connection and its row are held until it
// returns; fn must not keep it or write to it, and a call back into the store
// from fn takes a second connection. An executor that does not lend has
// already copied, and View is withdrawn there (ErrUnsupported). fn's error
// is returned unchanged; a panic in fn releases the connection first.
func (s *Store) View(ctx context.Context, key string, fn func(value []byte) error) (bool, error) {
	op := iqkvs.OpGet
	if !s.exec.Traits().LendsBuffers {
		return false, driverutil.Unsupported(op, s.spec.Driver)
	}
	if err := s.guard(ctx, op, key); err != nil {
		return false, err
	}
	if fn == nil {
		return false, driverutil.Invalid(op, s.spec.Driver,
			fmt.Errorf("%w: sqlkv: View's callback is nil", iqkvs.ErrInvalidArgument))
	}
	var (
		found, panicked bool
		recovered       any
		fnErr           error
	)
	err := s.read(ctx, op, func(c Conn, at Instant) error {
		st, err := c.Stmt(s.get)
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		s.bindClock(st, at)
		found, err = one(st, func(st Stmt) {
			value := st.ColumnRaw(0)
			if value == nil {
				value = []byte{}
			}
			defer func() {
				if r := recover(); r != nil {
					panicked, recovered = true, r
				}
			}()
			fnErr = fn(value)
		})
		return err
	})
	if panicked {
		panic(recovered)
	}
	if err != nil || !found {
		return false, err
	}
	return true, fnErr
}

// Set writes a value with no deadline. A row that had lapsed is reclaimed
// with a fresh life and a write counter of one, by the engine's statement.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	if err := s.guard(ctx, iqkvs.OpSet, key); err != nil {
		return err
	}
	if err := s.guardValue(iqkvs.OpSet, value); err != nil {
		return err
	}
	return s.write(ctx, iqkvs.OpSet, func(c Conn, at Instant) error {
		st, err := c.Stmt(s.set)
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		st.BindBlob(ParamValue, value)
		st.BindInt64(ParamLife, s.newLife())
		s.bindClock(st, at)
		return execOnce(st)
	})
}

// Delete removes a key. Deleting an absent key is not an error.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.guard(ctx, iqkvs.OpDelete, key); err != nil {
		return err
	}
	return s.write(ctx, iqkvs.OpDelete, func(c Conn, at Instant) error {
		st, err := c.Stmt(s.del)
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		s.bindClock(st, at)
		return execOnce(st)
	})
}

// batchState is the batches' per-store state, embedded in Store.
type batchState struct{}

// stopBatch stops whatever the batches started, which is nothing.
func (s *Store) stopBatch() { _ = s.batchState }

// A batch reaches the engine one of three ways, chosen by what the engine
// and its executor offer, with the same semantics each way:
//
//   - row-group statements (MySQL, and SQLite's GetMany), several keys a statement, the keys of
//     a write chunked into exactly the dialect's row buckets so that no row
//     is written twice;
//   - for GetMany and DeleteMany, one statement over an array of keys
//     (PostgreSQL), up to a thousand keys a statement;
//   - a pipeline (pgx's native executor), every point statement in one
//     round trip and one implicit transaction;
//   - point statements in one transaction (SQLite, and PostgreSQL over a
//     borrowed database/sql pool).
//
// Every way sends the distinct keys in ascending byte order, so that two
// batches over the same keys take their row locks in one order and cannot
// deadlock each other, and a key named twice in one write is written once,
// with the last item that names it.

// GetMany reads several keys. The results are in the order of keys, a key
// named twice reported twice.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	op := iqkvs.OpGetMany
	out := dst[:0]
	if err := s.guardCtx(ctx, op); err != nil {
		return out, err
	}
	errs := make([]error, len(keys))
	valid := make([]string, 0, len(keys))
	for i, key := range keys {
		if errs[i] = driverutil.ValidateKey(op, s.spec.Driver, key, s.spec.Limits, true); errs[i] == nil {
			valid = append(valid, key)
		}
	}
	slices.Sort(valid)
	valid = slices.Compact(valid)
	found := &manyFound{keys: valid, vals: make([][]byte, len(valid))}
	var err error
	if len(valid) > 0 {
		err = s.getMany(ctx, op, valid, found)
	}
	given := make([]bool, len(valid))
	for i, key := range keys {
		res := iqkvs.GetResult{Key: key, Err: errs[i]}
		if res.Err == nil {
			switch {
			case err != nil:
				res.Err = err
			default:
				if j, ok := slices.BinarySearch(valid, key); ok && found.vals[j] != nil {
					// A key named twice gets a copy of its own the second time.
					res.Value, res.Found = found.vals[j], true
					if given[j] {
						res.Value = slices.Clip(slices.Clone(res.Value))
						if res.Value == nil {
							res.Value = []byte{}
						}
					}
					given[j] = true
				}
			}
		}
		errs[i] = res.Err
		out = append(out, res)
	}
	return out, driverutil.CollectBatchErrors(errs)
}

// manyFound is what a GetMany found: the value of each of the sorted
// distinct keys it asked for, nil where the key was absent, each copied once
// out of the row into an arena.
type manyFound struct {
	keys []string
	vals [][]byte
	mem  arena
}

// put records a row: a key the batch asked for, and its value.
func (f *manyFound) put(key, value []byte) {
	if i, ok := slices.BinarySearch(f.keys, unsafeutil.String(key)); ok {
		f.vals[i] = f.mem.copy(value)
	}
}

// maxArrayKeys bounds the keys one array statement carries.
const maxArrayKeys = 1000

// getMany reads sorted distinct keys into found.
func (s *Store) getMany(ctx context.Context, op iqkvs.Operation, keys []string, found *manyFound) error {
	if r := s.table.Lookup(StmtGetManyArray); r != nil {
		run := s.read
		if len(keys) > maxArrayKeys {
			run = s.readTx
		}
		return run(ctx, op, func(c Conn, at Instant) error {
			for _, ch := range driverutil.Chunk(len(keys), maxArrayKeys) {
				st, err := c.Stmt(r)
				if err != nil {
					return err
				}
				st.BindBlobs(ParamKeys, keyArray(keys[ch[0]:ch[1]]))
				s.bindClock(st, at)
				if err := readPairs(st, found); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if buckets := s.table.Buckets(StmtGetManyRows); len(buckets) > 0 {
		biggest := buckets[len(buckets)-1].GroupRows()
		run := s.read
		if len(keys) > biggest {
			run = s.readTx
		}
		return run(ctx, op, func(c Conn, at Instant) error {
			for _, ch := range driverutil.Chunk(len(keys), biggest) {
				part := keys[ch[0]:ch[1]]
				r := smallestBucket(buckets, len(part))
				st, err := c.Stmt(r)
				if err != nil {
					return err
				}
				for row := range r.GroupRows() {
					st.BindBlobAt(ParamKey, row, keyBytes(part[min(row, len(part)-1)]))
				}
				s.bindClock(st, at)
				if err := readPairs(st, found); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if s.exec.Traits().Pipelines {
		return s.read(ctx, op, func(c Conn, at Instant) error {
			p := c.(Pipeliner)
			stmts := make([]Stmt, len(keys))
			for i, key := range keys {
				st, err := p.Queue(s.get)
				if err != nil {
					return err
				}
				st.BindBlob(ParamKey, keyBytes(key))
				s.bindClock(st, at)
				stmts[i] = st
			}
			if err := p.Flush(); err != nil {
				return err
			}
			for i, st := range stmts {
				if _, err := one(st, func(st Stmt) { found.put(keyBytes(keys[i]), st.ColumnRaw(0)) }); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return s.readTx(ctx, op, func(c Conn, at Instant) error {
		for _, key := range keys {
			st, err := c.Stmt(s.get)
			if err != nil {
				return err
			}
			st.BindBlob(ParamKey, keyBytes(key))
			s.bindClock(st, at)
			if _, err := one(st, func(st Stmt) { found.put(keyBytes(key), st.ColumnRaw(0)) }); err != nil {
				return err
			}
		}
		return nil
	})
}

// readPairs reads a statement's (key, value) rows into found.
func readPairs(st Stmt, found *manyFound) error {
	if err := st.Query(); err != nil {
		_ = st.Close()
		return err
	}
	for st.Next() {
		found.put(st.ColumnRaw(0), st.ColumnRaw(1))
	}
	err := st.Err()
	if cerr := st.Close(); err == nil {
		err = cerr
	}
	return err
}

// smallestBucket is the rendering with the fewest rows that holds n.
func smallestBucket(buckets []*Rendered, n int) *Rendered {
	for _, r := range buckets {
		if r.GroupRows() >= n {
			return r
		}
	}
	return buckets[len(buckets)-1]
}

// setItem is one distinct key of a write batch.
type setItem struct {
	key   string
	value []byte
	ttlMS int64
}

// SetMany writes several keys in one transaction. An item that fails
// validation is reported by its position and the rest are written; a key
// named twice is written once, with its last item.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	op := iqkvs.OpSetMany
	if err := s.guardCtx(ctx, op); err != nil {
		return err
	}
	errs := make([]error, len(items))
	last := make(map[string]int, len(items))
	for i, it := range items {
		errs[i] = driverutil.ValidateKey(op, s.spec.Driver, it.Key, s.spec.Limits, true)
		if errs[i] == nil {
			errs[i] = s.guardValue(op, it.Value)
		}
		if errs[i] == nil && it.TTL < 0 {
			errs[i] = driverutil.Invalid(op, s.spec.Driver,
				fmt.Errorf("%w: %s: the expiry is %v", iqkvs.ErrInvalidTTL, s.spec.Driver, it.TTL))
		}
		if errs[i] == nil {
			last[it.Key] = i
		}
	}
	batch := distinctItems(items, last)
	if len(batch) > 0 {
		if err := s.setMany(ctx, op, batch); err != nil {
			fill(errs, err)
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// distinctItems is the batch a write sends: for each key named, the last
// item that names it, at the position last records, in ascending key order.
func distinctItems(items []iqkvs.SetItem, last map[string]int) []setItem {
	batch := make([]setItem, 0, len(last))
	for key, i := range last {
		var ms int64
		if items[i].TTL > 0 {
			ms = driverutil.TTLMilliseconds(items[i].TTL)
		}
		batch = append(batch, setItem{key: key, value: items[i].Value, ttlMS: ms})
	}
	slices.SortFunc(batch, func(a, b setItem) int {
		switch {
		case a.key < b.key:
			return -1
		case a.key > b.key:
			return 1
		}
		return 0
	})
	return batch
}

// setMany writes sorted distinct items, in one statement where one
// statement holds them, in one pipeline, and otherwise in one transaction.
func (s *Store) setMany(ctx context.Context, op iqkvs.Operation, batch []setItem) error {
	if s.table.Lookup(StmtSetTTL) == nil {
		for _, it := range batch {
			if it.ttlMS > 0 {
				return driverutil.Unsupported(op, s.spec.Driver)
			}
		}
	}
	run := s.writeTx
	switch buckets := s.table.Buckets(StmtSetManyRows); {
	case len(buckets) > 0:
		if len(exactParts(buckets, len(batch))) == 1 {
			run = s.write
		}
	default:
		if s.exec.Traits().Pipelines {
			run = s.write
		}
	}
	return run(ctx, op, func(c Conn, at Instant) error { return s.setItems(c, at, batch) })
}

// setItems writes sorted distinct items on a connection the caller holds:
// as row-group statements, a pipeline, or point statements.
func (s *Store) setItems(c Conn, at Instant, batch []setItem) error {
	if buckets := s.table.Buckets(StmtSetManyRows); len(buckets) > 0 {
		off := 0
		for _, r := range exactParts(buckets, len(batch)) {
			st, err := c.Stmt(r)
			if err != nil {
				return err
			}
			for row := range r.GroupRows() {
				it := batch[off+row]
				st.BindBlobAt(ParamKey, row, keyBytes(it.key))
				st.BindBlobAt(ParamValue, row, it.value)
				st.BindInt64At(ParamLife, row, s.newLife())
				st.BindInt64At(ParamTTL, row, it.ttlMS)
			}
			off += r.GroupRows()
			s.bindClock(st, at)
			if err := execOnce(st); err != nil {
				return err
			}
		}
		return nil
	}
	ttl := s.table.Lookup(StmtSetTTL)
	pick := func(it setItem) *Rendered {
		if it.ttlMS > 0 {
			return ttl
		}
		return s.set
	}
	if p, ok := c.(Pipeliner); ok && s.exec.Traits().Pipelines {
		stmts := make([]Stmt, 0, len(batch))
		for _, it := range batch {
			st, err := p.Queue(pick(it))
			if err != nil {
				return err
			}
			bindPut(s, st, at, it)
			stmts = append(stmts, st)
		}
		if err := p.Flush(); err != nil {
			return err
		}
		for _, st := range stmts {
			if err := execOnce(st); err != nil {
				return err
			}
		}
		return nil
	}
	for _, it := range batch {
		st, err := c.Stmt(pick(it))
		if err != nil {
			return err
		}
		bindPut(s, st, at, it)
		if err := execOnce(st); err != nil {
			return err
		}
	}
	return nil
}

// bindPut binds Set or SetTTL's parameters for one item.
func bindPut(s *Store, st Stmt, at Instant, it setItem) {
	st.BindBlob(ParamKey, keyBytes(it.key))
	st.BindBlob(ParamValue, it.value)
	st.BindInt64(ParamLife, s.newLife())
	st.BindInt64(ParamTTL, it.ttlMS)
	s.bindClock(st, at)
}

// exactParts splits n rows into renderings whose row counts sum to n
// exactly, largest first, so that no row of a write is padded or repeated.
// The dialect's smallest bucket must be one row.
func exactParts(buckets []*Rendered, n int) []*Rendered {
	var out []*Rendered
	for i := len(buckets) - 1; i >= 0 && n > 0; {
		if rows := buckets[i].GroupRows(); rows <= n {
			out = append(out, buckets[i])
			n -= rows
			continue
		}
		i--
	}
	return out
}

// DeleteMany deletes several keys in one transaction.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	op := iqkvs.OpDeleteMany
	if err := s.guardCtx(ctx, op); err != nil {
		return err
	}
	errs := make([]error, len(keys))
	valid := make([]string, 0, len(keys))
	for i, key := range keys {
		if errs[i] = driverutil.ValidateKey(op, s.spec.Driver, key, s.spec.Limits, true); errs[i] == nil {
			valid = append(valid, key)
		}
	}
	slices.Sort(valid)
	valid = slices.Compact(valid)
	if len(valid) > 0 {
		if err := s.deleteMany(ctx, op, valid); err != nil {
			fill(errs, err)
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// keyArray is keys as the byte strings an array parameter binds.
func keyArray(keys []string) [][]byte {
	out := make([][]byte, len(keys))
	for i, k := range keys {
		out[i] = keyBytes(k)
	}
	return out
}

// deleteMany deletes sorted distinct keys, in one statement where one
// statement holds them and in one transaction where it does not.
func (s *Store) deleteMany(ctx context.Context, op iqkvs.Operation, keys []string) error {
	single := false
	switch {
	case s.table.Lookup(StmtDeleteManyArray) != nil:
		single = len(keys) <= maxArrayKeys
	case len(s.table.Buckets(StmtDeleteManyRows)) > 0:
		buckets := s.table.Buckets(StmtDeleteManyRows)
		single = len(keys) <= buckets[len(buckets)-1].GroupRows()
	case s.exec.Traits().Pipelines:
		single = true
	}
	run := s.writeTx
	if single {
		run = s.write
	}
	return run(ctx, op, func(c Conn, at Instant) error { return s.deleteKeys(c, at, keys) })
}

// deleteKeys deletes sorted distinct keys on a connection the caller holds:
// over arrays of keys, row-group statements, a pipeline, or point
// statements.
func (s *Store) deleteKeys(c Conn, at Instant, keys []string) error {
	if r := s.table.Lookup(StmtDeleteManyArray); r != nil {
		for _, ch := range driverutil.Chunk(len(keys), maxArrayKeys) {
			st, err := c.Stmt(r)
			if err != nil {
				return err
			}
			st.BindBlobs(ParamKeys, keyArray(keys[ch[0]:ch[1]]))
			s.bindClock(st, at)
			if err := execOnce(st); err != nil {
				return err
			}
		}
		return nil
	}
	if buckets := s.table.Buckets(StmtDeleteManyRows); len(buckets) > 0 {
		biggest := buckets[len(buckets)-1].GroupRows()
		for _, ch := range driverutil.Chunk(len(keys), biggest) {
			part := keys[ch[0]:ch[1]]
			r := smallestBucket(buckets, len(part))
			st, err := c.Stmt(r)
			if err != nil {
				return err
			}
			for row := range r.GroupRows() {
				st.BindBlobAt(ParamKey, row, keyBytes(part[min(row, len(part)-1)]))
			}
			s.bindClock(st, at)
			if err := execOnce(st); err != nil {
				return err
			}
		}
		return nil
	}
	if p, ok := c.(Pipeliner); ok && s.exec.Traits().Pipelines {
		stmts := make([]Stmt, 0, len(keys))
		for _, key := range keys {
			st, err := p.Queue(s.del)
			if err != nil {
				return err
			}
			st.BindBlob(ParamKey, keyBytes(key))
			s.bindClock(st, at)
			stmts = append(stmts, st)
		}
		if err := p.Flush(); err != nil {
			return err
		}
		for _, st := range stmts {
			if err := execOnce(st); err != nil {
				return err
			}
		}
		return nil
	}
	for _, key := range keys {
		st, err := c.Stmt(s.del)
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		s.bindClock(st, at)
		if err := execOnce(st); err != nil {
			return err
		}
	}
	return nil
}

// fill sets err on every item that had none.
func fill(errs []error, err error) {
	for i := range errs {
		if errs[i] == nil {
			errs[i] = err
		}
	}
}

// expiresAt is a deadline column as a time, zero for none.
func expiresAt(st Stmt, i int) time.Time {
	if st.ColumnNull(i) {
		return time.Time{}
	}
	return time.UnixMilli(st.ColumnInt64(i))
}

// Atomic batches are the batch paths of batch.go run with every check made
// before any input or output, and as one unit whose locks make the whole
// batch indivisible against every other writer, not only against readers.
//
// A write is SetMany's path, which is already one unit on every engine: one
// statement, one pipeline (one implicit transaction), or one transaction (at
// BEGIN IMMEDIATE on SQLite, READ COMMITTED elsewhere). Every item is an
// upsert, which holds its row, present or newly inserted, until the end, so
// no other writer comes between two of its keys.
//
// A delete holds no row for a key that is absent, so it runs in one
// transaction of TxnSpec.Atomic's mode:
//
//   - SQLite: BEGIN IMMEDIATE, which holds the database's one write lock.
//   - PostgreSQL: READ COMMITTED, first locking every row of its keys
//     (StmtTxnLock), in key order, and then deleting them by a statement
//     whose snapshot is taken after the locks: a row a concurrent writer
//     updated is locked before it is deleted, and a key inserted after the
//     snapshot was inserted after the delete, and survives it, as it would
//     serially.
//   - MySQL and MariaDB: REPEATABLE READ, where a DELETE locks the gap of an
//     absent key as well as a present key's row, so that no key of the
//     batch can be inserted between two of its statements.
//
// A batch is never split into several units, and one larger than
// Tuning.MaxBatchOps items or Tuning.MaxBatchBytes bytes is refused with
// ErrBatchTooLarge before anything is sent.

// AtomicReady reports whether the spec and the engine's statements give the
// atomic batches what they run.
func (s *Store) AtomicReady() bool {
	t := s.spec.Txn
	return t.Atomic != 0 && (!t.AtomicLock || (s.spec.Arrays != ArrayNone && s.Has(StmtTxnLock)))
}

// AtomicSetMany writes every item or none. An invalid item refuses the whole
// batch before anything is sent; a key named twice is written once, with its
// last item.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	const op = iqkvs.OpSetMany
	if err := s.guardCtx(ctx, op); err != nil {
		return err
	}
	if !s.AtomicReady() {
		return driverutil.Unsupported(op, s.spec.Driver)
	}
	if len(items) == 0 {
		return nil
	}
	last := make(map[string]int, len(items))
	var size int64
	for i, it := range items {
		if err := driverutil.ValidateKey(op, s.spec.Driver, it.Key, s.spec.Limits, true); err != nil {
			return err
		}
		if err := s.guardValue(op, it.Value); err != nil {
			return err
		}
		if it.TTL < 0 {
			return driverutil.Invalid(op, s.spec.Driver,
				fmt.Errorf("%w: %s: the expiry is %v", iqkvs.ErrInvalidTTL, s.spec.Driver, it.TTL))
		}
		size += int64(len(it.Key) + len(it.Value))
		last[it.Key] = i
	}
	if err := s.checkAtomicSize(op, len(items), size); err != nil {
		return err
	}
	return s.setMany(ctx, op, distinctItems(items, last))
}

// AtomicDeleteMany removes every key or none. An invalid key refuses the
// whole batch before anything is sent.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	const op = iqkvs.OpDeleteMany
	if err := s.guardCtx(ctx, op); err != nil {
		return err
	}
	if !s.AtomicReady() {
		return driverutil.Unsupported(op, s.spec.Driver)
	}
	if len(keys) == 0 {
		return nil
	}
	var size int64
	for _, key := range keys {
		if err := driverutil.ValidateKey(op, s.spec.Driver, key, s.spec.Limits, true); err != nil {
			return err
		}
		size += int64(len(key))
	}
	if err := s.checkAtomicSize(op, len(keys), size); err != nil {
		return err
	}
	sorted := slices.Compact(slices.Sorted(slices.Values(keys)))
	return s.atomicTx(ctx, op, func(c Conn, at Instant) error {
		if s.spec.Txn.AtomicLock {
			st, err := c.Stmt(s.table.Lookup(StmtTxnLock))
			if err != nil {
				return err
			}
			st.BindBlobs(ParamKeys, keyArray(sorted))
			s.bindClock(st, at)
			if _, err := s.clockRow(st, "txn_lock", 1); err != nil {
				return err
			}
		}
		return s.deleteKeys(c, at, sorted)
	})
}

// checkAtomicSize refuses a batch beyond the store's batch limits: it is one
// transaction and cannot be split into several.
func (s *Store) checkAtomicSize(op iqkvs.Operation, n int, size int64) error {
	switch {
	case s.tuning.MaxBatchOps > 0 && n > s.tuning.MaxBatchOps:
		return driverutil.Invalid(op, s.spec.Driver, fmt.Errorf(
			"%w: %s: an indivisible batch of %d items is more than the store's limit of %d; it is one transaction and is never split",
			iqkvs.ErrBatchTooLarge, s.spec.Driver, n, s.tuning.MaxBatchOps))
	case s.tuning.MaxBatchBytes > 0 && size > s.tuning.MaxBatchBytes:
		return driverutil.Invalid(op, s.spec.Driver, fmt.Errorf(
			"%w: %s: an indivisible batch of %d bytes is more than the store's limit of %d; it is one transaction and is never split",
			iqkvs.ErrBatchTooLarge, s.spec.Driver, size, s.tuning.MaxBatchBytes))
	}
	return nil
}

// atomicTx runs fn inside one transaction in TxnSpec.Atomic's mode: under
// WriteImmediate the write path's own, and otherwise one begun here and
// committed after the caller's context is checked.
func (s *Store) atomicTx(ctx context.Context, op iqkvs.Operation, fn func(c Conn, at Instant) error) error {
	if s.spec.Write == WriteImmediate {
		return s.write(ctx, op, fn)
	}
	return s.write(ctx, op, func(c Conn, at Instant) error {
		if err := c.Begin(s.spec.Txn.Atomic); err != nil {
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
