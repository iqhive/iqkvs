package sqlkv

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// SQLDBOptions configures the database/sql executor.
type SQLDBOptions struct {
	// DB is the pool. Writes and transactions run on it.
	DB *sql.DB
	// Reader is an optional second pool for reads, as the SQLite test arm
	// uses for its readers. Nil means reads use DB.
	Reader *sql.DB
	// Owned says Close closes the pools. A pool lent to the store is the
	// caller's to close: Close then closes only what the executor prepared
	// on it. The store closes its executor at its own Close whatever this
	// says, so this alone decides whether the pool outlives the store.
	Owned bool
	// ReplaySafe says the pool's driver never returns driver.ErrBadConn
	// after a statement was sent, so database/sql's own retry on that error
	// never re-runs a write. It is true of pgx's database/sql driver, which
	// returns ErrBadConn only for a failure it marks safe to retry, and of
	// go-sql-driver/mysql, which returns it only when nothing was written,
	// and is set only for those two, by the pool's driver type. Without it
	// every write and every transaction runs on a pinned *sql.Conn, where
	// database/sql does not retry, and an ErrBadConn after a write was sent
	// is reported as ambiguous instead of being sent again.
	ReplaySafe bool
	// Arrays is how array parameters are bound.
	Arrays ArrayBind
	// TxOptions maps a transaction mode to the options BeginTx takes. Nil
	// selects the default mapping: TxReadSnapshot to a read-only repeatable
	// read, TxReadWrite to read committed, TxSerializable to serializable,
	// TxRepeatableRead to repeatable read and TxImmediate to the driver's
	// default.
	TxOptions func(TxMode) (*sql.TxOptions, error)
	// Lends says the pool's driver hands database/sql byte values that
	// slice its own receive buffer, so that the sql.RawBytes a row is
	// scanned into, and ColumnRaw with them, lend that buffer rather than a
	// copy the driver already made. It is set for go-sql-driver/mysql and
	// for nothing else: pgx's database/sql driver, lib/pq and ncruces'
	// driver copy every value they return, and an executor over them that
	// claimed to lend would publish View for a zero-copy read it does not
	// deliver. It sets Traits().LendsBuffers and changes nothing else.
	Lends bool
	// Prepare chooses the hot set: a statement for which it returns true is
	// prepared once per executor, through the pool, and reused. Nil
	// prepares nothing. It is never consulted for a pgx database/sql pool,
	// whose driver caches statements itself.
	Prepare func(*Rendered) bool
	// PrepareRefused reports an error that is the server's refusal to
	// prepare a statement for want of room, MySQL's 1461
	// (max_prepared_stmt_count). Unless TextPrepares is set, such a
	// statement is marked unprepared for this executor and runs with its
	// text instead: the refused preparation never ran it, so running it is
	// its first execution and not a retry. Under TextPrepares the refusal is
	// the run's definite failure. Nil treats every preparation failure as
	// the statement's failure.
	//
	// An error it recognises is reported as not sent wherever it arises,
	// hot set or not, so it must recognise only an error the server raises
	// at PREPARE, before anything runs: 1461 is, and a routine that prepared
	// inside its body after writing would not be.
	PrepareRefused func(error) bool
	// TextPrepares says the pool's driver prepares a statement with
	// arguments even when it is run with its text, so there is no
	// unprepared path to fall back to. go-sql-driver with
	// interpolateParams off returns driver.ErrSkip for such a statement,
	// and database/sql prepares it on the connection, runs it and closes
	// it: after a refused preparation, running the text sends a second
	// PREPARE, which a server out of room refuses again. Under it a refused
	// preparation (PrepareRefused) is the run's failure, definite and
	// worth retrying later, and the statement stays in the hot set, to be
	// prepared by a later run once the server has room. MySQL's owned
	// connector, whose interpolateParams is forced off, sets it, and so
	// does a borrowed pool whose setting cannot be read.
	TextPrepares bool
}

// NewSQLDB returns the executor over a database/sql pool.
//
// Rows are scanned into sql.RawBytes, which database/sql fills with the
// driver's own bytes, reusing them from row to row: ColumnBlob appends one
// copy, ColumnRaw lends the bytes until the next Next or Close, and
// ColumnInt64 parses them without allocating.
//
// A statement in the hot set (SQLDBOptions.Prepare) is prepared once with
// DB.PrepareContext, which database/sql then prepares on each connection
// that runs it, and run as a *sql.Stmt on the pool and through
// Tx.StmtContext inside a transaction. Only a run on the pool prepares it,
// because preparing through the pool takes a second connection that a
// transaction holding its own may wait for forever; inside a transaction a
// statement no run on the pool has prepared yet runs with its text. On a
// pinned connection, the write
// path of a pool that is not replay-safe, it runs unprepared: a *sql.Stmt
// on the pool would let database/sql replay a write after ErrBadConn, which
// pinning exists to prevent. Every other statement runs with its text, which
// pgx's driver caches itself. Close closes every prepared statement, whether
// or not the executor owns the pool, and never waits for one in use:
// database/sql's Stmt.Close waits for any statement running on a connection
// the statement was prepared on, so the statements are closed when no
// operation holds a connection, by Close or by the last Release after it.
func NewSQLDB(o SQLDBOptions) (Executor, error) {
	if o.DB == nil {
		return nil, fmt.Errorf("%w: sqlkv: the database/sql executor has no pool", iqkvs.ErrInvalidArgument)
	}
	switch o.Arrays {
	case ArrayNone, ArrayNative, ArrayTextLiteral:
	default:
		return nil, fmt.Errorf("%w: sqlkv: unknown array binding %d", iqkvs.ErrInvalidArgument, o.Arrays)
	}
	return &sqldb{o: o}, nil
}

// sqldb is the database/sql executor.
type sqldb struct {
	o      SQLDBOptions
	closed atomic.Bool

	// hot holds the hot set's entries by rendering: a *hotStmt for every
	// statement Prepare has been asked about, a member or not.
	hot sync.Map
	// busy counts the connections handed out and not yet released.
	busy atomic.Int64
	// stmtsClosed says the hot set's statements have been closed.
	stmtsClosed atomic.Bool

	// now and off cache the boxed value of the clock parameters, so that
	// binding the clock allocates once per millisecond rather than on every
	// statement. An int64 above 255 escapes to the heap when it is boxed,
	// and every statement binds the clock. It lives on the executor because
	// the restriction on mutable package state forbids package-level state.
	now, off atomic.Pointer[boxed]
}

// boxed is an integer and its interface value.
type boxed struct {
	v   int64
	box any
}

// box returns v as an interface value, reusing the cached one when it is
// the same.
func box(cache *atomic.Pointer[boxed], v int64) any {
	if b := cache.Load(); b != nil && b.v == v {
		return b.box
	}
	b := &boxed{v: v, box: v}
	cache.Store(b)
	return b.box
}

// Acquire returns a connection. A read runs on the pool, where a replayed
// read is harmless. A write on a pool that is not replay-safe pins one
// connection for the whole operation.
func (x *sqldb) Acquire(ctx context.Context, role Role) (Conn, error) {
	if x.closed.Load() {
		return nil, &ExecError{Phase: PhaseAcquire, NotSent: true, Err: iqkvs.ErrClosed}
	}
	if err := ctx.Err(); err != nil {
		return nil, &ExecError{Phase: PhaseAcquire, NotSent: true, Err: err}
	}
	c := &sqlConn{x: x, role: role, ctx: ctx}
	if role == RoleWrite && !x.o.ReplaySafe {
		if err := c.pin(); err != nil {
			return nil, err
		}
	}
	x.busy.Add(1)
	return c, nil
}

// Traits reports what the executor does: it lends the driver's buffer when
// the options say the driver's bytes are its own buffer, it prepares when it
// has a hot set, and it never pipelines.
func (x *sqldb) Traits() Traits {
	return Traits{LendsBuffers: x.o.Lends, Prepares: x.o.Prepare != nil}
}

// OpenConnections reports the open connections of the pools.
func (x *sqldb) OpenConnections() int {
	n := x.o.DB.Stats().OpenConnections
	if x.o.Reader != nil && x.o.Reader != x.o.DB {
		n += x.o.Reader.Stats().OpenConnections
	}
	return n
}

// Close closes every prepared statement, now if no operation holds a
// connection and otherwise at the last Release, and then the pools when the
// store owns them. database/sql closes idle connections at once and busy
// ones when they are returned, and does not wait for them; nor does this.
func (x *sqldb) Close() error {
	if !x.closed.CompareAndSwap(false, true) {
		return nil
	}
	var err error
	if x.busy.Load() == 0 {
		err = x.closeStatements()
	}
	if !x.o.Owned {
		return err
	}
	err = errors.Join(err, x.o.DB.Close())
	if x.o.Reader != nil && x.o.Reader != x.o.DB {
		err = errors.Join(err, x.o.Reader.Close())
	}
	return err
}

// closeStatements closes the hot set's statements, once, after Close and
// when no operation holds a connection, so that database/sql's Stmt.Close
// finds none of the executor's connections running a statement. A statement
// some run still holds, which a run that raced Close can, is closed by that
// run's end.
func (x *sqldb) closeStatements() error {
	if !x.stmtsClosed.CompareAndSwap(false, true) {
		return nil
	}
	var err error
	x.hot.Range(func(_, v any) bool {
		if h, ok := v.(*hotStmt); ok {
			err = errors.Join(err, h.close())
		}
		return true
	})
	return err
}

// hotStmt is one statement's place in the hot set: whether it is a member,
// its prepared statement once there is one, and who is running it.
type hotStmt struct {
	member bool

	// mu guards the fields below. It is held only to read or change them,
	// never across a preparation, which waits for a pool connection.
	mu sync.Mutex
	// stmt is the prepared statement, nil until the first use prepares it
	// and again once it is closed.
	stmt *sql.Stmt
	// preparing is closed when the preparation in flight ends, and is nil
	// when none is: a run that finds one waits for it, or for its own
	// context, rather than preparing a second time.
	preparing chan struct{}
	// refused says the server refused to prepare it: it runs unprepared
	// for the rest of the executor's life, and Close closes what was
	// prepared.
	refused bool
	// closing says the hot set is being closed: nothing new is prepared,
	// and a run still holding the statement closes it.
	closing bool
	// users counts the runs in progress.
	users int
}

// hotFor returns the hot-set entry of a rendering, or nil when it is not in
// the hot set. Prepare is asked once per rendering.
func (x *sqldb) hotFor(r *Rendered) *hotStmt {
	if x.o.Prepare == nil {
		return nil
	}
	v, ok := x.hot.Load(r)
	if !ok {
		v, _ = x.hot.LoadOrStore(r, &hotStmt{member: x.o.Prepare(r)})
	}
	h, _ := v.(*hotStmt)
	if h == nil || !h.member {
		return nil
	}
	return h
}

// use returns the prepared statement to run, preparing it on first use, and
// counts the run in; the caller calls done when the run has returned. It
// returns nil, and counts nothing, when the statement is to run unprepared
// this time: the executor is closed, the server refused to prepare it, as it
// refuses now when this first preparation is refused, on a pool whose text
// runs unprepared (SQLDBOptions.TextPrepares unset), or the run is inside a
// transaction and the statement is not prepared yet. Any other failure to
// prepare, a refusal under TextPrepares included, is the statement's failure,
// and nothing was run.
//
// The statement is prepared through the pool, with DB.PrepareContext, which
// takes a connection of its own. Only a run that holds none may wait for
// one: a run inside a transaction holds the transaction's connection, and
// preparing through the pool from there waits for a second connection, until
// its deadline on a pool of one, and forever when every connection is held by
// a transaction doing the same. So a transaction never prepares: it runs the
// statement with its text until a run on the pool has prepared it, and
// through Tx.StmtContext after. And no lock is held while a connection is
// awaited: one run on the pool prepares, and the others wait for it, each
// under its own context, and prepare in its place if it fails.
func (h *hotStmt) use(ctx context.Context, x *sqldb, text string, inTxn bool) (*sql.Stmt, error) {
	for {
		h.mu.Lock()
		switch {
		case h.refused || h.closing || x.closed.Load():
			h.mu.Unlock()
			return nil, nil
		case h.stmt != nil:
			h.users++
			st := h.stmt
			h.mu.Unlock()
			return st, nil
		case inTxn:
			h.mu.Unlock()
			return nil, nil
		case h.preparing != nil:
			wait := h.preparing
			h.mu.Unlock()
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return nil, &ExecError{Phase: PhaseStatement, NotSent: true, Err: ctx.Err()}
			}
		}
		ready := make(chan struct{})
		h.preparing = ready
		h.mu.Unlock()

		st, err := x.o.DB.PrepareContext(ctx, text)

		h.mu.Lock()
		h.preparing = nil
		close(ready)
		switch {
		case err != nil && x.fallsBack(err):
			h.refused = true
			h.mu.Unlock()
			return nil, nil
		case err != nil:
			h.mu.Unlock()
			return nil, &ExecError{Phase: PhaseStatement, NotSent: true, Err: err}
		case h.closing || x.closed.Load():
			// Closed while it was being prepared: nothing will close it
			// later, so it is closed here, and this run uses its text.
			h.mu.Unlock()
			_ = st.Close()
			return nil, nil
		}
		h.stmt = st
		h.users++
		h.mu.Unlock()
		return st, nil
	}
}

// refuse marks the statement unprepared after the server refused to prepare
// it on another connection, which database/sql does inside a run.
func (h *hotStmt) refuse() {
	h.mu.Lock()
	h.refused = true
	h.mu.Unlock()
}

// done counts a run out, and closes the statement when the hot set was
// closed while this run held it.
func (h *hotStmt) done() {
	h.mu.Lock()
	h.users--
	var st *sql.Stmt
	if h.users == 0 && h.closing {
		st, h.stmt = h.stmt, nil
	}
	h.mu.Unlock()
	if st != nil {
		_ = st.Close()
	}
}

// close marks the statement closing and closes it if nobody is running it.
func (h *hotStmt) close() error {
	h.mu.Lock()
	h.closing = true
	var st *sql.Stmt
	if h.users == 0 {
		st, h.stmt = h.stmt, nil
	}
	h.mu.Unlock()
	if st == nil {
		return nil
	}
	return st.Close()
}

// refused reports the server's refusal to prepare a statement.
func (x *sqldb) refused(err error) bool {
	return x.o.PrepareRefused != nil && x.o.PrepareRefused(err)
}

// fallsBack reports a refusal to prepare after which the statement runs with
// its text: one the server raised, on a pool whose text runs unprepared.
func (x *sqldb) fallsBack(err error) bool { return !x.o.TextPrepares && x.refused(err) }

// txOptions maps a mode to BeginTx's options.
func (x *sqldb) txOptions(mode TxMode) (*sql.TxOptions, error) {
	if x.o.TxOptions != nil {
		return x.o.TxOptions(mode)
	}
	switch mode {
	case TxReadSnapshot:
		return &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true}, nil
	case TxReadWrite:
		return &sql.TxOptions{Isolation: sql.LevelReadCommitted}, nil
	case TxSerializable:
		return &sql.TxOptions{Isolation: sql.LevelSerializable}, nil
	case TxRepeatableRead:
		return &sql.TxOptions{Isolation: sql.LevelRepeatableRead}, nil
	case TxImmediate:
		return nil, nil
	default:
		return nil, fmt.Errorf("%w: sqlkv: unknown transaction mode %d", iqkvs.ErrInvalidArgument, mode)
	}
}

// statementError is the ExecError for a statement that failed. It was not
// sent when the driver says the failure is safe to retry, which is what
// pgx's errors say for a connection that failed before writing; on a
// replay-safe pool, when database/sql returned ErrBadConn, which such a
// driver, pgx's or go-sql-driver, returns for nothing else; and when the
// server refused to prepare the statement (PrepareRefused), which it does
// before running anything. The last arises on a statement run with its
// text, too: go-sql-driver with interpolateParams off refuses to run text
// with arguments, and database/sql prepares it on the connection instead.
func (x *sqldb) statementError(err error, inTxn bool) error {
	notSent := safeToRetry(err) || (x.o.ReplaySafe && errors.Is(err, driver.ErrBadConn)) || x.refused(err)
	return &ExecError{Phase: PhaseStatement, NotSent: notSent, InTxn: inTxn, Err: err}
}

// safeToRetry reports whether an error says of itself that the request was
// not sent, by the method pgconn's errors carry. It is duck-typed so that the
// root module needs no import of pgx.
func safeToRetry(err error) bool {
	var s interface{ SafeToRetry() bool }
	return errors.As(err, &s) && s.SafeToRetry()
}

// sqlConn is one operation's view of the pool: the pool itself for reads and
// replay-safe writes, or one pinned connection.
type sqlConn struct {
	x      *sqldb
	role   Role
	ctx    context.Context
	pinned *sql.Conn
	tx     *sql.Tx
	// released says Release has run.
	released bool
}

// pin takes one connection from the pool for the rest of the operation.
func (c *sqlConn) pin() error {
	if c.pinned != nil {
		return nil
	}
	conn, err := c.pool().Conn(c.ctx)
	if err != nil {
		return &ExecError{Phase: PhaseAcquire, NotSent: true, Err: err}
	}
	c.pinned = conn
	return nil
}

// pool is the pool this connection's statements run on.
func (c *sqlConn) pool() *sql.DB {
	if c.role == RoleRead && c.x.o.Reader != nil {
		return c.x.o.Reader
	}
	return c.x.o.DB
}

// SetContext sets the context of the statements that follow.
func (c *sqlConn) SetContext(ctx context.Context) { c.ctx = ctx }

// Begin opens a transaction on a pinned connection.
//
// The connection is taken under the caller's context, so waiting for one
// honours it. The transaction itself is begun under a context that is never
// cancelled, because database/sql rolls a transaction back when its context
// ends and pgx sends COMMIT under it: a cancellation arriving during COMMIT
// would make a commit's outcome unknown for no better reason than timing.
// The core checks the caller's context before it commits instead, and every
// statement inside the transaction still runs under the caller's context.
func (c *sqlConn) Begin(mode TxMode) error {
	if c.tx != nil {
		return &ExecError{
			Phase: PhaseBegin, NotSent: true,
			Err: fmt.Errorf("%w: sqlkv: a transaction is already open", iqkvs.ErrInvalidArgument),
		}
	}
	opts, err := c.x.txOptions(mode)
	if err != nil {
		return &ExecError{Phase: PhaseBegin, NotSent: true, Err: err}
	}
	if err := c.pin(); err != nil {
		return err
	}
	tx, err := c.pinned.BeginTx(context.WithoutCancel(c.ctx), opts)
	if err != nil {
		return &ExecError{Phase: PhaseBegin, NotSent: true, Err: err}
	}
	c.tx = tx
	return nil
}

// Commit commits the open transaction.
//
// A commit database/sql reports as already rolled back was never sent; any
// other failure was, and the core decides from its class whether the commit
// may have taken effect.
func (c *sqlConn) Commit() error {
	tx := c.tx
	if tx == nil {
		return &ExecError{
			Phase: PhaseCommit, NotSent: true,
			Err: fmt.Errorf("%w: sqlkv: no transaction is open", iqkvs.ErrInvalidArgument),
		}
	}
	c.tx = nil
	if err := tx.Commit(); err != nil {
		notSent := errors.Is(err, sql.ErrTxDone) || safeToRetry(err)
		return &ExecError{Phase: PhaseCommit, NotSent: notSent, Err: err}
	}
	return nil
}

// Rollback rolls the open transaction back.
func (c *sqlConn) Rollback() error {
	tx := c.tx
	if tx == nil {
		return nil
	}
	c.tx = nil
	if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		return &ExecError{Phase: PhaseRollback, Err: err}
	}
	return nil
}

// InTxn reports whether a transaction is open.
func (c *sqlConn) InTxn() bool { return c.tx != nil }

// Stmt returns the statement. Nothing is sent: a statement in the hot set is
// prepared when it first runs.
func (c *sqlConn) Stmt(r *Rendered) (Stmt, error) {
	if r == nil {
		return nil, &ExecError{Phase: PhaseStatement, NotSent: true, Err: iqkvs.ErrUnsupported}
	}
	return &sqlStmt{c: c, r: r, args: make([]any, r.NumParams())}, nil
}

// Release returns the pinned connection, if there is one. A transaction
// still open is rolled back first. A connection whose last error was
// database/sql's ErrBadConn or the caller's context is discarded rather than
// pooled: it may be in the middle of a statement nobody is reading. The last
// Release after Close closes the hot set's statements.
func (c *sqlConn) Release(err error) {
	if c.released {
		return
	}
	c.released = true
	defer func() {
		if c.x.busy.Add(-1) == 0 && c.x.closed.Load() {
			_ = c.x.closeStatements()
		}
	}()
	if c.tx != nil {
		_ = c.tx.Rollback()
		c.tx = nil
	}
	if c.pinned == nil {
		return
	}
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		_ = c.pinned.Raw(func(any) error { return driver.ErrBadConn })
	}
	_ = c.pinned.Close()
	c.pinned = nil
}

// sqlStmt is one run of a statement over database/sql. Its argument buffer
// is sized by the rendering, allocated once and rebound; its row is scanned
// into sql.RawBytes reused from row to row.
type sqlStmt struct {
	c    *sqlConn
	r    *Rendered
	args []any
	err  error

	rows *sql.Rows
	// res is the last Exec's result, for LastInsertID.
	res sql.Result
	// txStmt is the hot statement bound to the open transaction, closed
	// with the statement.
	txStmt *sql.Stmt
	// raw is the current row, as database/sql lends it; dest points at
	// each element, for Scan.
	raw    []sql.RawBytes
	dest   []any
	rowErr error
}

// emptyBlob is what nil binds as: a zero-length value that is not NULL. It
// is a function rather than a variable for the restriction on mutable package state; []byte{} does not
// allocate.
func emptyBlob() []byte { return []byte{} }

// set stores an argument at every placeholder of the parameter: one under
// the numbered styles, one per appearance under positional placeholders. A
// parameter the statement does not use is ignored.
func (s *sqlStmt) set(p Param, v any) {
	for _, pos := range s.r.Occurrences(p) {
		s.args[pos-1] = v
	}
}

// BindBlob binds bytes; nil binds empty.
func (s *sqlStmt) BindBlob(p Param, b []byte) {
	if b == nil {
		b = emptyBlob()
	}
	s.set(p, b)
}

// BindInt64 binds an integer, boxing the clock parameters through the
// executor's cache.
func (s *sqlStmt) BindInt64(p Param, v int64) {
	switch p {
	case ParamNow:
		s.set(p, box(&s.c.x.now, v))
	case ParamOff:
		s.set(p, box(&s.c.x.off, v))
	default:
		s.set(p, v)
	}
}

// BindNull binds NULL.
func (s *sqlStmt) BindNull(p Param) { s.set(p, nil) }

// setAt stores an argument at a parameter's placeholders in one row.
func (s *sqlStmt) setAt(p Param, row int, v any) {
	for _, pos := range s.r.Positions(p, row) {
		s.args[pos-1] = v
	}
}

// BindBlobAt binds bytes in one row; nil binds empty.
func (s *sqlStmt) BindBlobAt(p Param, row int, b []byte) {
	if b == nil {
		b = emptyBlob()
	}
	s.setAt(p, row, b)
}

// BindInt64At binds an integer in one row.
func (s *sqlStmt) BindInt64At(p Param, row int, v int64) { s.setAt(p, row, v) }

// BindNullAt binds NULL in one row.
func (s *sqlStmt) BindNullAt(p Param, row int) { s.setAt(p, row, nil) }

// BindBlobs binds an array of byte strings.
func (s *sqlStmt) BindBlobs(p Param, bs [][]byte) {
	switch s.c.x.o.Arrays {
	case ArrayNative:
		s.set(p, nonNilBlobs(bs))
	case ArrayTextLiteral:
		s.set(p, ArrayLiteral(bs))
	case ArrayNone:
		s.unsupported(p)
	default:
		s.unsupported(p)
	}
}

// BindInt64s binds an array of integers.
func (s *sqlStmt) BindInt64s(p Param, vs []int64) {
	switch s.c.x.o.Arrays {
	case ArrayNative:
		if vs == nil {
			vs = []int64{}
		}
		s.set(p, vs)
	case ArrayTextLiteral:
		s.set(p, Int64ArrayLiteral(vs))
	case ArrayNone:
		s.unsupported(p)
	default:
		s.unsupported(p)
	}
}

// unsupported holds the refusal of an array for the next run.
func (s *sqlStmt) unsupported(p Param) {
	if s.err == nil && len(s.r.Occurrences(p)) > 0 {
		s.err = &ExecError{Phase: PhaseStatement, NotSent: true, Err: iqkvs.ErrUnsupported}
	}
}

// nonNilBlobs returns the slice with every nil element replaced by an empty
// one, copying it only when one is nil, so that a nil element binds as an
// empty value rather than as NULL.
func nonNilBlobs(bs [][]byte) [][]byte {
	if bs == nil {
		return [][]byte{}
	}
	for i, b := range bs {
		if b == nil {
			out := make([][]byte, len(bs))
			copy(out, bs)
			for j := i; j < len(out); j++ {
				if out[j] == nil {
					out[j] = emptyBlob()
				}
			}
			return out
		}
	}
	return bs
}

// Exec runs a statement that returns no rows.
func (s *sqlStmt) Exec() (int64, error) {
	if s.err != nil {
		return 0, s.err
	}
	res, _, err := s.run(false)
	if err != nil {
		return 0, err
	}
	s.res = res
	n, err := res.RowsAffected()
	if err != nil {
		return 0, &ExecError{Phase: PhaseStatement, InTxn: s.c.tx != nil, Err: err}
	}
	return n, nil
}

// LastInsertID returns the LAST_INSERT_ID the driver reported for the last
// Exec, when it reports one.
func (s *sqlStmt) LastInsertID() (int64, bool) {
	if s.res == nil {
		return 0, false
	}
	id, err := s.res.LastInsertId()
	return id, err == nil
}

// Query runs a statement that returns rows.
func (s *sqlStmt) Query() error {
	if s.err != nil {
		return s.err
	}
	_, rows, err := s.run(true)
	if err != nil {
		return err
	}
	s.rows = rows
	return nil
}

// run sends the statement: prepared when it is in the hot set and the
// connection allows it, with its text otherwise.
func (s *sqlStmt) run(query bool) (sql.Result, *sql.Rows, error) {
	c := s.c
	h := c.x.hotFor(s.r)
	switch {
	case c.tx != nil:
		if h != nil {
			if res, rows, ran, err := s.runInTx(h, query); ran {
				return res, rows, err
			}
		}
		return s.wrap(execOrQuery(c.ctx, c.tx, query, s.r.Text, s.args))
	case c.pinned != nil:
		return s.wrap(execOrQuery(c.ctx, c.pinned, query, s.r.Text, s.args))
	default:
		pool := c.pool()
		if h != nil && pool == c.x.o.DB {
			if res, rows, ran, err := s.runPrepared(h, query); ran {
				return res, rows, err
			}
		}
		return s.wrap(execOrQuery(c.ctx, pool, query, s.r.Text, s.args))
	}
}

// runPrepared runs a hot statement on the pool. ran is false when it is to
// run with its text instead: the executor is closed, or the server refused
// to prepare it, here or on the connection database/sql chose, in which case
// the refused statement never ran.
func (s *sqlStmt) runPrepared(h *hotStmt, query bool) (res sql.Result, rows *sql.Rows, ran bool, err error) {
	c := s.c
	st, err := h.use(c.ctx, c.x, s.r.Text, false)
	if err != nil {
		return nil, nil, true, err
	}
	if st == nil {
		return nil, nil, false, nil
	}
	res, rows, err = execOrQuery(c.ctx, prepared{st}, query, "", s.args)
	h.done()
	if err != nil && c.x.fallsBack(err) {
		h.refuse()
		return nil, nil, false, nil
	}
	res, rows, err = s.wrap(res, rows, err)
	return res, rows, true, err
}

// runInTx runs a hot statement inside the open transaction, through
// Tx.StmtContext, which reuses the statement where it is already prepared
// on the transaction's connection and prepares it there otherwise. ran is
// false when it is to run with its text instead: as runPrepared's, or because
// no run on the pool has prepared it yet, which a transaction never does
// itself (hotStmt.use).
func (s *sqlStmt) runInTx(h *hotStmt, query bool) (res sql.Result, rows *sql.Rows, ran bool, err error) {
	c := s.c
	st, err := h.use(c.ctx, c.x, s.r.Text, true)
	if err != nil {
		return nil, nil, true, err
	}
	if st == nil {
		return nil, nil, false, nil
	}
	ts := c.tx.StmtContext(c.ctx, st)
	res, rows, err = execOrQuery(c.ctx, prepared{ts}, query, "", s.args)
	h.done()
	if err != nil && c.x.fallsBack(err) {
		_ = ts.Close()
		h.refuse()
		return nil, nil, false, nil
	}
	switch {
	case rows != nil:
		s.txStmt = ts
	default:
		_ = ts.Close()
	}
	res, rows, err = s.wrap(res, rows, err)
	return res, rows, true, err
}

// wrap turns a run's error into the statement's ExecError.
func (s *sqlStmt) wrap(res sql.Result, rows *sql.Rows, err error) (sql.Result, *sql.Rows, error) {
	if err != nil {
		return nil, nil, s.c.x.statementError(err, s.c.tx != nil)
	}
	return res, rows, nil
}

// runner is what a statement runs on: the pool, a pinned connection, a
// transaction or a prepared statement.
type runner interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// prepared adapts a prepared statement to runner; the text is its own.
type prepared struct{ st *sql.Stmt }

// ExecContext runs the prepared statement.
func (p prepared) ExecContext(ctx context.Context, _ string, args ...any) (sql.Result, error) {
	return p.st.ExecContext(ctx, args...)
}

// QueryContext runs the prepared statement.
func (p prepared) QueryContext(ctx context.Context, _ string, args ...any) (*sql.Rows, error) {
	return p.st.QueryContext(ctx, args...)
}

// execOrQuery runs a statement for its effect or for its rows.
func execOrQuery(ctx context.Context, r runner, query bool, text string, args []any) (sql.Result, *sql.Rows, error) {
	if query {
		rows, err := r.QueryContext(ctx, text, args...)
		return nil, rows, err
	}
	res, err := r.ExecContext(ctx, text, args...)
	return res, nil, err
}

// Next advances to the next row and scans it into the statement's
// sql.RawBytes, which lend the driver's bytes until the next Next or Close.
// Once a column of the row has failed to read, it reports no more rows, and
// Err says why.
func (s *sqlStmt) Next() bool {
	if s.rows == nil || s.rowErr != nil {
		return false
	}
	if !s.rows.Next() {
		if err := s.rows.Err(); err != nil {
			s.rowErr = &ExecError{Phase: PhaseStatement, InTxn: s.c.tx != nil, Err: err}
		}
		return false
	}
	if s.dest == nil {
		cols, err := s.rows.Columns()
		if err != nil {
			s.rowErr = &ExecError{Phase: PhaseStatement, InTxn: s.c.tx != nil, Err: err}
			return false
		}
		s.raw = make([]sql.RawBytes, len(cols))
		s.dest = make([]any, len(cols))
		for i := range s.raw {
			s.dest[i] = &s.raw[i]
		}
	}
	if err := s.rows.Scan(s.dest...); err != nil {
		s.rowErr = &ExecError{Phase: PhaseStatement, InTxn: s.c.tx != nil, Err: err}
		return false
	}
	return true
}

// ColumnBlob appends a copy of a column's bytes to dst: the one copy a read
// that keeps its value makes.
func (s *sqlStmt) ColumnBlob(i int, dst []byte) []byte {
	if i < 0 || i >= len(s.raw) {
		return dst
	}
	return append(dst, s.raw[i]...)
}

// ColumnRaw lends a column's bytes, valid until the next Next or Close.
// They are the driver's own buffer when SQLDBOptions.Lends says so, and a
// copy the driver made otherwise.
func (s *sqlStmt) ColumnRaw(i int) []byte {
	if i < 0 || i >= len(s.raw) {
		return nil
	}
	return s.raw[i]
}

// ColumnInt64 returns a column as an integer. database/sql renders whatever
// the driver delivered into bytes, a text protocol's digits as they came and
// a binary integer as its decimal digits, and they are parsed strictly as a
// decimal integer without allocating. NULL reads as 0, as on the native
// executors; a caller that can meet one asks ColumnNull first.
//
// Anything else is not an integer, and is not read as one: bytes that do not
// parse, a fraction, a bool. The row fails instead: ColumnInt64 returns 0,
// Next returns false and Err reports an [*ExecError] that is
// [iqkvs.ErrCorrupt], because a column this store wrote as an integer came
// back as something else, and a life, ver or exp read as 0 would be a
// version token, a write counter or a deadline nobody wrote.
func (s *sqlStmt) ColumnInt64(i int) int64 {
	if i < 0 || i >= len(s.raw) || s.raw[i] == nil {
		return 0
	}
	n, ok := parseDecimal(s.raw[i])
	if !ok {
		s.malformed(i, len(s.raw[i]))
		return 0
	}
	return n
}

// malformed fails the row over a column that is not an integer, keeping the
// first failure.
func (s *sqlStmt) malformed(i, size int) {
	if s.rowErr == nil {
		s.rowErr = &ExecError{
			Phase: PhaseStatement, InTxn: s.c.tx != nil,
			Err: &notIntegerError{stmt: s.r.Name, col: i, size: size},
		}
	}
}

// notIntegerError is a column read as an integer that held something else.
// Its text names the statement, the column and the value's length, never
// the value: whatever the column held may be data.
type notIntegerError struct {
	stmt string
	col  int
	size int
}

// Error describes where the value was and how long it was.
func (e *notIntegerError) Error() string {
	return "sqlkv: statement " + strconv.Quote(e.stmt) + ": column " + strconv.Itoa(e.col) +
		" should hold a decimal integer and holds " + strconv.Itoa(e.size) + " bytes that are not one"
}

// Is makes the error iqkvs.ErrCorrupt, which the core reports as KindCorrupt.
func (e *notIntegerError) Is(target error) bool { return target == iqkvs.ErrCorrupt }

// parseDecimal parses a decimal integer as strconv.ParseInt(s, 10, 64) does,
// accepting exactly what it accepts (an optional sign, then one or more
// digits, within the int64 range), without turning bytes into a string, so
// that reading a text protocol's integer allocates nothing.
func parseDecimal[T ~string | ~[]byte](s T) (int64, bool) {
	if len(s) == 0 {
		return 0, false
	}
	neg := false
	switch s[0] {
	case '+':
		s = s[1:]
	case '-':
		neg = true
		s = s[1:]
	}
	if len(s) == 0 {
		return 0, false
	}
	// limit is the magnitude of math.MinInt64; a positive value must stay
	// below it.
	const limit = uint64(1) << 63
	var u uint64
	for i := range len(s) {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if u > (limit-d)/10 {
			return 0, false
		}
		u = u*10 + d
	}
	if neg {
		return int64(-u), true //nolint:gosec // G115: u <= 1<<63, and -(1<<63) is math.MinInt64
	}
	if u == limit {
		return 0, false
	}
	return int64(u), true
}

// ColumnNull reports whether a column is NULL: database/sql scans a NULL into
// a nil sql.RawBytes and an empty value into an empty one.
func (s *sqlStmt) ColumnNull(i int) bool { return i < 0 || i >= len(s.raw) || s.raw[i] == nil }

// Err reports why Next returned false.
func (s *sqlStmt) Err() error { return s.rowErr }

// Close releases the rows, and with them what the row lent, and the hot
// statement bound to the transaction.
func (s *sqlStmt) Close() error {
	var err error
	if s.rows != nil {
		err = s.rows.Close()
		s.rows = nil
	}
	if s.txStmt != nil {
		_ = s.txStmt.Close()
		s.txStmt = nil
	}
	if err != nil {
		return &ExecError{Phase: PhaseStatement, InTxn: s.c.tx != nil, Err: err}
	}
	return nil
}

// ArrayLiteral renders byte strings as PostgreSQL's text form of a bytea
// array, {"\\x0102","\\x"}, for a driver with no array support of its own. A
// nil element is an empty value, never NULL, as it is for a single value.
func ArrayLiteral(bs [][]byte) driver.Valuer { return byteaArray(bs) }

// byteaArray is ArrayLiteral's value.
type byteaArray [][]byte

// Value renders the literal.
func (a byteaArray) Value() (driver.Value, error) {
	var b strings.Builder
	n := 2
	for _, e := range a {
		n += 6 + 2*len(e)
	}
	b.Grow(n)
	b.WriteByte('{')
	for i, e := range a {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`"\\x`)
		b.WriteString(hex.EncodeToString(e))
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String(), nil
}

// Int64ArrayLiteral renders integers as PostgreSQL's text form of an int8
// array, {1,-2,3}.
func Int64ArrayLiteral(vs []int64) driver.Valuer { return int8Array(vs) }

// int8Array is Int64ArrayLiteral's value.
type int8Array []int64

// Value renders the literal.
func (a int8Array) Value() (driver.Value, error) {
	b := make([]byte, 0, 2+len(a)*8)
	b = append(b, '{')
	for i, v := range a {
		if i > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendInt(b, v, 10)
	}
	b = append(b, '}')
	return string(b), nil
}

// Role is what a connection is acquired for.
type Role uint8

// The roles.
const (
	// RoleRead is a read: it may run on any connection, and on an engine
	// with separate readers it runs on one of them.
	RoleRead Role = iota + 1
	// RoleWrite is a write or a transaction: on SQLite the one writer, and
	// on a database/sql pool that may replay a statement, a pinned
	// connection.
	RoleWrite
)

// TxMode is how a transaction begins.
type TxMode uint8

// The transaction modes.
const (
	// TxImmediate is SQLite's BEGIN IMMEDIATE, on the writer.
	TxImmediate TxMode = iota + 1
	// TxReadSnapshot is a read-only snapshot: SQLite's BEGIN on a reader,
	// a REPEATABLE READ READ ONLY transaction on PostgreSQL and on MySQL.
	TxReadSnapshot
	// TxReadWrite is READ COMMITTED, read-write, on PostgreSQL and on
	// MySQL, where the locking read-modify-write paths and the reaper run
	// in it: it takes no gap locks.
	TxReadWrite
	// TxSerializable is PostgreSQL's SERIALIZABLE.
	TxSerializable
	// TxRepeatableRead is REPEATABLE READ, read-write: MySQL's Txn, whose
	// reads lock what they read.
	TxRepeatableRead
)

// String names the mode.
func (m TxMode) String() string {
	switch m {
	case TxImmediate:
		return "immediate"
	case TxReadSnapshot:
		return "read snapshot"
	case TxReadWrite:
		return "read write"
	case TxSerializable:
		return "serializable"
	case TxRepeatableRead:
		return "repeatable read"
	default:
		return "txmode(" + strconv.Itoa(int(m)) + ")"
	}
}

// Traits are what an executor's connections do beyond what every executor
// must. The core reads them and never the executor's concrete type: a
// capability that needs a trait the executor lacks is withdrawn, and a path
// that a trait speeds up has a plain path with the same semantics.
type Traits struct {
	// LendsBuffers says ColumnRaw returns the client library's own receive
	// buffer, valid until the next Next or Close while the connection is
	// held, rather than a copy: SQLite's native API, pgx's native
	// connection, and go-sql-driver through sql.RawBytes. View is offered
	// only on an executor that lends; on one that has already copied,
	// lending the copy would save nothing and the capability is withdrawn.
	LendsBuffers bool
	// Pipelines says every Conn the executor returns implements
	// [Pipeliner].
	Pipelines bool
	// Prepares says statements are prepared, on the server or in the
	// engine, and reused rather than parsed on every run: for diagnostics
	// and for the retry audit, which counts preparations apart from
	// executions.
	Prepares bool
}

type Executor interface {
	// Traits says what the executor's connections do beyond the minimum.
	// It is fixed for the executor's life.
	Traits() Traits
	// Acquire returns a connection for the role, honouring ctx while it
	// waits. An error means nothing was sent; it is an [*ExecError] with
	// PhaseAcquire and NotSent set.
	Acquire(ctx context.Context, role Role) (Conn, error)
	// OpenConnections reports how many connections the executor holds, or
	// -1 when it cannot know.
	OpenConnections() int
	// Close closes idle connections now and busy ones as they are released.
	// It never waits for a busy connection, and later Acquires fail.
	Close() error
}

// Conn is one connection, held by one goroutine from Acquire to Release.
//
// Every method that fails returns an [*ExecError] saying in which phase it
// failed and whether anything was sent, because the core cannot tell a
// write that was refused from one that may have been applied any other way.
type Conn interface {
	// SetContext sets what interrupts the statements that follow. On the
	// native executor it allocates nothing.
	SetContext(ctx context.Context)
	// Begin opens a transaction.
	Begin(mode TxMode) error
	// Commit commits. It runs uninterruptible: the core checks the caller's
	// context first, so a cancellation before COMMIT is a definite failure
	// and one during it cannot leave the outcome unknown for that reason
	// alone.
	Commit() error
	// Rollback rolls back, uninterruptible and ignoring a closed store. The
	// core calls it only when InTxn reports an open transaction.
	Rollback() error
	// InTxn reports whether a transaction is open. On SQLite it asks the
	// engine, because a statement that fails inside a transaction may have
	// rolled it back already.
	InTxn() bool
	// Stmt returns the statement on this connection, prepared on first use
	// and cached where the executor prepares at all. A cache is keyed by
	// the rendering or its text, never by the identifier alone: the
	// renderings of a row-group statement, one per row bucket, share one.
	Stmt(r *Rendered) (Stmt, error)
	// Release returns the connection. err is the operation's outcome: a
	// connection that failed in a way that may have damaged it, or that is
	// still inside a transaction after the rollback, is discarded rather
	// than pooled, and so is every connection once the executor is closed.
	Release(err error)
}

// Stmt is a statement bound to a connection.
//
// Binding a parameter the statement does not use does nothing, so the core
// can bind the clock parameters of both strategies without asking which the
// engine's text has. A parameter a run leaves unbound is NULL, on every
// executor: a statement an executor keeps from run to run carries nothing of
// its previous run's bindings. A bind that fails is held and returned by the
// next Exec or Query.
type Stmt interface {
	// BindBlob binds bytes. nil binds an empty value, never NULL: an empty
	// value is a value, and a NULL in a NOT NULL column is an error the
	// caller did nothing to deserve.
	BindBlob(p Param, b []byte)
	// BindInt64 binds an integer.
	BindInt64(p Param, v int64)
	// BindNull binds NULL.
	BindNull(p Param)
	// BindBlobAt binds bytes to a parameter in one row of the statement's
	// row group, as BindBlob does for the whole statement: nil binds empty.
	// The Bind methods without a row bind every placeholder a parameter
	// has, outside the group and in every row; these bind one row's, which
	// is how a multi-row statement carries a value per row. For a statement
	// without a row group, row 0 is the whole statement and any other row
	// binds nothing.
	BindBlobAt(p Param, row int, b []byte)
	// BindInt64At binds an integer in one row, as BindBlobAt does bytes.
	BindInt64At(p Param, row int, v int64)
	// BindNullAt binds NULL in one row.
	BindNullAt(p Param, row int)
	// BindBlobs binds an array of byte strings, in the encoding the
	// executor's ArrayBind names; a nil element binds empty. An executor
	// with no arrays holds ErrUnsupported for the next Exec or Query.
	BindBlobs(p Param, bs [][]byte)
	// BindInt64s binds an array of integers.
	BindInt64s(p Param, vs []int64)
	// Exec runs a statement that returns no rows and reports how many rows
	// it changed.
	Exec() (affected int64, err error)
	// Query runs a statement that returns rows.
	Query() error
	// Next advances to the next row and reports whether there is one. After
	// it returns false, Err says whether the rows ended or failed.
	Next() bool
	// ColumnBlob appends a copy of a column's bytes to dst.
	ColumnBlob(i int, dst []byte) []byte
	// ColumnRaw returns a column's bytes, valid until the next Next or
	// Close: the client's own buffer on an executor that lends, and a copy
	// otherwise. View lends them to its callback; the scans and batch reads
	// copy them once, into the page's arena.
	ColumnRaw(i int) []byte
	// ColumnInt64 returns a column as an integer.
	ColumnInt64(i int) int64
	// ColumnNull reports whether a column is NULL.
	ColumnNull(i int) bool
	// Err reports why Next returned false, nil when the rows simply ended.
	Err() error
	// Close resets the statement now: its rows are released, its locks and
	// its snapshot with them. Callers defer it immediately after Query or
	// Exec, because a statement left open holds a snapshot that makes reads
	// stale and stops the WAL from being reset.
	Close() error
}

// InsertIDer is an optional capability of a [Stmt]: the LAST_INSERT_ID the
// server reported for the statement's last Exec, which is how MySQL returns
// a value from an INSERT ... ON DUPLICATE KEY UPDATE that calls
// LAST_INSERT_ID(expr). A Stmt that lacks it, or a statement that set none,
// withdraws StmtIncrementInsertID.
type InsertIDer interface {
	// LastInsertID returns the value, or ok false when the run reported
	// none.
	LastInsertID() (id int64, ok bool)
}

// Pipeliner is an optional capability of a [Conn], present on every Conn of
// an executor whose Traits say Pipelines. It sends several statements in one
// round trip, for statements that do not depend on each other's results.
//
// Statements queued on it are sent together at Flush and run in order on
// this connection. Inside an open transaction they run in it; outside one
// they run in one implicit transaction, so either all of them are applied or
// none is. A queued statement is bound as any other; Exec and Query on it
// send nothing, and after Flush they report what the statement returned, its
// rows read through Next and the Column methods and released by Close. A
// failure, whether Flush or a statement reports it, classifies by the same
// rules as if the statements had been sent one by one inside a transaction:
// a statement's failure leaves nothing applied unless a COMMIT follows, and
// only a COMMIT, or the implicit transaction's end, can be ambiguous.
//
// Nothing in the core needs a pipeline: every path that uses one has a plain
// path, a loop inside an explicit transaction, whose semantics are the same,
// and the fake driver tests the plain path.
type Pipeliner interface {
	// Queue adds a statement to the pipeline and returns it for binding.
	Queue(r *Rendered) (Stmt, error)
	// Flush sends every queued statement and reads every result. It
	// returns the first failure, an [*ExecError]; the statements after a
	// failed one are not run.
	Flush() error
}

// Phase is where in an operation an error arose.
type Phase uint8

// The phases.
const (
	// PhaseAcquire is getting a connection. Nothing was sent.
	PhaseAcquire Phase = iota + 1
	// PhaseBegin is opening a transaction. No data was written.
	PhaseBegin
	// PhaseStatement is preparing, binding, running or reading a
	// statement.
	PhaseStatement
	// PhaseCommit is the commit, including the core's own check of the
	// caller's context just before it.
	PhaseCommit
	// PhaseRollback is a rollback.
	PhaseRollback
)

// String names the phase.
func (p Phase) String() string {
	switch p {
	case PhaseAcquire:
		return "acquire"
	case PhaseBegin:
		return "begin"
	case PhaseStatement:
		return "statement"
	case PhaseCommit:
		return "commit"
	case PhaseRollback:
		return "rollback"
	default:
		return "phase(" + strconv.Itoa(int(p)) + ")"
	}
}

// ExecError is an executor's error, saying where it arose and what is known
// about whether anything reached the engine.
type ExecError struct {
	// Phase is where the error arose.
	Phase Phase
	// NotSent says the engine certainly received nothing: an Acquire
	// error, a bind error, a statement the engine could not prepare, or a
	// driver error that says it is safe to retry.
	NotSent bool
	// InTxn says the statement ran inside an open transaction, so its
	// failure leaves nothing applied unless a COMMIT follows.
	InTxn bool
	// Panic says the engine panicked and the executor recovered: ncruces'
	// out-of-memory panic, classed as capacity. The connection is
	// discarded.
	Panic bool
	// Err is the engine's error.
	Err error
}

// Error describes the phase and the engine's error.
func (e *ExecError) Error() string {
	if e.Err == nil {
		return "sqlkv: " + e.Phase.String() + " failed"
	}
	return "sqlkv: " + e.Phase.String() + ": " + e.Err.Error()
}

// Unwrap returns the engine's error.
func (e *ExecError) Unwrap() error { return e.Err }

// TLS verification and fallback must agree across client libraries.
// The shared ladder gives each sslmode a verification policy and minimum
// acceptable transport, preventing a pool from silently falling below it.

// SSLMode is libpq's sslmode, which both drivers take, as Config.SSLMode and
// as the connection string's sslmode.
type SSLMode uint8

// The modes. The zero value is prefer, the default.
const (
	// SSLPrefer tries verified TLS, then unverified TLS when the server's
	// certificate cannot be verified, then plaintext when the server offers
	// no TLS. Each step down is reported.
	SSLPrefer SSLMode = iota
	// SSLRequire demands TLS. Verification is attempted and its result
	// reported; a certificate that cannot be verified still connects.
	SSLRequire
	// SSLVerifyCA demands TLS and a certificate chain to a trusted root.
	// The host name is not checked. Nothing steps down.
	SSLVerifyCA
	// SSLVerifyFull demands TLS, a chain to a trusted root and a
	// certificate for the host. Nothing steps down. It is the setting for
	// an untrusted network.
	SSLVerifyFull
	// SSLDisable connects in plaintext, to any host.
	SSLDisable
)

// String returns the mode as sslmode writes it.
func (m SSLMode) String() string {
	switch m {
	case SSLPrefer:
		return "prefer"
	case SSLRequire:
		return "require"
	case SSLVerifyCA:
		return "verify-ca"
	case SSLVerifyFull:
		return "verify-full"
	case SSLDisable:
		return "disable"
	default:
		return "sslmode(" + strconv.Itoa(int(m)) + ")"
	}
}

// Verifies reports whether the mode demands verification: verify-ca and
// verify-full.
func (m SSLMode) Verifies() bool { return m == SSLVerifyCA || m == SSLVerifyFull }

// TriesTLS reports whether the mode dials TLS first: every mode but disable.
func (m SSLMode) TriesTLS() bool { return m != SSLDisable }

// ParseSSLMode reads an sslmode value. The empty string is prefer. libpq's
// allow, which tries plaintext first, is refused with the value to use
// instead: prefer tries TLS first and plaintext only when the server offers
// no TLS.
func ParseSSLMode(s string) (SSLMode, error) {
	switch s {
	case "", "prefer":
		return SSLPrefer, nil
	case "require":
		return SSLRequire, nil
	case "verify-ca":
		return SSLVerifyCA, nil
	case "verify-full":
		return SSLVerifyFull, nil
	case "disable":
		return SSLDisable, nil
	case "allow":
		return 0, fmt.Errorf("%w: sslmode=allow is refused: it tries plaintext before TLS; "+
			"use sslmode=prefer, which tries TLS first and plaintext only when the server offers no TLS",
			iqkvs.ErrInvalidArgument)
	default:
		return 0, fmt.Errorf("%w: sslmode=%q is not one of prefer, require, verify-ca, verify-full or disable",
			iqkvs.ErrInvalidArgument, s)
	}
}

// TransportMode is the transport a store reached.
type TransportMode uint8

// The transport modes. The zero value is none: nothing was reached.
const (
	// TransportTLSVerified is TLS whose certificate chain verified, and
	// whose host name did unless the mode was verify-ca.
	TransportTLSVerified TransportMode = iota + 1
	// TransportTLSUnverified is TLS whose certificate could not be verified:
	// encrypted, not authenticated.
	TransportTLSUnverified
	// TransportPlaintext is no TLS.
	TransportPlaintext
	// TransportBorrowed is a pool the caller made: its transport is the
	// caller's, and the driver dialled nothing.
	TransportBorrowed
)

// String returns the mode's name, as the descriptor Note and the lifecycle
// log write it.
func (m TransportMode) String() string {
	switch m {
	case TransportTLSVerified:
		return "tls-verified"
	case TransportTLSUnverified:
		return "tls-unverified"
	case TransportPlaintext:
		return "plaintext"
	case TransportBorrowed:
		return "borrowed"
	default:
		return "none"
	}
}

// rank orders the modes a pool dials by what they protect.
func (m TransportMode) rank() int {
	switch m {
	case TransportTLSVerified:
		return 3
	case TransportTLSUnverified:
		return 2
	case TransportPlaintext:
		return 1
	default:
		return 0
	}
}

// Transport is what a store's connections reached at Open: the mode, the
// sslmode it was reached under and why it is not better.
type Transport struct {
	// Mode is the transport reached.
	Mode TransportMode
	// SSLMode is the sslmode it was reached under.
	SSLMode SSLMode
	// Reason says why: what verified, why verification failed, or why the
	// connection is plaintext. It holds no credential.
	Reason string
	// Socket is a connection over a unix socket: plaintext, because a socket
	// carries no TLS and crosses no network, so it is not a step down.
	Socket bool
}

// SocketTransport is the transport of a store whose host is a unix socket.
func SocketTransport(mode SSLMode) Transport {
	return Transport{Mode: TransportPlaintext, SSLMode: mode, Reason: "unix socket", Socket: true}
}

// SteppedDown reports whether the transport is below the best the mode
// asks for: unverified TLS, or plaintext under any mode but disable, except
// over a unix socket, which has nothing better. A driver logs each step down
// at Open.
func (t Transport) SteppedDown() bool {
	switch t.Mode {
	case TransportTLSUnverified:
		return true
	case TransportPlaintext:
		return t.SSLMode != SSLDisable && !t.Socket
	default:
		return false
	}
}

// Note is the descriptor's note on the transport: the mode, the reason and,
// for anything a network attacker can defeat, the setting that prevents it.
func (t Transport) Note() string {
	under := " under sslmode=" + t.SSLMode.String()
	reason := ""
	if t.Reason != "" {
		reason = " (" + t.Reason + ")"
	}
	switch t.Mode {
	case TransportTLSVerified:
		return "transport: tls-verified" + under + reason + ": every connection of the pool verifies the server's " +
			"certificate, and one that cannot fails rather than stepping down. sslmode=verify-full also refuses " +
			"to step down at Open, which an untrusted network calls for."
	case TransportTLSUnverified:
		return "transport: tls-unverified" + under + reason + ": the connection is encrypted but the server is " +
			"not authenticated, so an active attacker on the network can impersonate it. On an untrusted " +
			"network use sslmode=verify-full, with the root CA in Config.TLS for a private CA."
	case TransportPlaintext:
		if t.Socket {
			return "transport: plaintext" + under + reason + ": a unix socket on the server's own machine, which " +
				"crosses no network and carries no TLS; the socket's file permissions decide who reaches it."
		}
		return "transport: plaintext" + under + reason + ": nothing is encrypted or authenticated. On an " +
			"untrusted network use sslmode=verify-full."
	case TransportBorrowed:
		return "transport: borrowed: the pool is the caller's, and so is its TLS; the driver dialled nothing."
	default:
		return "transport: none"
	}
}

// FloorAllows reports whether a later connection that reached got may join
// a pool whose Open reached floor. A pool never falls below its floor: a
// connection that reaches less fails instead. Plaintext is a floor
// everything meets; a borrowed pool's transport is the caller's.
func FloorAllows(floor, got TransportMode) bool {
	switch floor {
	case TransportBorrowed:
		return true
	case TransportTLSVerified, TransportTLSUnverified, TransportPlaintext:
		return got.rank() >= floor.rank()
	default:
		return false
	}
}

// Outcome is how a dial that tried TLS ended.
type Outcome uint8

// The outcomes.
const (
	// OutcomeTLS is a completed handshake.
	OutcomeTLS Outcome = iota + 1
	// OutcomeNoTLSOffered is the server's own answer that it offers no TLS:
	// PostgreSQL's 'N' to SSLRequest, or a MySQL handshake without
	// CLIENT_SSL. It is the one outcome that can lead to plaintext.
	OutcomeNoTLSOffered
	// OutcomeFailed is anything else: a handshake that failed, a
	// verification that a verify mode enforced, a reset, a timeout, a
	// network error.
	OutcomeFailed
)

// TransportError is a transport the sslmode refuses, or a later connection
// that does not reach the floor Open reached: KindInvalid and never worth
// retrying, as an authentication failure is. It names the sslmode, what went
// wrong and what would connect, and never a credential.
type TransportError struct {
	// SSLMode is the mode that refused, or the one Open reached the floor
	// under.
	SSLMode SSLMode
	// Floor is the floor a later connection did not reach; zero for a
	// refusal at Open.
	Floor TransportMode
	// Reason is what went wrong.
	Reason string
	// Hint is what would connect.
	Hint string
	// Err is the verification or dial error, when there is one.
	Err error
}

// Error describes the refusal.
func (e *TransportError) Error() string {
	var s string
	switch {
	case e.Floor != 0:
		s = "sqlkv: a new connection fell below the " + e.Floor.String() + " floor this store reached at Open under sslmode=" +
			e.SSLMode.String() + ": " + e.Reason
	default:
		s = "sqlkv: sslmode=" + e.SSLMode.String() + " refused the connection: " + e.Reason
	}
	if e.Hint != "" {
		s += "; " + e.Hint
	}
	return s
}

// Unwrap returns the verification or dial error.
func (e *TransportError) Unwrap() error { return e.Err }

// Decide is the ladder: given the sslmode and how the TLS attempt ended,
// with the verification's result for a completed handshake, it returns the
// transport reached, whether the driver dials again in plaintext, or the
// refusal.
//
// The only plaintext outcomes are prefer with a server that offers no TLS,
// for which retryPlaintext is true, and disable, which dials nothing else.
// For a failed attempt, reason describes the failure. A refusal's reason
// reaches the caller's error text, so a driver passes a description it
// wrote, never a server's message or anything holding a credential.
func Decide(mode SSLMode, o Outcome, verified bool, reason string) (Transport, bool, error) {
	t := Transport{SSLMode: mode}
	if mode == SSLDisable {
		t.Mode, t.Reason = TransportPlaintext, "sslmode=disable"
		return t, false, nil
	}
	switch o {
	case OutcomeTLS:
		switch {
		case verified:
			t.Mode, t.Reason = TransportTLSVerified, reason
			if t.Reason == "" {
				t.Reason = "certificate chain and host name verified"
			}
			return t, false, nil
		case mode.Verifies():
			return t, false, &TransportError{
				SSLMode: mode, Reason: orUnverified(reason),
				Hint: "add the server's root CA to Config.TLS (RootCAFile or RootCAPEM), or use sslmode=require " +
					"to accept a server that is not authenticated",
			}
		default:
			t.Mode, t.Reason = TransportTLSUnverified, orUnverified(reason)
			return t, false, nil
		}
	case OutcomeNoTLSOffered:
		if mode == SSLPrefer {
			t.Mode, t.Reason = TransportPlaintext, "server offers no TLS"
			return t, true, nil
		}
		return t, false, &TransportError{
			SSLMode: mode, Reason: "the server offers no TLS",
			Hint: "enable TLS on the server; sslmode=prefer or disable would connect in plaintext",
		}
	case OutcomeFailed:
		if reason == "" {
			reason = "the connection failed"
		}
		return t, false, &TransportError{
			SSLMode: mode, Reason: reason,
			Hint: "no sslmode steps down to plaintext on a failure; only a server that offers no TLS is " +
				"reached in plaintext, under sslmode=prefer",
		}
	default:
		return t, false, &TransportError{SSLMode: mode, Reason: "no outcome to decide on"}
	}
}

// orUnverified is a verification failure's reason, or the general one.
func orUnverified(reason string) string {
	if reason == "" {
		return "certificate could not be verified"
	}
	return reason
}

// Verifier checks a server's certificate the way the sslmode asks: the
// chain against the configured roots, or the system's, and the host name
// unless the mode is verify-ca.
type Verifier struct {
	roots      *x509.CertPool
	serverName string
	mode       SSLMode
	now        func() time.Time
	// floor is the transport Open reached, for a verifier of the pool's
	// later connections (NewFloorVerifier); zero at Open.
	floor Transport
}

// NewVerifier returns the verifier for a connection. base supplies the
// roots (RootCAs; nil is the system's), the server name (ServerName; empty
// takes host, without a port) and the clock (Time). base itself is never
// changed.
func NewVerifier(base *tls.Config, host string, mode SSLMode) *Verifier {
	v := &Verifier{mode: mode, now: time.Now, serverName: ServerName(base, host)}
	if base != nil {
		v.roots = base.RootCAs
		if base.Time != nil {
			v.now = base.Time
		}
	}
	return v
}

// ServerName is the name a connection to host verifies and sends: base's
// ServerName when it has one, else host without its port.
func ServerName(base *tls.Config, host string) string {
	if base != nil && base.ServerName != "" {
		return base.ServerName
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		return h
	}
	return host
}

// NewFloorVerifier returns the verifier of a pool's later connections at a
// tls-verified floor: it checks what Open's handshake verified, the chain
// and, unless Open's sslmode was verify-ca, the host name, and fails the
// handshake when that does not hold, whatever the sslmode, because a pool
// never falls below its floor. Its refusal names the floor and the sslmode
// Open reached it under.
func NewFloorVerifier(base *tls.Config, host string, floor Transport) *Verifier {
	mode := SSLVerifyFull
	if floor.SSLMode == SSLVerifyCA {
		mode = SSLVerifyCA
	}
	v := NewVerifier(base, host, mode)
	v.floor = floor
	return v
}

// Check verifies a completed handshake's certificate. It reports whether
// the certificate verified and why or why not, and returns an error only
// when the mode demands verification and it failed: that error, returned
// from tls.Config.VerifyConnection, fails the handshake. Under prefer and
// require it records and never fails, so one handshake decides between
// verified and unverified TLS.
func (v *Verifier) Check(cs tls.ConnectionState) (verified bool, reason string, err error) {
	verified, reason, cause := v.check(cs)
	if verified || !v.mode.Verifies() {
		return verified, reason, nil
	}
	if v.floor.Mode != 0 {
		return false, reason, &TransportError{
			SSLMode: v.floor.SSLMode, Floor: v.floor.Mode, Reason: reason, Err: cause,
			Hint: "a pool never steps down after Open; restore the server's certificate, or reopen the store " +
				"to negotiate again",
		}
	}
	return false, reason, &TransportError{
		SSLMode: v.mode, Reason: reason, Err: cause,
		Hint: "add the server's root CA to Config.TLS (RootCAFile or RootCAPEM), or use sslmode=require " +
			"to accept a server that is not authenticated",
	}
}

// check is Check without the mode's verdict.
func (v *Verifier) check(cs tls.ConnectionState) (bool, string, error) {
	if len(cs.PeerCertificates) == 0 {
		return false, "the server presented no certificate", errors.New("no peer certificate")
	}
	leaf := cs.PeerCertificates[0]
	intermediates := x509.NewCertPool()
	for _, c := range cs.PeerCertificates[1:] {
		intermediates.AddCert(c)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots:         v.roots,
		Intermediates: intermediates,
		CurrentTime:   v.now(),
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		return false, verifyReason(err), err
	}
	if v.mode == SSLVerifyCA {
		return true, "host name not checked (verify-ca)", nil
	}
	if err := leaf.VerifyHostname(v.serverName); err != nil {
		return false, "certificate not valid for host " + v.serverName, err
	}
	return true, "certificate chain and host name verified", nil
}

// verifyReason names a chain verification failure without its detail.
func verifyReason(err error) string {
	if errors.As(err, new(x509.UnknownAuthorityError)) {
		return "certificate signed by an unknown authority"
	}
	var invalid x509.CertificateInvalidError
	if errors.As(err, &invalid) && invalid.Reason == x509.Expired {
		return "certificate expired or not yet valid"
	}
	return "certificate could not be verified"
}

// VerifyConnection returns a tls.Config.VerifyConnection that runs Check and
// hands its result to record, for a dial with the client library's own
// verification turned off (InsecureSkipVerify). It fails the handshake
// exactly when Check does.
func (v *Verifier) VerifyConnection(record func(verified bool, reason string)) func(tls.ConnectionState) error {
	return func(cs tls.ConnectionState) error {
		verified, reason, err := v.Check(cs)
		if record != nil {
			record(verified, reason)
		}
		return err
	}
}

// FloorTLS returns the TLS configuration every later connection of a pool
// dials with, given the transport Open reached and base, the configuration
// Open's handshake started from (roots, client certificate, server name and
// minimum version, from Config.TLS). base itself is never changed.
//
//   - At tls-verified the handshake must verify as Open's did: the chain to
//     the configured or system roots and, unless Open's sslmode was
//     verify-ca, the host name. The client library's own verification is
//     off and a floor verifier (NewFloorVerifier) fails the handshake
//     instead, because Go's ordinary verification checks the host name
//     whatever the sslmode, and would refuse every later connection of a
//     store Open reached under verify-ca with a certificate for another
//     name.
//   - At tls-unverified it is TLS without verification. Whether a
//     connection reached TLS at all is the driver's to check, with
//     FloorAllows.
//   - At plaintext, and for a borrowed pool, it is nil: no TLS.
func FloorTLS(base *tls.Config, host string, floor Transport) *tls.Config {
	switch floor.Mode {
	case TransportTLSVerified, TransportTLSUnverified:
	default:
		return nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if base != nil {
		cfg = base.Clone()
	}
	cfg.ServerName = ServerName(base, host)
	// The library verifies nothing: at tls-verified the floor verifier
	// below verifies what Open verified, and at tls-unverified nothing is,
	// as at Open.
	cfg.InsecureSkipVerify = true
	cfg.VerifyConnection = nil
	if floor.Mode == TransportTLSVerified {
		cfg.VerifyConnection = NewFloorVerifier(base, host, floor).VerifyConnection(nil)
	}
	return cfg
}

// EngineError is an engine's error as an iqkvs error carries it: the class
// and the engine's code, never the engine's message.
//
// PostgreSQL's DETAIL quotes the key of a unique violation and the
// text of a value it could not read, and error text travels into logs. The
// engine's own error stays reachable through Unwrap, so errors.As still
// finds a *pgconn.PgError or a *sqlite3.Error for a caller who wants it.
type EngineError struct {
	// Engine is the engine that reported it.
	Engine Engine
	// Class is what the core made of it.
	Class Class
	// Code is the engine's code: a SQLSTATE, or a SQLite extended result
	// code.
	Code string
	// Constraint is the constraint the engine named, if any.
	Constraint string
	// Detail is text the core wrote itself, never the engine's message: a
	// transport refusal's sslmode, reason and what would connect.
	Detail string
	// Err is the engine's error.
	Err error
}

// Error prints the engine, the class, the code, the constraint and the
// core's own detail, as in "postgres: unique violation (23505) on kv_pkey".
// It never prints the engine's message.
func (e *EngineError) Error() string {
	s := e.Engine.String() + ": " + e.Class.String()
	if e.Code != "" {
		s += " (" + e.Code + ")"
	}
	if e.Constraint != "" {
		s += " on " + e.Constraint
	}
	if e.Detail != "" {
		s += ": " + e.Detail
	}
	return s
}

// Unwrap returns the engine's own error.
func (e *EngineError) Unwrap() error { return e.Err }

// causeError carries a sentinel a caller tests for with errors.Is, and the
// cause that produced it, and prints both.
type causeError struct {
	sentinel error
	cause    error
}

// Error prints the sentinel and then the cause.
func (e *causeError) Error() string {
	switch {
	case e.sentinel == nil:
		return e.cause.Error()
	case e.cause == nil:
		return e.sentinel.Error()
	default:
		return e.sentinel.Error() + ": " + e.cause.Error()
	}
}

// Unwrap returns both, so that errors.Is finds the sentinel and errors.As
// finds the engine's error.
func (e *causeError) Unwrap() []error {
	switch {
	case e.sentinel == nil:
		return []error{e.cause}
	case e.cause == nil:
		return []error{e.sentinel}
	default:
		return []error{e.sentinel, e.cause}
	}
}

// wrapError turns what an executor returned into the error a caller sees,
// while preserving context identity and uncertain write outcomes:
//
//  1. An error that is already an *iqkvs.OpError is the core's own and
//     passes through.
//  2. A store closed under the operation, which the engine reports as an
//     interrupt or as a lock wait cut short, is ErrClosed.
//  3. An error caused by the caller's context is KindTimeout and wraps
//     ctx.Err(), so errors.Is(err, context.Canceled) holds; whether the
//     write may have been applied follows rule 5.
//  4. Everything else takes its class's kind, retry class and sentinel.
//  5. Ambiguous is decided by [ambiguous] from the class, the phase, the
//     write strategy and what the executor knows about sending.
func wrapError(ctx context.Context, spec *Spec, op iqkvs.Operation, write, closed bool, err error) error {
	if err == nil {
		return nil
	}
	if errors.As(err, new(*iqkvs.OpError)) {
		return err
	}

	phase, sent, inTxn, panicked := PhaseStatement, true, false, false
	var xe *ExecError
	if errors.As(err, &xe) {
		phase, sent, inTxn, panicked = xe.Phase, !xe.NotSent, xe.InTxn, xe.Panic
	}
	class, detail := ClassCapacity, ""
	if !panicked {
		var te *TransportError
		switch {
		case errors.As(err, &te):
			// A transport the sslmode refused, or a later connection below
			// the pool's floor, is an authentication failure whatever the
			// engine makes of the error around it: the client library
			// wraps it in its own connect error, which the engine's
			// classifier may class as unavailable and worth retrying, and
			// it never is. Its text, which names the sslmode, why and what
			// would connect, and holds no credential, is the caller's.
			class, detail = ClassAuth, te.Error()
		case driverutil.HandshakeFailed(err):
			// A TLS exchange one end refused, on a connection the pool
			// dialled after Open, is a refusal whatever the engine makes of
			// the error around it: the client library hands crypto/tls's
			// alert up inside its own connect error, which the engine's
			// classifier may class as unavailable and worth a backoff, and
			// the same configuration is refused the same way however long a
			// caller waits.
			class = ClassHandshake
		default:
			if class = spec.Classify(err); class == ClassUnknown && errors.Is(err, iqkvs.ErrCorrupt) {
				// A row the core itself found malformed, such as an integer
				// column that held something else, is corrupt whatever the
				// engine says.
				class = ClassCorrupt
			}
		}
	}

	if closed && (class == ClassInterrupted || class == ClassLockTimeout || errors.Is(err, iqkvs.ErrClosed)) {
		return driverutil.Closed(op, spec.Driver)
	}

	if cause := contextCause(ctx, err, class); cause != nil {
		amb := ambiguous(spec.Write, ClassUnknown, phase, write, sent, inTxn)
		retry := iqkvs.RetryBackoff
		switch {
		case amb:
			retry = iqkvs.RetryUnsafe
		case errors.Is(cause, context.Canceled):
			retry = iqkvs.RetryNever
		}
		var engine error
		if class != ClassUnknown {
			engine = engineError(spec, class, detail, err)
		}
		return &iqkvs.OpError{
			Operation: op, Driver: spec.Driver, Kind: iqkvs.KindTimeout, Retry: retry, Ambiguous: amb,
			Err: &causeError{sentinel: cause, cause: engine},
		}
	}

	kind, retry, sentinel := class.meaning()
	amb := ambiguous(spec.Write, class, phase, write, sent, inTxn)
	if amb {
		retry = iqkvs.RetryUnsafe
	}
	return &iqkvs.OpError{
		Operation: op, Driver: spec.Driver, Kind: kind, Retry: retry, Ambiguous: amb,
		Err: &causeError{sentinel: sentinel, cause: engineError(spec, class, detail, err)},
	}
}

// OpenError turns an engine error met while a store is being opened into the
// caller's error, by the rules every operation's follows. Open writes nothing
// a caller asked for, so nothing it reports is ambiguous.
func OpenError(ctx context.Context, spec *Spec, err error) error {
	return wrapError(ctx, spec, iqkvs.OpOpen, false, false, err)
}

// engineError builds the EngineError for an error, asking the engine for its
// code and constraint.
func engineError(spec *Spec, class Class, detail string, err error) *EngineError {
	e := &EngineError{Engine: spec.Engine, Class: class, Code: spec.Code(err), Detail: detail, Err: err}
	if spec.Constraint != nil {
		e.Constraint = spec.Constraint(err)
	}
	return e
}

// contextCause returns the context error behind err, or nil when the
// caller's context had nothing to do with it.
//
// It is the context's when the error says so itself, and when the context
// has ended and the engine reports what an ended context produces: SQLite's
// interrupt, a connection the client library closed under the statement, or
// an error nobody recognises. A class only a refusing server produces keeps
// its meaning even if the context ended meanwhile, because the server's
// answer is the more precise one.
func contextCause(ctx context.Context, err error, class Class) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}
	if ctx == nil {
		return nil
	}
	cerr := ctx.Err()
	if cerr == nil {
		return nil
	}
	switch class {
	case ClassInterrupted, ClassUnavailable, ClassIO, ClassUnknown:
		return cerr
	default:
		return nil
	}
}
