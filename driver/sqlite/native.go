package sqlite

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/ncruces/go-sqlite3"
	"sync"
	"sync/atomic"
	"time"
)

// The statements every connection prepares once and keeps, so that a write's
// BEGIN and COMMIT are not parsed again on every call. ncruces' Conn.Begin
// and Txn.End are never used: both panic when the statement fails.
const (
	sqlBegin          = "BEGIN"
	sqlBeginImmediate = "BEGIN IMMEDIATE"
	sqlCommit         = "COMMIT"
	sqlRollback       = "ROLLBACK"
)

// nativeConfig is what the native executor needs to open a connection.
type nativeConfig struct {
	// uri is the database's URI, with mode=rw and modeof.
	uri string
	// memory says the database is an in-memory one, whose journal mode
	// reads back as memory rather than wal.
	memory bool
	// maxMemory is each connection's memory.
	maxMemory int64
	// busyTimeout bounds a wait for SQLite's write lock.
	busyTimeout time.Duration
	// maxReaders bounds the reader connections.
	maxReaders int
	// recycleBytes closes a connection that handled a larger value.
	recycleBytes int64
}

// nativeExec is the executor over ncruces' own API: one writer connection
// behind a semaphore, and up to maxReaders reader connections, each its own
// SQLite instance in its own WebAssembly memory. It implements
// sqlkv.Executor.
//
// Every connection is held by one goroutine from Acquire to Release, which is
// what ncruces requires of a Conn. Close never touches a connection somebody
// holds: it sets the closed flag, which interrupts every running statement
// through the connections' interrupt contexts, closes the idle connections,
// and leaves each busy one to be closed by its own Release.
type nativeExec struct {
	cfg nativeConfig

	closed atomic.Bool
	done   chan struct{}

	writerSem *semaphore
	readerSem *semaphore

	mu     sync.Mutex
	writer *nconn
	idle   []*nconn

	open   atomic.Int64
	opened atomic.Int64
}

// newNativeExec returns an executor that opens connections on demand.
func newNativeExec(cfg nativeConfig) *nativeExec {
	return &nativeExec{
		cfg:       cfg,
		done:      make(chan struct{}),
		writerSem: newSemaphore(1),
		readerSem: newSemaphore(cfg.maxReaders),
	}
}

// notSent is an Acquire's failure: nothing reached SQLite.
func notSent(err error) error {
	return &sqlkv.ExecError{Phase: sqlkv.PhaseAcquire, NotSent: true, Err: err}
}

// Acquire waits for the role's semaphore, honouring the context and the
// store's closing, then takes an idle connection or opens one. A writer that
// was discarded is opened again here, with its pragmas set and read back.
func (x *nativeExec) Acquire(ctx context.Context, role sqlkv.Role) (sqlkv.Conn, error) {
	if x.closed.Load() {
		return nil, notSent(iqkvs.ErrClosed)
	}
	sem := x.sem(role)
	if !sem.acquire(ctx, x.done) {
		if err := ctx.Err(); err != nil {
			return nil, notSent(err)
		}
		return nil, notSent(iqkvs.ErrClosed)
	}
	c, err := x.take(ctx, role)
	if err != nil {
		sem.release()
		return nil, err
	}
	return c, nil
}

// sem is the role's semaphore.
func (x *nativeExec) sem(role sqlkv.Role) *semaphore {
	if role == sqlkv.RoleWrite {
		return x.writerSem
	}
	return x.readerSem
}

// take returns an idle connection for the role, or a new one.
func (x *nativeExec) take(ctx context.Context, role sqlkv.Role) (*nconn, error) {
	x.mu.Lock()
	if x.closed.Load() {
		x.mu.Unlock()
		return nil, notSent(iqkvs.ErrClosed)
	}
	var c *nconn
	switch role {
	case sqlkv.RoleWrite:
		c, x.writer = x.writer, nil
	default:
		if n := len(x.idle); n > 0 {
			c, x.idle = x.idle[n-1], x.idle[:n-1]
		}
	}
	x.mu.Unlock()
	if c != nil {
		return c, nil
	}

	c, err := x.connect(ctx, role)
	if err != nil {
		return nil, notSent(err)
	}
	x.mu.Lock()
	closed := x.closed.Load()
	x.mu.Unlock()
	if closed {
		c.close()
		return nil, notSent(iqkvs.ErrClosed)
	}
	return c, nil
}

// connect opens a connection for a role: the URI under the per-connection
// memory cap, the busy timeout, the pragmas set and read back, and the
// transaction statements prepared. An out-of-memory panic here is an error.
func (x *nativeExec) connect(ctx context.Context, role sqlkv.Role) (c *nconn, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = oom(r)
		}
	}()
	conn, err := sqlite3.OpenContext(sqlite3.WithMaxMemory(ctx, x.cfg.maxMemory), x.cfg.uri)
	if err != nil {
		return nil, err
	}
	c = &nconn{x: x, role: role, conn: conn}
	c.intr = interrupt{closed: &x.closed, ctx: context.Background()}
	if err := configure(conn, role, x.cfg); err != nil {
		_ = conn.Close()
		return nil, err
	}
	for _, p := range []struct {
		dst **sqlite3.Stmt
		id  internalSQL
	}{{&c.begin, sqlBeginID}, {&c.beginImmediate, sqlBeginImmediateID}, {&c.commit, sqlCommitID}, {&c.rollback, sqlRollbackID}} {
		st, err := p.id.prepare(conn, true)
		if err != nil {
			c.finalize()
			_ = conn.Close()
			return nil, err
		}
		*p.dst = st
	}
	conn.SetInterrupt(&c.intr)
	x.open.Add(1)
	x.opened.Add(1)
	return c, nil
}

// Traits reports what the native executor does: ColumnRaw lends SQLite's
// own memory, which is what makes View zero-copy here; every statement is
// prepared once per connection and kept; and there is no pipeline, since
// nothing crosses a network.
func (x *nativeExec) Traits() sqlkv.Traits {
	return sqlkv.Traits{LendsBuffers: true, Prepares: true}
}

// OpenConnections reports the connections open now.
func (x *nativeExec) OpenConnections() int { return int(x.open.Load()) }

// Close closes the idle connections and marks the executor closed, which
// interrupts every running statement and makes each busy connection close
// itself when it is released. It never waits.
func (x *nativeExec) Close() error {
	if !x.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(x.done)
	x.mu.Lock()
	idle := x.idle
	x.idle = nil
	if x.writer != nil {
		idle = append(idle, x.writer)
		x.writer = nil
	}
	x.mu.Unlock()
	for _, c := range idle {
		c.close()
	}
	return nil
}

// release puts a connection back, or closes it, and frees its semaphore.
func (x *nativeExec) release(c *nconn, keep bool) {
	role := c.role
	x.mu.Lock()
	if keep && !x.closed.Load() {
		switch role {
		case sqlkv.RoleWrite:
			x.writer = c
		default:
			x.idle = append(x.idle, c)
		}
		c = nil
	}
	x.mu.Unlock()
	if c != nil {
		c.close()
	}
	x.sem(role).release()
}

// oom turns ncruces' out-of-memory panic into an error and re-panics on
// anything else, which is a defect rather than a condition.
func oom(r any) error {
	if e, ok := r.(error); ok && e.Error() == "sqlite3: out of memory" {
		return fmt.Errorf("%w: sqlite: the connection ran out of memory; MaxMemory bounds each connection", iqkvs.ErrCapacity)
	}
	panic(r)
}

// nconn is one connection.
type nconn struct {
	x    *nativeExec
	role sqlkv.Role
	conn *sqlite3.Conn
	intr interrupt

	// mu is held while ncruces runs a statement on the connection, so that
	// closing it can never overlap a statement.
	mu sync.Mutex

	begin, beginImmediate, commit, rollback *sqlite3.Stmt
	// stmts holds the statements prepared on this connection by catalogue
	// identifier, each with the rendering it was prepared from, and others
	// the rest by rendering. A statement is cached by its rendering, never
	// by its identifier alone: the renderings of a row-group statement, one
	// per row bucket, share an identifier, and a later bucket that ran the
	// first's prepared text would bind none of its rows past the first.
	stmts  []*nstmt
	others map[*sqlkv.Rendered]*nstmt

	// inTx is set by Begin and cleared by Commit and Rollback: whether the
	// statements that follow run inside a transaction this connection opened.
	inTx bool
	// largest is the largest value this connection has bound or read.
	largest int64
	// poisoned marks a connection that panicked or could not roll back. It
	// is closed at Release, never pooled.
	poisoned bool
}

// note records the size of a value the connection handled.
func (c *nconn) note(n int) {
	if int64(n) > c.largest {
		c.largest = int64(n)
	}
}

// panicked is the ExecError of a recovered panic, and poisons the connection.
func (c *nconn) panicked(r any, phase sqlkv.Phase) error {
	err := oom(r)
	c.poisoned = true
	return &sqlkv.ExecError{Phase: phase, Panic: true, InTxn: c.inTx, Err: err}
}

// SetContext points the interrupt at the caller's context.
func (c *nconn) SetContext(ctx context.Context) { c.intr.ctx = ctx }

// run executes one of the connection's own statements under its lock.
func (c *nconn) run(st *sqlite3.Stmt, phase sqlkv.Phase) (err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer func() {
		if r := recover(); r != nil {
			err = c.panicked(r, phase)
		}
	}()
	return st.Exec()
}

// Begin opens a transaction: IMMEDIATE on the writer, deferred for a
// reader's snapshot.
func (c *nconn) Begin(mode sqlkv.TxMode) error {
	var st *sqlite3.Stmt
	switch mode {
	case sqlkv.TxImmediate:
		st = c.beginImmediate
	case sqlkv.TxReadSnapshot:
		st = c.begin
	case sqlkv.TxReadWrite, sqlkv.TxSerializable, sqlkv.TxRepeatableRead:
		return &sqlkv.ExecError{Phase: sqlkv.PhaseBegin, NotSent: true, Err: iqkvs.ErrUnsupported}
	default:
		return &sqlkv.ExecError{Phase: sqlkv.PhaseBegin, NotSent: true, Err: iqkvs.ErrUnsupported}
	}
	if err := c.run(st, sqlkv.PhaseBegin); err != nil {
		var xe *sqlkv.ExecError
		if errors.As(err, &xe) {
			return xe
		}
		return &sqlkv.ExecError{Phase: sqlkv.PhaseBegin, NotSent: true, Err: err}
	}
	c.inTx = true
	return nil
}

// uninterruptible runs one of the transaction statements with the closed
// flag ignored and no caller's context, then restores the interrupt.
func (c *nconn) uninterruptible(st *sqlite3.Stmt, phase sqlkv.Phase) error {
	ctx := c.intr.ctx
	c.intr.ignoreClosed, c.intr.ctx = true, context.Background()
	err := c.run(st, phase)
	c.intr.ignoreClosed, c.intr.ctx = false, ctx
	return err
}

// Commit commits, uninterruptibly: the core has already checked the
// caller's context.
func (c *nconn) Commit() error {
	err := c.uninterruptible(c.commit, sqlkv.PhaseCommit)
	if err == nil {
		c.inTx = false
		return nil
	}
	var xe *sqlkv.ExecError
	if errors.As(err, &xe) {
		return xe
	}
	return &sqlkv.ExecError{Phase: sqlkv.PhaseCommit, InTxn: true, Err: err}
}

// Rollback rolls back, uninterruptibly and ignoring a closed store. A
// rollback that fails poisons the connection.
func (c *nconn) Rollback() error {
	err := c.uninterruptible(c.rollback, sqlkv.PhaseRollback)
	c.inTx = false
	if err == nil {
		return nil
	}
	c.poisoned = true
	var xe *sqlkv.ExecError
	if errors.As(err, &xe) {
		return xe
	}
	return &sqlkv.ExecError{Phase: sqlkv.PhaseRollback, Err: err}
}

// InTxn asks SQLite, because a statement that fails inside a transaction can
// roll the transaction back by itself, and a COMMIT after that is an error
// that would hide the statement's.
func (c *nconn) InTxn() bool { return c.conn.TxnState("") != sqlite3.TXN_NONE }

// Stmt returns the statement, prepared on this connection the first time
// and kept for its life, by rendering.
func (c *nconn) Stmt(r *sqlkv.Rendered) (sqlkv.Stmt, error) {
	if r == nil {
		return nil, &sqlkv.ExecError{Phase: sqlkv.PhaseStatement, NotSent: true, Err: iqkvs.ErrUnsupported}
	}
	id := int(r.ID)
	if id < len(c.stmts) && c.stmts[id] != nil && c.stmts[id].r == r {
		return c.stmts[id].reuse(), nil
	}
	if s := c.others[r]; s != nil {
		return s.reuse(), nil
	}
	st, err := c.prepare(r)
	if err != nil {
		return nil, &sqlkv.ExecError{Phase: sqlkv.PhaseStatement, NotSent: true, Err: err}
	}
	if id >= len(c.stmts) {
		grown := make([]*nstmt, id+1)
		copy(grown, c.stmts)
		c.stmts = grown
	}
	s := &nstmt{c: c, r: r, st: st, set: make([]uint64, (r.NumParams()+63)/64)}
	switch {
	case c.stmts[id] != nil:
		if c.others == nil {
			c.others = make(map[*sqlkv.Rendered]*nstmt)
		}
		c.others[r] = s
	default:
		c.stmts[id] = s
	}
	return s, nil
}

// prepare prepares a rendered statement to keep.
func (c *nconn) prepare(r *sqlkv.Rendered) (st *sqlite3.Stmt, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = c.panicked(rec, sqlkv.PhaseStatement)
		}
	}()
	st, _, err = c.conn.PrepareFlags(r.Text, sqlite3.PREPARE_PERSISTENT)
	return st, err
}

// Release returns the connection to the pool, unless it must not be pooled:
// it panicked or could not roll back, it handled a value larger than
// RecycleBytes, the store is closed, or a transaction is still open after
// the rollback (a connection in a transaction holds a snapshot
// that makes the next reader stale and stops the WAL from being reset).
func (c *nconn) Release(error) {
	c.intr.ctx, c.intr.ignoreClosed = context.Background(), false
	keep := !c.poisoned && c.largest <= c.x.cfg.recycleBytes
	if keep && c.InTxn() {
		_ = c.Rollback()
		keep = !c.poisoned && !c.InTxn()
	}
	c.x.release(c, keep)
}

// finalize closes the connection's statements, which SQLite requires before
// the connection can close.
func (c *nconn) finalize() {
	for _, s := range c.stmts {
		if s != nil {
			_ = s.st.Close()
		}
	}
	for _, s := range c.others {
		_ = s.st.Close()
	}
	c.stmts, c.others = nil, nil
	for _, st := range []*sqlite3.Stmt{c.begin, c.beginImmediate, c.commit, c.rollback} {
		if st != nil {
			_ = st.Close()
		}
	}
	c.begin, c.beginImmediate, c.commit, c.rollback = nil, nil, nil, nil
}

// close finalizes the statements and closes the connection, releasing its
// memory. A panic here is swallowed: the connection is going either way.
func (c *nconn) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer func() { _ = recover() }()
	c.finalize()
	_ = c.conn.Close()
	c.x.open.Add(-1)
}

// nstmt is a prepared statement on a connection, reset after every use.
type nstmt struct {
	c  *nconn
	r  *sqlkv.Rendered
	st *sqlite3.Stmt

	// err is a bind's failure, returned by the next Exec or Query.
	err error
	// stepErr is why the last Next returned false.
	stepErr error
	// bound is the largest value bound since the last reset.
	bound int
	// set marks the placeholders this run has bound, a bit each, and nset
	// counts them. SQLite keeps a statement's bindings across a reset, so a
	// placeholder a run leaves unbound would hold the previous run's value,
	// another key's value perhaps; Exec and Query bind NULL at each one
	// first, as every executor reads an unbound parameter.
	set  []uint64
	nset int
}

// reuse readies a kept statement for another run.
func (s *nstmt) reuse() *nstmt {
	s.err, s.stepErr = nil, nil
	s.unmark()
	return s
}

// mark records that a run bound a placeholder.
func (s *nstmt) mark(pos int) {
	i := pos - 1
	if i < 0 || i>>6 >= len(s.set) {
		return
	}
	if bit := uint64(1) << (i & 63); s.set[i>>6]&bit == 0 {
		s.set[i>>6] |= bit
		s.nset++
	}
}

// unmark forgets what the last run bound.
func (s *nstmt) unmark() {
	if s.nset != 0 {
		clear(s.set)
		s.nset = 0
	}
}

// nullUnbound binds NULL at every placeholder this run left unbound, so that
// nothing the statement's previous run bound is read again. A run that bound
// every placeholder, which is every run the core makes today, pays one
// comparison.
func (s *nstmt) nullUnbound() {
	n := s.r.NumParams()
	if s.nset >= n || s.err != nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			s.err = s.c.panicked(r, sqlkv.PhaseStatement)
		}
	}()
	for i := range n {
		if s.set[i>>6]&(uint64(1)<<(i&63)) != 0 {
			continue
		}
		if err := s.st.BindNull(i + 1); err != nil {
			s.fail(err)
			return
		}
	}
}

// fail records a bind's failure, keeping the first.
func (s *nstmt) fail(err error) {
	if s.err == nil {
		s.err = &sqlkv.ExecError{Phase: sqlkv.PhaseStatement, NotSent: true, InTxn: s.c.inTx, Err: err}
	}
}

// bind runs a bind at each of the placeholders under a recover, since
// ncruces copies the bytes into SQLite's memory and panics when that memory
// is exhausted.
func (s *nstmt) bind(at []uint16, f func(pos int) error) {
	if len(at) == 0 || s.err != nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			s.err = s.c.panicked(r, sqlkv.PhaseStatement)
		}
	}()
	for _, pos := range at {
		if err := f(int(pos)); err != nil {
			s.fail(err)
			return
		}
		s.mark(int(pos))
	}
}

// BindBlob binds bytes at every placeholder of the parameter. ncruces binds
// an empty or nil slice as a zero-length blob, never NULL.
func (s *nstmt) BindBlob(p sqlkv.Param, b []byte) { s.bindBlob(s.r.Occurrences(p), b) }

// BindBlobAt binds bytes in one row of the statement's row group.
func (s *nstmt) BindBlobAt(p sqlkv.Param, row int, b []byte) { s.bindBlob(s.r.Positions(p, row), b) }

// bindBlob binds bytes at the placeholders and notes their size.
func (s *nstmt) bindBlob(at []uint16, b []byte) {
	if len(at) == 0 {
		return
	}
	s.c.note(len(b))
	s.bound = max(s.bound, len(b))
	s.bind(at, func(pos int) error { return s.st.BindBlob(pos, b) })
}

// BindInt64 binds an integer.
func (s *nstmt) BindInt64(p sqlkv.Param, v int64) {
	s.bind(s.r.Occurrences(p), func(pos int) error { return s.st.BindInt64(pos, v) })
}

// BindInt64At binds an integer in one row.
func (s *nstmt) BindInt64At(p sqlkv.Param, row int, v int64) {
	s.bind(s.r.Positions(p, row), func(pos int) error { return s.st.BindInt64(pos, v) })
}

// BindNull binds NULL.
func (s *nstmt) BindNull(p sqlkv.Param) {
	s.bind(s.r.Occurrences(p), func(pos int) error { return s.st.BindNull(pos) })
}

// BindNullAt binds NULL in one row.
func (s *nstmt) BindNullAt(p sqlkv.Param, row int) {
	s.bind(s.r.Positions(p, row), func(pos int) error { return s.st.BindNull(pos) })
}

// BindBlobs refuses: SQLite has no array parameters, and no SQLite strategy
// uses one.
func (s *nstmt) BindBlobs(p sqlkv.Param, _ [][]byte) {
	s.bind(s.r.Occurrences(p), func(int) error { return iqkvs.ErrUnsupported })
}

// BindInt64s refuses, as BindBlobs does.
func (s *nstmt) BindInt64s(p sqlkv.Param, _ []int64) {
	s.bind(s.r.Occurrences(p), func(int) error { return iqkvs.ErrUnsupported })
}

// Exec runs the statement to its end, draining any RETURNING rows, and
// reports the rows it changed. A placeholder left unbound is NULL.
func (s *nstmt) Exec() (n int64, err error) {
	s.nullUnbound()
	if s.err != nil {
		return 0, s.err
	}
	c := s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	defer func() {
		if r := recover(); r != nil {
			n, err = 0, c.panicked(r, sqlkv.PhaseStatement)
		}
	}()
	if err := s.st.Exec(); err != nil {
		return 0, &sqlkv.ExecError{Phase: sqlkv.PhaseStatement, InTxn: c.inTx, Err: err}
	}
	return c.conn.Changes(), nil
}

// Query readies the statement for Next. SQLite runs it on the first Next. A
// placeholder left unbound is NULL.
func (s *nstmt) Query() error {
	s.nullUnbound()
	return s.err
}

// Next steps to the next row.
func (s *nstmt) Next() (ok bool) {
	if s.err != nil {
		return false
	}
	c := s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	defer func() {
		if r := recover(); r != nil {
			ok, s.stepErr = false, c.panicked(r, sqlkv.PhaseStatement)
		}
	}()
	if s.st.Step() {
		return true
	}
	if err := s.st.Err(); err != nil {
		s.stepErr = &sqlkv.ExecError{Phase: sqlkv.PhaseStatement, InTxn: c.inTx, Err: err}
	}
	return false
}

// ColumnBlob appends a copy of a column's bytes to dst.
func (s *nstmt) ColumnBlob(i int, dst []byte) (out []byte) {
	defer func() {
		if r := recover(); r != nil {
			out, s.stepErr = dst, s.c.panicked(r, sqlkv.PhaseStatement)
		}
	}()
	raw := s.st.ColumnRawBlob(i)
	s.c.note(len(raw))
	return append(dst, raw...)
}

// ColumnRaw lends a column's bytes, valid until the next Next or Close.
func (s *nstmt) ColumnRaw(i int) (out []byte) {
	defer func() {
		if r := recover(); r != nil {
			out, s.stepErr = nil, s.c.panicked(r, sqlkv.PhaseStatement)
		}
	}()
	raw := s.st.ColumnRawBlob(i)
	s.c.note(len(raw))
	return raw
}

// ColumnInt64 returns a column as an integer.
func (s *nstmt) ColumnInt64(i int) int64 { return s.st.ColumnInt64(i) }

// ColumnNull reports whether a column is NULL.
func (s *nstmt) ColumnNull(i int) bool { return s.st.ColumnType(i) == sqlite3.NULL }

// Err reports why Next returned false.
func (s *nstmt) Err() error { return s.stepErr }

// clearAbove is the bound value above which a statement's bindings are
// cleared at reset, so that a large value does not sit in SQLite's memory
// until the statement's next use.
const clearAbove = 64 << 10

// Close resets the statement now, which releases its rows, its read lock and
// the snapshot that came with it.
func (s *nstmt) Close() (err error) {
	c := s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	defer func() {
		if r := recover(); r != nil {
			err = c.panicked(r, sqlkv.PhaseStatement)
		}
	}()
	// Reset returns the last step's error again, which Err has already
	// reported; only a reset that fails on its own is news.
	rerr := s.st.Reset()
	if s.bound > clearAbove {
		_ = s.st.ClearBindings()
	}
	s.bound = 0
	s.unmark()
	if rerr != nil && s.stepErr == nil && s.err == nil {
		return &sqlkv.ExecError{Phase: sqlkv.PhaseStatement, InTxn: c.inTx, Err: rerr}
	}
	return nil
}

// internalSQL is one of this driver's own statements outside the catalogue:
// the transaction statements every connection prepares, the pragmas it sets
// and reads back, and the layout guard's reads.
//
// They are named rather than passed around as text so that every call that
// hands SQL to ncruces in this package passes a constant, which is the rule
// the lint holds the SQL drivers to: the text a driver runs is a constant, a
// rendered catalogue statement, or the DDL execDDL runs. A name lets a helper
// take "which statement" without taking "which text".
type internalSQL uint8

// The statements.
const (
	sqlBeginID internalSQL = iota + 1
	sqlBeginImmediateID
	sqlCommitID
	sqlRollbackID
	sqlGetSynchronousID
	sqlGetJournalSizeLimitID
	sqlGetTrustedSchemaID
	sqlGetQueryOnlyID
	sqlGetBusyTimeoutID
	sqlGetJournalModeID
	sqlSetJournalWALID
	sqlTableListID
	sqlColumnsID
	sqlIndexesID
	sqlIndexColsID
	sqlIndexSQLID
	sqlTriggersID
	sqlFKOutID
	sqlFKInID
	sqlPageSizeID
	sqlVersionID
)

// errNoSuchStatement reports a name with no statement.
func errNoSuchStatement() error { return errors.New("sqlite: no such internal statement") }

// prepare prepares the statement, to keep when persistent is set.
func (i internalSQL) prepare(conn *sqlite3.Conn, persistent bool) (*sqlite3.Stmt, error) {
	var flags sqlite3.PrepareFlag
	if persistent {
		flags = sqlite3.PREPARE_PERSISTENT
	}
	var (
		st  *sqlite3.Stmt
		err error
	)
	switch i {
	case sqlBeginID:
		st, _, err = conn.PrepareFlags(sqlBegin, flags)
	case sqlBeginImmediateID:
		st, _, err = conn.PrepareFlags(sqlBeginImmediate, flags)
	case sqlCommitID:
		st, _, err = conn.PrepareFlags(sqlCommit, flags)
	case sqlRollbackID:
		st, _, err = conn.PrepareFlags(sqlRollback, flags)
	case sqlGetSynchronousID:
		st, _, err = conn.PrepareFlags(sqlGetSynchronous, flags)
	case sqlGetJournalSizeLimitID:
		st, _, err = conn.PrepareFlags(sqlGetJournalSizeLimit, flags)
	case sqlGetTrustedSchemaID:
		st, _, err = conn.PrepareFlags(sqlGetTrustedSchema, flags)
	case sqlGetQueryOnlyID:
		st, _, err = conn.PrepareFlags(sqlGetQueryOnly, flags)
	case sqlGetBusyTimeoutID:
		st, _, err = conn.PrepareFlags(sqlGetBusyTimeout, flags)
	case sqlGetJournalModeID:
		st, _, err = conn.PrepareFlags(sqlGetJournalMode, flags)
	case sqlSetJournalWALID:
		st, _, err = conn.PrepareFlags(sqlSetJournalWAL, flags)
	case sqlTableListID:
		st, _, err = conn.PrepareFlags(sqlTableList, flags)
	case sqlColumnsID:
		st, _, err = conn.PrepareFlags(sqlColumns, flags)
	case sqlIndexesID:
		st, _, err = conn.PrepareFlags(sqlIndexes, flags)
	case sqlIndexColsID:
		st, _, err = conn.PrepareFlags(sqlIndexCols, flags)
	case sqlIndexSQLID:
		st, _, err = conn.PrepareFlags(sqlIndexSQL, flags)
	case sqlTriggersID:
		st, _, err = conn.PrepareFlags(sqlTriggers, flags)
	case sqlFKOutID:
		st, _, err = conn.PrepareFlags(sqlFKOut, flags)
	case sqlFKInID:
		st, _, err = conn.PrepareFlags(sqlFKIn, flags)
	case sqlPageSizeID:
		st, _, err = conn.PrepareFlags(sqlPageSize, flags)
	case sqlVersionID:
		st, _, err = conn.PrepareFlags(sqlVersion, flags)
	default:
		return nil, errNoSuchStatement()
	}
	if err == nil && st == nil {
		err = errNoSuchStatement()
	}
	return st, err
}

// query runs a read with bound arguments and hands each row to row.
// Arguments are strings.
func (i internalSQL) query(conn *sqlite3.Conn, args []string, row func(st *sqlite3.Stmt)) error {
	st, err := i.prepare(conn, false)
	if err != nil {
		return err
	}
	defer st.Close()
	for n, a := range args {
		if err := st.BindText(n+1, a); err != nil {
			return err
		}
	}
	for st.Step() {
		row(st)
	}
	return st.Err()
}

// text runs a read that returns one value and returns it as text.
func (i internalSQL) text(conn *sqlite3.Conn) (string, error) {
	var out string
	err := i.query(conn, nil, func(st *sqlite3.Stmt) {
		if out == "" {
			out = st.ColumnText(0)
		}
	})
	return out, err
}

// interrupt is a connection's interrupt context, installed once with
// SetInterrupt and reused for every statement.
//
// ncruces stops a running statement only through the context installed on
// its connection, which its progress and busy handlers poll through Err, and
// installing a new context from another goroutine is a data race on a
// connection somebody else is using. So each connection keeps one of these
// for its whole life and the operation that holds the connection points it
// at the caller's context: no allocation per operation, and Close stops every
// running statement by setting the executor's closed flag, which Err reads.
//
// Commit and Rollback run with ignoreClosed set and the background context,
// so that a transaction a statement has already done its work in is ended
// rather than abandoned by a Close that arrives during it.
//
// Only Err is read by ncruces. Done and Deadline follow the caller's context
// and do not see the closed flag; nothing here waits on Done.
type interrupt struct {
	closed       *atomic.Bool
	ignoreClosed bool
	ctx          context.Context
}

// Deadline is the caller's.
func (i *interrupt) Deadline() (time.Time, bool) { return i.ctx.Deadline() }

// Done is the caller's.
func (i *interrupt) Done() <-chan struct{} { return i.ctx.Done() }

// Err reports a closed store first, then the caller's context.
func (i *interrupt) Err() error {
	if !i.ignoreClosed && i.closed.Load() {
		return iqkvs.ErrClosed
	}
	return i.ctx.Err()
}

// Value is the caller's.
func (i *interrupt) Value(key any) any { return i.ctx.Value(key) }
