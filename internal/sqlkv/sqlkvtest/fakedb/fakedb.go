// Package fakedb is a database/sql driver that runs no SQL: it records every
// call, answers from a script, applies or withholds each statement's effect
// as the script says, and injects the faults the core's error rules are
// about.
//
// It exists so that the core's rules about sending, replay and ambiguity can
// be tested where they matter, in database/sql's own code paths, with no
// container. The pool comes from sql.OpenDB over a connector, never from
// sql.Register, so no name is registered and two fakes never share state.
//
// A statement's text is what [FakeSpec] gives it, "fake:<name>" followed by
// a placeholder for every parameter, so the fake knows which catalogue entry
// it is running and a test can read every argument by its parameter.
//
// A statement may also be prepared, as the executor's hot set does: the
// preparation is a call of its own, the executions through it are marked
// Prepared, and [Fake.OpenStatements] counts what has not been closed. Under
// [Options.PrepareArgs] every statement with arguments is prepared, as
// go-sql-driver prepares one with interpolateParams off.
//
// Rows lend their bytes as a real driver's do: every byte value a row
// returns is a slice of one buffer the connection reuses for every row it
// reads, and the bytes of a row are overwritten when the next row is read
// and when the rows are closed. A reader that keeps a value it was lent
// past Next or Close reads garbage, as it would from go-sql-driver.
//
// What "applied" means: an execution whose effect a real server would have
// kept. An autocommit statement is applied when it runs without a server
// error or a fault before sending; a statement inside a transaction is
// applied when its transaction commits. [Fake.Applied] counts them by
// catalogue name, so a replay that database/sql performs on ErrBadConn shows
// as a second application.
package fakedb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
)

// Options configures a fake.
type Options struct {
	// ReplaySafe makes the fake behave as pgx's database/sql driver does: it
	// never returns driver.ErrBadConn after a statement was sent. A fault
	// after sending is returned as the connection's own error, as pgx
	// returns the network error. Without it the fake behaves as lib/pq can,
	// returning driver.ErrBadConn for FaultBadConnAfterApply, which
	// database/sql answers on a pool by sending the statement again.
	ReplaySafe bool
	// PrepareArgs makes the fake behave as go-sql-driver/mysql does with
	// interpolateParams off: a statement with arguments run with its text is
	// refused with driver.ErrSkip, so database/sql prepares it on the
	// connection, runs it through the preparation and closes it. Every
	// such run is then a KindPrepare call the script can refuse, followed by
	// an execution marked Prepared. Without it the fake runs text as pgx's
	// driver does, with no preparation.
	PrepareArgs bool
	// Script answers each call. Nil answers every statement with one row
	// affected and no rows.
	Script func(c *Call) Result
}

// Fake is one fake server and the pool over it.
type Fake struct {
	o  Options
	db *sql.DB

	mu       sync.Mutex
	calls    []Call
	applied  map[string]int
	nextConn int
	// prepared and closed count statements prepared and closed.
	prepared, closed int
}

// New returns a fake with its pool.
func New(o Options) *Fake {
	f := &Fake{o: o, applied: map[string]int{}}
	f.db = sql.OpenDB(connector{f: f})
	return f
}

// DB returns the pool over the fake. It is one pool for the fake's lifetime.
func (f *Fake) DB() *sql.DB { return f.db }

// Calls returns every call so far, in order.
func (f *Fake) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Call(nil), f.calls...)
}

// OpenStatements returns how many prepared statements have not been closed.
func (f *Fake) OpenStatements() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.prepared - f.closed
}

// Applied returns how many executions of a statement took effect, by its
// catalogue name.
func (f *Fake) Applied(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.applied[name]
}

// CallKind is what a call was.
type CallKind uint8

// The call kinds.
const (
	// KindExec is a statement run for its effect.
	KindExec CallKind = iota + 1
	// KindQuery is a statement run for its rows.
	KindQuery
	// KindBegin opens a transaction.
	KindBegin
	// KindCommit commits one.
	KindCommit
	// KindRollback rolls one back.
	KindRollback
	// KindPrepare prepares a statement on a connection.
	KindPrepare
)

// String names the kind.
func (k CallKind) String() string {
	switch k {
	case KindExec:
		return "exec"
	case KindQuery:
		return "query"
	case KindBegin:
		return "begin"
	case KindCommit:
		return "commit"
	case KindRollback:
		return "rollback"
	case KindPrepare:
		return "prepare"
	default:
		return "kind(" + strconv.Itoa(int(k)) + ")"
	}
}

// Call is one call the fake received.
type Call struct {
	// Kind is what the call was.
	Kind CallKind
	// Name is the statement's catalogue name, empty for a transaction call.
	Name string
	// Text is the statement's text.
	Text string
	// Args are the arguments, by placeholder.
	Args []driver.NamedValue
	// Conn identifies the connection, so that a test can see which calls
	// shared one.
	Conn int
	// InTx says the call ran inside a transaction.
	InTx bool
	// Prepared says an execution ran through a prepared statement.
	Prepared bool
	// TxOptions are BeginTx's options, for a KindBegin call.
	TxOptions driver.TxOptions
}

// Arg returns the argument at a 1-based placeholder, or nil.
func (c *Call) Arg(pos int) any {
	for _, a := range c.Args {
		if a.Ordinal == pos {
			return a.Value
		}
	}
	return nil
}

// Result is the script's answer to a call.
type Result struct {
	// Columns name the columns of the rows a query returns.
	Columns []string
	// Rows are the rows a query returns.
	Rows [][]driver.Value
	// Affected is how many rows an Exec reports changed.
	Affected int64
	// Err is an error the server reports: the statement is refused and
	// nothing is applied.
	Err error
	// Fault is a failure of the connection rather than of the statement.
	Fault Fault
	// Cancel is called, for FaultCancelBeforeNext, after the query has
	// returned and before its first row is read: the test's cancellation of
	// the caller's context.
	Cancel func()
}

// Fault is a connection failure the fake injects.
type Fault uint8

// The faults.
const (
	// FaultNone injects nothing.
	FaultNone Fault = iota
	// FaultBeforeSend fails before anything was sent: nothing is applied,
	// and the error says of itself that it is safe to retry, as pgconn's
	// errors do.
	FaultBeforeSend
	// FaultAfterApply applies the statement, then loses the connection with
	// io.ErrUnexpectedEOF.
	FaultAfterApply
	// FaultBadConnAfterApply applies the statement, then returns
	// driver.ErrBadConn, which database/sql takes as licence to send it
	// again on another connection. A replay-safe fake returns the
	// connection's error instead, as pgx does.
	FaultBadConnAfterApply
	// FaultMidRows returns the script's rows, then loses the connection
	// with io.ErrUnexpectedEOF; with no rows it fails before the first.
	FaultMidRows
	// FaultCommitCut applies a COMMIT, then loses the connection.
	FaultCommitCut
	// FaultCancelBeforeNext applies the query, returns it, and then, when
	// its first row is read, calls Result.Cancel, which cancels the
	// caller's context, and fails the read with the context's error, as a
	// driver whose read is interrupted by that context does.
	FaultCancelBeforeNext
)

// CodeError is an error the fake server reports, carrying a code that
// [FakeSpec]'s classifier maps to a class.
type CodeError struct {
	// Code is a SQLSTATE for the PostgreSQL spec, a SQLite extended result
	// code for the SQLite spec, or a server error number for the MySQL
	// spec.
	Code string
}

// Error names the code.
func (e *CodeError) Error() string { return "fakedb: the server reported " + e.Code }

// beforeSendError is FaultBeforeSend's error.
type beforeSendError struct{}

// Error describes it.
func (beforeSendError) Error() string {
	return "fakedb: the connection failed before the statement was sent"
}

// SafeToRetry says nothing was sent, as pgconn's errors do.
func (beforeSendError) SafeToRetry() bool { return true }

// cutError is the connection lost after a statement was sent.
func cutError() error {
	return fmt.Errorf("fakedb: the connection was lost after the statement was sent: %w", io.ErrUnexpectedEOF)
}

// statementName reads the catalogue name out of a fake statement's text.
func statementName(text string) string {
	rest, ok := strings.CutPrefix(text, "fake:")
	if !ok {
		return ""
	}
	if i := strings.IndexByte(rest, ' '); i >= 0 {
		rest = rest[:i]
	}
	return rest
}

// record adds a call and asks the script for its answer.
func (f *Fake) record(call Call) Result {
	f.mu.Lock()
	f.calls = append(f.calls, call)
	f.mu.Unlock()
	if f.o.Script == nil {
		if call.Kind == KindExec {
			return Result{Affected: 1}
		}
		return Result{}
	}
	return f.o.Script(&call)
}

// apply counts effects that took hold.
func (f *Fake) apply(names ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, n := range names {
		f.applied[n]++
	}
}

// connector opens connections to the fake.
type connector struct{ f *Fake }

// Connect returns a new connection.
func (c connector) Connect(context.Context) (driver.Conn, error) {
	c.f.mu.Lock()
	c.f.nextConn++
	id := c.f.nextConn
	c.f.mu.Unlock()
	return &conn{f: c.f, id: id}, nil
}

// Driver returns the driver, which opens nothing by name.
func (connector) Driver() driver.Driver { return drv{} }

// drv is the driver.Driver a connector must return.
type drv struct{}

// Open refuses: the fake is reached through its connector only.
func (drv) Open(string) (driver.Conn, error) {
	return nil, errors.New("fakedb: open the fake through fakedb.New, not by name")
}

// conn is one connection to the fake.
type conn struct {
	f      *Fake
	id     int
	broken bool
	inTx   bool
	// pending are the effects of the open transaction's statements.
	pending []string
	// buf is the connection's receive buffer: every row's bytes are lent
	// from it, as a real driver lends its read buffer.
	buf []byte
}

// Prepare is the pre-context form, which database/sql does not use when
// PrepareContext is implemented.
func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

// PrepareContext prepares a statement, unless the script refuses it.
func (c *conn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	if c.broken {
		return nil, driver.ErrBadConn
	}
	r := c.f.record(Call{Kind: KindPrepare, Name: statementName(query), Text: query, Conn: c.id, InTx: c.inTx})
	if r.Fault == FaultBeforeSend {
		return nil, beforeSendError{}
	}
	if r.Err != nil {
		return nil, r.Err
	}
	c.f.mu.Lock()
	c.f.prepared++
	c.f.mu.Unlock()
	return &stmt{c: c, query: query}, nil
}

// stmt is a prepared statement. Its executions are the connection's, marked
// as prepared.
type stmt struct {
	c      *conn
	query  string
	closed bool
}

// Close closes the statement once.
func (s *stmt) Close() error {
	if !s.closed {
		s.closed = true
		s.c.f.mu.Lock()
		s.c.f.closed++
		s.c.f.mu.Unlock()
	}
	return nil
}

// NumInput says the fake does not count placeholders.
func (s *stmt) NumInput() int { return -1 }

// Exec is the pre-context form.
func (s *stmt) Exec([]driver.Value) (driver.Result, error) {
	return nil, errors.New("fakedb: the pre-context Exec is not used")
}

// Query is the pre-context form.
func (s *stmt) Query([]driver.Value) (driver.Rows, error) {
	return nil, errors.New("fakedb: the pre-context Query is not used")
}

// ExecContext runs the prepared statement for its effect.
func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.c.exec(ctx, s.query, args, true)
}

// QueryContext runs the prepared statement for its rows.
func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.c.query(ctx, s.query, args, true)
}

// CheckNamedValue accepts every argument as the connection does.
func (s *stmt) CheckNamedValue(nv *driver.NamedValue) error { return s.c.CheckNamedValue(nv) }

// Close closes the connection.
func (c *conn) Close() error { return nil }

// Begin is the pre-context form, which database/sql does not use when
// BeginTx is implemented.
func (c *conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

// BeginTx opens a transaction.
func (c *conn) BeginTx(_ context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if c.broken {
		return nil, driver.ErrBadConn
	}
	r := c.f.record(Call{Kind: KindBegin, Conn: c.id, TxOptions: opts})
	if r.Fault == FaultBeforeSend {
		return nil, beforeSendError{}
	}
	if r.Err != nil {
		return nil, r.Err
	}
	c.inTx, c.pending = true, nil
	return tx{c: c}, nil
}

// CheckNamedValue accepts every argument as it is, as pgx's driver does, so
// that native arrays reach the fake unconverted. A driver.Valuer is asked for
// its value, as database/sql's default conversion would for a driver with no
// checker of its own, so that a text-literal array arrives as its text.
func (c *conn) CheckNamedValue(nv *driver.NamedValue) error {
	if v, ok := nv.Value.(driver.Valuer); ok {
		val, err := v.Value()
		if err != nil {
			return err
		}
		nv.Value = val
	}
	return nil
}

// IsValid tells database/sql not to pool a connection a fault broke.
func (c *conn) IsValid() bool { return !c.broken }

// ResetSession refuses a broken connection, as a real driver does.
func (c *conn) ResetSession(context.Context) error {
	if c.broken {
		return driver.ErrBadConn
	}
	return nil
}

// effect records a statement's effect: at once in autocommit, at COMMIT in
// a transaction.
func (c *conn) effect(name string) {
	if c.inTx {
		c.pending = append(c.pending, name)
		return
	}
	c.f.apply(name)
}

// afterApply returns the error of a fault that strikes after the effect.
func (c *conn) afterApply(fault Fault) error {
	switch fault {
	case FaultAfterApply, FaultCommitCut:
		c.broken = true
		return cutError()
	case FaultBadConnAfterApply:
		c.broken = true
		if c.f.o.ReplaySafe {
			return cutError()
		}
		return driver.ErrBadConn
	default:
		return nil
	}
}

// ExecContext runs a statement for its effect, or under PrepareArgs refuses
// one with arguments so that database/sql prepares it.
func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.f.o.PrepareArgs && len(args) > 0 {
		return nil, driver.ErrSkip
	}
	return c.exec(ctx, query, args, false)
}

// exec runs a statement for its effect, prepared or not.
func (c *conn) exec(_ context.Context, query string, args []driver.NamedValue, prepared bool) (driver.Result, error) {
	if c.broken {
		return nil, driver.ErrBadConn
	}
	name := statementName(query)
	r := c.f.record(Call{Kind: KindExec, Name: name, Text: query, Args: args, Conn: c.id, InTx: c.inTx, Prepared: prepared})
	if r.Fault == FaultBeforeSend {
		return nil, beforeSendError{}
	}
	if r.Err != nil {
		return nil, r.Err
	}
	c.effect(name)
	if err := c.afterApply(r.Fault); err != nil {
		return nil, err
	}
	return driver.RowsAffected(r.Affected), nil
}

// QueryContext runs a statement for its rows. A statement that writes and
// returns rows takes effect as an Exec does. Under PrepareArgs one with
// arguments is refused so that database/sql prepares it.
func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.f.o.PrepareArgs && len(args) > 0 {
		return nil, driver.ErrSkip
	}
	return c.query(ctx, query, args, false)
}

// query runs a statement for its rows, prepared or not.
func (c *conn) query(ctx context.Context, query string, args []driver.NamedValue, prepared bool) (driver.Rows, error) {
	if c.broken {
		return nil, driver.ErrBadConn
	}
	name := statementName(query)
	r := c.f.record(Call{Kind: KindQuery, Name: name, Text: query, Args: args, Conn: c.id, InTx: c.inTx, Prepared: prepared})
	if r.Fault == FaultBeforeSend {
		return nil, beforeSendError{}
	}
	if r.Err != nil {
		return nil, r.Err
	}
	c.effect(name)
	if err := c.afterApply(r.Fault); err != nil {
		return nil, err
	}
	rs := &rows{c: c, columns: r.Columns, rows: r.Rows, cut: r.Fault == FaultMidRows}
	if r.Fault == FaultCancelBeforeNext {
		rs.ctx, rs.cancel = ctx, r.Cancel
	}
	return rs, nil
}

// tx is an open transaction.
type tx struct{ c *conn }

// Commit applies the transaction's effects unless the script refuses it.
func (t tx) Commit() error {
	c := t.c
	pending := c.pending
	c.inTx, c.pending = false, nil
	if c.broken {
		return driver.ErrBadConn
	}
	r := c.f.record(Call{Kind: KindCommit, Conn: c.id, InTx: true})
	if r.Fault == FaultBeforeSend {
		return beforeSendError{}
	}
	if r.Err != nil {
		return r.Err
	}
	c.f.apply(pending...)
	return c.afterApply(r.Fault)
}

// Rollback discards the transaction's effects.
func (t tx) Rollback() error {
	c := t.c
	c.inTx, c.pending = false, nil
	if c.broken {
		return driver.ErrBadConn
	}
	r := c.f.record(Call{Kind: KindRollback, Conn: c.id, InTx: true})
	return r.Err
}

// rows are a query's answer. With cut set, the rows end in a lost
// connection rather than at their end (FaultMidRows).
type rows struct {
	c       *conn
	columns []string
	rows    [][]driver.Value
	next    int
	cut     bool
	// ctx and cancel are the caller's context and what cancels it, for
	// FaultCancelBeforeNext: cancel runs at the first read.
	ctx    context.Context
	cancel func()
	// lent is the part of the connection's buffer the current row lends.
	lent []byte
}

// Columns names the columns.
func (r *rows) Columns() []string {
	if len(r.columns) == 0 && len(r.rows) > 0 {
		cols := make([]string, len(r.rows[0]))
		for i := range cols {
			cols[i] = "c" + strconv.Itoa(i)
		}
		return cols
	}
	return r.columns
}

// Close releases the rows, overwriting what the last row lent.
func (r *rows) Close() error {
	r.scribble()
	return nil
}

// scribble overwrites the bytes the current row lent, as a driver's next
// read into its buffer would.
func (r *rows) scribble() {
	for i := range r.lent {
		r.lent[i] = 0xEE
	}
	r.lent = nil
}

// Next reads the next row. Its byte values are copied into the connection's
// buffer and lent from there, after the previous row's are overwritten.
func (r *rows) Next(dest []driver.Value) error {
	r.scribble()
	if r.ctx != nil {
		if r.cancel != nil {
			r.cancel()
			r.cancel = nil
		}
		return r.ctx.Err()
	}
	if r.next >= len(r.rows) {
		if r.cut {
			return cutError()
		}
		return io.EOF
	}
	row := r.rows[r.next]
	r.next++
	size := 0
	for _, v := range row {
		if b, ok := v.([]byte); ok {
			size += len(b)
		}
	}
	if r.c.buf == nil || cap(r.c.buf) < size {
		// Never nil, so that an empty value is an empty slice of it and
		// not a NULL.
		r.c.buf = make([]byte, max(size, 64))
	}
	buf := r.c.buf[:0]
	for i, v := range row {
		b, ok := v.([]byte)
		if !ok || b == nil {
			dest[i] = v
			continue
		}
		start := len(buf)
		buf = append(buf, b...)
		dest[i] = buf[start:len(buf):len(buf)]
	}
	r.lent = buf
	return nil
}
