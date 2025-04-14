package postgres

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strconv"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// pgxExec is the core's executor over pgx's own pool: Open's path. pgx
// caches each statement per connection (QueryExecModeCacheStatement unless
// Config.ExecMode says exec), so a statement is parsed once per connection,
// and its batches give the core a pipeline.
type pgxExec struct {
	pool *pgxpool.Pool
	// lends is false under ExecMode exec, whose undescribed statements
	// return every column in text format: ColumnRaw decodes a bytea's hex
	// into a copy there, and View would copy as Get does.
	lends bool
	// floor is the transport Open reached, which every connection the pool
	// dials must reach too.
	floor  sqlkv.Transport
	closed atomic.Bool
}

// Traits says the executor pipelines and prepares, and lends unless the
// results come in text format: ColumnRaw hands back pgconn's own receive
// buffer, so View is zero-copy when it does.
func (x *pgxExec) Traits() sqlkv.Traits {
	return sqlkv.Traits{LendsBuffers: x.lends, Pipelines: true, Prepares: true}
}

// Acquire takes a connection from the pool.
func (x *pgxExec) Acquire(ctx context.Context, _ sqlkv.Role) (sqlkv.Conn, error) {
	if x.closed.Load() {
		return nil, &sqlkv.ExecError{Phase: sqlkv.PhaseAcquire, NotSent: true, Err: iqkvs.ErrClosed}
	}
	c, err := x.pool.Acquire(ctx)
	if err != nil && noTLSOffered(err) {
		// A server that answers a connection the pool dials at a TLS floor
		// that it offers no TLS is the floor's refusal, as the floor
		// verifier reports a certificate that no longer verifies: an
		// authentication failure, never retried, whose text says
		// why.
		err = &sqlkv.TransportError{
			SSLMode: x.floor.SSLMode, Floor: x.floor.Mode, Reason: "the server offers no TLS", Err: err,
			Hint: "a pool never steps down after Open; turn TLS on at the server again, or reopen the store to " +
				"negotiate again",
		}
	}
	if err != nil {
		return nil, &sqlkv.ExecError{Phase: sqlkv.PhaseAcquire, NotSent: true, Err: err}
	}
	return &pgxConn{x: x, c: c, ctx: ctx}, nil
}

// OpenConnections reports the pool's connections.
func (x *pgxExec) OpenConnections() int { return int(x.pool.Stat().TotalConns()) }

// Close closes the pool without waiting for a busy connection: pgxpool's
// Close waits for every acquired connection, so it runs on its own
// goroutine, and each busy connection closes as it is released.
func (x *pgxExec) Close() error {
	if x.closed.CompareAndSwap(false, true) {
		go x.pool.Close()
	}
	return nil
}

// querier is what a connection and a transaction share.
type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults
}

// pgxConn is one pooled connection.
type pgxConn struct {
	x      *pgxExec
	c      *pgxpool.Conn
	ctx    context.Context
	tx     pgx.Tx
	queued []*pgxStmt
}

// SetContext sets what interrupts the statements that follow.
func (c *pgxConn) SetContext(ctx context.Context) { c.ctx = ctx }

// q is where a statement runs: the transaction when one is open.
func (c *pgxConn) q() querier {
	if c.tx != nil {
		return c.tx
	}
	return c.c
}

// Begin opens a transaction at the mode's isolation.
func (c *pgxConn) Begin(mode sqlkv.TxMode) error {
	o := pgx.TxOptions{}
	switch mode {
	case sqlkv.TxReadSnapshot:
		o.IsoLevel, o.AccessMode = pgx.RepeatableRead, pgx.ReadOnly
	case sqlkv.TxReadWrite:
		o.IsoLevel = pgx.ReadCommitted
	case sqlkv.TxSerializable:
		o.IsoLevel = pgx.Serializable
	case sqlkv.TxRepeatableRead:
		o.IsoLevel = pgx.RepeatableRead
	case sqlkv.TxImmediate:
	}
	tx, err := c.c.BeginTx(c.ctx, o)
	if err != nil {
		return &sqlkv.ExecError{Phase: sqlkv.PhaseBegin, NotSent: pgconn.SafeToRetry(err), Err: err}
	}
	c.tx = tx
	return nil
}

// Commit commits, uninterruptible: the core checked the caller's context.
func (c *pgxConn) Commit() error {
	tx := c.tx
	c.tx = nil
	if err := tx.Commit(context.WithoutCancel(c.ctx)); err != nil {
		return &sqlkv.ExecError{Phase: sqlkv.PhaseCommit, NotSent: pgconn.SafeToRetry(err), Err: err}
	}
	return nil
}

// Rollback rolls back, uninterruptible.
func (c *pgxConn) Rollback() error {
	tx := c.tx
	c.tx = nil
	if tx == nil {
		return nil
	}
	if err := tx.Rollback(context.WithoutCancel(c.ctx)); err != nil {
		return &sqlkv.ExecError{Phase: sqlkv.PhaseRollback, Err: err}
	}
	return nil
}

// InTxn reports whether a transaction is open.
func (c *pgxConn) InTxn() bool { return c.tx != nil }

// Stmt returns a statement to bind and run on this connection.
func (c *pgxConn) Stmt(r *sqlkv.Rendered) (sqlkv.Stmt, error) {
	return &pgxStmt{c: c, r: r, args: make([]any, r.NumParams())}, nil
}

// Release returns the connection, rolling back a transaction still open.
// pgxpool destroys a connection that is closed or not idle.
func (c *pgxConn) Release(error) {
	if c.tx != nil {
		_ = c.Rollback()
	}
	c.c.Release()
}

// Queue adds a statement to the pipeline.
func (c *pgxConn) Queue(r *sqlkv.Rendered) (sqlkv.Stmt, error) {
	st := &pgxStmt{c: c, r: r, args: make([]any, r.NumParams()), queued: true}
	c.queued = append(c.queued, st)
	return st, nil
}

// Flush sends every queued statement as one pgx batch: one round trip, and,
// outside a transaction, one implicit transaction. Every result is read and
// buffered before it returns.
func (c *pgxConn) Flush() error {
	queued := c.queued
	c.queued = nil
	b := &pgx.Batch{}
	for _, st := range queued {
		b.Queue(st.r.Text, st.args...)
	}
	br := c.q().SendBatch(c.ctx, b)
	var first error
	for _, st := range queued {
		if first != nil {
			break
		}
		switch {
		case st.r.Rows:
			rows, err := br.Query()
			if err == nil {
				for rows.Next() {
					st.buffered = append(st.buffered, copyRow(rows.RawValues(), rows.FieldDescriptions()))
				}
				rows.Close()
				err = rows.Err()
			}
			first = err
		default:
			tag, err := br.Exec()
			st.affected, first = tag.RowsAffected(), err
		}
	}
	if err := br.Close(); first == nil {
		first = err
	}
	if first != nil {
		// A statement the server refused, an ERROR, rolls the whole batch
		// back, in its transaction or in the batch's implicit one. Anything
		// else may have come after the implicit commit: a cut connection,
		// or the server ending the session, a FATAL or a PANIC, which it
		// does to a backend terminated while its commit waits, and can do
		// after the commit is durable and before it has said so.
		return &sqlkv.ExecError{
			Phase: sqlkv.PhaseStatement, InTxn: refused(first) || c.tx != nil,
			NotSent: pgconn.SafeToRetry(first), Err: first,
		}
	}
	for _, st := range queued {
		st.flushed = true
	}
	return nil
}

// refused reports an error that is the server refusing a statement, at
// severity ERROR, which rolls back the transaction it ran in, rather than
// the server ending the session (FATAL, PANIC). A server that does not send
// the unlocalized severity, which PostgreSQL has sent since 9.6, is read by
// the localized one, and a word other than ERROR is not a refusal.
func refused(err error) bool {
	var pe *pgconn.PgError
	ok := errors.As(err, &pe)
	if !ok {
		return false
	}
	severity := pe.SeverityUnlocalized
	if severity == "" {
		severity = pe.Severity
	}
	return severity == "ERROR"
}

// column is one value of a row, with its wire format and type.
type column struct {
	raw    []byte
	format int16
	oid    uint32
}

// copyRow copies a row out of pgx's receive buffer.
func copyRow(raw [][]byte, fds []pgconn.FieldDescription) []column {
	row := make([]column, len(raw))
	for i, v := range raw {
		row[i] = column{format: fds[i].Format, oid: fds[i].DataTypeOID}
		if v != nil {
			row[i].raw = append([]byte{}, v...)
		}
	}
	return row
}

// pgxStmt is a statement bound to a connection.
type pgxStmt struct {
	c    *pgxConn
	r    *sqlkv.Rendered
	args []any
	err  error

	rows pgx.Rows
	cur  []column

	queued, flushed bool
	buffered        [][]column
	next            int
	affected        int64
}

func (s *pgxStmt) bindAll(p sqlkv.Param, v any) {
	for _, pos := range s.r.Occurrences(p) {
		s.args[pos-1] = v
	}
}

func (s *pgxStmt) bindRow(p sqlkv.Param, row int, v any) {
	for _, pos := range s.r.Positions(p, row) {
		s.args[pos-1] = v
	}
}

func blob(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

// BindBlob binds bytes; nil binds empty.
func (s *pgxStmt) BindBlob(p sqlkv.Param, b []byte) { s.bindAll(p, blob(b)) }

// BindInt64 binds an integer.
func (s *pgxStmt) BindInt64(p sqlkv.Param, v int64) { s.bindAll(p, v) }

// BindNull binds NULL.
func (s *pgxStmt) BindNull(p sqlkv.Param) { s.bindAll(p, nil) }

// BindBlobAt binds bytes in one row.
func (s *pgxStmt) BindBlobAt(p sqlkv.Param, row int, b []byte) { s.bindRow(p, row, blob(b)) }

// BindInt64At binds an integer in one row.
func (s *pgxStmt) BindInt64At(p sqlkv.Param, row int, v int64) { s.bindRow(p, row, v) }

// BindNullAt binds NULL in one row.
func (s *pgxStmt) BindNullAt(p sqlkv.Param, row int) { s.bindRow(p, row, nil) }

// BindBlobs binds a bytea array, which pgx encodes.
func (s *pgxStmt) BindBlobs(p sqlkv.Param, bs [][]byte) {
	out := make([][]byte, len(bs))
	for i, b := range bs {
		out[i] = blob(b)
	}
	s.bindAll(p, out)
}

// BindInt64s binds an int8 array.
func (s *pgxStmt) BindInt64s(p sqlkv.Param, vs []int64) { s.bindAll(p, vs) }

// fail wraps an error from running the statement.
func (s *pgxStmt) fail(err error) error {
	return &sqlkv.ExecError{Phase: sqlkv.PhaseStatement, NotSent: pgconn.SafeToRetry(err), InTxn: s.c.tx != nil, Err: err}
}

// Exec runs a statement that returns no rows.
func (s *pgxStmt) Exec() (int64, error) {
	if s.queued {
		return s.affected, nil
	}
	tag, err := s.c.q().Exec(s.c.ctx, s.r.Text, s.args...)
	if err != nil {
		return 0, s.fail(err)
	}
	return tag.RowsAffected(), nil
}

// Query runs a statement that returns rows.
func (s *pgxStmt) Query() error {
	if s.queued {
		return nil
	}
	rows, err := s.c.q().Query(s.c.ctx, s.r.Text, s.args...)
	if err != nil {
		return s.fail(err)
	}
	s.rows = rows
	return nil
}

// Next advances to the next row.
func (s *pgxStmt) Next() bool {
	if s.queued {
		if s.next >= len(s.buffered) {
			return false
		}
		s.cur = s.buffered[s.next]
		s.next++
		return true
	}
	if s.rows == nil || !s.rows.Next() {
		if s.rows != nil && s.err == nil {
			if err := s.rows.Err(); err != nil {
				s.err = s.fail(err)
			}
		}
		return false
	}
	s.cur = s.cur[:0]
	fds := s.rows.FieldDescriptions()
	for i, v := range s.rows.RawValues() {
		s.cur = append(s.cur, column{raw: v, format: fds[i].Format, oid: fds[i].DataTypeOID})
	}
	return true
}

// byteaOID is bytea's type.
const byteaOID = 17

// ColumnBlob appends a copy of a column's bytes.
func (s *pgxStmt) ColumnBlob(i int, dst []byte) []byte {
	if i < 0 || i >= len(s.cur) || s.cur[i].raw == nil {
		return dst
	}
	c := s.cur[i]
	if c.format == pgx.TextFormatCode && c.oid == byteaOID && len(c.raw) >= 2 && c.raw[0] == '\\' && c.raw[1] == 'x' {
		out := make([]byte, hex.DecodedLen(len(c.raw)-2))
		if _, err := hex.Decode(out, c.raw[2:]); err != nil {
			s.malformed(i)
			return dst
		}
		return append(dst, out...)
	}
	return append(dst, c.raw...)
}

// ColumnRaw returns a column's bytes as pgconn received them, valid until
// the next Next or Close: binary bytea is the value itself. A bytea in text
// format, which the exec mode's undescribed statements return, is hex and
// is decoded into a copy; a queued statement's rows are copies already.
func (s *pgxStmt) ColumnRaw(i int) []byte {
	if i < 0 || i >= len(s.cur) || s.cur[i].raw == nil {
		return nil
	}
	if c := s.cur[i]; c.format != pgx.TextFormatCode || c.oid != byteaOID {
		return c.raw
	}
	return s.ColumnBlob(i, nil)
}

// ColumnInt64 reads an integer column in either wire format.
func (s *pgxStmt) ColumnInt64(i int) int64 {
	if i < 0 || i >= len(s.cur) || s.cur[i].raw == nil {
		return 0
	}
	c := s.cur[i]
	if c.format == pgx.BinaryFormatCode {
		switch len(c.raw) {
		case 8:
			return int64(binary.BigEndian.Uint64(c.raw)) //nolint:gosec // G115: int8's bits
		case 4:
			return int64(int32(binary.BigEndian.Uint32(c.raw))) //nolint:gosec // G115: int4's bits
		case 2:
			return int64(int16(binary.BigEndian.Uint16(c.raw))) //nolint:gosec // G115: int2's bits
		}
		s.malformed(i)
		return 0
	}
	v, err := strconv.ParseInt(string(c.raw), 10, 64)
	if err != nil {
		s.malformed(i)
	}
	return v
}

// malformed records a column this driver could not have written.
func (s *pgxStmt) malformed(i int) {
	if s.err == nil {
		s.err = &sqlkv.ExecError{
			Phase: sqlkv.PhaseStatement, InTxn: s.c.tx != nil,
			Err: errors.Join(iqkvs.ErrCorrupt, errors.New("postgres: column "+strconv.Itoa(i)+" is not what this driver writes")),
		}
	}
}

// ColumnNull reports whether a column is NULL.
func (s *pgxStmt) ColumnNull(i int) bool { return i < 0 || i >= len(s.cur) || s.cur[i].raw == nil }

// Err reports why Next returned false.
func (s *pgxStmt) Err() error { return s.err }

// Close releases the rows.
func (s *pgxStmt) Close() error {
	if s.rows != nil {
		s.rows.Close()
		if err := s.rows.Err(); err != nil && s.err == nil {
			s.err = s.fail(err)
		}
		s.rows = nil
	}
	return s.err
}
