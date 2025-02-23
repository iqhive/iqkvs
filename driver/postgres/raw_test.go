package postgres_test

import (
	"context"
	"database/sql"
	"sync"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
)

// tables maps a store the tests opened to its table, and pools maps it to a
// database/sql pool of the test's own on the same server, reached the same
// way the store reaches it (through the pooler, for a store behind one), for
// the hooks and the raw reach, which touch the table without the store.
var tables, pools sync.Map

// track records a store's table and a pool of the test's own beside it, until
// the test ends.
func track(tb testing.TB, s iqkvs.Store, table string, db *sql.DB) {
	tb.Helper()
	tables.Store(s, table)
	pools.Store(s, db)
	tb.Cleanup(func() { tables.Delete(s); pools.Delete(s) })
}

// reachOf returns a tracked store's pool and table.
func reachOf(tb testing.TB, st iqkvs.Store) (*sql.DB, string) {
	tb.Helper()
	table, ok := tables.Load(st)
	db, ok2 := pools.Load(st)
	if !ok || !ok2 {
		tb.Fatalf("the store %T was not tracked, so nothing reaches its table", st)
	}
	return db.(*sql.DB), table.(string)
}

// rawFor is the shared suite's raw reach for a tracked store.
func rawFor(tb testing.TB, st iqkvs.Store) sqlkvtest.Raw {
	tb.Helper()
	db, table := reachOf(tb, st)
	return raw{db: db, table: table}
}

// raw reaches a table through a pool of the test's own.
type raw struct {
	db    *sql.DB
	table string
}

// Rows returns the whole table in key order. A NULL value is read as nil,
// so that the suite can tell it from an empty one.
func (r raw) Rows(ctx context.Context) ([]sqlkvtest.Row, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT k, v, life, ver, exp FROM "`+r.table+`" ORDER BY k`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []sqlkvtest.Row
	for rows.Next() {
		var (
			row sqlkvtest.Row
			exp sql.NullInt64
		)
		if err := rows.Scan(&row.Key, &row.Value, &row.Life, &row.Ver, &exp); err != nil {
			return nil, err
		}
		if row.Key == nil {
			row.Key = []byte{}
		}
		if exp.Valid {
			row.Exp = &exp.Int64
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// Session opens a connection of the test's own.
func (r raw) Session(ctx context.Context) (sqlkvtest.Session, error) {
	c, err := r.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	return session{c: c}, nil
}

// Close holds nothing: the pool is closed when the test ends.
func (raw) Close() error { return nil }

// session is one connection of the test's own.
type session struct{ c *sql.Conn }

// Exec runs a statement and reports the rows it changed.
func (s session) Exec(ctx context.Context, q string, args ...any) (int64, error) {
	res, err := s.c.ExecContext(ctx, q, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// Query runs a statement and returns its rows.
func (s session) Query(ctx context.Context, q string, args ...any) ([][]any, error) {
	rows, err := s.c.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out [][]any
	for rows.Next() {
		row := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range row {
			ptrs[i] = &row[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// Close returns the connection, rolling back anything a statement of the
// test's own left open on it; with nothing open the ROLLBACK only warns.
func (s session) Close() error {
	_, _ = s.c.ExecContext(context.Background(), "ROLLBACK")
	return s.c.Close()
}
