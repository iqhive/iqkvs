package sqlite_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/ncruces/go-sqlite3"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/sqlite"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
)

// rawFor reaches a store's file through connections of the test's own, for
// the suite's oracle and for cases that arrange what the store cannot.
func rawFor(tb testing.TB, st iqkvs.Store) sqlkvtest.Raw {
	tb.Helper()
	s, ok := st.(*sqlite.Store)
	if !ok {
		tb.Fatalf("the raw reach was given a %T", st)
	}
	return raw{path: s.Path()}
}

// raw is a SQLite file, opened afresh for each use.
type raw struct{ path string }

// sqlRows reads the default table, which is what the suite's stores use.
const sqlRows = `SELECT k, v, life, ver, exp FROM "` + sqlite.DefaultTable + `" ORDER BY k`

// Rows returns the whole table.
func (r raw) Rows(ctx context.Context) ([]sqlkvtest.Row, error) {
	conn, err := sqlite3.OpenContext(ctx, "file:"+r.path+"?mode=ro")
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	st, _, err := conn.Prepare(sqlRows)
	if err != nil {
		return nil, err
	}
	defer st.Close()
	var out []sqlkvtest.Row
	for st.Step() {
		row := sqlkvtest.Row{
			Key: st.ColumnBlob(0, []byte{}), Value: st.ColumnBlob(1, []byte{}),
			Life: st.ColumnInt64(2), Ver: st.ColumnInt64(3),
		}
		if st.ColumnType(1) == sqlite3.NULL {
			row.Value = nil // so that the suite can tell a NULL from an empty value
		}
		if st.ColumnType(4) != sqlite3.NULL {
			exp := st.ColumnInt64(4)
			row.Exp = &exp
		}
		out = append(out, row)
	}
	return out, st.Err()
}

// Session opens a connection of the test's own.
func (r raw) Session(ctx context.Context) (sqlkvtest.Session, error) {
	conn, err := sqlite3.OpenContext(ctx, "file:"+r.path+"?mode=rw")
	if err != nil {
		return nil, err
	}
	return session{conn: conn}, nil
}

// Close holds nothing.
func (raw) Close() error { return nil }

// session is a connection of the test's own.
type session struct{ conn *sqlite3.Conn }

// bind binds arguments by position.
func bind(st *sqlite3.Stmt, args []any) error {
	for i, a := range args {
		var err error
		switch v := a.(type) {
		case nil:
			err = st.BindNull(i + 1)
		case []byte:
			err = st.BindBlob(i+1, v)
		case string:
			err = st.BindText(i+1, v)
		case int:
			err = st.BindInt64(i+1, int64(v))
		case int64:
			err = st.BindInt64(i+1, v)
		default:
			err = fmt.Errorf("the raw session cannot bind a %T", a)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// Exec runs a statement and reports the rows it changed.
func (s session) Exec(_ context.Context, sql string, args ...any) (int64, error) {
	st, _, err := s.conn.Prepare(sql)
	if err != nil {
		return 0, err
	}
	defer st.Close()
	if err := bind(st, args); err != nil {
		return 0, err
	}
	if err := st.Exec(); err != nil {
		return 0, err
	}
	return s.conn.Changes(), nil
}

// Query runs a statement and returns its rows.
func (s session) Query(_ context.Context, sql string, args ...any) ([][]any, error) {
	st, _, err := s.conn.Prepare(sql)
	if err != nil {
		return nil, err
	}
	defer st.Close()
	if err := bind(st, args); err != nil {
		return nil, err
	}
	var out [][]any
	for st.Step() {
		row := make([]any, st.ColumnCount())
		for i := range row {
			switch st.ColumnType(i) {
			case sqlite3.NULL:
			case sqlite3.INTEGER:
				row[i] = st.ColumnInt64(i)
			case sqlite3.TEXT:
				row[i] = st.ColumnText(i)
			default:
				row[i] = st.ColumnBlob(i, []byte{})
			}
		}
		out = append(out, row)
	}
	return out, st.Err()
}

// Close closes the connection.
func (s session) Close() error { return s.conn.Close() }
