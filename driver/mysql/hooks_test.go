package mysql_test

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/mysql"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// suiteHooks are the shared suite's hooks for a tracked store: Sweep; Hold,
// a transaction of the test's own on the store's server that rewrites a row
// and holds its lock until it commits; Lock, one that locks, rewrites or
// inserts a row and rolls back; Kill, which kills the store's connections
// waiting for a row lock; Explain; and the counter's fallback count.
func suiteHooks() sqlkvtest.Hooks {
	return sqlkvtest.Hooks{
		CounterFallbacks: func(st iqkvs.Store) int64 { return mysql.CounterFallbacks(st.(*mysql.Store)) },
		Sweep: func(ctx context.Context, st iqkvs.Store, limit int) (int, error) {
			return st.(*mysql.Store).Sweep(ctx, limit)
		},
		Hold: func(tb testing.TB, st iqkvs.Store, key string, value []byte) func() error {
			tb.Helper()
			db, table := reachOf(tb, st)
			tx, err := db.BeginTx(testutil.CleanupContext(tb), nil)
			if err != nil {
				tb.Fatal(err)
			}
			if _, err := tx.ExecContext(testutil.CleanupContext(tb), "UPDATE `"+table+"` SET v = ?, ver = ver + 1, exp = NULL WHERE k = ?", value, []byte(key)); err != nil {
				_ = tx.Rollback()
				tb.Fatal(err)
			}
			return tx.Commit
		},
		Lock: func(tb testing.TB, st iqkvs.Store, key string, how sqlkvtest.Holder) func() {
			tb.Helper()
			db, table := reachOf(tb, st)
			tx, err := db.BeginTx(testutil.CleanupContext(tb), nil)
			if err != nil {
				tb.Fatal(err)
			}
			var n int64
			switch how {
			case sqlkvtest.HoldLock, sqlkvtest.HoldKeyShare:
				q := "SELECT k FROM `" + table + "` WHERE k = ? FOR UPDATE"
				if how == sqlkvtest.HoldKeyShare {
					q = "SELECT k FROM `" + table + "` WHERE k = ? LOCK IN SHARE MODE"
				}
				rows, err := tx.QueryContext(testutil.CleanupContext(tb), q, []byte(key))
				if err != nil {
					_ = tx.Rollback()
					tb.Fatal(err)
				}
				for rows.Next() {
					n++
				}
				_ = rows.Close()
			default:
				var q string
				var args []any
				switch how {
				case sqlkvtest.HoldInsert:
					q, args = "INSERT INTO `"+table+"` (k, v, life, ver) VALUES (?, ?, 1, 1)", []any{[]byte(key), []byte("held")}
				case sqlkvtest.HoldDelete:
					q, args = "DELETE FROM `"+table+"` WHERE k = ?", []any{[]byte(key)}
				default:
					q, args = "UPDATE `"+table+"` SET v = ?, ver = ver + 1, exp = NULL WHERE k = ?", []any{[]byte("held"), []byte(key)}
				}
				res, err := tx.ExecContext(testutil.CleanupContext(tb), q, args...)
				if err == nil {
					n, err = res.RowsAffected()
				}
				if err != nil {
					_ = tx.Rollback()
					tb.Fatal(err)
				}
			}
			if n != 1 {
				_ = tx.Rollback()
				tb.Fatalf("holding %q took %d rows", key, n)
			}
			if how == sqlkvtest.HoldDelete {
				return func() {
					if err := tx.Commit(); err != nil {
						tb.Errorf("committing the delete of %q: %v", key, err)
					}
				}
			}
			return func() { _ = tx.Rollback() }
		},
		Kill: func(tb testing.TB, st iqkvs.Store) int {
			tb.Helper()
			db, table := reachOf(tb, st)
			rows, err := db.QueryContext(testutil.CleanupContext(tb), "SELECT id FROM information_schema.processlist "+
				"WHERE id <> CONNECTION_ID() AND command <> 'Sleep' AND info LIKE ?", "%`"+table+"`%")
			if err != nil {
				tb.Fatal(err)
			}
			var ids []int64
			for rows.Next() {
				var id int64
				if err := rows.Scan(&id); err != nil {
					tb.Fatal(err)
				}
				ids = append(ids, id)
			}
			_ = rows.Close()
			for _, id := range ids {
				if _, err := db.ExecContext(testutil.CleanupContext(tb), "KILL CONNECTION "+strconv.FormatInt(id, 10)); err != nil {
					tb.Fatal(err)
				}
			}
			return len(ids)
		},
		Explain: explain,
	}
}

// explain is the shared suite's Explain hook: MySQL's tabular EXPLAIN of
// every statement the store renders, and of the largest row bucket of each
// row-group statement, planned with sample arguments on the store's own
// table, one line a row, select_type=… table=… type=… key=… extra=…, with
// the spaces inside a value written as underscores. Every server explains
// every statement, its INSERTs included, so a statement it cannot explain
// fails rather than be planned as nothing.
//
// The tabular form is asked for by name, FORMAT=TRADITIONAL, which all four
// servers accept: MySQL 9 explains in TREE form by default (explain_format),
// one column of text with none of the fields the check reads, and a plan
// read in that form would hold every statement to nothing. A result without
// the tabular columns fails rather than be read as an empty plan.
func explain(tb testing.TB, st iqkvs.Store) map[string]string {
	tb.Helper()
	db, _ := reachOf(tb, st)
	out := map[string]string{}
	one := func(name string, r *sqlkv.Rendered) {
		args := sqlkvtest.ExplainArgs(r, func(p sqlkv.Param) any { return sqlkvtest.ExplainSample(p, nil) })
		rows, err := db.QueryContext(testutil.CleanupContext(tb), "EXPLAIN FORMAT=TRADITIONAL "+r.Text, args...)
		if err != nil {
			tb.Fatalf("explaining %s: %v", name, err)
		}
		defer func() { _ = rows.Close() }()
		cols, err := rows.Columns()
		if err != nil {
			tb.Fatal(err)
		}
		for _, need := range []string{"select_type", "table", "type", "key", "extra"} {
			if !slices.ContainsFunc(cols, func(c string) bool { return strings.EqualFold(c, need) }) {
				tb.Fatalf("explaining %s: the plan has no %s column (columns %v), so it is not EXPLAIN's tabular form", name, need, cols)
			}
		}
		var lines []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				tb.Fatal(err)
			}
			field := map[string]string{}
			for i, c := range cols {
				v := "NULL"
				if vals[i].Valid {
					v = strings.ReplaceAll(vals[i].String, " ", "_")
				}
				field[strings.ToLower(c)] = v
			}
			lines = append(lines, fmt.Sprintf("select_type=%s table=%s type=%s key=%s extra=%s",
				field["select_type"], field["table"], field["type"], field["key"], field["extra"]))
		}
		if err := rows.Err(); err != nil {
			tb.Fatal(err)
		}
		out[name] = strings.Join(lines, "\n")
	}
	table := mysql.Statements(st.(*mysql.Store))
	for _, r := range table.All() {
		one(r.Name, r)
		if b := table.Buckets(r.ID); len(b) > 1 {
			last := b[len(b)-1]
			one(r.Name+"@"+strconv.Itoa(last.GroupRows()), last)
		}
	}
	return out
}
