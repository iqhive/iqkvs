package postgres_test

import (
	"context"
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/postgres"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
)

// suiteHooks are the shared suite's hooks for a tracked store: Sweep; Hold,
// a transaction of the test's own on the store's server, reached the way the
// store reaches it, that rewrites a row and holds its lock until it commits;
// Lock, one that locks, rewrites or inserts a row and rolls back; Kill, which terminates the
// store's backends waiting for a row lock; and the counter's fallback count.
func suiteHooks() sqlkvtest.Hooks {
	return sqlkvtest.Hooks{
		CounterFallbacks: func(st iqkvs.Store) int64 { return postgres.CounterFallbacks(st.(*postgres.Store)) },
		Sweep: func(ctx context.Context, st iqkvs.Store, limit int) (int, error) {
			return st.(*postgres.Store).Sweep(ctx, limit)
		},
		Hold: func(tb testing.TB, st iqkvs.Store, key string, value []byte) func() error {
			tb.Helper()
			db, table := reachOf(tb, st)
			tx, err := db.BeginTx(tb.Context(), nil)
			if err != nil {
				tb.Fatal(err)
			}
			if _, err := tx.ExecContext(tb.Context(), `UPDATE "`+table+`" SET v = $1, ver = ver + 1, exp = NULL WHERE k = $2`, value, []byte(key)); err != nil {
				_ = tx.Rollback()
				tb.Fatal(err)
			}
			return tx.Commit
		},
		Lock: func(tb testing.TB, st iqkvs.Store, key string, how sqlkvtest.Holder) func() {
			tb.Helper()
			db, table := reachOf(tb, st)
			tx, err := db.BeginTx(tb.Context(), nil)
			if err != nil {
				tb.Fatal(err)
			}
			q, args := `SELECT k FROM "`+table+`" WHERE k = $1 FOR UPDATE`, []any{[]byte(key)}
			switch how {
			case sqlkvtest.HoldLock:
			case sqlkvtest.HoldRewrite:
				q, args = `UPDATE "`+table+`" SET v = $2, ver = ver + 1, exp = NULL WHERE k = $1`, append(args, []byte("held"))
			case sqlkvtest.HoldInsert:
				q, args = `INSERT INTO "`+table+`" (k, v, life, ver) VALUES ($1, $2, 1, 1)`, append(args, []byte("held"))
			case sqlkvtest.HoldDelete:
				q = `DELETE FROM "` + table + `" WHERE k = $1`
			case sqlkvtest.HoldKeyShare:
				q = `SELECT k FROM "` + table + `" WHERE k = $1 FOR KEY SHARE`
			}
			res, err := tx.ExecContext(tb.Context(), q, args...)
			var n int64
			if err == nil {
				n, err = res.RowsAffected()
			}
			if err != nil || n != 1 {
				_ = tx.Rollback()
				tb.Fatalf("holding %q took %d rows: %v", key, n, err)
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
			rows, err := db.QueryContext(tb.Context(), `SELECT pg_terminate_backend(pid) FROM pg_stat_activity `+
				`WHERE pid <> pg_backend_pid() AND wait_event_type = 'Lock' AND query LIKE $1`, `%"`+table+`"%`)
			if err != nil {
				tb.Fatal(err)
			}
			defer func() { _ = rows.Close() }()
			n := 0
			for rows.Next() {
				var ok bool
				if err := rows.Scan(&ok); err != nil {
					tb.Fatal(err)
				}
				if ok {
					n++
				}
			}
			if err := rows.Err(); err != nil {
				tb.Fatal(err)
			}
			return n
		},
	}
}

// withCommitFault adds the CommitFault hook over a constructor to hooks.
func withCommitFault(h sqlkvtest.Hooks, mk func(tb testing.TB) iqkvs.Store) sqlkvtest.Hooks {
	h.CommitFault = commitFaultFor(mk)
	return h
}

// commitFaultFor is the shared suite's CommitFault hook over a constructor:
// a store it opens, whose table carries a deferred constraint trigger that
// takes a transaction-scoped advisory lock, and a fail that holds that lock
// in a transaction of the test's own while the write runs. The write's
// COMMIT, or the commit that ends an autocommit statement, runs the
// trigger and waits for the lock; its backend is terminated while it
// waits, after the COMMIT reached the server, and the write's error is
// returned. The trigger and its function are dropped when the test ends.
func commitFaultFor(mk func(tb testing.TB) iqkvs.Store) func(tb testing.TB) (iqkvs.Store, func(write func() error) (bool, error)) {
	const class = 7311 // the advisory lock's first key, the item's own
	return func(tb testing.TB) (iqkvs.Store, func(write func() error) (bool, error)) {
		tb.Helper()
		st := mk(tb)
		db, table := reachOf(tb, st)
		ctx := tb.Context()
		key := strconv.Itoa(int(rand.Int32N(1<<30)) + 1)
		fn := table + "_commit_fault"
		for _, q := range []string{
			`CREATE FUNCTION "` + fn + `"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ` +
				`PERFORM pg_advisory_xact_lock(` + strconv.Itoa(class) + `, ` + key + `); RETURN NULL; END $$`,
			`CREATE CONSTRAINT TRIGGER "` + fn + `" AFTER INSERT OR UPDATE OR DELETE ON "` + table + `" ` +
				`DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION "` + fn + `"()`,
		} {
			if _, err := db.ExecContext(ctx, q); err != nil {
				tb.Fatalf("installing the commit fault: %v", err)
			}
		}
		tb.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, _ = db.ExecContext(ctx, `DROP TRIGGER IF EXISTS "`+fn+`" ON "`+table+`"`)
			_, _ = db.ExecContext(ctx, `DROP FUNCTION IF EXISTS "`+fn+`"()`)
		})
		terminate := func() int {
			rows, err := db.QueryContext(ctx, `SELECT pg_terminate_backend(pid) FROM pg_locks `+
				`WHERE locktype = 'advisory' AND NOT granted AND classid = `+strconv.Itoa(class)+` AND objid::bigint = `+key+
				` AND objsubid = 2 AND pid <> pg_backend_pid()`)
			if err != nil {
				tb.Fatal(err)
			}
			defer func() { _ = rows.Close() }()
			n := 0
			for rows.Next() {
				var ok bool
				if err := rows.Scan(&ok); err != nil {
					tb.Fatal(err)
				}
				if ok {
					n++
				}
			}
			if err := rows.Err(); err != nil {
				tb.Fatal(err)
			}
			return n
		}
		return st, func(write func() error) (bool, error) {
			hold, err := db.BeginTx(ctx, nil)
			if err != nil {
				tb.Fatal(err)
			}
			defer func() { _ = hold.Rollback() }()
			if _, err := hold.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+strconv.Itoa(class)+`, `+key+`)`); err != nil {
				tb.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- write() }()
			deadline := time.Now().Add(10 * time.Second)
			for killed := 0; killed == 0; killed = terminate() {
				select {
				case err := <-done:
					return false, err
				case <-time.After(20 * time.Millisecond):
				}
				if time.Now().After(deadline) {
					tb.Fatal("no backend of the store waited at its COMMIT for 10 seconds")
				}
			}
			select {
			case err := <-done:
				return true, err
			case <-time.After(30 * time.Second):
				tb.Fatal("the write whose COMMIT was cut did not return")
				return true, nil
			}
		}
	}
}
