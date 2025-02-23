package postgres_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/postgres"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// withExplain adds the shared suite's Explain hook to hooks: EXPLAIN (FORMAT
// JSON) of every statement a tracked store renders, planned with sample
// arguments on the store's own table inside a transaction of the test's own
// that prices sequential scans, bitmap scans and sorts out, so that a plan
// which still holds one has no path without it. The tracked pool must be
// pgx's, which binds the sample arrays as PostgreSQL arrays.
func withExplain(hooks sqlkvtest.Hooks) sqlkvtest.Hooks {
	hooks.Explain = func(tb testing.TB, st iqkvs.Store) map[string]string {
		tb.Helper()
		ctx := testutil.CleanupContext(tb)
		db, _ := reachOf(tb, st)
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			tb.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		// A sequential scan, a bitmap scan's unordered fetch and a sort are
		// each priced out, so that a plan with one still in it has no plan
		// without it, whatever the statistics of a table this small say.
		for _, set := range []string{"SET LOCAL enable_seqscan = off", "SET LOCAL enable_bitmapscan = off", "SET LOCAL enable_sort = off"} {
			if _, err := tx.ExecContext(ctx, set); err != nil {
				tb.Fatal(err)
			}
		}
		out := map[string]string{}
		for _, r := range postgres.Statements(st.(*postgres.Store)).All() {
			args := sqlkvtest.ExplainArgs(r, func(p sqlkv.Param) any { return sqlkvtest.ExplainSample(p, nil) })
			var plan string
			if err := tx.QueryRowContext(ctx, "EXPLAIN (FORMAT JSON) "+r.Text, args...).Scan(&plan); err != nil {
				tb.Fatalf("explaining %s: %v", r.Name, err)
			}
			out[r.Name] = plan
		}
		return out
	}
	return hooks
}
