package sqlite_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/sqlite"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
)

// certifyHooks sets the sqlite-certify group's hooks on the suite's subject:
// Explain, EXPLAIN QUERY PLAN of every statement the store renders, on a
// connection of the test's own to the store's file.
func certifyHooks(h *sqlkvtest.Hooks) {
	h.Explain = func(tb testing.TB, st iqkvs.Store) map[string]string {
		tb.Helper()
		s := st.(*sqlite.Store)
		ses, err := raw{path: s.Path()}.Session(tb.Context())
		if err != nil {
			tb.Fatal(err)
		}
		defer func() { _ = ses.Close() }()
		out := map[string]string{}
		explain := func(name string, r *sqlkv.Rendered) {
			args := sqlkvtest.ExplainArgs(r, func(p sqlkv.Param) any { return sqlkvtest.ExplainSample(p, int64(0)) })
			rows, err := ses.Query(tb.Context(), "EXPLAIN QUERY PLAN "+r.Text, args...)
			if err != nil {
				tb.Fatalf("explaining %s: %v", name, err)
			}
			var lines []string
			for _, row := range rows {
				if d, ok := row[len(row)-1].(string); ok {
					lines = append(lines, d)
				}
			}
			out[name] = strings.Join(lines, "\n")
		}
		table := sqlite.Statements(s)
		for _, r := range table.All() {
			explain(r.Name, r)
			if b := table.Buckets(r.ID); len(b) > 1 {
				last := b[len(b)-1]
				explain(r.Name+"@"+strconv.Itoa(last.GroupRows()), last)
			}
		}
		return out
	}
}
