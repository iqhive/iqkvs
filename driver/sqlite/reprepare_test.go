package sqlite

import (
	"path/filepath"
	"testing"

	"github.com/ncruces/go-sqlite3"

	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// TestNoStatementIsPreparedAgainWhenRebound runs every statement this engine
// renders twice on a provisioned file, bound with different values each
// time, and holds SQLite's own count of re-preparations to zero. SQLite's
// planner reads some bound values (a bare LIMIT, under STAT4) and marks the
// statement to be parsed and planned again whenever they are bound, which
// the store does on every run.
func TestNoStatementIsPreparedAgainWhenRebound(t *testing.T) {
	cfg := Config{Path: filepath.Join(t.TempDir(), "kv.db"), Create: true}.normalise()
	ddl, err := DDL(cfg)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := sqlite3.Open(cfg.Path)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := execDDL(conn, ddl); err != nil {
		t.Fatal(err)
	}
	sp := spec(cfg)
	table, err := sqlkv.Render(sp.Dialect(), sp.Names, sp.SQL)
	if err != nil {
		t.Fatal(err)
	}
	for _, one := range table.All() {
		rs := table.Buckets(one.ID)
		if len(rs) == 0 {
			rs = []*sqlkv.Rendered{one}
		}
		for _, r := range rs {
			st, _, err := conn.Prepare(r.Text)
			if err != nil {
				t.Fatalf("%s: %v", r.Name, err)
			}
			for run := range 2 {
				for i := 1; i <= st.BindCount(); i++ {
					if err := st.BindInt64(i, int64(run+i+1)); err != nil {
						t.Fatal(err)
					}
				}
				for st.Step() {
				}
				_ = st.Reset()
			}
			if n := st.Status(sqlite3.STMTSTATUS_REPREPARE, false); n != 0 {
				t.Errorf("%s (%d rows) was prepared again %d times when it was bound again", r.Name, r.GroupRows(), n)
			}
			_ = st.Close()
		}
	}
}
