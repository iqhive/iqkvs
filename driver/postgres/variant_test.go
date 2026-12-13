package postgres_test

import (
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/driver/postgres"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
)

// TestTheFakeRunsWhatShips holds the fake's PostgreSQL variants, which the
// retry audit and the fake-driver faults run, to the spec this driver
// builds: for PostgreSQL 18 and 15 through pgx, and for 18 through New over
// a pool that is not pgx's, whose arrays are bound as text.
func TestTheFakeRunsWhatShips(t *testing.T) {
	sqlkvtest.CheckVariant(t, "postgres18", postgres.SpecFor(180000))
	sqlkvtest.CheckVariant(t, "postgres15", postgres.SpecFor(150000))
	libpq := postgres.SpecFor(180000)
	libpq.Arrays = sqlkv.ArrayTextLiteral
	sqlkvtest.CheckVariant(t, "postgres18-libpq", libpq)
}

// TestALockedWriteFindsItsRowByKey holds every write that locks its row first
// to joining the locked row by key. A ctid it was handed after a wait can
// name a version newer than its snapshot, which the statement cannot see, and
// only a server with two writers shows the live key reported absent
// (sqlkvtest item 22).
func TestALockedWriteFindsItsRowByKey(t *testing.T) {
	locked := map[sqlkv.StmtID]string{
		sqlkv.StmtTouch: "Touch", sqlkv.StmtPersist: "Persist", sqlkv.StmtGetAndTouch: "GetAndTouch",
		sqlkv.StmtReplace: "Replace", sqlkv.StmtCompareAndSwap: "CompareAndSwap",
		sqlkv.StmtCompareAndDelete: "CompareAndDelete", sqlkv.StmtCompareAndSwapValue: "CompareAndSwapValue",
	}
	for _, version := range []int{150000, 180000} {
		held := 0
		for _, st := range postgres.SpecFor(version).SQL {
			name, ok := locked[st.ID]
			if !ok {
				continue
			}
			held++
			if strings.Contains(st.SQL, "ctid") || !strings.Contains(st.SQL, "t.k = l.k") {
				t.Errorf("version %d: %s does not join the row it locked by key: %s", version, name, st.SQL)
			}
		}
		if held != len(locked) {
			t.Errorf("version %d: held %d statements, want %d", version, held, len(locked))
		}
	}
}
