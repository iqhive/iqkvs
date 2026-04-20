package sqlite_test

import (
	"testing"

	"github.com/iqhive/iqkvs/driver/sqlite"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
)

// TestTheFakeRunsWhatShips holds the fake's SQLite variant, which the retry
// audit and the fake-driver faults run, to the spec this driver builds.
func TestTheFakeRunsWhatShips(t *testing.T) {
	sqlkvtest.CheckVariant(t, "sqlite", sqlite.SpecFor(sqlite.Config{Path: "kv.db"}))
}
