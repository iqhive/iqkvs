package postgres_test

import (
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
