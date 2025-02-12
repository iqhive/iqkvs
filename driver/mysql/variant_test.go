package mysql_test

import (
	"testing"

	"github.com/iqhive/iqkvs/driver/mysql"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
)

// TestTheFakeRunsWhatShips holds the fake's MySQL variants, which the retry
// audit and the fake-driver faults run, to the spec this driver builds
// through Open and through New.
func TestTheFakeRunsWhatShips(t *testing.T) {
	sqlkvtest.CheckVariant(t, "mysql-open", mysql.SpecFor(true))
	sqlkvtest.CheckVariant(t, "mysql-new", mysql.SpecFor(false))
}
