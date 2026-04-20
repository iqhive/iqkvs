package sqlite_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/sqlite"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
	"github.com/iqhive/iqkvs/kvtest"
)

// subject is this driver as the shared suite sees it: a file store at the
// default configuration on the suite's clock, the raw reach, each group's
// hooks from its own file, and the fault VFS's (CommitFault).
func subject() sqlkvtest.Subject {
	var hooks sqlkvtest.Hooks
	ttlHooks(&hooks)
	versionsHooks(&hooks)
	scanHooks(&hooks)
	batchHooks(&hooks)
	durabilityHooks(&hooks)
	certifyHooks(&hooks)
	hooks.CommitFault = commitFault
	return sqlkvtest.Subject{
		Name:     "sqlite",
		Engine:   sqlkv.EngineSQLite,
		NewClock: func() kvtest.ClockControl { return kvtest.NewClock() },
		Open: func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
			return open(tb, func(c *sqlite.Config) { c.Clock = clock })
		},
		Raw:   rawFor,
		Hooks: hooks,
	}
}

// TestTheSQLSuite runs the adversarial suite every SQL engine runs.
func TestTheSQLSuite(t *testing.T) { sqlkvtest.Run(t, subject()) }

// TestTheSQLSuiteInMemory runs it over in-memory stores, whose database is a
// memdb of its own with a rollback journal rather than a file in WAL mode.
// What reaches the file, the raw reach and the hooks that open a session on
// it, has nothing to reach here, and the items that need it skip.
func TestTheSQLSuiteInMemory(t *testing.T) {
	file := subject()
	sqlkvtest.Run(t, sqlkvtest.Subject{
		Name:     "sqlite-memory",
		Engine:   sqlkv.EngineSQLite,
		NewClock: file.NewClock,
		Open:     func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store { return openMemory(tb, clock) },
		Hooks: sqlkvtest.Hooks{
			Sweep:            file.Hooks.Sweep,
			CounterFallbacks: file.Hooks.CounterFallbacks,
			Pragmas:          file.Hooks.Pragmas,
		},
	})
}
