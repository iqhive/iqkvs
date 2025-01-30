package sqlkv_test

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest/fakedb"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// driverLevelReadCommitted is READ COMMITTED as BeginTx hands it to a driver.
const driverLevelReadCommitted = driver.IsolationLevel(sql.LevelReadCommitted)

// sweepCalls returns the sweep statements the fake ran.
func sweepCalls(f *fakedb.Fake) []fakedb.Call {
	var out []fakedb.Call
	for _, c := range statementCalls(f) {
		if c.Name == "sweep" {
			out = append(out, c)
		}
	}
	return out
}

// TestSweepRunsBatchesUntilOneComesBackShort holds Sweep to its bound: each
// statement asks for at most SweepBatch rows and what is left of the limit,
// and the sweep stops at the limit or at the first batch that removed fewer
// rows than it asked for, which is the table saying it has no more.
func TestSweepRunsBatchesUntilOneComesBackShort(t *testing.T) {
	for _, e := range []sqlkv.Engine{sqlkv.EngineSQLite, sqlkv.EnginePostgres, sqlkv.EngineMySQL} {
		t.Run(e.String(), func(t *testing.T) {
			var left atomic.Int64
			left.Store(23)
			fs := newFakeStore(t, e, fakedb.Options{Script: func(c *fakedb.Call) fakedb.Result {
				if c.Name != "sweep" {
					return fakedb.Result{Affected: 1}
				}
				limit, _ := c.Arg(int(sqlkv.ParamLimit)).(int64)
				n := min(limit, left.Load())
				left.Add(-n)
				return fakedb.Result{Affected: n}
			}}, func(o *sqlkv.Options) {
				o.Tuning.SweepBatch = 10
				o.Tuning.SweepGrace = 1500 * time.Millisecond
			})
			n, err := fs.Sweep(testutil.CleanupContext(t), 15)
			if err != nil || n != 15 {
				t.Fatalf("Sweep(15) = %d, %v; want 15", n, err)
			}
			n, err = fs.Sweep(testutil.CleanupContext(t), 0)
			if err != nil || n != 8 {
				t.Fatalf("Sweep(0) = %d, %v; want the 8 left", n, err)
			}
			limits := make([]int64, 0, 3)
			for _, c := range sweepCalls(fs.fake) {
				limits = append(limits, c.Arg(int(sqlkv.ParamLimit)).(int64))
				if g := c.Arg(int(sqlkv.ParamGrace)); g != int64(1500) {
					t.Errorf("the sweep bound @grace %v; want 1500 milliseconds", g)
				}
			}
			if got, want := limits, []int64{10, 5, 10}; !equalInts(got, want) {
				t.Errorf("the sweep asked for %v rows; want %v", got, want)
			}
			if _, err := fs.Sweep(testutil.CleanupContext(t), -1); !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("Sweep(-1) = %v; want ErrInvalidArgument", err)
			}
		})
	}
}

func equalInts(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestMySQLSweepsInsideReadCommitted holds MySQL's sweep to a READ
// COMMITTED transaction of its own: a borrowed session's REPEATABLE READ
// would take gap locks on the expiry index that block inserts.
func TestMySQLSweepsInsideReadCommitted(t *testing.T) {
	fs := newFakeStore(t, sqlkv.EngineMySQL, fakedb.Options{}, func(o *sqlkv.Options) {
		o.Spec.TTL.Sweep = sqlkv.SweepOrderLimit
	})
	if _, err := fs.Sweep(testutil.CleanupContext(t), 1); err != nil {
		t.Fatal(err)
	}
	var begun bool
	for _, c := range fs.fake.Calls() {
		if c.Kind == fakedb.KindBegin {
			begun = c.TxOptions.Isolation == driverLevelReadCommitted
		}
		if c.Name == "sweep" && (!c.InTx || !begun) {
			t.Fatalf("the sweep ran outside a READ COMMITTED transaction: %+v", c)
		}
	}
}

// TestCloseStopsTheSweeper starts a background sweeper, waits for it to
// sweep twice and closes the store: Close returns only once the goroutine
// has, and nothing is swept after it.
func TestCloseStopsTheSweeper(t *testing.T) {
	var swept atomic.Int64
	fs := newFakeStore(t, sqlkv.EngineSQLite, fakedb.Options{Script: func(c *fakedb.Call) fakedb.Result {
		if c.Name == "sweep" {
			swept.Add(1)
		}
		return fakedb.Result{}
	}}, func(o *sqlkv.Options) { o.Tuning.SweepInterval = time.Millisecond })
	deadline := time.Now().Add(10 * time.Second)
	for swept.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("the sweeper never swept")
		}
		time.Sleep(time.Millisecond)
	}
	if !sweeperRunning() {
		t.Fatal("no sweeper goroutine is running before Close")
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	if sweeperRunning() {
		t.Fatal("the sweeper goroutine outlived Close")
	}
	after := swept.Load()
	time.Sleep(20 * time.Millisecond)
	if swept.Load() != after {
		t.Fatal("the store swept after Close")
	}
}

// TestNoSweeperRunsByDefault holds the default: no goroutine, and the
// descriptor says lapsed rows accumulate.
func TestNoSweeperRunsByDefault(t *testing.T) {
	fs := newFakeStore(t, sqlkv.EngineSQLite, fakedb.Options{}, nil)
	if sweeperRunning() {
		t.Fatal("a sweeper runs with SweepInterval zero")
	}
	var d iqkvs.Descriptor
	fs.Describe(&d)
	if !strings.Contains(strings.Join(d.Notes, "\n"), "lapsed rows accumulate") {
		t.Errorf("the descriptor does not say lapsed rows accumulate: %q", d.Notes)
	}
}

// sweeperRunning reports whether any goroutine is in the sweeper's loop.
func sweeperRunning() bool {
	buf := make([]byte, 1<<20)
	return strings.Contains(string(buf[:runtime.Stack(buf, true)]), "sqlkv.(*Store).sweepLoop")
}
