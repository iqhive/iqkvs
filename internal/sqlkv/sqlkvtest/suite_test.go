package sqlkvtest

import (
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest/fakedb"
)

func TestTheItemsAreDistinctAndInOrder(t *testing.T) {
	seen := map[string]bool{}
	prev := ""
	for _, it := range items() {
		if seen[it.name] {
			t.Errorf("%s is listed twice", it.name)
		}
		seen[it.name] = true
		number, _, _ := strings.Cut(it.name, "-")
		if number < prev {
			t.Errorf("%s follows item %s", it.name, prev)
		}
		prev = number
		if it.run == nil {
			t.Errorf("%s has no function", it.name)
		}
	}
	ops := map[string]bool{}
	for _, inv := range AuditInvokers() {
		if ops[inv.Op] {
			t.Errorf("the operation %s has two invokers", inv.Op)
		}
		ops[inv.Op] = true
	}
	for _, op := range []string{"Get", "Set", "Delete", "Ping"} {
		if !ops[op] {
			t.Errorf("the foundation's operation %s has no invoker", op)
		}
	}
}

// TestTheRunningClockRuns: its offset stays put while real time passes, so a
// statement's duration does not move the store's notion of now away from the
// server's.
func TestTheRunningClockRuns(t *testing.T) {
	c := NewRunningClock()
	if d := time.Since(c.Now()); d < -time.Second || d > time.Second {
		t.Fatalf("a new clock is %v from real time", d)
	}
	c.Advance(time.Hour)
	c.Advance(-time.Hour)
	if d := time.Until(c.Now()); d < 59*time.Minute || d > 61*time.Minute {
		t.Errorf("after advancing an hour the clock leads real time by %v", d)
	}
	era := time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC)
	c.Set(era)
	first := c.Now()
	time.Sleep(20 * time.Millisecond)
	if moved := c.Now().Sub(first); moved < 20*time.Millisecond {
		t.Errorf("the clock moved %v in 20 ms of real time", moved)
	}
	if d := first.Sub(era); d < -time.Second || d > time.Second {
		t.Errorf("a clock set to 1900 reads %v", first)
	}
}

// TestTheFakeSpecsRun: every engine's fake spec is one the core accepts, and
// its code table classifies each code to a class.
func TestTheFakeSpecsRun(t *testing.T) {
	for _, e := range []sqlkv.Engine{sqlkv.EngineSQLite, sqlkv.EnginePostgres, sqlkv.EngineMySQL} {
		spec := fakedb.FakeSpec(e)
		fake := fakedb.New(fakedb.Options{ReplaySafe: spec.ReplaySafe})
		x, err := sqlkv.NewSQLDB(sqlkv.SQLDBOptions{DB: fake.DB(), Owned: true, ReplaySafe: spec.ReplaySafe, Arrays: spec.Arrays})
		if err != nil {
			t.Fatal(err)
		}
		s, err := sqlkv.New(sqlkv.Options{Spec: spec, Exec: x})
		if err != nil {
			t.Fatalf("%v: the fake spec is refused: %v", e, err)
		}
		_ = s.Close()
		classes := fakedb.CodeClasses(e)
		if len(classes) == 0 {
			t.Errorf("%v has no code table", e)
		}
		for code, class := range classes {
			if got := spec.Classify(&fakedb.CodeError{Code: code}); got != class || class == sqlkv.ClassUnknown {
				t.Errorf("%v: %s classifies as %v, want %v", e, code, got, class)
			}
		}
	}
	my := fakedb.CodeClasses(sqlkv.EngineMySQL)
	for code, want := range map[string]sqlkv.Class{
		"1213": sqlkv.ClassConflict, "1020": sqlkv.ClassConflict, "1205": sqlkv.ClassLockTimeout,
		"1243": sqlkv.ClassStatementMissing, "1461": sqlkv.ClassCapacity, "1062": sqlkv.ClassUniqueViolation,
		"1045": sqlkv.ClassAuth, "1698": sqlkv.ClassAuth, "1406": sqlkv.ClassTooLarge, "1690": sqlkv.ClassNumericOverflow,
	} {
		if my[code] != want {
			t.Errorf("MySQL %s is %v, want %v", code, my[code], want)
		}
	}
}

// TestTheRetryAudit is item 17 for every engine, over the fake, so that
// verify runs it without a server.
func TestTheRetryAudit(t *testing.T) {
	for _, e := range []sqlkv.Engine{sqlkv.EngineSQLite, sqlkv.EnginePostgres, sqlkv.EngineMySQL} {
		t.Run(e.String(), func(t *testing.T) { RunAudit(t, e) })
	}
}

// TestTheFaultsOverTheFake is item 11's fake-driver half for every engine.
func TestTheFaultsOverTheFake(t *testing.T) {
	for _, e := range []sqlkv.Engine{sqlkv.EngineSQLite, sqlkv.EnginePostgres, sqlkv.EngineMySQL} {
		t.Run(e.String(), func(t *testing.T) { RunFaults(t, e) })
	}
}

// TestAMySQLPlanInAnotherFormIsAViolation: a plan line that names no table,
// which is what MySQL 9's TREE form reads as through the tabular fields, is
// a violation rather than a line with nothing to check, and so is a plan
// with no line at all, which is what a statement nobody explained reads as;
// the forms the check does read are judged as before.
func TestAMySQLPlanInAnotherFormIsAViolation(t *testing.T) {
	for _, c := range []struct {
		plan string
		want int
	}{
		{"select_type= table= type= key= extra=", 1},
		{"select_type=SIMPLE table=t type=ALL key=NULL extra=Using_where", 1},
		{"select_type=SIMPLE table=t type=range key=PRIMARY extra=Using_where", 0},
		{"select_type=SIMPLE table=NULL type=NULL key=NULL extra=No_tables_used", 0},
		{"select_type=INSERT table=t type=ALL key=NULL extra=NULL", 0},
		{"", 1},
	} {
		if got := PlanViolations(sqlkv.EngineMySQL, c.plan); len(got) != c.want {
			t.Errorf("%q: %d violations %q, want %d", c.plan, len(got), got, c.want)
		}
	}
}

// TestItem22AcceptsOnlyADefiniteDeadlockOverARolledBackInsert: the one error
// item 22 lets a write over a held key return is MySQL's deadlock over a
// rolled-back insert, reported as a definite conflict that may be retried.
// The same error under another holder or on another engine, and a conflict
// reported as ambiguous or as not worth retrying, still fail the item.
func TestItem22AcceptsOnlyADefiniteDeadlockOverARolledBackInsert(t *testing.T) {
	deadlock := &iqkvs.OpError{
		Operation: iqkvs.OpSet, Driver: "mysql", Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate, Err: iqkvs.ErrConflict,
	}
	mysql := Subject{Engine: sqlkv.EngineMySQL}
	if !innoDBGapDeadlock(mysql, HoldInsert, deadlock) {
		t.Error("a definite deadlock over a rolled-back insert on MySQL is not accepted")
	}
	ambiguous := *deadlock
	ambiguous.Ambiguous, ambiguous.Retry = true, iqkvs.RetryUnsafe
	never := *deadlock
	never.Retry = iqkvs.RetryNever
	for name, c := range map[string]struct {
		s   Subject
		how Holder
		err error
	}{
		"another holder":           {mysql, HoldDelete, deadlock},
		"another engine":           {Subject{Engine: sqlkv.EnginePostgres}, HoldInsert, deadlock},
		"an ambiguous conflict":    {mysql, HoldInsert, &ambiguous},
		"a conflict never retried": {mysql, HoldInsert, &never},
		"an unavailable server":    {mysql, HoldInsert, &iqkvs.OpError{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff, Err: iqkvs.ErrUnavailable}},
	} {
		if innoDBGapDeadlock(c.s, c.how, c.err) {
			t.Errorf("%s is accepted", name)
		}
	}
}
