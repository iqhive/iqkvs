package sqlkvtest

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest/fakedb"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// item17Audit is item 17: the retry audit over the fake driver: only Txn
// and the named emulated-strong loops send a statement again, and
// Ambiguous reflects whether a failed write may have been applied.
//
// It runs every core operation (AuditInvokers) on every variant of the
// subject's engine (fakedb.Variants), first with every call answered, then
// once for every call that answer took and every fault that call can meet:
// a failure before sending, a connection lost after the server applied the
// statement or the COMMIT, driver.ErrBadConn after it was applied (which
// database/sql takes as licence to send it again), a connection lost in the
// middle of a statement's rows, and each class of server error. After every
// run:
//
//   - no statement that writes was applied twice, and none was sent again
//     after a failure that may have applied it; a statement is sent again
//     at all only by Txn after a conflict, or by a named emulated-strong loop
//     after a definite conflict or a lost insert race;
//   - the error is ambiguous when the operation
//     writes, the failing call was sent, the failure's class is not one only
//     a refusing server produces, and the call was an autocommit statement
//     under WriteAutocommit or a COMMIT (under WriteImmediate, a COMMIT that
//     failed in I/O or for want of space);
//   - a failure after the server applied a statement outside a transaction,
//     or a COMMIT, is never reported as definite.
//
// The root module's own test runs the audit for every engine, so that
// verify runs it without a server; this item runs it for the subject's
// engine, once a process: it runs over the fake, so every later subject of
// the engine would run the same audit again. The fake is a database/sql
// driver, so the audit runs the core over the database/sql executor; the
// executors an engine brings of its own (SQLite's native one, the pgx one
// under PostgreSQL's Open) are held by item 11's Commit half.
func item17Audit(t *testing.T, s Subject) {
	if first, ran := fakeRan.LoadOrStore("17/"+s.Engine.String(), s.Name); ran {
		t.Skipf("item 17: the audit of %v ran over the fake for the subject %v; it is the same for this one", s.Engine, first)
	}
	RunAudit(t, s.Engine)
}

// fakeRan records, by item and engine, the first subject of a process whose
// fake-driver items ran.
//
//nolint:gochecknoglobals // once a process is what it records
var fakeRan sync.Map

// loops are the operations allowed to send a statement again, and what
// they send again after: Txn after a conflict, and the named
// emulated-strong loops after a definite conflict or a lost
// insert race, each of which left nothing applied.
//
//nolint:gochecknoglobals // read and never written
var loops = map[string]bool{
	"Txn": true, "TxnWithOptions": true,
	// MySQL's Create: an insert, a reclaim of a lapsed row, an insert again.
	"Create": true,
	// SwapLockedUpdateThenInsert and the locking read-modify-writes.
	"Swap": true, "Increment": true, "GetAndTouch": true,
}

// RunAudit runs the retry audit for every variant of an engine.
func RunAudit(t *testing.T, e sqlkv.Engine) {
	checkInvokersCoverTheCore(t)
	for _, v := range fakedb.Variants(e) {
		t.Run(v.Name, func(t *testing.T) {
			for _, inv := range AuditInvokers() {
				t.Run(inv.Op, func(t *testing.T) {
					t.Parallel() // each run has a fake of its own
					auditOperation(t, v, inv)
				})
			}
		})
	}
}

// notOperations are the core store's exported methods that are not
// operations a caller's request runs: they send nothing, or are Close.
//
//nolint:gochecknoglobals // read and never written
var notOperations = map[string]bool{
	"AtomicReady": true, "ConsistentScanReady": true, "TxnReady": true, "Describe": true, "Has": true,
	"Close": true, "IsClosed": true, "OpenConnections": true, "Table": true, "Spec": true, "Tag": true,
	"Name": true, "Tuning": true, "CounterFallbacks": true,
}

// checkInvokersCoverTheCore fails an exported core operation with no
// invoker, so that an operation added later is audited or named here.
func checkInvokersCoverTheCore(t *testing.T) {
	t.Helper()
	have := map[string]bool{}
	for _, inv := range AuditInvokers() {
		have[inv.Op] = true
	}
	for methodIndex, methodCount := 0, reflect.TypeFor[*sqlkv.Store]().NumMethod(); methodIndex < methodCount; methodIndex++ {
		m := reflect.TypeFor[*sqlkv.Store]().Method(methodIndex)
		if name := m.Name; !notOperations[name] && !have[name] {
			t.Errorf("item 17: the core operation %s has no invoker in AuditInvokers", name)
		}
	}
}

// fault is one way a call can fail.
type fault struct {
	name string
	// kinds are the calls it applies to.
	kinds []fakedb.CallKind
	// result builds the fake's answer for the engine.
	result func(e sqlkv.Engine, c *fakedb.Call) fakedb.Result
	// applied says the fake applied the call before failing.
	applied bool
	// sent says the call reached the server.
	sent bool
	// class is the class the core makes of it, ClassUnknown for a lost
	// connection, which is unavailable or I/O by engine.
	class sqlkv.Class
}

// codes are each class's server error, by engine.
//
//nolint:gochecknoglobals // read and never written
var codes = map[sqlkv.Class]map[sqlkv.Engine]string{
	sqlkv.ClassConflict:        {sqlkv.EngineSQLite: "517", sqlkv.EnginePostgres: "40001", sqlkv.EngineMySQL: "1213"},
	sqlkv.ClassUniqueViolation: {sqlkv.EngineSQLite: "1555", sqlkv.EnginePostgres: "23505", sqlkv.EngineMySQL: "1062"},
	sqlkv.ClassLockTimeout:     {sqlkv.EngineSQLite: "5", sqlkv.EnginePostgres: "55P03", sqlkv.EngineMySQL: "1205"},
	sqlkv.ClassUnavailable:     {sqlkv.EngineSQLite: "14", sqlkv.EnginePostgres: "57P01", sqlkv.EngineMySQL: "1053"},
	sqlkv.ClassCapacity:        {sqlkv.EngineSQLite: "13", sqlkv.EnginePostgres: "53100", sqlkv.EngineMySQL: "1114"},
}

// faults are every fault the audit injects.
func faults() []fault {
	stmt := []fakedb.CallKind{fakedb.KindExec, fakedb.KindQuery}
	all := []fakedb.CallKind{fakedb.KindExec, fakedb.KindQuery, fakedb.KindBegin, fakedb.KindCommit, fakedb.KindPrepare}
	out := make([]fault, 0, 10)
	out = append(out, []fault{
		{name: "before send", kinds: all, result: func(sqlkv.Engine, *fakedb.Call) fakedb.Result {
			return fakedb.Result{Fault: fakedb.FaultBeforeSend}
		}},
		{name: "cut after apply", kinds: stmt, applied: true, sent: true, result: func(sqlkv.Engine, *fakedb.Call) fakedb.Result {
			return fakedb.Result{Fault: fakedb.FaultAfterApply, Affected: 1}
		}},
		{name: "ErrBadConn after apply", kinds: stmt, applied: true, sent: true, result: func(sqlkv.Engine, *fakedb.Call) fakedb.Result {
			return fakedb.Result{Fault: fakedb.FaultBadConnAfterApply, Affected: 1}
		}},
		{name: "cut mid rows", kinds: []fakedb.CallKind{fakedb.KindQuery}, applied: true, sent: true, result: func(e sqlkv.Engine, c *fakedb.Call) fakedb.Result {
			r := answer(e, c)
			r.Fault = fakedb.FaultMidRows
			return r
		}},
		{name: "COMMIT cut", kinds: []fakedb.CallKind{fakedb.KindCommit}, applied: true, sent: true, result: func(sqlkv.Engine, *fakedb.Call) fakedb.Result {
			return fakedb.Result{Fault: fakedb.FaultCommitCut}
		}},
	}...)
	for _, class := range []sqlkv.Class{sqlkv.ClassConflict, sqlkv.ClassUniqueViolation, sqlkv.ClassLockTimeout, sqlkv.ClassUnavailable, sqlkv.ClassCapacity} {
		out = append(out, fault{
			name: "server " + class.String(), kinds: all, sent: true, class: class,
			result: func(e sqlkv.Engine, _ *fakedb.Call) fakedb.Result {
				return fakedb.Result{Err: &fakedb.CodeError{Code: codes[class][e]}}
			},
		})
	}
	return out
}

// answer is the fake's answer to a call nothing faults: an Exec changed one
// row, and a query returns the rows the statement's caller needs to go on.
func answer(e sqlkv.Engine, c *fakedb.Call) fakedb.Result {
	now := time.Now().UnixMilli()
	switch c.Kind {
	case fakedb.KindExec:
		return fakedb.Result{Affected: 1}
	case fakedb.KindQuery:
	default:
		return fakedb.Result{}
	}
	switch c.Name {
	case "clock":
		return fakedb.Result{Rows: [][]driver.Value{{now}}}
	case "txn_lock":
		return fakedb.Result{Rows: [][]driver.Value{{[]byte("b"), now}}}
	case "meta":
		return fakedb.Result{Rows: [][]driver.Value{{int64(1), []byte("store"), []byte("layout")}}}
	case "ping":
		return fakedb.Result{Rows: [][]driver.Value{{int64(1)}}}
	case "len", "len_range", "len_from":
		return fakedb.Result{Rows: [][]driver.Value{{int64(0)}}}
	}
	_ = e
	return fakedb.Result{}
}

// auditRun is one run of an operation over a fresh fake.
type auditRun struct {
	err     error
	calls   []fakedb.Call
	applied map[string]int
	// faulted is the index of the call the fault struck, -1 for none.
	faulted int
}

// runAudited runs inv once over a fresh fake of the variant whose script
// answers every call, except the call at index at, which meets f.
func runAudited(t *testing.T, v fakedb.Variant, inv AuditInvoker, at int, f *fault) auditRun {
	t.Helper()
	var (
		mu      sync.Mutex
		n       int
		faulted = -1
	)
	o := v.Fake
	o.Script = func(c *fakedb.Call) fakedb.Result {
		mu.Lock()
		defer mu.Unlock()
		i := n
		n++
		if f != nil && i == at && slices.Contains(f.kinds, c.Kind) {
			faulted = i
			return f.result(v.Spec.Engine, c)
		}
		return answer(v.Spec.Engine, c)
	}
	fake := fakedb.New(o)
	xo := v.Exec
	xo.DB, xo.Owned = fake.DB(), true
	x, err := sqlkv.NewSQLDB(xo)
	if err != nil {
		t.Fatal(err)
	}
	st, err := sqlkv.New(sqlkv.Options{Spec: v.Spec, Exec: x, Tuning: sqlkv.Tuning{TxnAttempts: 3, RMWAttempts: 3, ConsistentScan: true}})
	if err != nil {
		t.Fatalf("item 17: the %s variant's spec is refused: %v", v.Name, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	runErr := inv.Run(ctx, st)
	_ = st.Close()
	r := auditRun{err: runErr, calls: fake.Calls(), applied: map[string]int{}, faulted: -1}
	mu.Lock()
	r.faulted = faulted
	mu.Unlock()
	for _, e := range sqlkv.Catalog() {
		if n := fake.Applied(e.Name); n > 0 {
			r.applied[e.Name] = n
		}
	}
	return r
}

// writes are the catalogue's statements that change the table.
//
//nolint:gochecknoglobals // built once from the catalogue and never written
var writes = func() map[string]bool {
	out := map[string]bool{}
	for _, e := range sqlkv.Catalog() {
		if e.Write {
			out[e.Name] = true
		}
	}
	return out
}()

// auditOperation audits one operation on one variant.
func auditOperation(t *testing.T, v fakedb.Variant, inv AuditInvoker) {
	base := runAudited(t, v, inv, -1, nil)
	if errors.Is(base.err, iqkvs.ErrUnsupported) {
		t.Skipf("item 17: %s does not offer %s", v.Name, inv.Op)
	}
	if base.err != nil {
		t.Fatalf("item 17: %s on %s with every call answered: %v", inv.Op, v.Name, base.err)
	}
	checkRun(t, v, inv, base, nil)
	for at := range base.calls {
		for _, f := range faults() {
			if !slices.Contains(f.kinds, base.calls[at].Kind) {
				continue
			}
			r := runAudited(t, v, inv, at, &f)
			if r.faulted < 0 {
				continue
			}
			checkRun(t, v, inv, r, &f)
		}
	}
}

// checkRun holds one run to the audit's three rules.
func checkRun(t *testing.T, v fakedb.Variant, inv AuditInvoker, r auditRun, f *fault) {
	t.Helper()
	where := "with every call answered"
	var fc fakedb.Call
	if f != nil {
		fc = r.calls[r.faulted]
		where = fmt.Sprintf("with %s at call %d (%s %s, in a transaction %v)", f.name, r.faulted, fc.Kind, fc.Name, fc.InTx)
	}
	fail := func(format string, args ...any) {
		t.Helper()
		t.Errorf("item 17: %s on %s %s: %s", inv.Op, v.Name, where, fmt.Sprintf(format, args...))
	}

	// Each send applied at most once, whatever happened: a statement is
	// applied no more often than it was sent with distinct arguments.
	distinct := distinctSends(r.calls)
	for name, n := range r.applied {
		if writes[name] && n > distinct[name] {
			fail("%s was applied %d times, sent with %d distinct arguments", name, n, distinct[name])
		}
	}

	// Sent again only by a loop, and only after a failure that applied
	// nothing. A statement is the same statement sent again when its name
	// and its arguments are, but for the life a write draws afresh.
	sends := map[string][]int{}
	for i, c := range r.calls {
		if (c.Kind == fakedb.KindExec || c.Kind == fakedb.KindQuery) && writes[c.Name] {
			id := sendID(c)
			sends[id] = append(sends[id], i)
		}
	}
	for id, at := range sends {
		if len(at) < 2 {
			continue
		}
		name := r.calls[at[0]].Name
		switch {
		case f == nil:
			fail("sent %s %d times with nothing failing", name, len(at))
		case !loops[inv.Op]:
			fail("sent %s %d times; only Txn and the named loops send a statement again", name, len(at))
		case f.applied && id == sendID(fc) && !fc.InTx:
			fail("sent %s again after a failure that may have applied it", name)
		case f.class != sqlkv.ClassConflict && f.class != sqlkv.ClassUniqueViolation:
			fail("sent %s %d times after %s, which no loop runs again after", name, len(at), f.name)
		}
	}
	if f == nil || r.err == nil {
		return
	}

	// Unconfirmed writes remain ambiguous.
	var oe *iqkvs.OpError
	ok := errors.As(r.err, &oe)
	if !ok {
		fail("the error is not an *iqkvs.OpError: %v", r.err)
		return
	}
	class := f.class
	if class == sqlkv.ClassUnknown && f.sent {
		class = sqlkv.ClassUnavailable
		if v.Spec.Engine == sqlkv.EngineSQLite {
			class = sqlkv.ClassIO
		}
	}
	want := inv.Write && f.sent && !definite(class) && expectAmbiguous(v, fc, class)
	if oe.Ambiguous != want {
		fail("Ambiguous is %v, want %v: %v", oe.Ambiguous, want, r.err)
	}
	// A failure after the server applied a write outside a transaction, or
	// a COMMIT, is never definite.
	if f.applied && inv.Write && !oe.Ambiguous && ((writes[fc.Name] && !fc.InTx) || fc.Kind == fakedb.KindCommit) {
		fail("a failure after the server applied %s is reported definite: %v", strings.TrimSpace(fc.Kind.String()+" "+fc.Name), r.err)
	}
}

// distinctSends counts, for each write statement, the distinct sends of it
// in calls: how many times it may be applied.
func distinctSends(calls []fakedb.Call) map[string]int {
	seen := map[string]bool{}
	out := map[string]int{}
	for _, c := range calls {
		if (c.Kind == fakedb.KindExec || c.Kind == fakedb.KindQuery) && writes[c.Name] && !seen[sendID(c)] {
			seen[sendID(c)] = true
			out[c.Name]++
		}
	}
	return out
}

// sendID names one send of a statement: its name and its arguments, but
// for the life a write draws afresh for each round.
func sendID(c fakedb.Call) string {
	params := sqlkv.Params()
	var b strings.Builder
	b.WriteString(c.Name)
	for _, a := range c.Args {
		if params[(a.Ordinal-1)%len(params)] == sqlkv.ParamLife {
			continue
		}
		fmt.Fprintf(&b, " %d=%v", a.Ordinal, a.Value)
	}
	return b.String()
}

// definite is the core's own list of classes only a refusing server
// produces (classify.go), written again so that the audit holds the core to
// it rather than reading it.
func definite(c sqlkv.Class) bool {
	switch c {
	case sqlkv.ClassConflict, sqlkv.ClassLockTimeout, sqlkv.ClassReadOnly, sqlkv.ClassStatementMissing,
		sqlkv.ClassUniqueViolation, sqlkv.ClassNumericOverflow, sqlkv.ClassInvalidInput,
		sqlkv.ClassSchemaDrift, sqlkv.ClassSchema, sqlkv.ClassAuth, sqlkv.ClassTooLarge:
		return true
	default:
		return false
	}
}

// expectAmbiguous distinguishes the outcomes of a sent, failed call of a write
// whose class is not definite.
//
// A PREPARE is a statement's own failure when database/sql prepared it for
// one run, as go-sql-driver with interpolateParams off makes it do for every
// statement with arguments outside the hot set: the executor cannot tell it
// from the run's. One the executor prepared through the pool, for the hot
// set, failed before anything ran.
func expectAmbiguous(v fakedb.Variant, c fakedb.Call, class sqlkv.Class) bool {
	w := v.Spec.Write
	switch c.Kind {
	case fakedb.KindExec, fakedb.KindQuery:
		return !c.InTx && w == sqlkv.WriteAutocommit
	case fakedb.KindPrepare:
		return !c.InTx && w == sqlkv.WriteAutocommit && !v.Hot(c.Name) && !fakedb.PrepareRefused(&fakedb.CodeError{Code: codes[class][v.Spec.Engine]})
	case fakedb.KindCommit:
		if w == sqlkv.WriteImmediate {
			return class == sqlkv.ClassIO || class == sqlkv.ClassCapacity
		}
		return true
	default:
		return false
	}
}

// pointInvokers are the foundation's operations as the retry audit calls
// them.
func pointInvokers() []AuditInvoker {
	return []AuditInvoker{
		{Op: "Get", Run: func(ctx context.Context, s *sqlkv.Store) error { _, _, err := s.Get(ctx, "k"); return err }},
		{Op: "View", Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, err := s.View(ctx, "k", func([]byte) error { return nil })
			return err
		}},
		{Op: "Set", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { return s.Set(ctx, "k", []byte("v")) }},
		{Op: "Delete", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { return s.Delete(ctx, "k") }},
		{Op: "Ping", Run: func(ctx context.Context, s *sqlkv.Store) error { return s.Ping(ctx) }},
	}
}

// batchInvokers are the batches-txn group's core operations as the retry
// audit calls them: the batches, the atomic batches and Txn.
func batchInvokers() []AuditInvoker {
	items := []iqkvs.SetItem{{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("2"), TTL: time.Minute}}
	txn := func(tx iqkvs.Tx) error {
		if _, _, err := tx.Get("a"); err != nil {
			return err
		}
		if err := tx.Set("b", []byte("2"), iqkvs.WriteOptions{TTL: time.Minute}); err != nil {
			return err
		}
		return tx.Delete("c")
	}
	return []AuditInvoker{
		{Op: "GetMany", Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, err := s.GetMany(ctx, []string{"a", "b"}, nil)
			return err
		}},
		{Op: "SetMany", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { return s.SetMany(ctx, items) }},
		{Op: "DeleteMany", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { return s.DeleteMany(ctx, []string{"a", "b"}) }},
		{Op: "AtomicSetMany", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { return s.AtomicSetMany(ctx, items) }},
		{Op: "AtomicDeleteMany", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			return s.AtomicDeleteMany(ctx, []string{"a", "b"})
		}},
		{Op: "Txn", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { return s.Txn(ctx, txn) }},
		{Op: "TxnWithOptions", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			return s.TxnWithOptions(ctx, iqkvs.TxnOptions{MaxAttempts: 2}, txn)
		}},
	}
}

// scanInvokers are the scans group's core operations as the retry audit
// calls them.
func scanInvokers() []AuditInvoker {
	walk := func(o iqkvs.ScanOptions) func(ctx context.Context, s *sqlkv.Store) error {
		return func(ctx context.Context, s *sqlkv.Store) error {
			for _, err := range s.Scan(ctx, o) {
				if err != nil {
					return err
				}
			}
			return nil
		}
	}
	return []AuditInvoker{
		{Op: "Scan", Run: walk(iqkvs.ScanOptions{Prefix: "k", Values: true, Limit: 10})},
		{Op: "ScanConsistent", Run: walk(iqkvs.ScanOptions{Prefix: "k", Values: true, Limit: 10, Consistent: true})},
		{Op: "Keys", Run: func(ctx context.Context, s *sqlkv.Store) error {
			for _, err := range s.Keys(ctx, iqkvs.ScanOptions{Start: "a", End: "z", Direction: iqkvs.Reverse, Unbounded: true}) {
				if err != nil {
					return err
				}
			}
			return nil
		}},
		{Op: "Len", Run: func(ctx context.Context, s *sqlkv.Store) error { _, err := s.Len(ctx); return err }},
		{Op: "Bytes", Run: func(ctx context.Context, s *sqlkv.Store) error { _, err := s.Bytes(ctx); return err }},
		{Op: "LenPrefix", Run: func(ctx context.Context, s *sqlkv.Store) error { _, err := s.LenPrefix(ctx, "k"); return err }},
		{Op: "Clear", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { return s.Clear(ctx) }},
		{Op: "DeletePrefix", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { return s.DeletePrefix(ctx, "k") }},
	}
}

// versionsInvokers are the versions group's core operations as the retry
// audit calls them.
func versionsInvokers() []AuditInvoker {
	version := func(s *sqlkv.Store) iqkvs.Version {
		return iqkvs.Version{Driver: s.Spec().Driver, Token: sqlkv.AppendToken(nil, s.Tag(), 7, 1)}
	}
	return []AuditInvoker{
		{Op: "GetVersioned", Run: func(ctx context.Context, s *sqlkv.Store) error { _, _, err := s.GetVersioned(ctx, "k"); return err }},
		{Op: "Revision", Run: func(ctx context.Context, s *sqlkv.Store) error { _, _, err := s.Revision(ctx, "k"); return err }},
		{Op: "Create", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, err := s.Create(ctx, "k", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{Op: "Replace", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, err := s.Replace(ctx, "k", []byte("v"), iqkvs.WriteOptions{PreserveTTL: true})
			return err
		}},
		{Op: "CompareAndSwap", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, _, err := s.CompareAndSwap(ctx, "k", version(s), []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{Op: "CompareAndSwapValue", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, err := s.CompareAndSwapValue(ctx, "k", []byte("old"), []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{Op: "CompareAndDelete", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, err := s.CompareAndDelete(ctx, "k", version(s))
			return err
		}},
		{Op: "Increment", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, err := s.Increment(ctx, "k", 1, 0)
			return err
		}},
		{Op: "Swap", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, _, err := s.Swap(ctx, "k", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
	}
}

// ttlInvokers are the ttl-point group's core operations as the retry audit
// calls them.
func ttlInvokers() []AuditInvoker {
	return []AuditInvoker{
		{Op: "SetTTL", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			return s.SetTTL(ctx, "k", []byte("v"), time.Minute)
		}},
		{Op: "Exists", Run: func(ctx context.Context, s *sqlkv.Store) error { _, err := s.Exists(ctx, "k"); return err }},
		{Op: "Expiration", Run: func(ctx context.Context, s *sqlkv.Store) error { _, err := s.Expiration(ctx, "k"); return err }},
		{Op: "Touch", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, err := s.Touch(ctx, "k", time.Minute)
			return err
		}},
		{Op: "GetAndTouch", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error {
			_, _, err := s.GetAndTouch(ctx, "k", time.Minute)
			return err
		}},
		{Op: "Persist", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { _, err := s.Persist(ctx, "k"); return err }},
		{Op: "Sweep", Write: true, Run: func(ctx context.Context, s *sqlkv.Store) error { _, err := s.Sweep(ctx, 10); return err }},
	}
}
