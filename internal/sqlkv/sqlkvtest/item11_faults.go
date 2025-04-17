package sqlkvtest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest/fakedb"
)

// item11Faults is item 11: faults on the fake driver: a cut after send is
// ambiguous, ErrBadConn after send is never replayed, a COMMIT cut, a
// context cancelled between Query and Next.
//
// Each runs over every variant of the subject's engine (fakedb.Variants),
// against every operation the audit invokes (AuditInvokers), at every call
// the fault can strike:
//
//   - Cut: a write statement the server applied, outside a transaction,
//     then the connection lost: the write reports Ambiguous and was applied
//     once.
//   - BadConn: the same with driver.ErrBadConn, from a pool whose driver
//     returns it after sending (lib/pq's, and any the executor is not told
//     is replay-safe): database/sql would send it again on another
//     connection, so the executor pins writes, and the write is applied
//     once and reports Ambiguous.
//   - CommitCut: a COMMIT the server applied, then the connection lost:
//     Ambiguous, every write of the transaction applied once, and none sent
//     again.
//   - CancelBeforeNext: the caller's context cancelled after a statement
//     returned its rows and before the first was read: the operation stops
//     with an error that is the context's, never hangs or leaves a
//     connection behind, and is Ambiguous exactly when the statement was a
//     write the server applied outside a transaction.
//
// On a networked engine the subject may add the real network (Hooks.Kill):
// a write waiting for a row lock the test holds (Hooks.Hold) has its server
// connection killed, after it was sent; it reports Ambiguous, and the row
// shows it was not applied. A transaction's statement killed the same way
// is definite: the transaction cannot commit after it.
//
// The fake is a database/sql driver, so the fake-driver half holds the core
// over the database/sql executor alone. SQLite's native executor and the
// pgx one PostgreSQL's Open runs on say for themselves what reached the
// engine, so the subject may add a COMMIT that fails after the engine
// received it, through the engine itself (Hooks.CommitFault): every write
// whose COMMIT failed so reports Ambiguous, and the store goes on.
//
// The fake-driver half runs once a process for each engine, as item 17
// does, and the root module's own test runs it for every engine.
func item11Faults(t *testing.T, s Subject) {
	t.Run("Fake", func(t *testing.T) {
		if first, ran := fakeRan.LoadOrStore("11/"+s.Engine.String(), s.Name); ran {
			t.Skipf("item 11: the fake-driver faults of %v ran for the subject %v; they are the same for this one", s.Engine, first)
		}
		RunFaults(t, s.Engine)
	})
	t.Run("Network", func(t *testing.T) { networkFaults(t, s) })
	t.Run("Commit", func(t *testing.T) { commitFaults(t, s) })
}

// RunFaults runs item 11's fake-driver cases for every variant of an engine.
func RunFaults(t *testing.T, e sqlkv.Engine) {
	for _, v := range fakedb.Variants(e) {
		t.Run(v.Name, func(t *testing.T) {
			t.Parallel() // each run has a fake of its own
			t.Run("Cut", func(t *testing.T) { faultEach(t, v, fakedb.FaultAfterApply) })
			t.Run("BadConn", func(t *testing.T) {
				lib := v
				lib.Fake.ReplaySafe, lib.Exec.ReplaySafe = false, false
				faultEach(t, lib, fakedb.FaultBadConnAfterApply)
			})
			t.Run("CommitCut", func(t *testing.T) { faultEach(t, v, fakedb.FaultCommitCut) })
			t.Run("CancelBeforeNext", func(t *testing.T) { faultEach(t, v, fakedb.FaultCancelBeforeNext) })
		})
	}
}

// faultEach strikes every call of every operation that the fault applies to
// with it, once per run, and holds the run to the fault's rule.
func faultEach(t *testing.T, v fakedb.Variant, f fakedb.Fault) {
	struck := 0
	for _, inv := range AuditInvokers() {
		base := runFaulted(t, v, inv, -1, f)
		if base.err != nil {
			continue // the audit reports an operation that fails unprovoked
		}
		for at, c := range base.calls {
			if !faultApplies(f, c) {
				continue
			}
			r := runFaulted(t, v, inv, at, f)
			if r.faulted < 0 {
				continue
			}
			struck++
			checkFault(t, v, inv, f, r)
		}
	}
	if struck == 0 {
		t.Fatalf("item 11: no operation on %s made a call the fault applies to", v.Name)
	}
}

// faultApplies says whether a fault can strike a call: a cut or ErrBadConn
// an applied write statement, a COMMIT cut a COMMIT, and a cancellation a
// query.
func faultApplies(f fakedb.Fault, c fakedb.Call) bool {
	switch f {
	case fakedb.FaultAfterApply, fakedb.FaultBadConnAfterApply:
		return (c.Kind == fakedb.KindExec || c.Kind == fakedb.KindQuery) && writes[c.Name]
	case fakedb.FaultCommitCut:
		return c.Kind == fakedb.KindCommit
	case fakedb.FaultCancelBeforeNext:
		return c.Kind == fakedb.KindQuery
	default:
		return false
	}
}

// faultRun is one faulted run and what the fake saw.
type faultRun struct {
	auditRun
	// pending are the write statements of the transaction a COMMIT cut
	// struck, which that COMMIT applied.
	pending []string
	// open is the store's connection count after Close.
	open int
}

// runFaulted runs inv once over a fresh fake of the variant, with the fault
// at call index at (none when at is negative).
func runFaulted(t *testing.T, v fakedb.Variant, inv AuditInvoker, at int, f fakedb.Fault) faultRun {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	opCtx, opCancel := context.WithCancel(ctx)
	defer opCancel()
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
		r := answer(v.Spec.Engine, c)
		if i == at && faultApplies(f, *c) {
			faulted = i
			r.Fault = f
			if f == fakedb.FaultCancelBeforeNext {
				r.Cancel = opCancel
			}
		}
		return r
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
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- inv.Run(opCtx, st) }()
	var runErr error
	select {
	case runErr = <-done:
	case <-ctx.Done():
		t.Fatalf("item 11: %s on %s did not return within 10 seconds", inv.Op, v.Name)
	}
	_ = st.Close()
	r := faultRun{auditRun: auditRun{err: runErr, calls: fake.Calls(), applied: map[string]int{}}, open: x.OpenConnections()}
	mu.Lock()
	r.faulted = faulted
	mu.Unlock()
	for _, e := range sqlkv.Catalog() {
		if n := fake.Applied(e.Name); n > 0 {
			r.applied[e.Name] = n
		}
	}
	if r.faulted >= 0 && r.calls[r.faulted].Kind == fakedb.KindCommit {
		conn := r.calls[r.faulted].Conn
		for i := r.faulted - 1; i >= 0; i-- {
			c := r.calls[i]
			if c.Conn != conn {
				continue
			}
			if c.Kind == fakedb.KindBegin {
				break
			}
			if (c.Kind == fakedb.KindExec || c.Kind == fakedb.KindQuery) && writes[c.Name] {
				r.pending = append(r.pending, c.Name)
			}
		}
	}
	return r
}

// checkFault holds one faulted run to its fault's rule.
func checkFault(t *testing.T, v fakedb.Variant, inv AuditInvoker, f fakedb.Fault, r faultRun) {
	t.Helper()
	fc := r.calls[r.faulted]
	where := fmt.Sprintf("%s on %s, faulted at call %d (%s %s, in a transaction %v)", inv.Op, v.Name, r.faulted, fc.Kind, fc.Name, fc.InTx)
	fail := func(format string, args ...any) {
		t.Helper()
		t.Errorf("item 11: %s: %s", where, fmt.Sprintf(format, args...))
	}
	if r.open > 0 {
		fail("the store still held %d connections after Close", r.open)
	}
	distinct := distinctSends(r.calls)
	for name, n := range r.applied {
		if writes[name] && n > distinct[name] {
			fail("%s was applied %d times, sent with %d distinct arguments", name, n, distinct[name])
		}
	}
	// Nothing the fault may have applied is sent again.
	if f != fakedb.FaultCancelBeforeNext {
		for i, c := range r.calls[r.faulted+1:] {
			if (c.Kind == fakedb.KindExec || c.Kind == fakedb.KindQuery) && writes[c.Name] &&
				(c.Name == fc.Name || slices.Contains(r.pending, c.Name)) {
				fail("%s was sent again at call %d after a failure that may have applied it", c.Name, r.faulted+1+i)
			}
		}
	}
	if r.err == nil {
		fail("the operation succeeded")
		return
	}
	var oe *iqkvs.OpError
	ok := errors.As(r.err, &oe)
	if !ok {
		fail("the error is not an *iqkvs.OpError: %v", r.err)
		return
	}
	switch f {
	case fakedb.FaultAfterApply, fakedb.FaultBadConnAfterApply:
		want := inv.Write && !fc.InTx && v.Spec.Write == sqlkv.WriteAutocommit
		if oe.Ambiguous != want {
			fail("Ambiguous is %v, want %v: %v", oe.Ambiguous, want, r.err)
		}
		if !fc.InTx && r.applied[fc.Name] == 0 {
			fail("the cut write was not applied, so the fault was not the one meant")
		}
	case fakedb.FaultCommitCut:
		if !inv.Write {
			break
		}
		if !oe.Ambiguous {
			fail("a COMMIT lost after the server applied it is definite: %v", r.err)
		}
		for _, name := range r.pending {
			if r.applied[name] == 0 {
				fail("%s, committed by the cut COMMIT, was not applied", name)
			}
		}
	case fakedb.FaultCancelBeforeNext:
		if !errors.Is(r.err, context.Canceled) {
			fail("cancelled between Query and Next, the error is not the context's: %v", r.err)
		}
		want := inv.Write && writes[fc.Name] && !fc.InTx && v.Spec.Write == sqlkv.WriteAutocommit
		if oe.Ambiguous != want {
			fail("Ambiguous is %v, want %v: %v", oe.Ambiguous, want, r.err)
		}
	default:
		// faultEach strikes with the four faults above alone.
	}
}

// networkFaults is item 11 on the real network: a write that waits for a
// row lock the test holds, with its server connection killed while it
// waits.
func networkFaults(t *testing.T, s Subject) {
	if s.Engine == sqlkv.EngineSQLite {
		t.Skip("item 11: SQLite has no network")
	}
	if s.Hooks.Kill == nil || s.Hooks.Hold == nil {
		t.Skip("item 11: the subject supplies no Kill or Hold hook")
	}
	st, _ := s.open(t)
	ctx := t.Context()
	f := iqkvs.FeaturesOf(st)
	cases := []struct {
		name  string
		write func(ctx context.Context, key string) error
		// inTxn says the statement killed was inside a transaction.
		inTxn bool
	}{
		{"Set", func(ctx context.Context, k string) error { return st.Set(ctx, k, []byte("store")) }, false},
		{"Delete", func(ctx context.Context, k string) error { return st.Delete(ctx, k) }, false},
	}
	if cw, ok := f.ConditionalWriter(); ok {
		cases = append(cases, struct {
			name  string
			write func(ctx context.Context, key string) error
			inTxn bool
		}{"Replace", func(ctx context.Context, k string) error {
			_, err := cw.Replace(ctx, k, []byte("store"), iqkvs.WriteOptions{})
			return err
		}, false})
	}
	if tx, ok := f.Transactor(); ok {
		cases = append(cases, struct {
			name  string
			write func(ctx context.Context, key string) error
			inTxn bool
		}{"Txn", func(ctx context.Context, k string) error {
			return tx.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Set(k, []byte("store"), iqkvs.WriteOptions{}) })
		}, true})
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			key := "item11-" + c.name
			if err := st.Set(ctx, key, []byte("before")); err != nil {
				t.Fatal(err)
			}
			commit := s.Hooks.Hold(t, st, key, []byte("held"))
			done := make(chan error, 1)
			go func() { done <- c.write(ctx, key) }()
			killed := 0
			deadline := time.Now().Add(10 * time.Second)
			for killed == 0 && time.Now().Before(deadline) {
				select {
				case err := <-done:
					_ = commit()
					t.Fatalf("item 11: %s returned (%v) while the test held its row", c.name, err)
				case <-time.After(50 * time.Millisecond):
				}
				killed = s.Hooks.Kill(t, st)
			}
			if killed == 0 {
				_ = commit()
				t.Fatalf("item 11: no server connection of the store was waiting for the held row")
			}
			var err error
			select {
			case err = <-done:
			case <-time.After(30 * time.Second):
				_ = commit()
				t.Fatal("item 11: the write whose connection was killed did not return")
			}
			if err := commit(); err != nil {
				t.Fatal(err)
			}
			if err == nil {
				t.Fatalf("item 11: %s succeeded although its server connection was killed", c.name)
			}
			switch {
			case c.inTxn && iqkvs.IsAmbiguous(err):
				t.Errorf("item 11: %s killed inside its transaction is ambiguous; the transaction cannot have committed: %v", c.name, err)
			case !c.inTxn && !iqkvs.IsAmbiguous(err):
				t.Errorf("item 11: %s killed after it was sent is definite: %v", c.name, err)
			}
			if v, _, gerr := st.Get(ctx, key); gerr != nil || string(v) != "held" {
				t.Errorf("item 11: after the kill the row holds %q (%v); the held write's value, not the killed one's", v, gerr)
			}
			// The store goes on: the killed connection was not pooled.
			if err := st.Set(ctx, key, []byte("after")); err != nil {
				t.Errorf("item 11: a write after the kill: %v", err)
			}
		})
	}
	CheckInvariants(t, s, st)
}

// commitFaults is item 11 through the engine: each write the store commits,
// a single statement or a transaction, with its COMMIT failing after the
// engine received it (Hooks.CommitFault). Nobody can say whether such a
// COMMIT took effect, so the write reports Ambiguous, and the store goes on.
func commitFaults(t *testing.T, s Subject) {
	if s.Hooks.CommitFault == nil {
		t.Skip("item 11: the subject supplies no CommitFault hook")
	}
	st, fail := s.Hooks.CommitFault(t)
	ctx := t.Context()
	f := iqkvs.FeaturesOf(st)
	type commitCase struct {
		name  string
		write func(key string) error
	}
	cases := []commitCase{
		{"Set", func(k string) error { return st.Set(ctx, k, []byte("faulted")) }},
		{"Delete", func(k string) error { return st.Delete(ctx, k) }},
	}
	if tx, ok := f.Transactor(); ok {
		cases = append(cases, commitCase{"Txn", func(k string) error {
			return tx.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Set(k, []byte("faulted"), iqkvs.WriteOptions{}) })
		}})
	}
	if bw, ok := f.BatchWriter(); ok {
		cases = append(cases, commitCase{"SetMany", func(k string) error {
			return bw.SetMany(ctx, []iqkvs.SetItem{{Key: k, Value: []byte("faulted")}, {Key: k + "-2", Value: []byte("faulted")}})
		}})
	}
	if ab, ok := f.AtomicBatcher(); ok {
		cases = append(cases, commitCase{"AtomicSetMany", func(k string) error {
			return ab.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: k, Value: []byte("faulted")}, {Key: k + "-2", Value: []byte("faulted")}})
		}})
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			key := "item11-commit-" + c.name
			if err := st.Set(ctx, key, []byte("before")); err != nil {
				t.Fatal(err)
			}
			struck, err := fail(func() error { return c.write(key) })
			switch {
			case !struck:
				t.Fatalf("item 11: %s returned (%v) without meeting the fault: the hook did not reach its COMMIT", c.name, err)
			case err == nil:
				t.Errorf("item 11: %s succeeded although its COMMIT failed", c.name)
			case !iqkvs.IsAmbiguous(err):
				t.Errorf("item 11: %s, whose COMMIT failed after the engine received it, reports a definite failure: %v", c.name, err)
			}
			if err := st.Set(ctx, key, []byte("after")); err != nil {
				t.Fatalf("item 11: a write after the failed COMMIT: %v", err)
			}
			if v, found, err := st.Get(ctx, key); err != nil || !found || string(v) != "after" {
				t.Errorf("item 11: after the failed COMMIT and a write, the key reads %q (found %v, %v)", v, found, err)
			}
		})
	}
}
