package sqlkvtest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest/fakedb"
	"github.com/iqhive/iqkvs/internal/testutil"
	"math"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"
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
	ctx := testutil.CleanupContext(t)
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
	ctx := testutil.CleanupContext(t)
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

// item12CloseScan is item 12 (Scan): Close called inside a Scan loop.
//
// The walk holds no connection across the caller's loop, except a
// consistent walk, which holds one for its snapshot. Either way Close inside
// the loop must return at once, the entries already yielded must be intact,
// and the walk must end: a plain walk reads no page after Close, so the page
// it asks for next is refused with ErrClosed; a consistent walk may finish
// from the snapshot it holds, and if it stops it says ErrClosed and nothing
// vaguer. Afterwards every operation is ErrClosed, the store holds no
// connection, and a store opened again over the same database is not kept
// out by anything the closed one held (Hooks.Reopen).
func item12CloseScan(t *testing.T, s Subject) {
	for _, c := range []struct {
		name             string
		values, keysOnly bool
		consistent       bool
	}{
		{name: "Scan", values: true},
		{name: "Keys", keysOnly: true},
		{name: "ScanConsistent", values: true, consistent: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			st, _ := s.open(t)
			sc, ok := iqkvs.FeaturesOf(st).Scanner()
			if !ok {
				t.Skip("item 12: the store offers no scan")
			}
			if c.consistent && !iqkvs.Inspect(st).Capabilities.Has(iqkvs.CapConsistentScan) {
				t.Skip("item 12: the store does not publish consistent_scan")
			}
			ctx := testutil.CleanupContext(t)
			const n = 8
			key := func(i int) string { return fmt.Sprintf("item12-%02d", i) }
			for i := range n {
				if err := st.Set(ctx, key(i), []byte(key(i))); err != nil {
					t.Fatal(err)
				}
			}
			o := iqkvs.ScanOptions{Prefix: "item12-", Unbounded: true, BatchSize: 1, Values: c.values, Consistent: c.consistent}
			type result struct {
				after   int
				err     error
				closeIn error
				bad     string
			}
			done := make(chan result, 1)
			go func() {
				var r result
				i, closed := 0, false
				check := func(k string, v []byte, err error) bool {
					if err != nil {
						r.err = err
						return false
					}
					if closed {
						r.after++
					}
					if k != key(i) || (c.values && string(v) != k) {
						r.bad = fmt.Sprintf("entry %d is %q", i, k)
					}
					i++
					if i == 2 && !closed {
						closed = true
						r.closeIn = iqkvs.Close(st)
					}
					return true
				}
				switch {
				case c.keysOnly:
					for k, err := range sc.Keys(ctx, o) {
						if !check(k, nil, err) {
							break
						}
					}
				default:
					for e, err := range sc.Scan(ctx, o) {
						if !check(e.Key, e.Value, err) {
							break
						}
					}
				}
				done <- r
			}()
			var r result
			select {
			case r = <-done:
			case <-time.After(30 * time.Second):
				t.Fatal("item 12: a walk with Close inside its loop did not end")
			}
			if r.closeIn != nil {
				t.Errorf("item 12: Close inside the walk: %v", r.closeIn)
			}
			if r.bad != "" {
				t.Errorf("item 12: the walk yielded a wrong entry around Close: %s", r.bad)
			}
			switch {
			case c.consistent:
				if r.err != nil && !errors.Is(r.err, iqkvs.ErrClosed) {
					t.Errorf("item 12: a consistent walk stopped by Close says %v, not ErrClosed", r.err)
				}
				if r.err == nil && r.after != n-2 {
					t.Errorf("item 12: a consistent walk that went on after Close yielded %d of the %d entries left", r.after, n-2)
				}
			default:
				if !errors.Is(r.err, iqkvs.ErrClosed) {
					t.Errorf("item 12: the page asked for after Close: %v, want ErrClosed", r.err)
				}
				if r.after != 0 {
					t.Errorf("item 12: a plain walk of one-row pages yielded %d entries after Close", r.after)
				}
			}
			if _, _, err := st.Get(context.Background(), key(0)); !errors.Is(err, iqkvs.ErrClosed) {
				t.Errorf("item 12: Get after Close inside a walk: %v, want ErrClosed", err)
			}
			if oc, ok := st.(interface{ OpenConnections() int }); ok && !s.Borrowed {
				deadline := time.Now().Add(5 * time.Second)
				for oc.OpenConnections() > 0 && time.Now().Before(deadline) {
					time.Sleep(10 * time.Millisecond)
				}
				if got := oc.OpenConnections(); got > 0 {
					t.Errorf("item 12: the store holds %d connections after the walk Close stopped", got)
				}
			}
			if s.Hooks.Reopen != nil {
				again := s.Hooks.Reopen(t, st)
				if _, found, err := again.Get(ctx, key(0)); err != nil || !found {
					t.Errorf("item 12: the store opened again after Close inside a walk: found=%v err=%v", found, err)
				}
			}
		})
	}
}

// item12CloseTxn is item 12 (Txn): Close called from inside a transaction's
// function returns at once, without waiting for the transaction that holds
// a connection; the handle refuses everything after it; the transaction
// commits nothing and returns ErrClosed, definitely; and a transaction
// begun after it is refused.
func item12CloseTxn(t *testing.T, s Subject) {
	st, _ := s.open(t)
	tr, ok := iqkvs.FeaturesOf(st).Transactor()
	if !ok {
		t.Skip("item 12: the store offers no transactions")
	}
	closer, ok := st.(interface{ Close() error })
	if !ok {
		t.Skip("item 12: the store cannot be closed")
	}
	ctx := testutil.CleanupContext(t)
	if err := st.Set(ctx, "item12-k", []byte("before")); err != nil {
		t.Fatal(err)
	}
	var raw Raw
	if s.Raw != nil {
		raw = s.Raw(t, st)
		defer func() { _ = raw.Close() }()
	}
	err := tr.Txn(ctx, func(tx iqkvs.Tx) error {
		if err := tx.Set("item12-k", []byte("inside"), iqkvs.WriteOptions{}); err != nil {
			return err
		}
		start := time.Now()
		if err := closer.Close(); err != nil {
			t.Errorf("item 12: Close inside a transaction: %v", err)
		}
		if took := time.Since(start); took > time.Second {
			t.Errorf("item 12: Close inside a transaction took %v; it must not wait for the transaction", took)
		}
		if _, _, err := tx.Get("item12-other"); !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("item 12: a read after Close inside the transaction: %v", err)
		}
		if err := tx.Set("item12-other", []byte("v"), iqkvs.WriteOptions{}); !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("item 12: a write after Close inside the transaction: %v", err)
		}
		return nil
	})
	if !errors.Is(err, iqkvs.ErrClosed) || iqkvs.IsAmbiguous(err) {
		t.Errorf("item 12: a transaction whose store closed under it returned %v", err)
	}
	if err := tr.Txn(ctx, func(iqkvs.Tx) error { return nil }); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("item 12: a transaction begun after Close: %v", err)
	}
	if raw == nil {
		t.Log("item 12: the subject has no raw reach, so what the closed store kept is not checked")
		return
	}
	rows, err := raw.Rows(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if string(r.Key) == "item12-k" && string(r.Value) != "before" {
			t.Errorf("item 12: the transaction the store closed under committed %q", r.Value)
		}
		if string(r.Key) == "item12-other" {
			t.Error("item 12: a write refused after Close was committed")
		}
	}
}

// item12CloseView is item 12 (View): Close called inside View, a callback
// that panics, and the claim that View lends rather than copies.
//
// Close inside the callback must neither deadlock nor pull the value out
// from under it: the connection is closed when View releases it. A panic
// must release the connection on its way out, or a few of them would empty
// the pool and the next operation would wait for ever. And a View of a large
// value must allocate far less than the value, or the capability is a Get
// with extra steps.
func item12CloseView(t *testing.T, s Subject) {
	t.Run("Close", func(t *testing.T) { closeInsideView(t, s) })
	t.Run("Panic", func(t *testing.T) { panicInsideView(t, s) })
	t.Run("Lends", func(t *testing.T) { viewLends(t, s) })
}

// viewer opens a store with one key and returns its View.
func viewer(t *testing.T, s Subject, value []byte) (iqkvs.Store, iqkvs.Viewer) {
	t.Helper()
	st, _ := s.open(t)
	v, ok := iqkvs.FeaturesOf(st).Viewer()
	if !ok {
		t.Skip("the store does not offer View at its default configuration")
	}
	if err := st.Set(testutil.CleanupContext(t), "k", value); err != nil {
		t.Fatal(err)
	}
	return st, v
}

func closeInsideView(t *testing.T, s Subject) {
	want := bytes.Repeat([]byte("v"), 4096)
	st, v := viewer(t, s, want)
	ctx, cancel := context.WithTimeout(testutil.CleanupContext(t), 30*time.Second)
	defer cancel()
	done := make(chan struct{})
	var (
		found     bool
		err       error
		intact    bool
		closeErrs error
	)
	go func() {
		defer close(done)
		found, err = v.View(ctx, "k", func(b []byte) error {
			closeErrs = iqkvs.Close(st)
			intact = bytes.Equal(b, want)
			return nil
		})
	}()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("View with Close inside its callback did not return")
	}
	if closeErrs != nil {
		t.Errorf("Close inside View: %v", closeErrs)
	}
	if !intact {
		t.Error("the value changed under the callback when Close ran inside it")
	}
	if err != nil && !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("View whose callback closed the store: found %v, %v; want the value or ErrClosed", found, err)
	}
	if _, _, err := st.Get(ctx, "k"); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("Get after Close inside View: %v, want ErrClosed", err)
	}
}

func panicInsideView(t *testing.T, s Subject) {
	st, v := viewer(t, s, []byte("v"))
	ctx, cancel := context.WithTimeout(testutil.CleanupContext(t), 30*time.Second)
	defer cancel()
	for range 64 {
		func() {
			defer func() {
				if r := recover(); r != "boom" {
					t.Fatalf("View's callback panicked with boom and View panicked with %v", r)
				}
			}()
			_, _ = v.View(ctx, "k", func([]byte) error { panic("boom") })
		}()
	}
	if err := st.Set(ctx, "k", []byte("after")); err != nil {
		t.Fatalf("Set after 64 Views that panicked: %v", err)
	}
	if got, _, err := st.Get(ctx, "k"); err != nil || string(got) != "after" {
		t.Fatalf("Get after 64 Views that panicked: %q, %v", got, err)
	}
}

func viewLends(t *testing.T, s Subject) {
	const size = 1 << 20
	st, v := viewer(t, s, bytes.Repeat([]byte{0xA5}, size))
	ctx := testutil.CleanupContext(t)
	// The least of several rounds: a round can also pay for allocation that
	// has nothing to do with the read, such as a fresh receive buffer after a
	// collection emptied the client's pools, and failed the full suite once
	// on PostgreSQL 15 when this took one round.
	measure := func(fn func() int) uint64 {
		if fn() != size {
			t.Fatal("the read did not deliver the value")
		}
		least := uint64(math.MaxUint64)
		for range 5 {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			const runs = 8
			for range runs {
				fn()
			}
			runtime.ReadMemStats(&after)
			least = min(least, (after.TotalAlloc-before.TotalAlloc)/runs)
		}
		return least
	}
	viewed := measure(func() int {
		n := 0
		if _, err := v.View(ctx, "k", func(b []byte) error { n = len(b); return nil }); err != nil {
			t.Fatal(err)
		}
		return n
	})
	got := measure(func() int {
		b, _, err := st.Get(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		return len(b)
	})
	// Get copies the value out of whatever the client received it into, and
	// View must not: whatever the client allocates to receive it, both pay.
	if viewed+size/2 > got {
		t.Errorf("a View of a %d-byte value allocated %d bytes and a Get %d: View copies as Get does", size, viewed, got)
	}
}
