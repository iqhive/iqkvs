package sqlkvtest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest/fakedb"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// item25PreparedBudget is item 25: MySQL's prepared hot set fits the
// server's room for prepared statements. Each store's set is sized at Open
// against the server's headroom, max_prepared_stmt_count less
// Prepared_stmt_count, and its pool size, counting the one statement each
// connection prepares for a run outside the hot set, so that the store with
// every connection open fits the room it saw. The room is read, not
// reserved: stores that open before the ones already open have prepared
// what they will each see the same room, and together can keep more than
// it. A PREPARE the server refuses (1461) is then a definite capacity
// failure, never ambiguous and never followed by a second PREPARE:
// go-sql-driver with interpolateParams off prepares every statement with
// arguments, so there is no unprepared path to fall back to.
//
//   - Refused: the refusal, over the fake driver, which refuses a PREPARE
//     as a full server does.
//   - Sized: a store sized against a room the test names
//     (Hooks.OpenBudget), because the server's room is the one thing a test
//     on a shared server may not take, keeps a hot set each connection fits
//     beside the statement outside it.
//   - ServerRoom: a store opened as Open ships is sized against the room the
//     server reports (Hooks.ServerRoom).
//   - ManyStores: stores opened one after another, each after the ones
//     before it have prepared everything they keep, each sized against the
//     room those left as the server counts it (Hooks.Prepared), each keep at
//     most that room, and together fit it.
func item25PreparedBudget(t *testing.T, s Subject) {
	if s.Engine != sqlkv.EngineMySQL {
		t.Skip("item 25: MySQL's max_prepared_stmt_count")
	}
	t.Run("Refused", func(t *testing.T) { preparedRefused(t) })
	if s.Hooks.OpenBudget == nil || s.Hooks.HotSet == nil {
		t.Skip("item 25: the subject supplies no OpenBudget or HotSet hook")
	}
	t.Run("Sized", func(t *testing.T) {
		const conns = 8
		for _, room := range []int64{4000, 300, 40, 9, 0} {
			st := s.Hooks.OpenBudget(t, room, conns)
			hot := s.Hooks.HotSet(st)
			if per := room / conns; int64(hot) > max(per-1, 0) {
				t.Errorf("item 25: with room for %d statements and %d connections, the hot set holds %d, beyond the %d a connection may keep beside the one it prepares for a run outside it",
					room, conns, hot, max(per-1, 0))
			}
			if room == 4000 && hot == 0 {
				t.Errorf("item 25: with room for %d statements and %d connections, the hot set is empty", room, conns)
			}
			exercise(t, st, conns)
		}
	})
	t.Run("ServerRoom", func(t *testing.T) { preparedServerRoom(t, s) })
	t.Run("ManyStores", func(t *testing.T) { preparedManyStores(t, s) })
}

// preparedServerRoom opens a store as Open ships, sized against the server's
// own room, with a pool so large that each connection's share of the room is
// below the configured hot set, which must then be cut to that share. The
// pool is a bound and opens nothing it is not asked for. Other clients of a
// shared server prepare and close statements meanwhile, so the room is read
// before and after the store opens, and the larger is the bound.
func preparedServerRoom(t *testing.T, s Subject) {
	if s.Hooks.ServerRoom == nil {
		t.Skip("item 25: the subject supplies no ServerRoom hook")
	}
	const share = 20
	before := s.Hooks.ServerRoom(t)
	if before < 2*share {
		t.Skipf("item 25: the server has room for %d prepared statements, too few to share out", before)
	}
	conns := int(before / share)
	st := s.Hooks.OpenBudget(t, -1, conns)
	after := s.Hooks.ServerRoom(t)
	hot := s.Hooks.HotSet(st)
	if bound := max(before, after)/int64(conns) - 1; int64(hot) > bound {
		t.Errorf("item 25: with the server's room for %d statements (%d after Open) and %d connections, the hot set holds %d, beyond the %d a connection may keep beside the one it prepares for a run outside it",
			before, after, conns, hot, bound)
	}
	if hot == 0 {
		t.Errorf("item 25: with the server's room for %d statements and %d connections, the hot set is empty", before, conns)
	}
}

// preparedManyStores opens stores one after another against one room, each
// sized against what the ones before it left as the server counts it, and
// each opened only after the ones before it have prepared everything they
// keep: one connection each, on which every operation is run (exerciseAll).
// Each must keep at most the room it was sized against and at most its hot
// set and the statement outside it, and together they must fit the room.
//
// What a store keeps is what the exercise prepares of its hot set, so the
// check can fail only where a store whose set ignored its room would keep
// more than it was given. A reference store, sized against more room than
// the configured set needs, measures that footprint first, and the room is
// chosen below twice it: every store after the first is given less than an
// untrimmed set keeps.
func preparedManyStores(t *testing.T, s Subject) {
	if s.Hooks.Prepared == nil || s.Hooks.Sweep == nil {
		t.Skip("item 25: the subject supplies no Prepared or Sweep hook")
	}
	ref := s.Hooks.OpenBudget(t, 4000, 1)
	exerciseAll(t, s, ref)
	full := s.Hooks.Prepared(t, ref)
	if full < 0 {
		t.Skip("item 25: the server cannot say what a store has prepared (MariaDB's performance_schema is off)")
	}
	t.Logf("item 25: a store whose hot set of %d is not cut keeps %d prepared after the exercise", s.Hooks.HotSet(ref), full)
	if full < 4 {
		t.Fatalf("item 25: the exercise prepared %d statements of an uncut hot set, too few to tell a set cut to its room from one that is not", full)
	}
	const stores = 3
	room := int64(full + full/2)
	left, total := room, 0
	for i := range stores {
		if left < 1 {
			break
		}
		st := s.Hooks.OpenBudget(t, left, 1)
		exerciseAll(t, s, st)
		n := s.Hooks.Prepared(t, st)
		hot := s.Hooks.HotSet(st)
		t.Logf("item 25: store %d, sized against room for %d, has a hot set of %d and keeps %d prepared", i, left, hot, n)
		if int64(n) > left {
			t.Errorf("item 25: store %d, sized against room for %d statements on one connection, keeps %d prepared", i, left, n)
		}
		if n > hot+1 {
			t.Errorf("item 25: store %d keeps %d statements prepared on one connection with a hot set of %d: beyond one outside it", i, n, hot)
		}
		total += n
		left = room - int64(total)
	}
	if int64(total) > room {
		t.Errorf("item 25: %d stores sized one after another against room for %d statements keep %d prepared", stores, room, total)
	}
}

// exerciseAll runs, from one goroutine, an operation for each statement a
// hot set can hold, every row bucket of the batch statements included, so
// that a store with one connection prepares its whole hot set on it. It
// fails on any error: with the budget held, the server always has room.
func exerciseAll(t *testing.T, s Subject, st iqkvs.Store) {
	t.Helper()
	ctx := testutil.CleanupContext(t)
	f := iqkvs.FeaturesOf(st)
	must := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("item 25: %s on a store within its budget: %v", what, err)
		}
	}
	const k = "item25-all"
	must("Set", st.Set(ctx, k, []byte("1")))
	_, _, err := st.Get(ctx, k)
	must("Get", err)
	if ex, ok := f.Exister(); ok {
		_, err := ex.Exists(ctx, k)
		must("Exists", err)
	}
	if tw, ok := f.TTLWriter(); ok {
		must("SetTTL", tw.SetTTL(ctx, k, []byte("1"), time.Hour))
		// A key that lapses, for Create to reclaim.
		must("SetTTL", tw.SetTTL(ctx, k+"-lapsed", []byte("1"), time.Millisecond))
	}
	if er, ok := f.ExpirationReader(); ok {
		_, err := er.Expiration(ctx, k)
		must("Expiration", err)
	}
	if tc, ok := f.Toucher(); ok {
		_, err := tc.Touch(ctx, k, time.Hour)
		must("Touch", err)
	}
	if pe, ok := f.Persister(); ok {
		_, err := pe.Persist(ctx, k)
		must("Persist", err)
	}
	if vr, ok := f.VersionedReader(); ok {
		vv, _, err := vr.GetVersioned(ctx, k)
		must("GetVersioned", err)
		if cas, ok := f.CompareAndSwapper(); ok {
			_, _, err := cas.CompareAndSwap(ctx, k, vv.Version, []byte("2"), iqkvs.WriteOptions{})
			must("CompareAndSwap", err)
		}
	}
	if co, ok := f.Counter(); ok {
		for range 2 {
			_, err := co.Increment(ctx, k+"-n", 1, 0)
			must("Increment", err)
		}
	}
	if cw, ok := f.ConditionalWriter(); ok {
		_, err := cw.Create(ctx, k+"-c", []byte("1"), iqkvs.WriteOptions{})
		must("Create", err)
		time.Sleep(20 * time.Millisecond)
		_, err = cw.Create(ctx, k+"-lapsed", []byte("1"), iqkvs.WriteOptions{})
		must("Create over a lapsed key", err)
		_, err = cw.Replace(ctx, k, []byte("3"), iqkvs.WriteOptions{})
		must("Replace", err)
	}
	if vr, ok := f.VersionedReader(); ok {
		if cas, ok := f.CompareAndSwapper(); ok {
			vv, _, err := vr.GetVersioned(ctx, k+"-c")
			must("GetVersioned", err)
			_, err = cas.CompareAndDelete(ctx, k+"-c", vv.Version)
			must("CompareAndDelete", err)
		}
	}
	// Every row bucket of the batch statements: a read or delete of n keys
	// takes the smallest bucket that holds n, and a SetMany of exactly one
	// bucket's rows is one autocommit statement, which prepares that bucket
	// and keeps it. A SetMany of any other size runs its buckets inside a
	// transaction, which prepares none that no run outside one has, so each
	// bucket is written as a batch of its own, 255 keys in all.
	sizes := []int{1, 2, 3, 5, 9, 17, 33, 65}
	keys := make([]string, 255)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s-b%03d", k, i)
	}
	if bw, ok := f.BatchWriter(); ok {
		at := 0
		for _, n := range []int{1, 2, 4, 8, 16, 32, 64, 128} {
			items := make([]iqkvs.SetItem, n)
			for i, key := range keys[at : at+n] {
				items[i] = iqkvs.SetItem{Key: key, Value: []byte("b")}
			}
			must("SetMany", bw.SetMany(ctx, items))
			at += n
		}
	}
	if br, ok := f.BatchReader(); ok {
		for _, n := range sizes {
			_, err := br.GetMany(ctx, keys[:n], nil)
			must("GetMany", err)
		}
	}
	if sc, ok := f.Scanner(); ok {
		// Forward and reverse, values and keys, over a prefix, and a scan
		// with no upper bound.
		for _, o := range []iqkvs.ScanOptions{
			{Prefix: k, Limit: 10, Values: true},
			{Prefix: k, Limit: 10, Values: true, Direction: iqkvs.Reverse},
			{Start: k, Limit: 10, Values: true},
		} {
			for _, err := range sc.Scan(ctx, o) {
				must("Scan", err)
			}
		}
		for _, o := range []iqkvs.ScanOptions{
			{Prefix: k, Limit: 10},
			{Prefix: k, Limit: 10, Direction: iqkvs.Reverse},
		} {
			for _, err := range sc.Keys(ctx, o) {
				must("Keys", err)
			}
		}
	}
	if sz, ok := f.Sizer(); ok {
		_, err := sz.Len(ctx)
		must("Len", err)
	}
	_, err = s.Hooks.Sweep(ctx, st, 10)
	must("Sweep", err)
	if bw, ok := f.BatchWriter(); ok {
		at := 0
		for _, n := range sizes {
			must("DeleteMany", bw.DeleteMany(ctx, keys[at:at+n]))
			at += n
		}
	}
	must("Delete", st.Delete(ctx, k))
}

// exercise runs every operation the store offers from conns goroutines at
// once, so that each connection prepares what the hot set holds, and fails
// on any error: with the budget held, the server always has room.
func exercise(t *testing.T, st iqkvs.Store, conns int) {
	t.Helper()
	ctx := testutil.CleanupContext(t)
	f := iqkvs.FeaturesOf(st)
	var wg sync.WaitGroup
	errs := make([]error, conns)
	for g := range conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			k := fmt.Sprintf("item25-%d", g)
			run := func(err error) bool {
				if err != nil {
					errs[g] = err
					return false
				}
				return true
			}
			for range 3 {
				if !run(st.Set(ctx, k, []byte("1"))) {
					return
				}
				if _, _, err := st.Get(ctx, k); !run(err) {
					return
				}
				if ex, ok := f.Exister(); ok {
					if _, err := ex.Exists(ctx, k); !run(err) {
						return
					}
				}
				if tw, ok := f.TTLWriter(); ok && !run(tw.SetTTL(ctx, k, []byte("1"), time.Hour)) {
					return
				}
				if vr, ok := f.VersionedReader(); ok {
					vv, _, err := vr.GetVersioned(ctx, k)
					if !run(err) {
						return
					}
					if cas, ok := f.CompareAndSwapper(); ok {
						if _, _, err := cas.CompareAndSwap(ctx, k, vv.Version, []byte("2"), iqkvs.WriteOptions{}); !run(err) {
							return
						}
					}
				}
				if co, ok := f.Counter(); ok {
					if _, err := co.Increment(ctx, k+"-n", 1, 0); !run(err) {
						return
					}
				}
				if br, ok := f.BatchReader(); ok {
					if _, err := br.GetMany(ctx, []string{k, k + "-n", "absent"}, nil); !run(err) {
						return
					}
				}
				if bw, ok := f.BatchWriter(); ok {
					if !run(bw.SetMany(ctx, []iqkvs.SetItem{{Key: k + "-a", Value: []byte("a")}, {Key: k + "-b", Value: []byte("b")}})) {
						return
					}
				}
				if sc, ok := f.Scanner(); ok {
					for _, err := range sc.Keys(ctx, iqkvs.ScanOptions{Prefix: k, Limit: 10}) {
						if !run(err) {
							return
						}
					}
				}
				if !run(st.Delete(ctx, k)) {
					return
				}
			}
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Errorf("item 25: an operation on a store within its budget failed: %v", err)
		}
	}
}

// preparedRefused runs the refusal over the fake driver: a server out of
// room refuses every PREPARE with 1461, which is a definite capacity
// failure, never ambiguous, and is not followed by a second PREPARE of the
// same statement or by running it, for a statement in the hot set and for
// one outside it, and the store works again once the server has room.
func preparedRefused(t *testing.T) {
	spec := fakedb.FakeSpec(sqlkv.EngineMySQL)
	var (
		mu   sync.Mutex
		full = true
	)
	fake := fakedb.New(fakedb.Options{ReplaySafe: true, PrepareArgs: true, Script: func(c *fakedb.Call) fakedb.Result {
		mu.Lock()
		defer mu.Unlock()
		if c.Kind == fakedb.KindPrepare && full {
			return fakedb.Result{Err: &fakedb.CodeError{Code: "1461"}}
		}
		if c.Kind == fakedb.KindExec {
			return fakedb.Result{Affected: 1}
		}
		return fakedb.Result{}
	}})
	x, err := sqlkv.NewSQLDB(sqlkv.SQLDBOptions{
		DB: fake.DB(), Owned: true, ReplaySafe: true, Arrays: spec.Arrays,
		Prepare: func(r *sqlkv.Rendered) bool { return r.ID == sqlkv.StmtSet },
		PrepareRefused: func(err error) bool {
			var ce *fakedb.CodeError
			return errors.As(err, &ce) && ce.Code == "1461"
		},
		TextPrepares: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	st, err := sqlkv.New(sqlkv.Options{Spec: spec, Exec: x})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	ctx := context.Background()
	for _, c := range []struct {
		name string
		stmt string
		run  func() error
	}{
		{"Set, in the hot set", "set", func() error { return st.Set(ctx, "k", []byte("v")) }},
		{"Delete, outside it", "delete", func() error { return st.Delete(ctx, "k") }},
	} {
		before := len(fake.Calls())
		err := c.run()
		switch {
		case err == nil:
			t.Errorf("item 25: %s succeeded on a server out of room", c.name)
		case !errors.Is(err, iqkvs.ErrCapacity):
			t.Errorf("item 25: %s refused for want of room says %v, not ErrCapacity", c.name, err)
		case iqkvs.IsAmbiguous(err):
			t.Errorf("item 25: %s refused at PREPARE is ambiguous: %v", c.name, err)
		}
		prepares, runs := 0, 0
		for _, call := range fake.Calls()[before:] {
			switch {
			case call.Name != c.stmt:
			case call.Kind == fakedb.KindPrepare:
				prepares++
			case call.Kind == fakedb.KindExec || call.Kind == fakedb.KindQuery:
				runs++
			}
		}
		if prepares != 1 || runs != 0 {
			t.Errorf("item 25: %s on a server out of room sent %d PREPAREs and ran %d times; want one PREPARE and no run", c.name, prepares, runs)
		}
		if fake.Applied(c.stmt) != 0 {
			t.Errorf("item 25: %s refused at PREPARE was applied", c.name)
		}
	}
	mu.Lock()
	full = false
	mu.Unlock()
	if err := st.Set(ctx, "k", []byte("v")); err != nil {
		t.Errorf("item 25: Set once the server has room: %v", err)
	}
	if fake.Applied("set") != 1 {
		t.Errorf("item 25: Set once the server has room was applied %d times", fake.Applied("set"))
	}
}
