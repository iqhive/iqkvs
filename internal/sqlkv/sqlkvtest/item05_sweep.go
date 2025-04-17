package sqlkvtest

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// sweepPast is how far the clock moves past a deadline before a sweep: past
// the networked engines' default grace of a minute.
const sweepPast = 2 * time.Minute

// item05cSweep holds Sweep to removing exactly the rows that lapsed, at most
// the limit it is given, and never a key written again: before the sweep,
// or while it runs, holding the row's lock.
func item05cSweep(t *testing.T, s Subject) {
	if s.Hooks.Sweep == nil {
		t.Skip("item 5c: the subject supplies no Sweep hook")
	}
	st, clock := s.open(t)
	ctx := t.Context()
	ttlw, ok := iqkvs.FeaturesOf(st).TTLWriter()
	if !ok {
		t.Fatal("the store offers no TTLWriter")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range []string{"a", "b", "c", "d", "e", "again"} {
		must(ttlw.SetTTL(ctx, k, []byte("lapsing"), time.Second))
	}
	must(ttlw.SetTTL(ctx, "later", []byte("live"), time.Hour))
	must(st.Set(ctx, "forever", []byte("live")))
	clock.Advance(sweepPast)
	// Written again after it lapsed and before the sweep: a live key now.
	must(st.Set(ctx, "again", []byte("live")))

	if n, err := s.Hooks.Sweep(ctx, st, 2); err != nil || n != 2 {
		t.Fatalf("Sweep(2) removed %d, %v; want 2", n, err)
	}
	if n, err := s.Hooks.Sweep(ctx, st, 0); err != nil || n != 3 {
		t.Fatalf("Sweep(0) removed %d, %v; want the 3 lapsed rows left", n, err)
	}
	if n, err := s.Hooks.Sweep(ctx, st, 0); err != nil || n != 0 {
		t.Fatalf("a second Sweep(0) removed %d, %v; want nothing", n, err)
	}
	for _, k := range []string{"later", "forever", "again"} {
		if v, ok, err := st.Get(ctx, k); err != nil || !ok || !bytes.Equal(v, []byte("live")) {
			t.Errorf("Get(%q) after the sweep: %q, %v, %v", k, v, ok, err)
		}
	}
	if s.Raw != nil {
		r := s.Raw(t, st)
		defer func() { _ = r.Close() }()
		rows, err := r.Rows(ctx)
		must(err)
		if len(rows) != 3 {
			t.Errorf("the table holds %d rows after the sweep; want the 3 live ones", len(rows))
		}
	}

	if s.Hooks.Hold == nil {
		t.Log("item 5c: the subject supplies no Hold hook; the concurrent case is skipped")
		return
	}
	// A key written again while a sweep runs: the writer holds the lapsed
	// row's lock, rewritten with no deadline, while the sweep starts. The
	// sweep either skips the row or waits for it and re-checks its deadline;
	// it must not delete the new value.
	must(ttlw.SetTTL(ctx, "held", []byte("lapsing"), time.Second))
	must(ttlw.SetTTL(ctx, "free", []byte("lapsing"), time.Second))
	clock.Advance(sweepPast)
	commit := s.Hooks.Hold(t, st, "held", []byte("new"))
	type result struct {
		n   int
		err error
	}
	done := make(chan result, 1)
	sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	go func() {
		n, err := s.Hooks.Sweep(sctx, st, 0)
		done <- result{n, err}
	}()
	time.Sleep(200 * time.Millisecond)
	must(commit())
	res := <-done
	if res.err != nil || res.n != 1 {
		t.Errorf("the sweep racing a re-set removed %d, %v; want only the other lapsed row", res.n, res.err)
	}
	if v, ok, err := st.Get(ctx, "held"); err != nil || !ok || !bytes.Equal(v, []byte("new")) {
		t.Errorf("the key written again during the sweep reads %q, %v, %v; want its new value", v, ok, err)
	}
	if _, ok, err := st.Get(ctx, "free"); err != nil || ok {
		t.Errorf("the lapsed key reads found=%v, %v", ok, err)
	}
}
