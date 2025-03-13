package sqlkvtest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// item26ConsistentScan is the consistent walk: a scan with Consistent
// observes one point in time across every page, while the caller's loop
// writes through the same store.
//
//   - A key created, changed or deleted from inside the loop, after the first
//     page, is yielded as it was when the walk began, or not at all if it did
//     not exist then; a plain walk, which pages at the present, sees the
//     change, which is what shows the case reaches more than one page.
//   - Liveness is judged by one clock reading: a key whose deadline passes
//     while the walk runs is still yielded.
//   - A walk the caller stops early gives its connection back: more early
//     stops than the store has readers do not wait for one.
//   - A store that does not publish consistent_scan refuses the walk.
func item26ConsistentScan(t *testing.T, s Subject) {
	st, clock := s.open(t)
	sc, ok := iqkvs.FeaturesOf(st).Scanner()
	if !ok {
		t.Skip("item 26: the store offers no scan")
	}
	ctx := testutil.CleanupContext(t)
	if !iqkvs.Inspect(st).Capabilities.Has(iqkvs.CapConsistentScan) {
		for _, err := range sc.Scan(ctx, iqkvs.ScanOptions{Consistent: true, Limit: 10}) {
			if err == nil {
				t.Error("item 26: a store without consistent_scan answered a consistent walk")
			}
			break
		}
		t.Skip("item 26: the store does not publish consistent_scan, and refuses the walk")
	}
	ttl, ok := iqkvs.FeaturesOf(st).TTLWriter()
	if !ok {
		t.Skip("item 26: the store offers no SetTTL")
	}
	const n = 24
	key := func(i int) string { return fmt.Sprintf("item26-%02d", i) }
	for i := range n {
		if err := st.Set(ctx, key(i), []byte("before")); err != nil {
			t.Fatal(err)
		}
	}
	// A key that lapses while the walk runs: its deadline is passed by the
	// clock advanced from inside the loop.
	if err := ttl.SetTTL(ctx, key(n), []byte("before"), time.Minute); err != nil {
		t.Fatal(err)
	}

	walk := func(consistent bool) map[string]string {
		seen := map[string]string{}
		changed := false
		o := iqkvs.ScanOptions{Prefix: "item26-", Unbounded: true, Values: true, BatchSize: 4, Consistent: consistent}
		for e, err := range sc.Scan(ctx, o) {
			if err != nil {
				t.Fatalf("item 26: the walk (consistent=%v) failed: %v", consistent, err)
			}
			if _, twice := seen[e.Key]; twice {
				t.Errorf("item 26: the walk (consistent=%v) yielded %s twice", consistent, e.Key)
			}
			seen[e.Key] = string(e.Value)
			if len(seen) == 4 && !changed {
				changed = true
				for _, w := range []struct {
					key, value string
				}{{key(n + 5), "after"}, {key(n - 2), "after"}} {
					if err := st.Set(ctx, w.key, []byte(w.value)); err != nil {
						t.Fatalf("item 26: a write from inside the walk: %v", err)
					}
				}
				if err := st.Delete(ctx, key(n-1)); err != nil {
					t.Fatalf("item 26: a delete from inside the walk: %v", err)
				}
				clock.Advance(2 * time.Minute)
			}
		}
		if !changed {
			t.Fatalf("item 26: the walk (consistent=%v) ended after %d entries, before anything was written", consistent, len(seen))
		}
		return seen
	}

	seen := walk(true)
	for i := range n + 1 {
		if v, ok := seen[key(i)]; !ok || v != "before" {
			t.Errorf("item 26: the consistent walk yielded %s as %q (present=%v), want the value it had when the walk began",
				key(i), v, ok)
		}
	}
	if _, ok := seen[key(n+5)]; ok {
		t.Errorf("item 26: the consistent walk yielded %s, which was created after it began", key(n+5))
	}
	if len(seen) != n+1 {
		t.Errorf("item 26: the consistent walk yielded %d entries, want %d", len(seen), n+1)
	}

	// The same walk at the present sees what the loop wrote last time, and
	// writes again: it is what shows the walk above read more than one page.
	if err := st.Set(ctx, key(n-2), []byte("before")); err != nil {
		t.Fatal(err)
	}
	if err := st.Delete(ctx, key(n+5)); err != nil {
		t.Fatal(err)
	}
	if plain := walk(false); plain[key(n-2)] != "after" {
		t.Errorf("item 26: a plain walk did not see a write made from inside it (%q), so the case reached one page only",
			plain[key(n-2)])
	}

	// Early stops give their connections back.
	short, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	for i := range 20 {
		for _, err := range sc.Scan(short, iqkvs.ScanOptions{Prefix: "item26-", Limit: 10, Consistent: true}) {
			if err != nil {
				t.Fatalf("item 26: early stop %d: %v", i, err)
			}
			break
		}
	}
	CheckInvariants(t, s, st)
}
