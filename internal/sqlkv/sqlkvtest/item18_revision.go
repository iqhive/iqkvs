package sqlkvtest

import (
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// item18Revision is item 18: revision 1 after a lapse through Set, Create,
// Increment and Swap, with and without a Sweep, and after a delete; and a
// revision that moves by one with every write within a life.
//
// The reset is what the reclaiming writes arrange: each treats a lapsed row
// as absent and writes it with a fresh life and a counter of one. On MySQL
// it holds only while every statement assigns exp last (the error-classification contract).
// The swept half runs when the subject supplies a Sweep hook.
func item18Revision(t *testing.T, s Subject) {
	st, clock := s.open(t)
	ctx := testutil.CleanupContext(t)
	f := iqkvs.FeaturesOf(st)
	rev, _ := f.NumericVersion()
	ttlw, _ := f.TTLWriter()
	cond, _ := f.ConditionalWriter()
	ctr, _ := f.Counter()
	sw, _ := f.Swapper()
	vr, _ := f.VersionedReader()
	cas, _ := f.CompareAndSwapper()
	vcas, _ := f.ValueCompareAndSwapper()
	to, _ := f.Toucher()
	pe, _ := f.Persister()
	gt, _ := f.GetToucher()
	if rev == nil || ttlw == nil || cond == nil || ctr == nil || sw == nil || vr == nil ||
		cas == nil || vcas == nil || to == nil || pe == nil || gt == nil {
		t.Fatal("the store does not offer Revision and the writes this item drives")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	revision := func(key string) uint64 {
		t.Helper()
		r, ok, err := rev.Revision(ctx, key)
		if err != nil || !ok {
			t.Fatalf("Revision(%q): found %v, %v", key, ok, err)
		}
		return r
	}

	// Within a life, every write moves the revision by one.
	must(st.Set(ctx, "w", []byte("1")))
	steps := []struct {
		name string
		do   func() error
	}{
		{"Set", func() error { return st.Set(ctx, "w", []byte("1")) }},
		{"SetTTL", func() error { return ttlw.SetTTL(ctx, "w", []byte("2"), time.Hour) }},
		{"Replace", func() error { _, err := cond.Replace(ctx, "w", []byte("3"), iqkvs.WriteOptions{}); return err }},
		{"CompareAndSwap", func() error {
			cur, _, err := vr.GetVersioned(ctx, "w")
			if err == nil {
				_, _, err = cas.CompareAndSwap(ctx, "w", cur.Version, []byte("4"), iqkvs.WriteOptions{})
			}
			return err
		}},
		{"CompareAndSwapValue", func() error {
			_, err := vcas.CompareAndSwapValue(ctx, "w", []byte("4"), []byte("5"), iqkvs.WriteOptions{})
			return err
		}},
		{"Touch", func() error { _, err := to.Touch(ctx, "w", time.Hour); return err }},
		{"GetAndTouch", func() error { _, _, err := gt.GetAndTouch(ctx, "w", time.Hour); return err }},
		{"Persist", func() error { _, err := pe.Persist(ctx, "w"); return err }},
		{"Swap", func() error { _, _, err := sw.Swap(ctx, "w", []byte("7"), iqkvs.WriteOptions{}); return err }},
		{"Increment", func() error { _, err := ctr.Increment(ctx, "w", 0, 0); return err }},
	}
	for _, step := range steps {
		before := revision("w")
		must(step.do())
		if after := revision("w"); after != before+1 {
			t.Errorf("%s moved the revision from %d to %d, want %d", step.name, before, after, before+1)
		}
	}

	// After a lapse, each reclaiming write starts the revision again at one.
	writes := map[string]func(key string) error{
		"Set":       func(k string) error { return st.Set(ctx, k, []byte("new")) },
		"Create":    func(k string) error { _, err := cond.Create(ctx, k, []byte("new"), iqkvs.WriteOptions{}); return err },
		"Increment": func(k string) error { _, err := ctr.Increment(ctx, k, 1, 0); return err },
		"Swap": func(k string) error {
			_, found, err := sw.Swap(ctx, k, []byte("new"), iqkvs.WriteOptions{})
			if found {
				t.Errorf("Swap over the lapsed key %q found a previous value", k)
			}
			return err
		},
	}
	for name := range writes {
		must(ttlw.SetTTL(ctx, "lapse-"+name, []byte("7"), time.Second))
		for range 3 {
			must(st.Set(ctx, "lapse-"+name, []byte("7")))
		}
		must(ttlw.SetTTL(ctx, "lapse-"+name, []byte("7"), time.Second))
	}
	clock.Advance(2 * time.Second)
	for name, write := range writes {
		key := "lapse-" + name
		if _, ok, err := rev.Revision(ctx, key); ok || err != nil {
			t.Errorf("Revision of the lapsed key %q: found %v, %v", key, ok, err)
		}
		must(write(key))
		if r := revision(key); r != 1 {
			t.Errorf("%s over a lapsed key left its revision at %d, want 1", name, r)
		}
	}

	// After a lapse and a sweep that removed the row, as well.
	if s.Hooks.Sweep != nil {
		for name := range writes {
			must(ttlw.SetTTL(ctx, "swept-"+name, []byte("7"), time.Second))
			for range 3 {
				must(st.Set(ctx, "swept-"+name, []byte("7")))
			}
			must(ttlw.SetTTL(ctx, "swept-"+name, []byte("7"), time.Second))
		}
		clock.Advance(sweepPast)
		if n, err := s.Hooks.Sweep(ctx, st, 0); err != nil || n != len(writes) {
			t.Fatalf("Sweep(0) removed %d, %v; want the %d lapsed rows", n, err, len(writes))
		}
		for name, write := range writes {
			key := "swept-" + name
			must(write(key))
			if r := revision(key); r != 1 {
				t.Errorf("%s over a swept key left its revision at %d, want 1", name, r)
			}
		}
	}

	// After a delete, too.
	must(st.Delete(ctx, "w"))
	if _, ok, err := rev.Revision(ctx, "w"); ok || err != nil {
		t.Errorf("Revision of a deleted key: found %v, %v", ok, err)
	}
	must(st.Set(ctx, "w", []byte("again")))
	if r := revision("w"); r != 1 {
		t.Errorf("Set after a delete left the revision at %d, want 1", r)
	}
}
