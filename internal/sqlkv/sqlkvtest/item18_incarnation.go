package sqlkvtest

import (
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// item18bIncarnation is item 18b: a version taken before a key lapsed never
// matches the key written again after, through any reclaiming write (Set,
// Create, Increment, Swap).
//
// Each key is written once, with a deadline, so its counter is 1; after the
// lapse the reclaiming write starts the counter at 1 again, which item 18
// checks. The version is the pair of the row's life and its counter, so only
// the fresh life tells the two incarnations apart: a write that reset the
// counter and kept the old life would let a CompareAndSwap or a
// CompareAndDelete holding the old version act on the new key.
func item18bIncarnation(t *testing.T, s Subject) {
	st, clock := s.open(t)
	ctx := testutil.CleanupContext(t)
	f := iqkvs.FeaturesOf(st)
	ttlw, _ := f.TTLWriter()
	cond, _ := f.ConditionalWriter()
	ctr, _ := f.Counter()
	sw, _ := f.Swapper()
	vr, _ := f.VersionedReader()
	cas, _ := f.CompareAndSwapper()
	if ttlw == nil || cond == nil || ctr == nil || sw == nil || vr == nil || cas == nil {
		t.Fatal("the store does not offer the writes this item drives")
	}
	const ttl = time.Second
	writes := []struct {
		name  string
		write func(key string) error
	}{
		{"Set", func(k string) error { return ttlw.SetTTL(ctx, k, []byte("1"), ttl) }},
		{"Create", func(k string) error {
			ok, err := cond.Create(ctx, k, []byte("1"), iqkvs.WriteOptions{TTL: ttl})
			if err == nil && !ok {
				t.Errorf("Create(%q) over an absent or lapsed key did not create it", k)
			}
			return err
		}},
		{"Increment", func(k string) error { _, err := ctr.Increment(ctx, k, 1, ttl); return err }},
		{"Swap", func(k string) error {
			_, _, err := sw.Swap(ctx, k, []byte("1"), iqkvs.WriteOptions{TTL: ttl})
			return err
		}},
	}
	old := map[string]iqkvs.Version{}
	for _, w := range writes {
		key := "incarnation-" + w.name
		if err := w.write(key); err != nil {
			t.Fatalf("%s: %v", w.name, err)
		}
		vv, found, err := vr.GetVersioned(ctx, key)
		if err != nil || !found {
			t.Fatalf("GetVersioned(%q): found %v, %v", key, found, err)
		}
		old[w.name] = vv.Version
	}
	clock.Advance(2 * ttl)
	for _, w := range writes {
		key := "incarnation-" + w.name
		if err := w.write(key); err != nil {
			t.Fatalf("%s over the lapsed key: %v", w.name, err)
		}
		if ok, _, err := cas.CompareAndSwap(ctx, key, old[w.name], []byte("stale"), iqkvs.WriteOptions{}); ok || err != nil {
			t.Errorf("%s: CompareAndSwap with the version from before the lapse: swapped %v, %v; want refused", w.name, ok, err)
		}
		if ok, err := cas.CompareAndDelete(ctx, key, old[w.name]); ok || err != nil {
			t.Errorf("%s: CompareAndDelete with the version from before the lapse: deleted %v, %v; want refused", w.name, ok, err)
		}
		if vv, found, err := vr.GetVersioned(ctx, key); err != nil || !found || string(vv.Value) != "1" {
			t.Errorf("%s: the key written after the lapse reads %q, found %v, %v; want 1", w.name, vv.Value, found, err)
		}
	}
}
