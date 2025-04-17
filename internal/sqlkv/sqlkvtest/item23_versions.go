package sqlkvtest

import (
	"testing"

	"github.com/iqhive/iqkvs"
)

// item23Versions is item 23 (Swap, CAS, ValueCAS): a value of exactly the
// published limit through Swap, CompareAndSwap and CompareAndSwapValue.
//
// These are the statements that carry the most bytes: Swap reads the old
// value back while it writes the new, and ValueCAS sends the expected value
// and its replacement in one statement, two values of the limit in one
// packet. A limit a connection can hold for Set and not for these is the
// defect this exists for.
func item23Versions(t *testing.T, s Subject) {
	st, _ := s.open(t)
	limit := iqkvs.Inspect(st).Limits.MaxValueBytes
	if s.Hooks.MaxValue != nil {
		limit = s.Hooks.MaxValue(st)
	}
	if limit <= 0 {
		t.Skip("item 23: the store publishes no value limit")
	}
	f := iqkvs.FeaturesOf(st)
	sw, _ := f.Swapper()
	cas, _ := f.CompareAndSwapper()
	vcas, _ := f.ValueCompareAndSwapper()
	vr, _ := f.VersionedReader()
	if sw == nil || cas == nil || vcas == nil || vr == nil {
		t.Fatal("the store does not offer Swap, CompareAndSwap and CompareAndSwapValue")
	}
	// Each value of the limit is built for the step that sends it and let go
	// after it, and what comes back is compared with the value it should be
	// without building that value again, so that a step holds two values of
	// the limit at most; see release.
	ctx := t.Context()
	if prev, found, err := sw.Swap(ctx, "k", limitValue(limit, 'a'), iqkvs.WriteOptions{}); err != nil || found || prev != nil {
		t.Fatalf("Swap of a value of the limit, %d bytes, onto an absent key: %v, %v", limit, found, err)
	}
	release()
	prev, found, err := sw.Swap(ctx, "k", limitValue(limit, 'b'), iqkvs.WriteOptions{})
	if err != nil || !found || !isLimitValue(prev, limit, 'a') {
		t.Fatalf("Swap of a value of the limit over another: found %v, %d bytes back, the one it replaced %v, %v",
			found, len(prev), isLimitValue(prev, limit, 'a'), err)
	}
	release()
	// Only the read's version is wanted, so its value is let go at once.
	cur, _, err := vr.GetVersioned(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	version := cur.Version
	release()
	if ok, _, err := cas.CompareAndSwap(ctx, "k", version, limitValue(limit, 'c'), iqkvs.WriteOptions{}); err != nil || !ok {
		t.Fatalf("CompareAndSwap of a value of the limit: %v, %v", ok, err)
	}
	release()
	if ok, err := vcas.CompareAndSwapValue(ctx, "k", limitValue(limit, 'b'), limitValue(limit, 'd'), iqkvs.WriteOptions{}); err != nil || ok {
		t.Fatalf("CompareAndSwapValue expecting a value of the limit the key no longer holds: %v, %v", ok, err)
	}
	release()
	if ok, err := vcas.CompareAndSwapValue(ctx, "k", limitValue(limit, 'c'), limitValue(limit, 'd'), iqkvs.WriteOptions{}); err != nil || !ok {
		t.Fatalf("CompareAndSwapValue of two values of the limit: %v, %v", ok, err)
	}
	release()
	got, _, err := st.Get(ctx, "k")
	if err != nil || !isLimitValue(got, limit, 'd') {
		t.Fatalf("after the swaps the key holds %d bytes (want the last value, %d), %v", len(got), limit, err)
	}
	release()
	CheckInvariants(t, s, st)
}
