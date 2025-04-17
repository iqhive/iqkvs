package sqlkvtest

import (
	"fmt"
	"slices"
	"testing"

	"github.com/iqhive/iqkvs"
)

// item23Scan is item 23 (scan page): a scan page holding one value of
// exactly the published limit.
//
// A page is bounded in bytes as well as rows, and the byte bound may be
// smaller than one value of the limit (SQLite's page budget is half its
// default value limit) or equal to it (the networked engines'). The core
// cuts a page in Go, leaving a row that would take it past the bound for the
// next page unless the page holds nothing yet, so each value of the limit
// here is read on a page of its own. A page must still make progress past
// such a row and carry the value whole: a walk that stops at the row,
// repeats it, skips it or loops on it fails here. Two such values sit side
// by side between small ones, and the walk runs forwards and backwards, with
// and without values, and consistent where the store offers it. The bound
// itself, which a store's methods cannot show, is the core's own test's
// (TestAScanPageHoldsAtMostItsBytes, over the fake).
func item23Scan(t *testing.T, s Subject) {
	st, _ := s.open(t)
	limit := iqkvs.Inspect(st).Limits.MaxValueBytes
	if s.Hooks.MaxValue != nil {
		limit = s.Hooks.MaxValue(st)
	}
	if limit <= 0 {
		t.Skip("item 23: the store publishes no value limit")
	}
	sc, ok := iqkvs.FeaturesOf(st).Scanner()
	if !ok {
		t.Skip("item 23: the store offers no scan")
	}
	// No value of the limit is kept beside the store's: what a walk yields
	// is compared with the value it should be without building that value
	// again, and let go before the next walk; see release.
	ctx := t.Context()
	sizes := []int{1, limit, limit, 1}
	keys := make([]string, 0, len(sizes))
	fills := map[string]byte{}
	intact := func(k string, v []byte) bool {
		b := fills[k]
		if sizes[b-'a'] == 1 {
			return len(v) == 1 && v[0] == b
		}
		return isLimitValue(v, limit, b)
	}
	for i, size := range sizes {
		k := fmt.Sprintf("item23s-%d", i)
		b := byte('a' + i)
		v := []byte{b}
		if size != 1 {
			v = limitValue(size, b)
		}
		if err := st.Set(ctx, k, v); err != nil {
			t.Fatalf("item 23: Set of %d bytes: %v", size, err)
		}
		fills[k] = b
		keys = append(keys, k)
		release()
	}
	consistent := []bool{false}
	if iqkvs.Inspect(st).Capabilities.Has(iqkvs.CapConsistentScan) {
		consistent = append(consistent, true)
	}
	for _, c := range consistent {
		for _, dir := range []iqkvs.ScanDirection{iqkvs.Forward, iqkvs.Reverse} {
			for _, withValues := range []bool{true, false} {
				want := slices.Clone(keys)
				if dir == iqkvs.Reverse {
					slices.Reverse(want)
				}
				var got []string
				for e, err := range sc.Scan(ctx, iqkvs.ScanOptions{Prefix: "item23s-", Limit: 10, Direction: dir, Values: withValues, Consistent: c}) {
					if err != nil {
						t.Fatalf("item 23: a walk over values of the limit (reverse %v, values %v, consistent %v): %v",
							dir == iqkvs.Reverse, withValues, c, err)
					}
					if withValues && !intact(e.Key, e.Value) {
						t.Errorf("item 23: the walk yielded %s with %d bytes, intact %v", e.Key, len(e.Value), intact(e.Key, e.Value))
					}
					if !withValues && len(e.Value) != 0 {
						t.Errorf("item 23: a walk without values yielded %d bytes for %s", len(e.Value), e.Key)
					}
					got = append(got, e.Key)
					if len(got) > 2*len(keys) {
						break
					}
				}
				if !slices.Equal(got, want) {
					t.Errorf("item 23: a walk over two values of the limit (reverse %v, values %v, consistent %v) yielded %q; want %q",
						dir == iqkvs.Reverse, withValues, c, got, want)
				}
				release()
			}
		}
	}
	CheckInvariants(t, s, st)
}
