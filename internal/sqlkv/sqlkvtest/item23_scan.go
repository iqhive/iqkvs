package sqlkvtest

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"runtime/debug"
	"slices"
	"testing"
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
	ctx := testutil.CleanupContext(t)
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
	ctx := testutil.CleanupContext(t)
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

// item23Batch is item 23 (GetMany, SetMany): a value of exactly the
// published limit through GetMany and SetMany.
//
// A batch is the statement most likely to carry more bytes than one value:
// several rows of a row-group INSERT on MySQL, a pipeline on PostgreSQL, one
// write transaction on SQLite. So the batch here holds as many values of the
// limit as the published batch bounds allow, up to four, beside small ones,
// and is read back in one GetMany. A batch that carries them in one packet
// the server refuses fails what the limits promise; one byte past the limit
// is refused for that item alone, before anything is sent.
func item23Batch(t *testing.T, s Subject) {
	st, _ := s.open(t)
	d := iqkvs.Inspect(st)
	limit := d.Limits.MaxValueBytes
	if s.Hooks.MaxValue != nil {
		limit = s.Hooks.MaxValue(st)
	}
	if limit <= 0 {
		t.Skip("item 23: the store publishes no value limit")
	}
	f := iqkvs.FeaturesOf(st)
	bw, okw := f.BatchWriter()
	br, okr := f.BatchReader()
	if !okw || !okr {
		t.Skip("item 23: the store offers no batch read and write")
	}
	big := 4
	if d.Limits.MaxBatchBytes > 0 {
		big = min(big, d.Limits.MaxBatchBytes/(limit+64))
	}
	if d.Limits.MaxBatchOps > 0 {
		big = min(big, d.Limits.MaxBatchOps-2)
	}
	big = max(big, 1)
	// The batch's values of the limit are let go once it is written, and
	// what GetMany returns is compared with the value each should be without
	// building it again; see release.
	ctx := testutil.CleanupContext(t)
	items := make([]iqkvs.SetItem, 0, big+2)
	keys := make([]string, 0, big+3)
	keys = append(keys, "item23-small-a")
	items = append(items, iqkvs.SetItem{Key: "item23-small-a", Value: []byte("a")})
	fills := make([]byte, 0, big)
	for i := range big {
		k := fmt.Sprintf("item23-big-%d", i)
		fills = append(fills, byte('A'+i))
		items = append(items, iqkvs.SetItem{Key: k, Value: limitValue(limit, fills[i])})
		keys = append(keys, k)
	}
	items = append(items, iqkvs.SetItem{Key: "item23-small-z", Value: []byte("z")})
	keys = append(keys, "item23-small-z", "item23-absent")
	if err := bw.SetMany(ctx, items); err != nil {
		t.Fatalf("item 23: SetMany of %d values of exactly the limit, %d bytes, beside two small ones: %v", big, limit, err)
	}
	release()
	res, err := br.GetMany(ctx, keys, nil)
	if err != nil {
		t.Fatalf("item 23: GetMany of %d values of exactly the limit: %v", big, err)
	}
	intact := func(i int, v []byte) bool {
		switch i {
		case 0:
			return string(v) == "a"
		case big + 1:
			return string(v) == "z"
		}
		return isLimitValue(v, limit, fills[i-1])
	}
	for i, r := range res[:len(res)-1] {
		if !r.Found || !intact(i, r.Value) {
			t.Errorf("item 23: GetMany's %s: found=%v, %d bytes, intact %v", r.Key, r.Found, len(r.Value), intact(i, r.Value))
		}
	}
	if res[len(res)-1].Found {
		t.Error("item 23: GetMany found the absent key")
	}
	release()

	// One byte past the limit is that item's error, before anything is sent;
	// the batch's other items are written.
	over := append(limitValue(limit, 'O'), 0)
	err = bw.SetMany(ctx, []iqkvs.SetItem{{Key: "item23-over", Value: over}, {Key: "item23-beside", Value: []byte("b")}})
	var be *iqkvs.BatchError
	switch {
	case !errors.As(err, &be) || len(be.Indexes) != 1 || be.Indexes[0] != 0 || !errors.Is(be.Err, iqkvs.ErrValueTooLarge):
		t.Errorf("item 23: SetMany with one value a byte past the limit: %v", err)
	case iqkvs.IsAmbiguous(be.Err):
		t.Error("item 23: a value refused before sending is reported ambiguous")
	}
	if _, found, err := st.Get(ctx, "item23-over"); err != nil || found {
		t.Errorf("item 23: the refused value: found=%v err=%v", found, err)
	}
	if v, found, err := st.Get(ctx, "item23-beside"); err != nil || !found || string(v) != "b" {
		t.Errorf("item 23: the item beside the refused one: found=%v err=%v", found, err)
	}
	release()
	CheckInvariants(t, s, st)
}

// item23Limit is item 23's point part: a value of exactly the
// published limit is written by Set and read back by Get, which on SQLite are
// the writer and a reader, and a value one byte longer is refused before
// anything is sent, definitely, and is not stored.
//
// A published limit a connection cannot hold is the defect this exists for:
// ncruces panicked on a value well inside the limit the design first
// published, and nothing that wrote a smaller value would have shown it.
func item23Limit(t *testing.T, s Subject) {
	st, _ := s.open(t)
	limit := iqkvs.Inspect(st).Limits.MaxValueBytes
	if s.Hooks.MaxValue != nil {
		limit = s.Hooks.MaxValue(st)
	}
	if limit <= 0 {
		t.Skip("item 23: the store publishes no value limit")
	}
	ctx := testutil.CleanupContext(t)
	if err := st.Set(ctx, "item23", limitValue(limit, 0x5a)); err != nil {
		t.Fatalf("writing a value of exactly the limit, %d bytes: %v", limit, err)
	}
	release()
	got, found, err := st.Get(ctx, "item23")
	if err != nil || !found {
		t.Fatalf("reading a value of exactly the limit back: found=%v err=%v", found, err)
	}
	if !isLimitValue(got, limit, 0x5a) {
		t.Fatalf("a value of exactly the limit came back changed: %d bytes", len(got))
	}
	release()

	err = st.Set(ctx, "item23+1", append(limitValue(limit, 0x5a), 0))
	switch {
	case !errors.Is(err, iqkvs.ErrValueTooLarge):
		t.Errorf("a value one byte past the limit: %v", err)
	case iqkvs.IsAmbiguous(err):
		t.Error("a value refused before sending is reported ambiguous")
	}
	if _, found, err := st.Get(ctx, "item23+1"); err != nil || found {
		t.Errorf("the refused value: found=%v err=%v", found, err)
	}
	release()
	CheckInvariants(t, s, st)
}

// limitValue is a value of n bytes that item 23 writes at the published
// limit: b throughout but for three marks, at the start, the middle and the
// end, that show a value cut short, shifted or spliced from two. Its capacity
// is a byte more than its length, so that the value one byte past the limit
// is this one with a byte appended rather than a second copy of it.
func limitValue(n int, b byte) []byte {
	v := make([]byte, n, n+1)
	if n == 0 {
		return v
	}
	v[0] = b
	for filled := 1; filled < n; filled *= 2 {
		copy(v[filled:], v[:filled])
	}
	v[0], v[n/2], v[n-1] = 0, 0xff, 1
	return v
}

// isLimitValue reports whether got is limitValue(n, b), without building a
// second value of the limit to compare it with.
func isLimitValue(got []byte, n int, b byte) bool {
	switch {
	case len(got) != n:
		return false
	case n < 3:
		return bytes.Equal(got, limitValue(n, b))
	case got[0] != 0 || got[n/2] != 0xff || got[n-1] != 1:
		return false
	}
	return allOf(got[1:n/2], b) && allOf(got[n/2+1:n-1], b)
}

// allOf reports whether every byte of p is b. It compares a window at a time,
// so that a race build checks each window as one access rather than each byte
// as its own.
func allOf(p []byte, b byte) bool {
	window := bytes.Repeat([]byte{b}, min(len(p), 64<<10))
	for len(p) > 0 {
		k := min(len(p), len(window))
		if !bytes.Equal(p[:k], window[:k]) {
			return false
		}
		p = p[k:]
	}
	return true
}

// release collects the values of the limit a step of item 23 has finished
// with, and returns their pages to the operating system, before the next step
// builds or reads more, so that the process holds what one step needs rather
// than what the collector has not reached yet. At PostgreSQL's 64 MiB a value
// a step's values and the driver's copies of them come to hundreds of
// megabytes, and a race build keeps much of the detector's shadow of the
// memory a test binary has touched for the rest of its run, so what the item
// held at once set the peak of each SQL integration binary.
func release() { debug.FreeOSMemory() }
