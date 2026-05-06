package etcd

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/iqhive/iqkvs"
)

// seedKeys writes a numbered run of keys and returns them in order.
func seedKeys(t *testing.T, store *Store, n int) []string {
	t.Helper()
	keys := make([]string, 0, n)
	for i := range n {
		key := fmt.Sprintf("k%03d", i)
		if err := store.Set(t.Context(), key, []byte(key)); err != nil {
			t.Fatalf("seeding %q: %v", key, err)
		}
		keys = append(keys, key)
	}
	return keys
}

// collectKeys runs an enumeration and returns what it yielded.
func collectKeys(t *testing.T, store *Store, o iqkvs.ScanOptions) []string {
	t.Helper()
	var got []string
	for entry, err := range store.Scan(t.Context(), o) {
		if err != nil {
			t.Fatalf("scanning: %v", err)
		}
		got = append(got, entry.Key)
	}
	return got
}

// TestScanIsOrderedAndPaged decides the enumeration half of the mapping: a
// ranged read with a limit, paged, in bytewise order.
func TestScanIsOrderedAndPaged(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t, func(c *Config) { c.ScanBatchSize = 7 })
	keys := seedKeys(t, store, 50)

	got := collectKeys(t, store, iqkvs.ScanOptions{Unbounded: true})
	if !slices.Equal(got, keys) {
		t.Errorf("the enumeration returned %d keys out of order or incomplete: first %v", len(got), got[:min(5, len(got))])
	}

	reverse := collectKeys(t, store, iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse})
	want := slices.Clone(keys)
	slices.Reverse(want)
	if !slices.Equal(reverse, want) {
		t.Errorf("the reverse enumeration returned %d keys in the wrong order", len(reverse))
	}

	limited := collectKeys(t, store, iqkvs.ScanOptions{Limit: 12})
	if !slices.Equal(limited, keys[:12]) {
		t.Errorf("a limited enumeration returned %v", limited)
	}

	ranged := collectKeys(t, store, iqkvs.ScanOptions{Start: "k010", End: "k015", Unbounded: true})
	if !slices.Equal(ranged, keys[10:15]) {
		t.Errorf("a ranged enumeration returned %v", ranged)
	}
}

// TestScanIsPinnedToARevision decides the property the whole scan descriptor
// rests on: an enumeration does not see a write committed after it began.
func TestScanIsPinnedToARevision(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t, func(c *Config) { c.ScanBatchSize = 4 })
	keys := seedKeys(t, store, 20)
	ctx := t.Context()

	var got []string
	for entry, err := range store.Scan(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatalf("scanning: %v", err)
		}
		got = append(got, entry.Key)
		if len(got) == 1 {
			// A key that sorts after everything the enumeration has yielded,
			// written while it is running. A scan taking each page at the
			// present would return it; one pinned to a revision cannot.
			if err := store.Set(ctx, "k999", []byte("late")); err != nil {
				t.Fatal(err)
			}
			// And one that sorts before the cursor, which is the key a paged
			// enumeration misses when it is not pinned and nobody notices.
			if err := store.Set(ctx, "k000-early", []byte("early")); err != nil {
				t.Fatal(err)
			}
		}
	}
	if !slices.Equal(got, keys) {
		t.Errorf("an enumeration saw a write committed after it began: %d keys, want %d", len(got), len(keys))
	}
}

// TestScanResumesFromACursor decides that a resumption neither duplicates nor
// misses, which is the pair of claims the resumable field makes.
func TestScanResumesFromACursor(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t, func(c *Config) { c.ScanBatchSize = 5 })
	keys := seedKeys(t, store, 30)
	ctx := t.Context()

	var first []string
	run := store.Enumerate(ctx, iqkvs.ScanOptions{Limit: 11})
	for entry, err := range run.Entries() {
		if err != nil {
			t.Fatalf("scanning: %v", err)
		}
		first = append(first, entry.Key)
	}
	if len(first) != 11 {
		t.Fatalf("the first half yielded %d keys", len(first))
	}

	cursor := run.Cursor()
	if cursor == "" {
		t.Fatal("an enumeration that yielded entries reported no cursor")
	}
	second := collectKeys(t, store, iqkvs.ScanOptions{Unbounded: true, Cursor: cursor})

	joined := append(slices.Clone(first), second...)
	if !slices.Equal(joined, keys) {
		t.Errorf("a resumed enumeration lost or repeated keys: %d in all, want %d", len(joined), len(keys))
	}

	// A cursor this driver did not issue is refused rather than silently
	// starting again from the beginning.
	var gotErr error
	for _, err := range store.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, Cursor: "not a cursor at all"}) {
		if err != nil {
			gotErr = err
		}
	}
	if !errors.Is(gotErr, iqkvs.ErrInvalidArgument) {
		t.Errorf("a cursor this driver did not issue returned %v", gotErr)
	}
}

// TestScanPinnedToACompactedRevisionFails decides the cost of pinning: an
// enumeration whose revision the cluster has discarded ends with a classified
// error rather than with a short answer.
func TestScanPinnedToACompactedRevisionFails(t *testing.T) {
	t.Parallel()
	store := newOwnHarness(t).open(t)
	seedKeys(t, store, 5)
	ctx := t.Context()

	status, err := store.Client().Get(ctx, store.native("k000"))
	if err != nil {
		t.Fatal(err)
	}
	old := status.Header.Revision

	// Move the keyspace on and then discard everything before it.
	if err := store.Set(ctx, "later", []byte("v")); err != nil {
		t.Fatal(err)
	}
	head, err := store.Client().Get(ctx, store.native("later"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Client().Compact(ctx, head.Header.Revision); err != nil {
		t.Fatalf("compacting: %v", err)
	}

	cursor := encodeCursor(old, store.native("k000"))
	var gotErr error
	var yielded int
	for _, err := range store.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, Cursor: cursor}) {
		if err != nil {
			gotErr = err
			continue
		}
		yielded++
	}
	if !errors.Is(gotErr, ErrCompacted) {
		t.Fatalf("an enumeration from a compacted revision returned %v after %d entries, want a compaction", gotErr, yielded)
	}
	var opErr *iqkvs.OpError
	if !errors.As(gotErr, &opErr) {
		t.Fatalf("the failure is not an *OpError: %v", gotErr)
	}
	if opErr.Kind != iqkvs.KindConflict || opErr.Retry != iqkvs.RetryImmediate {
		t.Errorf("a compaction is classified %v/%v, want a conflict that an immediate retry fixes", opErr.Kind, opErr.Retry)
	}
}

// TestScanStaysInsideItsScope decides that a prefixed store enumerates its own
// keyspace and nobody else's, which is what makes the prefix a scope rather
// than a decoration.
func TestScanStaysInsideItsScope(t *testing.T) {
	t.Parallel()
	h := newHarness()
	store := h.open(t)
	other := h.open(t)
	ctx := t.Context()

	seedKeys(t, store, 5)
	if err := other.Set(ctx, "k000", []byte("somebody else's")); err != nil {
		t.Fatal(err)
	}
	// A key in the cluster that begins with this store's prefix minus its
	// separator, which is the key a store scoped to "/app" would wrongly own if
	// the separator were not added.
	sibling := store.Prefix()[:len(store.Prefix())-1] + "-sibling/k000"
	if _, err := store.Client().Put(ctx, sibling, "not ours"); err != nil {
		t.Fatal(err)
	}

	got := collectKeys(t, store, iqkvs.ScanOptions{Unbounded: true})
	if len(got) != 5 {
		t.Errorf("the enumeration returned %d keys, want the store's own five: %v", len(got), got)
	}
	if n, err := store.Len(ctx); err != nil || n != 5 {
		t.Errorf("Len counted %d (err=%v), want five", n, err)
	}
}

// TestLenAndPrefixOperations decide the count-only reads and the ranged delete.
func TestLenAndPrefixOperations(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	for _, key := range []string{"a/1", "a/2", "b/1"} {
		if err := store.Set(ctx, key, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := store.Len(ctx); err != nil || n != 3 {
		t.Errorf("Len counted %d (err=%v), want three", n, err)
	}
	if n, err := store.LenPrefix(ctx, "a/"); err != nil || n != 2 {
		t.Errorf("LenPrefix counted %d (err=%v), want two", n, err)
	}
	if err := store.DeletePrefix(ctx, "a/"); err != nil {
		t.Fatalf("deleting a prefix: %v", err)
	}
	if n, err := store.Len(ctx); err != nil || n != 1 {
		t.Errorf("after deleting a prefix Len counted %d (err=%v), want one", n, err)
	}
	if err := store.DeletePrefix(ctx, ""); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("deleting the empty prefix returned %v, want a refusal by name", err)
	}
	if n, err := store.Bytes(ctx); err != nil || n != -1 {
		t.Errorf("Bytes answered %d (err=%v), want the documented unknown", n, err)
	}
}

// TestKeysTransfersNoValues decides that the keys-only enumeration asks the
// cluster for keys alone, which is the saving the method exists for.
func TestKeysTransfersNoValues(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	seedKeys(t, store, 3)
	ctx := t.Context()

	var got []string
	for key, err := range store.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, key)
	}
	if len(got) != 3 {
		t.Errorf("the keys-only enumeration returned %d keys", len(got))
	}

	key, end := store.scopeRange()
	resp, err := store.Client().Get(ctx, key, clientv3.WithRange(end), clientv3.WithKeysOnly())
	if err != nil {
		t.Fatal(err)
	}
	for _, kv := range resp.Kvs {
		if len(kv.Value) != 0 {
			t.Errorf("a keys-only range returned a value of %d bytes", len(kv.Value))
		}
	}
}

// TestIteratorIsTheSameEnumeration decides that the iterator adapter yields
// what the sequence does rather than being a second implementation.
func TestIteratorIsTheSameEnumeration(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	keys := seedKeys(t, store, 6)
	ctx := t.Context()

	it, err := store.NewIterator(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true})
	if err != nil {
		t.Fatalf("building an iterator: %v", err)
	}
	defer func() { _ = it.Close() }()

	var got []string
	for it.Next(ctx) {
		got = append(got, it.Key())
		if string(it.Value()) != it.Key() {
			t.Errorf("the iterator returned %q with value %q", it.Key(), it.Value())
		}
	}
	if err := it.Err(); err != nil {
		t.Fatalf("iterating: %v", err)
	}
	if !slices.Equal(got, keys) {
		t.Errorf("the iterator returned %v", got)
	}
}

// TestReverseEnumerationTerminatesAtTheSmallestKey decides that a backwards
// enumeration ends.
//
// One zero byte is two things in etcd: the smallest key a caller may write, and
// the range end that means the whole keyspace. A backwards enumeration walks
// its upper bound down towards the first of those and would restore the second,
// so a store with no prefix holding that key re-read the whole keyspace for
// ever: bounded by a limit it handed back the same keys again and again, and
// unbounded it did not finish. CapBinaryKey is advertised, so the key is one a
// caller may legitimately write, and this driver's own health check uses it.
//
// The store here has no prefix, which is the only scope whose range end is the
// sentinel, and AllowFlush is what a store with no prefix needs before it may
// say that the cluster's whole keyspace is what it meant. That is also why the
// node is this test's own: an unscoped store enumerates everything the cluster
// holds, and on the shared node that is every other test's keys as well, so an
// enumeration that repeated itself and one that simply had company would look
// the same.
func TestReverseEnumerationTerminatesAtTheSmallestKey(t *testing.T) {
	h := newOwnHarness(t)
	cfg := h.config(WithAllowFlush())
	cfg.Prefix = ""
	store, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("opening an unscoped store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	ctx := t.Context()
	// The smallest key there is, and three that sort after it, so that a
	// backwards enumeration reaches the sentinel by paging rather than by
	// chance.
	keys := []string{"\x00", "a", "b", "c"}
	for _, key := range keys {
		if err := store.Set(ctx, key, []byte("v")); err != nil {
			t.Fatalf("writing %q: %v", key, err)
		}
	}

	for _, tc := range []struct {
		name    string
		options iqkvs.ScanOptions
	}{
		// A page whose smallest key is the sentinel has to be exactly full for
		// the old bound to be restored, so the batch sizes here are the ones
		// that divide the keyspace that way.
		{"BoundedByALimit", iqkvs.ScanOptions{Direction: iqkvs.Reverse, BatchSize: 2, Limit: 40}},
		{"Unbounded", iqkvs.ScanOptions{Direction: iqkvs.Reverse, BatchSize: 1, Unbounded: true}},
		{"OnePage", iqkvs.ScanOptions{Direction: iqkvs.Reverse, Unbounded: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seen := map[string]int{}
			total := 0
			for entry, err := range store.Scan(ctx, tc.options) {
				if err != nil {
					t.Fatalf("enumerating: %v", err)
				}
				seen[entry.Key]++
				total++
				if total > 4*len(keys) {
					t.Fatalf("the enumeration is repeating itself: %d entries so far", total)
				}
			}
			for _, key := range keys {
				if seen[key] != 1 {
					t.Errorf("%q was yielded %d times, want once", key, seen[key])
				}
			}
		})
	}
}

// FuzzEtcd_Pagination drives the enumeration's paging arithmetic over sizes and
// bounds a test author would not think of.
//
// The seeds are the page boundary the plan names: a limit equal to the page
// size, one either side of it, and a range that is empty. The direction is a
// dimension of its own because paging backwards walks a different variable:
// forwards the start moves up and the end is fixed, backwards the end moves
// down, and the bug this target did not find was in the second of those.
func FuzzEtcd_Pagination(f *testing.F) {
	f.Add(20, 5, 5, 0, 20, false)
	f.Add(20, 5, 4, 0, 20, false)
	f.Add(20, 5, 6, 0, 20, false)
	f.Add(20, 7, 0, 3, 3, false)
	f.Add(0, 3, 3, 0, 0, false)
	f.Add(9, 1, 9, 8, 9, false)
	f.Add(20, 5, 5, 0, 20, true)
	f.Add(20, 5, 0, 0, 0, true)
	f.Add(4, 2, 40, 0, 0, true)
	f.Add(1, 1, 1, 0, 1, true)

	f.Fuzz(func(t *testing.T, total, page, limit, from, to int, reverse bool) {
		if total < 0 || total > 64 || page < 0 || page > 64 || limit < 0 || limit > 128 {
			t.Skip()
		}
		if from < 0 || to < 0 || from > 64 || to > 64 {
			t.Skip()
		}

		h := newHarness()
		st := h.open(t, func(c *Config) {
			if page > 0 {
				c.ScanBatchSize = page
			}
		})
		keys := seedKeys(t, st, total)

		o := iqkvs.ScanOptions{Limit: limit, Unbounded: limit == 0}
		if reverse {
			o.Direction = iqkvs.Reverse
		}
		if from < to {
			o.Start = fmt.Sprintf("k%03d", from)
			o.End = fmt.Sprintf("k%03d", to)
		}
		got := collectKeys(t, st, o)

		want := keys
		if o.Start != "" {
			want = nil
			for _, k := range keys {
				if k >= o.Start && k < o.End {
					want = append(want, k)
				}
			}
		}
		if reverse {
			want = slices.Clone(want)
			slices.Reverse(want)
		}
		if limit > 0 && len(want) > limit {
			want = want[:limit]
		}
		if !slices.Equal(got, want) {
			t.Fatalf("total=%d page=%d limit=%d reverse=%v range=[%s,%s): got %d keys, want %d",
				total, page, limit, reverse, o.Start, o.End, len(got), len(want))
		}
	})
}
