package memory

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/sliceutil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// Ordering is not free and it is not universal, so the request has to be
// refused everywhere it cannot be met rather than accepted and dropped. One
// table in this package keeps its keys in bytewise order; every other kind
// visits keys in whatever order it holds them, and a store that took the field
// and scanned in hash order would answer a caller who asked for order with
// results that look right and are not.
//
// The default kinds are in here too, and they are the important ones: a caller
// who sets nothing but this field gets the role's default table, which does
// not order, and must be told so rather than quietly served.
func TestOrderedScanIsAcceptedOnlyByTheTableThatKeepsAnOrder(t *testing.T) {
	for _, role := range []EngineKind{EngineCOW, EngineStriped} {
		for _, kind := range EngineKinds() {
			name := roleName(role) + "/" + kind.String()
			t.Run(name, func(t *testing.T) {
				if err := (Config{Engine: kind}).Validate(role); err != nil {
					t.Skipf("this kind cannot serve this role at all: %v", err)
				}

				cfg := Config{Engine: kind, OrderedScan: true}
				err := cfg.Validate(role)
				resolved := cfg.engineKind(role)
				if resolved == EngineRMK {
					if err != nil {
						t.Fatalf("the table that keeps an order refused to keep one: %v", err)
					}
					return
				}
				if err == nil {
					t.Fatalf("%s accepted a request for bytewise order it cannot keep", resolved)
				}
				// The message has to say which field and which engine, because
				// a caller reading it is deciding whether to change the field
				// or the engine.
				if !strings.Contains(err.Error(), "OrderedScan") {
					t.Errorf("the refusal does not name the field: %v", err)
				}
				if !strings.Contains(err.Error(), resolved.String()) {
					t.Errorf("the refusal does not name the engine %s: %v", resolved, err)
				}
				if !strings.Contains(err.Error(), EngineRMK.String()) {
					t.Errorf("the refusal does not name the engine that would keep the order: %v", err)
				}
				if !errors.Is(err, iqkvs.ErrInvalidArgument) {
					t.Errorf("the refusal does not wrap ErrInvalidArgument: %v", err)
				}
			})
		}
	}
}

// A cache is bounded, and the bounded table does not order, so asking a cache
// for an order is refused at the constructor rather than at the first scan.
// Both cache constructors go through the same door, and both are checked,
// because a refusal that reached one of the four constructors and not the
// others is a field that is honoured in some stores and ignored in others.
func TestOrderedScanIsRefusedByBothCacheConstructors(t *testing.T) {
	for _, c := range []struct {
		name  string
		build func(Config)
	}{
		{"read-mostly cache", func(cfg Config) { NewReadMostlyCache(cfg) }},
		{"balanced cache", func(cfg Config) { NewBalancedCache(cfg) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatal("a cache accepted a request for an order the bounded table does not keep")
				}
				msg, ok := r.(string)
				if !ok || !strings.Contains(msg, "OrderedScan") {
					t.Errorf("the panic does not name the field: %v", r)
				}
			}()
			c.build(Config{OrderedScan: true, Eviction: "lru", MaxEntries: 128})
		})
	}
}

// The promise, at the front end where a caller meets it: every enumeration a
// store offers comes back in bytewise order.
//
// Both roles are exercised, because the option is a property of the table and
// the table serves both, and a store that ordered in one front end and not the
// other would be a trait that is true only sometimes.
func TestAnOrderedStoreEnumeratesInBytewiseOrder(t *testing.T) {
	for _, c := range orderedStores(t) {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			keys := writeScrambled(t, c.store, 1000)
			sorted := sliceutil.Sorted(sliceutil.Values(keys))

			var scanned []string

			advance, finish := sequtil.Pull2(c.store.Scan(ctx, iqkvs.ScanOptions{Unbounded: true}))
			defer finish()
			for {
				e, err, available := advance()
				if !available {
					break
				}

				if err != nil {
					t.Fatalf("scanning: %v", err)
				}
				scanned = append(scanned, e.Key)

			}
			finish()

			if !slices.Equal(scanned, sorted) {
				t.Errorf("Scan is not in bytewise order; first break at %d",
					firstBreak(scanned, sorted))
			}

			var listed []string

			advance2, finish2 := sequtil.Pull2(c.store.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}))
			defer finish2()
			for {
				key, err, available2 := advance2()
				if !available2 {
					break
				}

				if err != nil {
					t.Fatalf("listing keys: %v", err)
				}
				listed = append(listed, key)

			}
			finish2()

			if !slices.Equal(listed, sorted) {
				t.Errorf("Keys is not in bytewise order; first break at %d", firstBreak(listed, sorted))
			}

			// A bounded scan of an ordered store hands back the smallest keys,
			// not an arbitrary handful, which is the whole point of a limit on
			// an ordered enumeration.
			var first []string

			advance3, finish3 := sequtil.Pull2(c.store.Keys(ctx, iqkvs.ScanOptions{Limit: 20}))
			defer finish3()
			for {
				key, err, available3 := advance3()
				if !available3 {
					break
				}

				if err != nil {
					t.Fatalf("listing the first keys: %v", err)
				}
				first = append(first, key)

			}
			finish3()

			if !slices.Equal(first, sorted[:20]) {
				t.Errorf("a bounded scan handed back %v, want the twenty smallest %v", first, sorted[:20])
			}

			// A reverse scan is refused outright by a store with no order, so
			// an ordered store both accepts it and reverses it. It goes
			// through Scan rather than Keys because Scan is where the store
			// decides whether it can serve a reverse enumeration at all.
			var backwards []string

			advance4, finish4 := sequtil.Pull2(c.store.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse}))
			defer finish4()
			for {
				e, err, available4 := advance4()
				if !available4 {
					break
				}

				if err != nil {
					t.Fatalf("scanning backwards: %v", err)
				}
				backwards = append(backwards, e.Key)

			}
			finish4()

			descending := slices.Clone(sorted)
			slices.Reverse(descending)
			if !slices.Equal(backwards, descending) {
				t.Errorf("a reverse scan is not in descending order; first break at %d",
					firstBreak(backwards, descending))
			}

			// A prefix scan is a scan, and a bounded range is the pair of
			// options that only mean anything on an ordered store.
			var prefixed []string

			advance5, finish5 := sequtil.Pull2(c.store.Keys(ctx, iqkvs.ScanOptions{Prefix: "key-1", Unbounded: true}))
			defer finish5()
			for {
				key, err, available5 := advance5()
				if !available5 {
					break
				}

				if err != nil {
					t.Fatalf("scanning a prefix: %v", err)
				}
				prefixed = append(prefixed, key)

			}
			finish5()

			if len(prefixed) == 0 {
				t.Fatal("the prefix matched nothing, so its order was not checked")
			}
			if !slices.IsSorted(prefixed) {
				t.Error("a prefix scan of an ordered store is not in bytewise order")
			}

			// A bounded range is the other pair of options that only mean
			// anything on an ordered store, and it is checked against the
			// keys that fall inside the bounds rather than for sortedness
			// alone, because a range that returned nothing is sorted.
			const lo, hi = 100, 400
			var ranged []string

			advance6, finish6 := sequtil.Pull2(c.store.Keys(ctx, iqkvs.ScanOptions{
				Start: sorted[lo], End: sorted[hi], Unbounded: true,
			}))
			defer finish6()
			for {
				key, err, available6 := advance6()
				if !available6 {
					break
				}

				if err != nil {
					t.Fatalf("scanning a bounded range: %v", err)
				}
				ranged = append(ranged, key)

			}
			finish6()

			if !slices.Equal(ranged, sorted[lo:hi]) {
				t.Errorf("a bounded range handed back %d keys and the bounds hold %d; first break at %d",
					len(ranged), hi-lo, firstBreak(ranged, sorted[lo:hi]))
			}

			// The iterator is the third door onto the same walk, and a caller
			// who takes it is promised what the other two promise. It is here
			// rather than left to the enumerations above because the option is
			// documented as covering every enumeration the store offers, and
			// this is one of them.
			it, err := c.store.NewIterator(ctx, iqkvs.ScanOptions{Unbounded: true})
			if err != nil {
				t.Fatalf("creating an iterator: %v", err)
			}
			var iterated []string
			for it.Next(ctx) {
				iterated = append(iterated, it.Key())
			}
			if err := it.Err(); err != nil {
				t.Fatalf("iterating: %v", err)
			}
			if err := it.Close(); err != nil {
				t.Fatalf("closing the iterator: %v", err)
			}
			if !slices.Equal(iterated, sorted) {
				t.Errorf("an iterator is not in bytewise order; first break at %d",
					firstBreak(iterated, sorted))
			}
		})
	}
}

// A snapshot is the store's other enumeration, and it is the one a consistent
// scan is built on, so the order has to hold there as well. A trait true of
// Scan and false of a snapshot would be a trait that is true only sometimes.
//
// The consistent scan below reaches the snapshot's walk, which is what makes
// the second half of this test worth running. It used to reach the live walk
// and be sorted by the front end, so it certified the sort rather than the
// merge: with the table's snapshot merge reverted it went on passing while the
// direct walk above failed. [store.collect] takes the snapshot now, and
// TestAConsistentScanTakesTheSnapshotsWalk holds it there.
func TestAnOrderedSnapshotWalksInBytewiseOrder(t *testing.T) {
	rm := NewReadMostly(orderedConfig())
	t.Cleanup(func() { _ = rm.Close() })

	keys := writeScrambled(t, rm.store, 600)
	view := rm.Snapshot()
	defer view.Release()

	// Writes after the snapshot was taken, so the walk is of generations the
	// store has already moved past.
	for i, k := range keys {
		if i%4 == 0 {
			if err := rm.Delete(testutil.CleanupContext(t), k); err != nil {
				t.Fatalf("deleting %q: %v", k, err)
			}
		}
	}

	var got []string
	view.Range(func(key, _ string) bool {
		got = append(got, key)
		return true
	})
	if !slices.Equal(got, sliceutil.Sorted(sliceutil.Values(keys))) {
		t.Errorf("a snapshot of an ordered store is not in bytewise order; first break at %d",
			firstBreak(got, sliceutil.Sorted(sliceutil.Values(keys))))
	}

	// And a consistent scan, which is the option a caller sets to reach that
	// same walk through the ordinary enumeration.
	//
	// Checked against the keys the store still holds rather than only for
	// sortedness, because a walk that returns nothing is sorted and this test
	// is here to say the walk happened.
	var consistent []string

	advance7, finish7 := sequtil.Pull2(rm.Keys(testutil.CleanupContext(t), iqkvs.ScanOptions{Unbounded: true, Consistent: true}))
	defer finish7()
	for {
		key, err, available7 := advance7()
		if !available7 {
			break
		}

		if err != nil {
			t.Fatalf("scanning consistently: %v", err)
		}
		consistent = append(consistent, key)

	}
	finish7()

	live := make([]string, 0, len(keys))
	for i, k := range keys {
		if i%4 != 0 {
			live = append(live, k)
		}
	}
	slices.Sort(live)
	if !slices.Equal(consistent, live) {
		t.Errorf("a consistent scan of an ordered store handed back %d keys and the store holds %d; first break at %d",
			len(consistent), len(live), firstBreak(consistent, live))
	}
}

// The same engine with the option off is the store this package shipped before
// the option existed, and the descriptor must say nothing about an order it is
// not keeping. The reverse scan is the sharpest form of it: a store with no
// order refuses one outright rather than sorting the result and pretending.
func TestTheSameEngineWithoutTheOptionPromisesNothingAboutOrder(t *testing.T) {
	cfg := orderedConfig()
	cfg.OrderedScan = false
	rm := NewReadMostly(cfg)
	t.Cleanup(func() { _ = rm.Close() })
	writeScrambled(t, rm.store, 200)

	d := rm.Descriptor()
	if d.Ordering != iqkvs.Unordered {
		t.Errorf("the ordering is %v, want unordered", d.Ordering)
	}
	if d.Capabilities&iqkvs.CapOrderedScan != 0 {
		t.Error("a store that was not asked to order offers an ordered scan")
	}
	if d.Scan.Ordered {
		t.Error("the scan descriptor reports an order the store was not asked to keep")
	}
	if len(d.Notes) != 0 {
		t.Errorf("a store that was not asked to order carries notes about one: %v", d.Notes)
	}

	advance8, finish8 := sequtil.Pull2(rm.Scan(testutil.CleanupContext(t), iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse}))
	defer finish8()
	for {
		_, nextValue, available8 := advance8()
		if !available8 {
			break
		}
		err := nextValue
		{
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("a reverse scan of an unordered store returned %v, want ErrUnsupported", err)
			}
			break
		}
	}
	finish8()

}

// A limit on an ordered scan stops the walk, which is the whole reason the
// order is paid for on every write.
//
// The front end used to disable the stop-at-limit cutoff whenever the store was
// ordered and sort what it had collected, so asking an ordered store for its
// first twenty keys walked every entry into a slice and sorted it. The results
// were right, which is why no test caught it: what differs is the walk, so the
// walk is what is counted here.
//
// Built over [probeTable] rather than through a constructor because a real
// table cannot be asked how much of it a scan consumed, and at four shards
// because a walk that stops has to stop in the shard it is in rather than at a
// shard boundary. [Config.Validate] refuses this engine and this field
// together; that refusal is right and is not the rule under test, which is why
// this goes through [newStore].
func TestABoundedScanOfAnOrderedStoreStopsAtTheLimit(t *testing.T) {
	var seen probeCounts
	st := newStore(probeTable{
		Engine: newTable(EngineCOW, Config{Shards: 4}.defaults(), nil),
		seen:   &seen,
	}, Config{OrderedScan: true})
	t.Cleanup(func() { _ = st.Close() })

	keys := writeScrambled(t, st, 400)
	descending := sliceutil.Sorted(sliceutil.Values(keys))
	slices.Reverse(descending)

	// The whole walk first, so that a failure below is about the limit rather
	// than about the store and this table disagreeing on what it holds.
	seen.delivered = 0
	var all []string

	advance9, finish9 := sequtil.Pull2(st.Keys(testutil.CleanupContext(t), iqkvs.ScanOptions{Unbounded: true}))
	defer finish9()
	for {
		key, err, available9 := advance9()
		if !available9 {
			break
		}

		if err != nil {
			t.Fatalf("listing keys: %v", err)
		}
		all = append(all, key)

	}
	finish9()

	if !slices.Equal(all, descending) {
		t.Fatalf("the front end reordered the table's walk; first break at %d",
			firstBreak(all, descending))
	}

	seen.delivered = 0
	var first []string

	advance10, finish10 := sequtil.Pull2(st.Keys(testutil.CleanupContext(t), iqkvs.ScanOptions{Limit: 10}))
	defer finish10()
	for {
		key, err, available10 := advance10()
		if !available10 {
			break
		}

		if err != nil {
			t.Fatalf("listing the first keys: %v", err)
		}
		first = append(first, key)

	}
	finish10()

	if !slices.Equal(first, descending[:10]) {
		t.Errorf("a scan limited to ten handed back %v, want the first ten of the table's own walk %v",
			first, descending[:10])
	}
	if seen.delivered != 10 {
		t.Errorf("a scan limited to ten took %d entries from a table holding %d, so the limit did not stop the walk",
			seen.delivered, len(descending))
	}
}

// A consistent scan takes the snapshot's walk.
//
// It used to take the live walk, so the option was accepted and then served by
// the one enumeration this package documents as not being one instant. Counted
// rather than checked for consistency, because the snapshot collects one atomic
// load per shard in a loop and is therefore not one instant across shards
// either: what this pins is which walk the option reaches, which is a fact
// about the front end, and how far short that walk falls is a fact about the
// engine seam. [store.collect] says both.
//
// Over [probeTable] because no real table can be asked whether a snapshot was
// taken of it.
func TestAConsistentScanTakesTheSnapshotsWalk(t *testing.T) {
	var seen probeCounts
	st := newStore(probeTable{
		Engine: newTable(EngineCOW, Config{Shards: 4}.defaults(), nil),
		seen:   &seen,
	}, Config{})
	t.Cleanup(func() { _ = st.Close() })
	writeScrambled(t, st, 200)

	for _, c := range []struct {
		name       string
		consistent bool
		want       int
	}{
		{"an ordinary scan takes no snapshot", false, 0},
		{"a consistent scan takes one", true, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			seen.snapshots = 0
			n := 0

			advance11, finish11 := sequtil.Pull2(st.Keys(testutil.CleanupContext(t), iqkvs.ScanOptions{Unbounded: true, Consistent: c.consistent}))
			defer finish11()
			for {
				_, nextValue2, available11 := advance11()
				if !available11 {
					break
				}
				err := nextValue2
				{
					if err != nil {
						t.Fatalf("listing keys: %v", err)
					}
					n++
				}
			}
			finish11()

			if n == 0 {
				t.Fatal("the scan handed back nothing, so it settled nothing")
			}
			if seen.snapshots != c.want {
				t.Errorf("the scan took %d snapshots, want %d", seen.snapshots, c.want)
			}
		})
	}
}

// probeCounts is what a scan did to the table underneath it.
type probeCounts struct {
	// delivered is how many entries the table handed the front end, which is
	// where a walk that did not stop shows up.
	delivered int
	// snapshots is how many times the front end asked for a point-in-time view.
	snapshots int
}

// probeTable is a table that claims to keep an order, hands its walk back
// largest key first, and counts what the front end did to it.
//
// Backwards on purpose. No table in this package walks that way, which is what
// makes it a stand-in for the engine rather than an imitation of one: a front
// end that sorted what it collected would turn this walk round, and a front end
// that takes the table's order as it comes cannot. Whether a table that claims
// the trait really orders is the table's own promise, and enginetest.Run holds
// every claimant to it.
type probeTable struct {
	engine.Engine
	seen *probeCounts
}

// Traits reports the wrapped table's own traits with the ordering claim added.
func (t probeTable) Traits() engine.Traits {
	traits := t.Engine.Traits()
	traits.Ordered = true
	return traits
}

// Range hands back the live entries largest key first, counting each one it
// delivers so that a walk which should have stopped can be told from one that
// did not.
func (t probeTable) Range(now int64, fn func(string, engine.Record) bool) {
	var keys []string
	records := map[string]engine.Record{}
	t.Engine.Range(now, func(key string, r engine.Record) bool {
		keys = append(keys, key)
		records[key] = r
		return true
	})
	slices.Sort(keys)
	slices.Reverse(keys)
	for _, key := range keys {
		t.seen.delivered++
		if !fn(key, records[key]) {
			return
		}
	}
}

// Snapshot counts the request and passes it to the wrapped table, so that a
// scan can be asked which walk it took without changing what it walked.
func (t probeTable) Snapshot() engine.Snapshot {
	t.seen.snapshots++
	return t.Engine.(engine.Snapshotter).Snapshot()
}

// orderedStore is one of the constructors that can build an ordered store,
// named so that a failure says which front end it was.
type orderedStore struct {
	name string
	// store is the front end's shared implementation, which is what both
	// constructors embed and what carries the scans.
	store *store
	// describe is the front end's own descriptor, because each constructor
	// names its role in it.
	describe func() iqkvs.Descriptor
}

// orderedStores builds an ordered store through each front end that can have
// one. Both roles, because the table serves both and the promise is the
// table's.
func orderedStores(t *testing.T) []orderedStore {
	t.Helper()
	readMostly := NewReadMostly(orderedConfig())
	balanced := NewBalanced(orderedConfig())
	t.Cleanup(func() {
		_ = readMostly.Close()
		_ = balanced.Close()
	})
	return []orderedStore{
		{"read-mostly", readMostly.store, readMostly.Descriptor},
		{"balanced", balanced.store, balanced.Descriptor},
	}
}

// orderedConfig is the configuration a caller writes to get an ordered store.
//
// Several shards on purpose. One shard would make a merge that never merges
// look correct, and the shard count is the first thing a bake-off sweeps.
func orderedConfig() Config {
	return Config{Engine: EngineRMK, OrderedScan: true, Shards: 8}
}

// writeScrambled fills a store with keys whose insertion order is neither
// sorted nor reversed and whose widths differ, and returns them.
//
// Both properties matter. A structure that appended without ordering passes a
// sorted insertion, one that prepended passes a reversed one, and a comparator
// that weighed length before bytes agrees with a sortedness check on keys of a
// single width.
func writeScrambled(t *testing.T, st *store, n int) []string {
	t.Helper()
	keys := make([]string, 0, n)
	for i := range n {
		keys = append(keys, "key-"+strconv.Itoa((i*7919)%n))
	}
	// A second family of keys sharing a prefix with the first and running
	// past it in length, so that the comparison is bytewise rather than by
	// length.
	for i := range n / 4 {
		keys = append(keys, "key-"+strconv.Itoa((i*7919)%n)+"-suffix")
	}
	for _, k := range keys {
		if err := st.SetString(testutil.CleanupContext(t), k, "v-"+k); err != nil {
			t.Fatalf("writing %q: %v", k, err)
		}
	}
	return keys
}

// firstBreak names the position at which two enumerations part, so a failure
// points at a key rather than at two long lists.
func firstBreak(got, want []string) int {
	for i := range min(len(got), len(want)) {
		if got[i] != want[i] {
			return i
		}
	}
	return min(len(got), len(want))
}
