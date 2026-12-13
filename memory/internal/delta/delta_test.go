package delta_test

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/delta"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
)

func TestTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return delta.New(delta.Config{Shards: 4})
	})
}

// One shard is the worst case for writer contention and the best for exposing
// an ordering bug, because every key shares one chain and every write is
// serialised behind every other.
func TestSingleShardTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return delta.New(delta.Config{Shards: 1})
	})
}

// A chain of one collapses on every write, which makes this a copy-on-write
// table with extra steps. It is worth running the whole suite against because
// it is the degenerate end of the design: every publication is structural, and
// no layer is ever walked.
func TestTableWithTheShortestChain(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return delta.New(delta.Config{Shards: 2, MaxChain: 1})
	})
}

// The other end: a chain long enough that the suite never triggers a collapse
// at all, so everything is answered out of the chain and the base stays empty.
// Between them these two cover both halves of every lookup.
func TestTableWithALongChain(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return delta.New(delta.Config{Shards: 2, MaxChain: 4096})
	})
}

// TestChainNeverGrowsPastMaxChain protects the bound the read cost rests on.
//
// Every claim this design makes about read latency is of the form "at most
// MaxChain+1 lookups". If the collapse condition were ever off by one, or a
// path published a layer without checking it, reads would slowly get worse
// under write pressure and every behavioural test would still pass, because a
// longer chain is not incorrect, only slower.
func TestChainNeverGrowsPastMaxChain(t *testing.T) {
	for _, maxChain := range []int{1, 2, 3, 8, 17} {
		tbl := delta.New(delta.Config{Shards: 1, MaxChain: maxChain})
		h := tbl.Hash("probe")

		for i := range 500 {
			k := "k" + strconv.Itoa(i%37)
			switch i % 5 {
			case 4:
				del(t, tbl, k)
			default:
				set(t, tbl, k, strconv.Itoa(i))
			}
			if got := delta.ChainLenForTest(tbl, h); got > maxChain {
				t.Fatalf("MaxChain=%d: the chain reached %d layers after %d writes",
					maxChain, got, i+1)
			}
		}
	}
}

// TestTheMissPathWalksTheWholeChain measures this design where it is weakest.
//
// A miss is the worst case: no layer can answer it, so every one of them is
// examined and only then is the base consulted, which is the k+1 lookups the
// package documentation promises. A suite that only checked hits would pass
// against a table that had quietly stopped walking past the first layer, and
// the bug would show as lost writes long after a collapse, not here.
//
// So this asserts all three parts of the walk: that a key in every layer
// position is still reachable, that a key that has been collapsed into the base
// is still reachable through a full chain, and that a key in neither is
// reported absent rather than found somewhere it is not.
func TestTheMissPathWalksTheWholeChain(t *testing.T) {
	const maxChain = 8
	tbl := delta.New(delta.Config{Shards: 1, MaxChain: maxChain})
	probe := tbl.Hash("probe")

	// Fill and then overflow the chain once, so that these keys are in the
	// base and nowhere else.
	for i := range maxChain + 1 {
		set(t, tbl, "base"+strconv.Itoa(i), "b")
	}
	if got := delta.ChainLenForTest(tbl, probe); got != 0 {
		t.Fatalf("the chain is %d layers after the collapsing write, want 0", got)
	}

	// Now build the chain back up to exactly its bound.
	for i := range maxChain {
		set(t, tbl, "layer"+strconv.Itoa(i), "l")
	}
	if got := delta.ChainLenForTest(tbl, probe); got != maxChain {
		t.Fatalf("the chain is %d layers, want %d", got, maxChain)
	}

	// Every layer position must still answer. The oldest of these sits at the
	// far end of the walk, so finding it is what proves the walk does not stop
	// early.
	for i := range maxChain {
		k := "layer" + strconv.Itoa(i)
		if r, ok := tbl.Get(tbl.Hash(k), k, 0); !ok || r.Val != "l" {
			t.Errorf("%q is unreachable at chain depth %d", k, maxChain-i)
		}
	}

	// The base is reached only after all eight layers have been examined: this
	// is the k+1st lookup, and it is the one a broken walk loses.
	for i := range maxChain + 1 {
		k := "base" + strconv.Itoa(i)
		if r, ok := tbl.Get(tbl.Hash(k), k, 0); !ok || r.Val != "b" {
			t.Errorf("%q is unreachable through a chain of %d layers", k, maxChain)
		}
	}

	// And the miss itself: eight layers and a base, all of which say no.
	if _, ok := tbl.Get(tbl.Hash("absent"), "absent", 0); ok {
		t.Error("a key written nowhere was found")
	}

	// The walk must not allocate, however long it is. A chain walk that
	// escaped anything would put an allocation on the read path, which would
	// cost more than the lookups it is there to save.
	h := tbl.Hash("absent")
	var found bool
	allocs := testing.AllocsPerRun(100, func() {
		_, found = tbl.Get(h, "absent", 0)
	})
	if found {
		t.Error("the miss became a hit")
	}
	if allocs != 0 {
		t.Errorf("a miss over a chain of %d layers allocated %v objects", maxChain, allocs)
	}
}

// TestCollapseDropsATombstoneWhoseKeyIsAbsentFromTheBase protects the design
// against tombstone accumulation.
//
// A delete of a key that only ever lived in the chain leaves a tombstone that
// hides nothing once the chain is folded. If a collapse carried such tombstones
// into the base, a store that repeatedly created and deleted keys would grow
// without bound while reporting no entries, which is the classic failure of
// every design that defers deletion.
func TestCollapseDropsATombstoneWhoseKeyIsAbsentFromTheBase(t *testing.T) {
	tbl := delta.New(delta.Config{Shards: 1, MaxChain: 4})
	h := tbl.Hash("ephemeral")

	set(t, tbl, "ephemeral", "v")
	del(t, tbl, "ephemeral")
	if delta.BaseHasForTest(tbl, h, "ephemeral") {
		t.Fatal("the key reached the base before any collapse")
	}

	// Force a collapse; the tombstone and the value it hides both go.
	for i := range 8 {
		set(t, tbl, "other"+strconv.Itoa(i), "v")
	}
	if delta.ChainLenForTest(tbl, h) >= 4 {
		t.Fatal("no collapse happened, so this proves nothing")
	}
	if delta.BaseHasForTest(tbl, h, "ephemeral") {
		t.Error("the collapse carried a tombstone into the base")
	}
	if _, ok := tbl.Get(h, "ephemeral", 0); ok {
		t.Error("a deleted key came back after the collapse")
	}
}

// TestAWalkOverAChainPassesOverAnExpiredBaseEntry keeps an expired base entry
// out of a walk of a view that has layers above its base. The base is then
// walked after the layers and under their shadowing, in a loop of its own with
// its own expiry test.
func TestAWalkOverAChainPassesOverAnExpiredBaseEntry(t *testing.T) {
	tbl, h, kept := expiredInBase(t)
	set(t, tbl, "top", "v")
	if delta.ChainLenForTest(tbl, h) == 0 {
		t.Fatal("the last write collapsed the chain, so the walk below does not walk one")
	}
	walkPassesOverGone(t, tbl, append(kept, "top"))
}

// TestAWalkOfABaseAlonePassesOverAnExpiredEntry keeps an expired base entry
// out of a walk of a view that has no layers above its base, which is how a
// view stands straight after a collapse. That base is walked in a loop of its
// own, apart from the one that walks a base beneath layers.
func TestAWalkOfABaseAlonePassesOverAnExpiredEntry(t *testing.T) {
	tbl, h, kept := expiredInBase(t)
	if n := delta.ChainLenForTest(tbl, h); n != 0 {
		t.Fatalf("the collapse left %d layers above the base, so the walk below walks a chain", n)
	}
	walkPassesOverGone(t, tbl, kept)
}

// expiredInBase returns a one-shard table whose base holds "gone", written to
// expire at 1000, with the view exactly as the collapse that put it there left
// it, and the keys it wrote besides "gone", none of which expires.
func expiredInBase(t *testing.T) (*delta.Table, uint64, []string) {
	t.Helper()
	tbl := delta.New(delta.Config{Shards: 1, MaxChain: 2})
	h := tbl.Hash("gone")

	setTTL(t, tbl, "gone", "v", 1000, 0)
	var kept []string
	for i := 0; !delta.BaseHasForTest(tbl, h, "gone"); i++ {
		if i == 8 {
			t.Fatal("eight writes to a table whose chain holds two layers did not collapse it")
		}
		key := "kept" + strconv.Itoa(i)
		set(t, tbl, key, "v")
		kept = append(kept, key)
	}
	return tbl, h, kept
}

// walkPassesOverGone walks tbl at 2000 and requires it to hand back each key
// in live exactly once and nothing else, where live is every key the table was
// given but "gone".
func walkPassesOverGone(t *testing.T, tbl *delta.Table, live []string) {
	t.Helper()
	// Len counts what is held, the expired entry included, so this says the
	// entry the walk must pass over is still there to be passed over.
	if held := tbl.Len(); held != int64(len(live))+1 {
		t.Fatalf("the table holds %d entries, want the %d live ones and the expired one", held, len(live))
	}
	seen := make(map[string]int, len(live))
	tbl.Range(2000, func(key string, _ engine.Record) bool {
		seen[key]++
		return true
	})
	if seen["gone"] != 0 {
		t.Error("a walk handed back a base entry whose expiry had passed")
	}
	missed, repeated := 0, 0
	for _, key := range live {
		switch n := seen[key]; {
		case n == 0:
			missed++
		case n > 1:
			repeated++
		}
		delete(seen, key)
	}
	delete(seen, "gone")
	if missed != 0 || repeated != 0 || len(seen) != 0 {
		t.Errorf("of the %d live entries a walk missed %d and handed back %d more than once, "+
			"and it handed back %d keys the table was never given", len(live), missed, repeated, len(seen))
	}
}

// TestDeletingAnAbsentKeyPublishesNothing keeps a read-only operation from
// costing a write.
//
// Deleting a key that is not there changes nothing, so writing a tombstone for
// it would lengthen the chain, slow every subsequent miss and bring a collapse
// forward, all to record an absence that was already true.
func TestDeletingAnAbsentKeyPublishesNothing(t *testing.T) {
	tbl := delta.New(delta.Config{Shards: 1, MaxChain: 8})
	h := tbl.Hash("never-written")

	before := delta.ChainLenForTest(tbl, h)
	for range 20 {
		del(t, tbl, "never-written")
	}
	if got := delta.ChainLenForTest(tbl, h); got != before {
		t.Errorf("twenty deletions of an absent key grew the chain from %d to %d layers", before, got)
	}

	stats := &iqkvs.Stats{}
	tbl.Stats(stats)
	if stats.Publications != 0 {
		t.Errorf("deleting an absent key published %d views", stats.Publications)
	}
}

// TestAHeldHeadIsUnaffectedByManyCollapses is the safety argument of this
// design, written as a test.
//
// A reader loads the head once and then walks immutable data. A collapse
// running underneath it rebuilds the base and drops the chain, but it does so
// by publishing a new view, never by touching the one the reader holds. So the
// reader must go on seeing exactly what the table held at the instant it took
// the head, however many collapses happen in the meantime. If any collapse
// mutated a published base or a published layer in place, this is where it
// would show, and it would show as a wrong answer rather than as a race the
// detector could see, because the mutation would be under the writer's lock.
func TestAHeldHeadIsUnaffectedByManyCollapses(t *testing.T) {
	tbl := delta.New(delta.Config{Shards: 2, MaxChain: 3})
	const keys = 50

	for i := range keys {
		set(t, tbl, "k"+strconv.Itoa(i), "original")
	}

	held := tbl.Snapshot()
	defer held.Release()
	if held.Len() != keys {
		t.Fatalf("the held view sees %d entries, want %d", held.Len(), keys)
	}

	// Enough writes to collapse both shards many times over, including
	// overwrites of every key the held view can see and deletions of half of
	// them, so that the held view is wrong about the table in every way it
	// could be.
	for round := range 40 {
		for i := range keys {
			set(t, tbl, "k"+strconv.Itoa(i), "round"+strconv.Itoa(round))
		}
		for i := 0; i < keys; i += 2 {
			del(t, tbl, "k"+strconv.Itoa(i))
		}
		for i := 0; i < keys; i += 2 {
			set(t, tbl, "k"+strconv.Itoa(i), "round"+strconv.Itoa(round))
		}
	}

	for i := range keys {
		k := "k" + strconv.Itoa(i)
		r, ok := held.Get(tbl.Hash(k), k, 0)
		if !ok {
			t.Fatalf("%q vanished from the held view after the collapses", k)
		}
		if r.Val != "original" {
			t.Fatalf("the held view now shows %q for %q; a published generation was modified", r.Val, k)
		}
	}
	if held.Len() != keys {
		t.Errorf("the held view now reports %d entries, want %d", held.Len(), keys)
	}

	seen := 0
	held.Range(0, func(_ string, r engine.Record) bool {
		if r.Val != "original" {
			t.Errorf("the held view yielded %q", r.Val)
		}
		seen++
		return true
	})
	if seen != keys {
		t.Errorf("the held view yielded %d entries, want %d", seen, keys)
	}
}

// TestAKeyPresentThroughoutIsNeverMissed is the property that makes this engine
// comparable with the others at all.
//
// An engine that is fast because a read can miss a key that was there the whole
// time is not a faster table, it is a different and worse one. The hazard here
// is specific: a collapse rebuilds the base from the chain, so a write that
// landed in a layer at the wrong moment could be dropped, and the key would
// simply disappear. Reading it under continuous collapse pressure is the only
// way to catch that.
func TestAKeyPresentThroughoutIsNeverMissed(t *testing.T) {
	tbl := delta.New(delta.Config{Shards: 1, MaxChain: 4})
	set(t, tbl, "stable", "constant")

	var (
		misses  atomic.Int64
		wrong   atomic.Int64
		writeWG sync.WaitGroup
		readWG  sync.WaitGroup
	)
	stop := make(chan struct{})

	var writeErrs atomic.Int64
	for w := range 4 {
		writeWG.Go(func() {
			for i := range 2000 {
				k := "churn" + strconv.Itoa(w) + "-" + strconv.Itoa(i%16)
				var err error
				switch i % 3 {
				case 2:
					err = deleteKey(tbl, k)
				default:
					err = writeKey(tbl, k, strconv.Itoa(i), 0, 0)
				}
				if err != nil {
					writeErrs.Add(1)
					return
				}
			}
		})
	}
	h := tbl.Hash("stable")
	for range 4 {
		readWG.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				r, ok := tbl.Get(h, "stable", 0)
				if !ok {
					misses.Add(1)
					return
				}
				if r.Val != "constant" {
					wrong.Add(1)
					return
				}
			}
		})
	}

	writeWG.Wait()
	close(stop)
	readWG.Wait()

	if n := writeErrs.Load(); n != 0 {
		t.Errorf("%d writer(s) failed", n)
	}
	if n := misses.Load(); n != 0 {
		t.Errorf("a key present throughout was missed by %d read(s) during collapses", n)
	}
	if n := wrong.Load(); n != 0 {
		t.Errorf("%d read(s) returned a value that was never written to that key", n)
	}
}

// TestRangeDoesNotMissAKeyPresentThroughout is the same property for the walk.
//
// Range merges a chain over a base, which is the one place in this engine where
// a key could be yielded twice or skipped entirely: a key written in a layer
// also sits in the base under a different value, and the merge has to hide
// exactly one of them. Doing that against a shard being collapsed continuously
// is what makes the test worth having.
func TestRangeDoesNotMissAKeyPresentThroughout(t *testing.T) {
	tbl := delta.New(delta.Config{Shards: 2, MaxChain: 3})
	const stable = 32
	for i := range stable {
		set(t, tbl, "s"+strconv.Itoa(i), "constant")
	}

	var (
		bad     atomic.Int64
		writeWG sync.WaitGroup
		readWG  sync.WaitGroup
	)
	stop := make(chan struct{})

	writeWG.Go(func() {
		for i := range 4000 {
			k := "churn" + strconv.Itoa(i%24)
			var err error
			switch i % 4 {
			case 3:
				err = deleteKey(tbl, k)
			default:
				err = writeKey(tbl, k, strconv.Itoa(i), 0, 0)
			}
			if err != nil {
				bad.Add(1)
				return
			}
		}
	})
	readWG.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			seen := make(map[string]int, stable)
			tbl.Range(0, func(k string, _ engine.Record) bool {
				seen[k]++
				return true
			})
			for i := range stable {
				// Exactly once: missing means the merge dropped it, twice
				// means the base copy was yielded alongside a layer copy.
				if seen["s"+strconv.Itoa(i)] != 1 {
					bad.Add(1)
					return
				}
			}
		}
	})

	writeWG.Wait()
	close(stop)
	readWG.Wait()

	if n := bad.Load(); n != 0 {
		t.Errorf("%d walk(s) yielded a stable key other than exactly once", n)
	}
}

// TestPublishedCountMatchesTheBaseAfterACollapse checks the bookkeeping that
// makes Len affordable.
//
// The entry count is carried in the view and adjusted per write, because
// merging a chain to answer a size query would make Len cost the whole table.
// That is only safe while the carried number keeps agreeing with the structure,
// and a collapse is exactly where the two could part company: after one, the
// chain is empty and the count must equal the size of the base it just built.
func TestPublishedCountMatchesTheBaseAfterACollapse(t *testing.T) {
	tbl := delta.New(delta.Config{Shards: 1, MaxChain: 5})
	h := tbl.Hash("probe")

	live := map[string]struct{}{}
	for i := range 400 {
		k := "k" + strconv.Itoa(i%29)
		switch i % 4 {
		case 3:
			del(t, tbl, k)
			delete(live, k)
		default:
			set(t, tbl, k, strconv.Itoa(i))
			live[k] = struct{}{}
		}

		if delta.ChainLenForTest(tbl, h) == 0 {
			if got, want := delta.CountForTest(tbl, h), int64(delta.BaseLenForTest(tbl, h)); got != want {
				t.Fatalf("after a collapse the view carries a count of %d for a base of %d entries", got, want)
			}
		}
		if got, want := tbl.Len(), int64(len(live)); got != want {
			t.Fatalf("Len is %d after %d operations, want %d", got, i+1, want)
		}
	}
}

// TestStatsShowWhatTheChainIsSaving reports the cost of the design.
//
// The ratio of structural publications to total publications is the number that
// says whether MaxChain is doing anything: at MaxChain of k, one write in k
// should rebuild a base and the rest should only add a layer. A store where the
// two counts are equal is paying for a longer read path and getting a
// copy-on-write table's write cost anyway, and an operator can only see that if
// the counters distinguish the two.
func TestStatsShowWhatTheChainIsSaving(t *testing.T) {
	const maxChain = 8
	tbl := delta.New(delta.Config{Shards: 1, MaxChain: maxChain})
	for i := range 90 {
		set(t, tbl, "k"+strconv.Itoa(i), "v")
	}

	stats := &iqkvs.Stats{}
	tbl.Stats(stats)

	if stats.Publications != 90 {
		t.Errorf("Publications = %d after ninety writes", stats.Publications)
	}
	// Ninety writes over a chain of eight collapse ten times: every ninth
	// write is the one that would take the chain to nine.
	if stats.StructuralPublications != 10 {
		t.Errorf("StructuralPublications = %d, want 10", stats.StructuralPublications)
	}
	if stats.PayloadPublications != 80 {
		t.Errorf("PayloadPublications = %d, want 80", stats.PayloadPublications)
	}
	if stats.Compactions != 10 {
		t.Errorf("Compactions = %d, want 10", stats.Compactions)
	}
	if stats.GCPointersPerEntry != 2 {
		t.Errorf("GCPointersPerEntry = %v", stats.GCPointersPerEntry)
	}
}

// TestOverlayEntriesReportsWhatTheChainHolds makes the design's memory overhead
// visible.
//
// Every write still sitting in a layer is a value the table is holding that a
// copy-on-write table would already have released, so this is the number an
// operator watches when memory is the constraint rather than latency.
func TestOverlayEntriesReportsWhatTheChainHolds(t *testing.T) {
	tbl := delta.New(delta.Config{Shards: 1, MaxChain: 8})
	for i := range 3 {
		set(t, tbl, "k"+strconv.Itoa(i), "v")
	}

	stats := &iqkvs.Stats{}
	tbl.Stats(stats)
	if stats.OverlayEntries != 3 {
		t.Errorf("OverlayEntries = %d after three writes into an empty chain, want 3", stats.OverlayEntries)
	}

	// A collapse folds them into the base, so nothing is pending afterwards.
	for i := 3; i < 9; i++ {
		set(t, tbl, "k"+strconv.Itoa(i), "v")
	}
	stats = &iqkvs.Stats{}
	tbl.Stats(stats)
	if stats.OverlayEntries != 0 {
		t.Errorf("OverlayEntries = %d immediately after a collapse, want 0", stats.OverlayEntries)
	}
}

// TestSweepFoldsTheChainAway checks the sweeper against the chain.
//
// A sweep has to consider the merged view, because an entry may have expired in
// the base and been rewritten in a layer, or the other way round. It publishes
// the merged map it built, so a swept shard comes out with an empty chain: that
// is free, because the walk was paid for anyway, and it leaves the shard with
// its cheapest read path.
func TestSweepFoldsTheChainAway(t *testing.T) {
	tbl := delta.New(delta.Config{Shards: 1, MaxChain: 16})
	h := tbl.Hash("probe")

	setTTL(t, tbl, "gone", "v", 1000, 0)
	set(t, tbl, "stays", "v")
	// A key that expired in the base and was rewritten in a layer must survive:
	// the layer is newer, and a sweep that only looked at the base would take
	// the live value's key with it.
	setTTL(t, tbl, "revived", "old", 1000, 0)
	set(t, tbl, "revived", "new")

	if delta.ChainLenForTest(tbl, h) == 0 {
		t.Fatal("the writes did not build a chain, so this proves nothing")
	}

	reclaimed, next := tbl.SweepShard(0, 2000, 100, nil)
	if reclaimed != 1 {
		t.Errorf("the sweep reclaimed %d entries, want 1", reclaimed)
	}
	if next != 0 {
		t.Errorf("the sweep reported a pending expiry of %d with nothing left to expire", next)
	}
	if got := delta.ChainLenForTest(tbl, h); got != 0 {
		t.Errorf("the chain is %d layers after a sweep, want 0", got)
	}
	if r, ok := tbl.Get(tbl.Hash("revived"), "revived", 2000); !ok || r.Val != "new" {
		t.Errorf("the rewritten key reads %q found=%v after the sweep", r.Val, ok)
	}
	if _, ok := tbl.Get(tbl.Hash("gone"), "gone", 2000); ok {
		t.Error("the expired key survived the sweep")
	}
	if tbl.Len() != 2 {
		t.Errorf("Len is %d after the sweep, want 2", tbl.Len())
	}
}

// TestBytesTrackWhatIsPhysicallyHeld protects the size accounting against the
// one case that makes it drift.
//
// Overwriting an entry that has expired but has not yet been swept replaces its
// bytes rather than adding to them. Charging for the key a second time, as a
// table that accounts against the logical view would, makes Bytes climb by a
// key's length on every expire-and-rewrite cycle, which over a long run is
// unbounded and invisible.
func TestBytesTrackWhatIsPhysicallyHeld(t *testing.T) {
	tbl := delta.New(delta.Config{Shards: 1, MaxChain: 4})
	setTTL(t, tbl, "key", "value", 1000, 0)

	wantKeys, wantValues := int64(len("key")), int64(len("value"))
	if keys, values := tbl.Bytes(); keys != wantKeys || values != wantValues {
		t.Fatalf("the table reports %d bytes of keys and %d of values, want %d and %d",
			keys, values, wantKeys, wantValues)
	}

	// Each of these rewrites happens after the entry expired, so the update
	// sees no entry while the table is still physically holding one.
	for range 20 {
		setTTL(t, tbl, "key", "value", 1000, 1500)
	}
	if keys, values := tbl.Bytes(); keys != wantKeys || values != wantValues {
		t.Errorf("after twenty rewrites of an expired entry the table reports %d bytes of keys "+
			"and %d of values, want %d and %d", keys, values, wantKeys, wantValues)
	}
	if tbl.Len() != 1 {
		t.Errorf("Len = %d after twenty rewrites of one key, want 1", tbl.Len())
	}
}

// TestAtomicBatchPublishesOneLayerPerShard protects batch atomicity.
//
// A batch is atomic only if every key it touches in a shard becomes visible in
// the same publication. Writing one layer per key would still produce the right
// final state and would still pass a test that only looked afterwards, so the
// chain length is the only observable difference and this is the only place it
// is checked.
func TestAtomicBatchPublishesOneLayerPerShard(t *testing.T) {
	tbl := delta.New(delta.Config{Shards: 1, MaxChain: 16})
	keys := []string{"a", "b", "c", "d", "e"}
	hs := make([]uint64, len(keys))
	for i, k := range keys {
		hs[i] = tbl.Hash(k)
	}

	before := delta.ChainLenForTest(tbl, hs[0])
	if _, err := tbl.UpdateMany(hs, keys, 0,
		func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: keys[i]}, engine.ActionSet, nil
		}, true); err != nil {
		t.Fatal(err)
	}

	if got := delta.ChainLenForTest(tbl, hs[0]) - before; got != 1 {
		t.Errorf("a five-key atomic batch published %d layers, want 1", got)
	}
	if tbl.Len() != int64(len(keys)) {
		t.Errorf("Len = %d after a five-key batch", tbl.Len())
	}
}

// writeKey and deleteKey return their error rather than failing the test,
// because the concurrency tests call them from goroutines, where t.Fatalf is
// not allowed to be reached.
func writeKey(e engine.Engine, key, value string, exp, now int64) error {
	_, err := e.Update(e.Hash(key), key, now, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value, Exp: exp}, engine.ActionSet, nil
	})
	return err
}

func deleteKey(e engine.Engine, key string) error {
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	return err
}

func set(t *testing.T, e engine.Engine, key, value string) {
	t.Helper()
	if err := writeKey(e, key, value, 0, 0); err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

func setTTL(t *testing.T, e engine.Engine, key, value string, exp, now int64) {
	t.Helper()
	if err := writeKey(e, key, value, exp, now); err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

func del(t *testing.T, e engine.Engine, key string) {
	t.Helper()
	if err := deleteKey(e, key); err != nil {
		t.Fatalf("deleting %q: %v", key, err)
	}
}

// The bound this design sells is on the read path, and the chain length alone
// does not provide it. A batch becomes one layer however many keys it carries,
// and a layer is scanned linearly, so before MaxScan existed a single atomic
// write of twenty thousand keys left a chain the length counter called one
// whose every miss walked twenty thousand entries. Measured at the time, that
// was a factor of eight hundred on the miss path.
//
// This asserts the property rather than the counter: how many entries a lookup
// would actually walk, not how many layers there are.
func TestABatchCannotEscapeTheReadPathBound(t *testing.T) {
	const batch = 20_000
	tbl := delta.New(delta.Config{Shards: 1, MaxChain: 8})

	hashes := make([]uint64, 0, batch)
	keys := make([]string, 0, batch)
	for i := range batch {
		key := "k" + strconv.Itoa(i)
		keys = append(keys, key)
		hashes = append(hashes, tbl.Hash(key))
	}

	if _, err := tbl.UpdateMany(hashes, keys, 0,
		func(int, engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "v"}, engine.ActionSet, nil
		}, true); err != nil {
		t.Fatal(err)
	}

	if got := delta.ScanLenForTest(tbl, tbl.Hash("k0")); got > delta.DefaultMaxScan {
		t.Errorf("after one atomic batch of %d keys a lookup walks %d chain entries; "+
			"the bound is %d", batch, got, delta.DefaultMaxScan)
	}

	// The data must still be right after the collapse the bound forces.
	for _, key := range []string{"k0", "k9999", "k19999"} {
		if _, ok := tbl.Get(tbl.Hash(key), key, 0); !ok {
			t.Errorf("%q was lost by the collapse", key)
		}
	}
	if got := tbl.Len(); got != batch {
		t.Errorf("Len = %d after a batch of %d", got, batch)
	}
}

func TestASnapshotIsOneInstantAcrossShards(t *testing.T) {
	enginetest.RunSnapshotIsOneInstant(t, func(*testing.T) engine.Engine {
		return delta.New(delta.Config{Shards: enginetest.SnapshotShards})
	})
}
