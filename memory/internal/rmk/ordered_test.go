package rmk_test

import (
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/internal/maputil"
	"github.com/iqhive/iqkvs/internal/sliceutil"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
	"github.com/iqhive/iqkvs/memory/internal/rmk"
)

// The shard counts an ordering defect hides behind. One shard cannot expose a
// merge that fails to merge, because there is nothing to merge; the default
// count is where a caller meets the option; and a count far above the number
// of keys leaves most shards empty, which is where a merge that mishandles an
// exhausted run shows up.
func orderedShardCounts() []int { return []int{1, 4, 64, 256} }

// An ordered table still has to be a table. Running the shared contract with
// the option on is what stops the ordered write path from being correct about
// order and wrong about everything else, which is the failure mode of a second
// structure maintained beside the first.
func TestAnOrderedTableKeepsTheEngineContract(t *testing.T) {
	for _, shards := range orderedShardCounts() {
		t.Run(strconv.Itoa(shards), func(t *testing.T) {
			enginetest.Run(t, func(*testing.T) engine.Engine {
				return rmk.New(rmk.Config{Shards: shards, Ordered: true})
			})
		})
	}
}

// The promise the option makes, at its plainest: every walk of an ordered
// table hands keys back in bytewise order, whatever the shard count, and hands
// back all of them.
//
// The keys are written in an order chosen to be neither sorted nor reverse
// sorted, because a structure that appended and never sorted would pass a
// sorted insertion and a structure that prepended would pass a reversed one.
// They are also of different lengths and share prefixes, because bytewise
// order and length order are not the same order and a comparator that compared
// lengths first would agree with a sorted check on keys of one width.
func TestAnOrderedRangeIsBytewiseWhateverTheShardCount(t *testing.T) {
	for _, shards := range orderedShardCounts() {
		t.Run(strconv.Itoa(shards), func(t *testing.T) {
			tbl := rmk.New(rmk.Config{Shards: shards, Ordered: true})
			keys := scrambledKeys(2000)
			for _, k := range keys {
				set(t, tbl, k, "v-"+k)
			}

			got := rangeKeys(tbl, 0)
			want := sliceutil.Sorted(sliceutil.Values(keys))
			requireOrder(t, got, want)
		})
	}
}

// The order has to survive every write that changes the set of keys, and the
// batch paths are where a second structure maintained beside the index is most
// often forgotten: a batch applies many changes to one working generation and
// publishes it once, so a splice written for the single-key path can be
// skipped, applied to the wrong generation or applied twice without the
// single-key tests noticing.
//
// A plain batch and an atomic one are exercised apart, because they are two
// code paths in this table: the plain one loops the single-key update and the
// atomic one plans first and then applies against its own working generations.
func TestAnOrderedRangeSurvivesEveryWritePath(t *testing.T) {
	for _, atomicBatch := range []bool{false, true} {
		t.Run("atomic="+strconv.FormatBool(atomicBatch), func(t *testing.T) {
			tbl := rmk.New(rmk.Config{Shards: 8, Ordered: true})
			live := map[string]bool{}

			for _, k := range scrambledKeys(400) {
				set(t, tbl, k, "single")
				live[k] = true
			}

			// A batch of inserts, a batch of overwrites and a batch of
			// deletions, so that the batch path reaches all three write
			// classes.
			inserts := scrambledKeys(400)
			for i := range inserts {
				inserts[i] = "batch-" + inserts[i]
			}
			batchSet(t, tbl, inserts, atomicBatch)
			for _, k := range inserts {
				live[k] = true
			}
			batchSet(t, tbl, inserts, atomicBatch)

			var gone []string
			for i, k := range inserts {
				if i%3 == 0 {
					gone = append(gone, k)
				}
			}
			batchDelete(t, tbl, gone, atomicBatch)
			for _, k := range gone {
				delete(live, k)
			}

			// And single-key deletions afterwards, because a delete filters
			// the order where an insert splices into it.
			for i, k := range scrambledKeys(400) {
				if i%2 == 0 {
					del(t, tbl, k)
					delete(live, k)
				}
			}

			want := sliceutil.Sorted(sliceutil.Values(sliceutil.Collect(maputil.Keys(live))))
			requireOrder(t, rangeKeys(tbl, 0), want)
		})
	}
}

// An entry that has expired is absent to every operation, so it is absent from
// an ordered walk, and reclaiming it must leave the order intact. The sweep
// removes several entries from one shard under one rebuild, which is its own
// path through the ordered identifiers and not the one a delete takes.
func TestAnOrderedRangeSurvivesExpiryAndItsSweep(t *testing.T) {
	const now = 1_000
	tbl := rmk.New(rmk.Config{Shards: 4, Ordered: true})

	var want []string
	for i, k := range scrambledKeys(600) {
		exp := int64(0)
		if i%2 == 0 {
			exp = now // Expired at now, and not before it.
		} else {
			want = append(want, k)
		}
		put(t, tbl, k, "v", exp)
	}
	slices.Sort(want)

	// Before the sweep: the expired entries are still there and must not be
	// walked, and what is walked must still be in order.
	requireOrder(t, rangeKeys(tbl, now), want)

	for shard := range tbl.Shards() {
		if n, _ := tbl.SweepShard(shard, now, 1<<20, nil); n == 0 {
			t.Errorf("shard %d swept nothing, so this test proved nothing about the sweep", shard)
		}
	}
	requireOrder(t, rangeKeys(tbl, now), want)

	// And at a moment when nothing has expired, because a swept entry is gone
	// rather than hidden. This is the assertion that sees the sweep at all:
	// before it, the expired entries are filtered out of every walk by their
	// expiry, so a sweep that reclaimed the index and left the ordered
	// identifiers naming what it had removed would hand back exactly the same
	// keys and look correct. Asking at a moment when the filter does nothing
	// asks the order what it holds rather than what the clock hides.
	requireOrder(t, rangeKeys(tbl, 0), want)
}

// The other half of reclamation, which is the half nothing here reached. A
// sweep finds expired entries by walking a shard; [engine.Engine.ExpireKeys]
// removes entries a strategy has already named, under one rebuild per shard and
// its own pass over the ordered identifiers. It is the path a store configured
// with a reclamation strategy takes for every entry it reclaims, so a store that
// ordered its keys and reclaimed them that way had the whole of its expiry
// running through ordered-index code that no test in this repository ran.
//
// Keys not yet due are named alongside the due ones, because that is what a
// strategy naming keys from a record kept outside the table does, and because
// the branch that leaves them alone is the branch that decides what the rebuild
// drops.
//
// The keys are filed by shard the way the front end files them; see
// [engine.Engine.ExpireKeys].
func TestAnOrderedRangeSurvivesKeysExpiredByName(t *testing.T) {
	const (
		now   = 1_000
		later = 2_000
	)
	tbl := rmk.New(rmk.Config{Shards: 4, Ordered: true})

	var (
		want  []string
		named []string
	)
	for i, k := range scrambledKeys(600) {
		switch i % 3 {
		case 0:
			// Due at now, and named.
			put(t, tbl, k, "v", now)
			named = append(named, k)
		case 1:
			// Named but not due until later, so this call must leave it.
			put(t, tbl, k, "v", later)
			named = append(named, k)
			want = append(want, k)
		default:
			put(t, tbl, k, "v", 0)
			want = append(want, k)
		}
	}
	slices.Sort(want)

	byShard := make([][]string, tbl.Shards())
	for _, k := range named {
		shard := ihash.Shard(tbl.Hash(k), tbl.Shards())
		byShard[shard] = append(byShard[shard], k)
	}

	reclaimed := 0
	for shard, keys := range byShard {
		reclaimed += tbl.ExpireKeys(shard, now, keys, nil)
	}
	if reclaimed != len(named)/2 {
		t.Fatalf("naming %d keys of which %d were due reclaimed %d, so this test did not cover "+
			"the path it exists for", len(named), len(named)/2, reclaimed)
	}

	requireOrder(t, rangeKeys(tbl, now), want)

	// At a moment when nothing has expired, which is the assertion that sees
	// the removal at all: before it, an entry due at now is filtered out of
	// every walk by its own expiry, so an ordered index still naming what the
	// call removed would hand back exactly the same keys and look correct.
	requireOrder(t, rangeKeys(tbl, 0), want)

	// And once the rest fall due, so that the entries this call was required to
	// leave are shown to have been left rather than merely hidden.
	stillHere := 0
	for _, k := range named {
		if _, ok := tbl.Get(tbl.Hash(k), k, 0); ok {
			stillHere++
		}
	}
	if stillHere != len(named)/2 {
		t.Errorf("%d of the %d named keys survived, and half of them were not due", stillHere, len(named))
	}
}

// A compaction renumbers every identifier in a shard, which is exactly what
// the ordered identifiers name. A rebuild that renumbered the index and not
// the order would hand back another key's payload, or lose keys, and it would
// do it only after enough waste had accumulated to trigger a rebuild, which no
// short test reaches by accident.
func TestAnOrderedRangeSurvivesCompaction(t *testing.T) {
	tbl := rmk.New(rmk.Config{Shards: 1, Ordered: true})
	keys := scrambledKeys(1500)
	for _, k := range keys {
		set(t, tbl, k, strings.Repeat("v", 200))
	}

	before := statsOf(tbl).Compactions
	// Overwriting with different bytes wastes the old pair, which is what
	// eventually pays for a rebuild.
	for round := range 12 {
		for _, k := range keys {
			set(t, tbl, k, strconv.Itoa(round)+strings.Repeat("w", 200))
		}
	}
	if statsOf(tbl).Compactions == before {
		t.Fatal("no shard compacted, so this test says nothing about compaction")
	}

	want := sliceutil.Sorted(sliceutil.Values(keys))
	requireOrder(t, rangeKeys(tbl, 0), want)
	for _, k := range keys {
		if r, ok := tbl.Get(tbl.Hash(k), k, 0); !ok || !strings.HasSuffix(r.Val, "w") {
			t.Fatalf("after compaction %q reads %q found=%v", k, r.Val, ok)
		}
	}
}

// The order must hold for a walk that runs while another goroutine is writing,
// which is the case a structure sorted lazily at walk time gets wrong: a run
// re-sorted underneath a walk hands back a key smaller than one it has already
// handed back. Whether a concurrent write is in the result is a different
// question and is not asked here, because this table does not promise a walk
// is one instant.
func TestAnOrderedRangeIsBytewiseWhileWritesAreInFlight(t *testing.T) {
	tbl := rmk.New(rmk.Config{Shards: 8, Ordered: true})
	for _, k := range scrambledKeys(1000) {
		set(t, tbl, k, "v")
	}

	var (
		wg       sync.WaitGroup
		stop     = make(chan struct{})
		walks    atomic.Int64
		unsorted atomic.Int64
	)
	for w := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(w), 7))
			for {
				select {
				case <-stop:
					return
				default:
				}
				k := "key-" + strconv.Itoa(r.IntN(4000))
				if r.IntN(2) == 0 {
					set(t, tbl, k, "v")
				} else {
					del(t, tbl, k)
				}
			}
		}()
	}

	for range 200 {
		var previous string
		first := true
		tbl.Range(0, func(key string, _ engine.Record) bool {
			if !first && key <= previous {
				unsorted.Add(1)
				return false
			}
			previous, first = key, false
			return true
		})
		walks.Add(1)
	}
	close(stop)
	wg.Wait()

	if n := unsorted.Load(); n != 0 {
		t.Errorf("%d of %d walks handed back a key no larger than the one before it", n, walks.Load())
	}
}

// A snapshot's walk is the other walk this table offers, and it is the one a
// consistent scan uses. A trait that were true of Range and false of a
// snapshot would be a trait that is true only sometimes.
func TestAnOrderedSnapshotWalksInBytewiseOrder(t *testing.T) {
	tbl := rmk.New(rmk.Config{Shards: 8, Ordered: true})
	keys := scrambledKeys(800)
	for _, k := range keys {
		set(t, tbl, k, "v")
	}

	view := tbl.Snapshot()
	defer view.Release()

	// Writes after the snapshot, so that the walk is of generations the table
	// has already moved past.
	for i, k := range keys {
		if i%4 == 0 {
			del(t, tbl, k)
		}
		set(t, tbl, "after-"+k, "v")
	}

	var got []string
	view.Range(0, func(key string, _ engine.Record) bool {
		got = append(got, key)
		return true
	})
	requireOrder(t, got, sliceutil.Sorted(sliceutil.Values(keys)))
}

// An ordered walk that stops early has handed back the smallest keys, not an
// arbitrary handful of them. That is what makes an ordered scan with a limit
// worth having, and a merge that emptied one shard before starting the next
// would pass every sortedness check above and fail this one.
func TestAnOrderedWalkThatStopsEarlyHasSeenTheSmallestKeys(t *testing.T) {
	tbl := rmk.New(rmk.Config{Shards: 16, Ordered: true})
	keys := scrambledKeys(1000)
	for _, k := range keys {
		set(t, tbl, k, "v")
	}

	const take = 25
	var got []string
	tbl.Range(0, func(key string, _ engine.Record) bool {
		got = append(got, key)
		return len(got) < take
	})

	want := sliceutil.Sorted(sliceutil.Values(keys))[:take]
	if !slices.Equal(got, want) {
		t.Errorf("the first %d keys were\n%v\nwant\n%v", take, got, want)
	}
}

// The trait is the promise a caller reads, so it must follow what the table
// was built to do rather than what the package could do. A table that reported
// the trait unconditionally would have every store claiming an order none of
// them asked to pay for.
func TestTraitsClaimAnOrderOnlyWhenTheTableWasBuiltForOne(t *testing.T) {
	for _, ordered := range []bool{false, true} {
		tbl := rmk.New(rmk.Config{Shards: 4, Ordered: ordered})
		if got := tbl.Traits().Ordered; got != ordered {
			t.Errorf("a table built with Ordered=%v reports Traits.Ordered=%v", ordered, got)
		}
		// Ordering is not consistency. Claiming both from one option would
		// promise a walk is one instant, which no merge over per-shard
		// generations makes true.
		if tbl.Traits().RangeIsConsistent {
			t.Error("an ordered walk is not one instant across shards and must not claim to be")
		}
	}
}

// Switching the option off must leave the table exactly as it was, and the
// counters are where that is checkable: they are the columns of the bake-off,
// and an option that moved them would move every row of the unordered engine
// as well.
//
// The two tables run the same workload, so the write classes, the arena, the
// index and the compactions must agree entry for entry. They agree because the
// order is maintained beside those structures and not inside them; a design
// that rebuilt the index to keep an order, or that appended to the arena to
// keep one, would part the two columns here.
func TestOrderingChangesTheOrderAndNotTheNumbers(t *testing.T) {
	// One seed for both tables. A table left to seed itself sends the keys to
	// different shards each time, so the two would accumulate their waste in
	// different shards and rebuild at different moments, and the comparison
	// would be of two workloads rather than of one workload run twice. That is
	// what this comparison found on its first run.
	run := func(ordered bool) iqkvs.Stats {
		tbl := rmk.New(rmk.Config{
			Shards:  4,
			Hasher:  ihash.NewMix64HasherSeeded(0x5eed),
			Ordered: ordered,
		})
		keys := scrambledKeys(1200)
		for _, k := range keys {
			set(t, tbl, k, strings.Repeat("v", 64))
		}
		// Enough rounds for the waste to pass the compaction floor, because a
		// comparison that never rebuilt a shard would not have compared the
		// one path that renumbers what the order names.
		for round := range 16 {
			for i, k := range keys {
				switch i % 3 {
				case 0:
					set(t, tbl, k, strconv.Itoa(round)+strings.Repeat("w", 64))
				case 1:
					set(t, tbl, k, strings.Repeat("v", 64)) // The stored bytes.
				default:
					del(t, tbl, k)
					set(t, tbl, k, "back")
				}
			}
		}
		return statsOf(tbl)
	}

	off, on := run(false), run(true)
	for _, c := range []struct {
		name    string
		off, on uint64
	}{
		{"Publications", off.Publications, on.Publications},
		{"StructuralPublications", off.StructuralPublications, on.StructuralPublications},
		{"PayloadPublications", off.PayloadPublications, on.PayloadPublications},
		{"MetadataPublications", off.MetadataPublications, on.MetadataPublications},
		{"Compactions", off.Compactions, on.Compactions},
	} {
		if c.off != c.on {
			t.Errorf("%s is %d with the order off and %d with it on", c.name, c.off, c.on)
		}
	}
	for _, c := range []struct {
		name    string
		off, on int64
	}{
		{"IndexBytes", off.IndexBytes, on.IndexBytes},
		{"ArenaBytes", off.ArenaBytes, on.ArenaBytes},
		{"ArenaWaste", off.ArenaWaste, on.ArenaWaste},
	} {
		if c.off != c.on {
			t.Errorf("%s is %d with the order off and %d with it on", c.name, c.off, c.on)
		}
	}
	if off.GCPointersPerEntry != on.GCPointersPerEntry {
		t.Errorf("the collector traces %v pointers an entry with the order off and %v with it on",
			off.GCPointersPerEntry, on.GCPointersPerEntry)
	}
	if off.Compactions == 0 {
		t.Error("the workload never compacted, so the comparison did not cover a rebuild")
	}
}

// requireOrder checks that a walk handed back exactly the expected keys, in
// bytewise order, and says which of the two failed.
func requireOrder(t *testing.T, got, want []string) {
	t.Helper()
	if !slices.IsSorted(got) {
		for i := 1; i < len(got); i++ {
			if got[i-1] > got[i] {
				t.Fatalf("the walk handed back %q after %q, at position %d of %d",
					got[i], got[i-1], i, len(got))
			}
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("the walk handed back %d keys, want %d; first difference at %d",
			len(got), len(want), firstDifference(got, want))
	}
}

// firstDifference names where two walks part, so a failure points at a key
// rather than at two long lists.
func firstDifference(got, want []string) int {
	for i := range min(len(got), len(want)) {
		if got[i] != want[i] {
			return i
		}
	}
	return min(len(got), len(want))
}

// rangeKeys collects the keys of a walk in the order the table gives them.
func rangeKeys(e engine.Engine, now int64) []string {
	var got []string
	e.Range(now, func(key string, _ engine.Record) bool {
		got = append(got, key)
		return true
	})
	return got
}

// scrambledKeys returns n keys in an order that is neither sorted nor reverse
// sorted, and of varying width, because an ordering defect hides behind keys
// that arrive already in order and behind keys that are all the same length.
func scrambledKeys(n int) []string {
	keys := make([]string, 0, n)
	for i := range n {
		keys = append(keys, "key-"+strconv.Itoa((i*7919)%n))
	}
	return keys
}

func batchSet(t *testing.T, e engine.Engine, keys []string, atomicBatch bool) {
	t.Helper()
	if _, err := e.UpdateMany(hashesOf(e, keys), keys, 0,
		func(_ int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "batch"}, engine.ActionSet, nil
		}, atomicBatch); err != nil {
		t.Fatalf("batch of %d writes: %v", len(keys), err)
	}
}

func batchDelete(t *testing.T, e engine.Engine, keys []string, atomicBatch bool) {
	t.Helper()
	if _, err := e.UpdateMany(hashesOf(e, keys), keys, 0,
		func(_ int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
			return engine.Record{}, engine.ActionDelete, nil
		}, atomicBatch); err != nil {
		t.Fatalf("batch of %d deletions: %v", len(keys), err)
	}
}

func hashesOf(e engine.Engine, keys []string) []uint64 {
	out := make([]uint64, len(keys))
	for i, k := range keys {
		out[i] = e.Hash(k)
	}
	return out
}

func put(t *testing.T, e engine.Engine, key, value string, exp int64) {
	t.Helper()
	if _, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value, Exp: exp}, engine.ActionSet, nil
	}); err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}
