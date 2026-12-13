package rmk_test

import (
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
	"github.com/iqhive/iqkvs/memory/internal/pages"
	"github.com/iqhive/iqkvs/memory/internal/rmk"
)

func TestTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return rmk.New(rmk.Config{Shards: 4})
	})
}

// One shard is the worst case for write cost and the best for exposing an
// ordering bug that many shards would hide: every key shares one generation,
// one arena and one index rebuild.
func TestSingleShardTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return rmk.New(rmk.Config{Shards: 1})
	})
}

// The page size is this design's one dial, and the two ends of its range have
// different arithmetic: the smallest page copies least and holds the longest
// spine, the largest the reverse. Both must answer the same contract.
func TestTableAtBothEndsOfThePageSizeRange(t *testing.T) {
	for _, size := range []int{pages.MinPageSize, pages.MaxPageSize} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			enginetest.Run(t, func(t *testing.T) engine.Engine {
				return rmk.New(rmk.Config{Shards: 2, PageSize: size})
			})
		})
	}
}

// An unrecognised page size falls back to the default rather than failing,
// because the engine registry builds a table from a configuration it cannot
// reject. A table that quietly used a size the payload vector does not accept
// would panic on its first write instead.
func TestAnUnrecognisedPageSizeStillWorks(t *testing.T) {
	e := rmk.New(rmk.Config{Shards: 1, PageSize: 100})
	set(t, e, "k", "v")
	if r, ok := e.Get(e.Hash("k"), "k", 0); !ok || r.Val != "v" {
		t.Errorf("the table stored %q found=%v", r.Val, ok)
	}
}

// The claim of this design is that the three write classes cost different
// amounts, so each has to be reachable and each has to leave its own trace.
// The traces are what the bake-off reads: a structural write rebuilds the
// index, a payload write appends to the arena, and a metadata write does
// neither.
func TestTheThreeWriteClassesAreDistinct(t *testing.T) {
	e := rmk.New(rmk.Config{Shards: 1})

	set(t, e, "k", "first")
	afterInsert := statsOf(e)
	if afterInsert.StructuralPublications != 1 {
		t.Errorf("an insert made %d structural writes, want 1", afterInsert.StructuralPublications)
	}
	if afterInsert.PayloadPublications != 0 {
		t.Errorf("an insert made %d payload writes, want none", afterInsert.PayloadPublications)
	}
	if afterInsert.MetadataPublications != 0 {
		t.Errorf("an insert made %d metadata writes, want none", afterInsert.MetadataPublications)
	}

	set(t, e, "k", "second")
	afterOverwrite := statsOf(e)
	if afterOverwrite.StructuralPublications != 1 {
		t.Errorf("overwriting a value rebuilt the index: %d structural writes", afterOverwrite.StructuralPublications)
	}
	if afterOverwrite.PayloadPublications != 1 {
		t.Errorf("overwriting a value made %d payload writes, want 1", afterOverwrite.PayloadPublications)
	}
	if afterOverwrite.MetadataPublications != 0 {
		t.Errorf("overwriting a value with new bytes made %d metadata writes, want none", afterOverwrite.MetadataPublications)
	}
	// A payload write appends the new pair, so the arena grows by the key and
	// the value together and the old pair becomes waste.
	if afterOverwrite.ArenaBytes <= afterInsert.ArenaBytes {
		t.Errorf("the arena did not grow on a payload write: %d then %d", afterInsert.ArenaBytes, afterOverwrite.ArenaBytes)
	}
	if want := int64(len("k") + len("first")); afterOverwrite.ArenaWaste != want {
		t.Errorf("a payload write left %d bytes of waste, want %d", afterOverwrite.ArenaWaste, want)
	}

	// A metadata write: the same value with a new expiry. The bytes it would
	// append are the bytes already there, so it must not touch the arena.
	update(t, e, "k", 0, func(cur engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: cur.Val, Exp: 5000}, engine.ActionSet, nil
	})
	afterMetadata := statsOf(e)
	if afterMetadata.ArenaBytes != afterOverwrite.ArenaBytes {
		t.Errorf("a metadata write grew the arena from %d to %d bytes", afterOverwrite.ArenaBytes, afterMetadata.ArenaBytes)
	}
	if afterMetadata.ArenaWaste != afterOverwrite.ArenaWaste {
		t.Errorf("a metadata write wasted %d bytes", afterMetadata.ArenaWaste-afterOverwrite.ArenaWaste)
	}
	// This assertion used to require PayloadPublications == 2 here, under the
	// message "a metadata write was counted as %d payload writes". It named the
	// defect and then required it: the cheapest write class and the middle one
	// shared a counter, so nothing the bake-off reads could tell them apart.
	if afterMetadata.PayloadPublications != 1 {
		t.Errorf("a metadata write was counted as %d payload writes, want none",
			afterMetadata.PayloadPublications-afterOverwrite.PayloadPublications)
	}
	if afterMetadata.MetadataPublications != 1 {
		t.Errorf("a metadata write was counted as %d metadata writes, want 1", afterMetadata.MetadataPublications)
	}
	if afterMetadata.StructuralPublications != 1 {
		t.Errorf("a metadata write rebuilt the index")
	}
	r, ok := e.Get(e.Hash("k"), "k", 0)
	if !ok || r.Val != "second" || r.Exp != 5000 {
		t.Errorf("after the metadata write the entry is %+v found=%v", r, ok)
	}

	// A delete is structural again.
	update(t, e, "k", 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if got := statsOf(e).StructuralPublications; got != 2 {
		t.Errorf("a delete made %d structural writes in total, want 2", got)
	}
}

// A read must return a value the caller may keep. The arena is append only and
// a published generation is never written to again, so a value read before a
// thousand writes must still read the same afterwards, whether it aliases the
// arena or copies it.
func TestAValueMayBeKeptAcrossLaterWrites(t *testing.T) {
	e := rmk.New(rmk.Config{Shards: 1})
	set(t, e, "k", "original")

	r, ok := e.Get(e.Hash("k"), "k", 0)
	if !ok {
		t.Fatal("the value was not stored")
	}
	kept := r.Val

	for i := range 1000 {
		set(t, e, "k", "overwrite-"+strconv.Itoa(i))
		set(t, e, "other-"+strconv.Itoa(i), strings.Repeat("x", 128))
	}
	if kept != "original" {
		t.Errorf("a value kept across later writes became %q; a published arena was written to", kept)
	}
}

// A published generation must be immutable. If a write modified one in place a
// reader could observe a structure mid-change, which is undefined behaviour
// rather than a stale read, and the snapshot is where that shows up first.
func TestWritesDoNotModifyAPublishedGeneration(t *testing.T) {
	e := rmk.New(rmk.Config{Shards: 1})
	set(t, e, "k", "first")

	view := e.Snapshot()
	defer view.Release()

	for i := range 500 {
		set(t, e, "k"+strconv.Itoa(i), "v")
	}
	set(t, e, "k", "second")
	del(t, e, "k7")

	r, found := view.Get(e.Hash("k"), "k", 0)
	if !found || r.Val != "first" {
		t.Errorf("the snapshot shows %q found=%v; a published generation was modified", r.Val, found)
	}
	if view.Len() != 1 {
		t.Errorf("the snapshot grew to %d entries", view.Len())
	}
}

// A snapshot holds a generation of every shard, and a generation holds its
// arena. Releasing it is what lets them go, and it is the other side of the
// retention hazard the documentation describes.
func TestReleasedSnapshotDropsItsReferences(t *testing.T) {
	e := rmk.New(rmk.Config{Shards: 2})
	set(t, e, "k", "v")

	view := e.Snapshot()
	if view.Len() != 1 {
		t.Fatalf("the snapshot holds %d entries", view.Len())
	}
	view.Release()

	if view.Len() != 0 {
		t.Error("a released snapshot still reports entries")
	}
	if _, found := view.Get(e.Hash("k"), "k", 0); found {
		t.Error("a released snapshot still answers reads")
	}
}

// The index is rebuilt as it fills and again as it empties, identifiers are
// renumbered by compaction, and every one of those rewrites can lose a key
// without anything else noticing. This holds a growing table to what a map
// would have done, through enough churn to force several rebuilds.
func TestManyKeysSurviveTheRebuilds(t *testing.T) {
	const n = 20000

	e := rmk.New(rmk.Config{Shards: 4})
	want := make(map[string]string, n)

	for i := range n {
		k, v := "key/"+strconv.Itoa(i), "value/"+strconv.Itoa(i)
		set(t, e, k, v)
		want[k] = v
	}
	// Delete two keys in five, which leaves the index full of tombstones and
	// the payload vector full of orphans.
	for i := range n {
		if i%5 >= 2 {
			continue
		}
		k := "key/" + strconv.Itoa(i)
		del(t, e, k)
		delete(want, k)
	}
	// Then write the survivors again, which is a payload write each.
	for k := range want {
		want[k] = "rewritten/" + k
		set(t, e, k, want[k])
	}

	if e.Len() != int64(len(want)) {
		t.Errorf("Len = %d, want %d", e.Len(), len(want))
	}
	for k, v := range want {
		r, ok := e.Get(e.Hash(k), k, 0)
		if !ok {
			t.Fatalf("%q was lost", k)
		}
		if r.Val != v {
			t.Fatalf("%q holds %q, want %q", k, r.Val, v)
		}
	}
	for i := range n {
		if i%5 < 2 {
			k := "key/" + strconv.Itoa(i)
			if _, ok := e.Get(e.Hash(k), k, 0); ok {
				t.Fatalf("%q survived its deletion", k)
			}
		}
	}

	var got int
	e.Range(0, func(k string, r engine.Record) bool {
		got++
		if want[k] != r.Val {
			t.Errorf("Range gave %q for %q, want %q", r.Val, k, want[k])
		}
		return true
	})
	if got != len(want) {
		t.Errorf("Range visited %d entries, want %d", got, len(want))
	}
}

// The arena is append only, so an overwrite loop is the workload that would
// grow a shard without limit if compaction never ran. What must hold is that
// the memory a table of one key occupies stays proportional to that one key,
// not to the number of times it has been written.
func TestOverwritingOneKeyDoesNotGrowForEver(t *testing.T) {
	e := rmk.New(rmk.Config{Shards: 1})
	value := strings.Repeat("v", 1024)

	for i := range 2000 {
		set(t, e, "k", value+strconv.Itoa(i))
	}

	stats := statsOf(e)
	if stats.Compactions == 0 {
		t.Fatal("two thousand overwrites of a kilobyte reclaimed nothing; compaction never ran")
	}
	// The bound is the compaction threshold and not the value size: a shard
	// may hold its waste until the rebuild is worth doing.
	if limit := int64(1 << 18); stats.ArenaBytes > limit {
		t.Errorf("the arena holds %d bytes for one kilobyte of live data, more than the %d this policy allows",
			stats.ArenaBytes, limit)
	}
	if r, ok := e.Get(e.Hash("k"), "k", 0); !ok || r.Val != value+"1999" {
		t.Errorf("after compaction the key reads %q found=%v", r.Val, ok)
	}
}

// Churning keys at a steady size must not grow the shard for ever, which is
// what this checks: twenty thousand insert and delete pairs leave nothing
// behind.
//
// It reaches the orphan trigger and never the byte one, which this comment has
// now had wrong in both directions and which was measured before it was
// written this time. Instrumenting the two clauses of needsCompaction on this
// exact workload counts nineteen orphan trips and no byte trips at all.
//
// The round before last said that deleting a key whose value is empty "wastes
// no bytes at all, so the byte trigger never fires". That premise is false: a
// delete charges the whole pair to waste, the key as well as the value,
// because the entry names both with one offset. The last round took the
// premise being false to mean the conclusion was, and wrote that the workload
// reached the byte trigger instead. Both floors are crossed by the same
// deletes, but not at the same rate: the keys here are a few bytes each, so
// the delete that crosses the orphan floor of a thousand slots has accumulated
// around six kibibytes of waste, a tenth of the sixty-four kibibyte floor the
// byte clause needs, and the compaction it triggers returns both to zero. The
// most waste any generation in the whole run held is 6144 bytes.
// TestChurningEmptyValuesReachesTheOrphanTriggerAndNotTheByteOne asserts it,
// and lives in the internal test file because the floors it measures against
// are not exported.
func TestChurningEmptyValuesStillReclaimsPayloadSlots(t *testing.T) {
	e := rmk.New(rmk.Config{Shards: 1})

	for i := range 20000 {
		k := "k" + strconv.Itoa(i)
		set(t, e, k, "")
		del(t, e, k)
	}
	if stats := statsOf(e); stats.Compactions == 0 {
		t.Error("twenty thousand orphaned payload slots reclaimed nothing")
	}
	if e.Len() != 0 {
		t.Errorf("Len = %d after deleting everything", e.Len())
	}
}

// Range must not miss a key that was present throughout, whatever else is
// being written while it runs. A generation is a fixed set of entries, so a
// walk of one is unaffected by the writes that produce the next; this is the
// test that would catch a walk that read the live structures instead.
func TestRangeNeverMissesAKeyThatWasPresentThroughout(t *testing.T) {
	const (
		stable = 64
		churn  = 256
	)

	e := rmk.New(rmk.Config{Shards: 4})
	for i := range stable {
		set(t, e, "stable/"+strconv.Itoa(i), "v")
	}

	stop := make(chan struct{})
	var failures atomic.Int64
	var writers, readers sync.WaitGroup

	for w := range 4 {
		writers.Go(func() {
			for i := range churn {
				k := "churn/" + strconv.Itoa(w) + "/" + strconv.Itoa(i)
				set(t, e, k, strings.Repeat("x", 64))
				// Overwrite a stable key as well, so that the walk is racing
				// payload writes and structural ones at once.
				set(t, e, "stable/"+strconv.Itoa(i%stable), strconv.Itoa(i))
				del(t, e, k)
			}
		})
	}
	for range 2 {
		readers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				seen := 0
				e.Range(0, func(k string, _ engine.Record) bool {
					if strings.HasPrefix(k, "stable/") {
						seen++
					}
					return true
				})
				if seen != stable {
					failures.Add(1)
					return
				}
			}
		})
	}

	writers.Wait()
	close(stop)
	readers.Wait()

	if n := failures.Load(); n != 0 {
		t.Errorf("%d walks missed a key that was present throughout", n)
	}
}

// An atomic batch is one publication per shard however many keys it touches,
// which is the whole reason the atomic path derives one generation and
// publishes it once rather than publishing per key. A plain batch is not: it is
// applied key by key, through the path a single write takes, so it publishes
// once per key and costs exactly what those keys cost written one at a time.
//
// Both are asked here because the two are one call with a flag, and the claim
// used to be made of "a batch" with only the atomic one driven: four keys in one
// shard through a plain batch make four publications, and nothing said so. What
// the flag buys is the difference between these two arms, and an arm that
// priced only one of them could not show it.
//
// The structural count is the same in both, because it counts writes that
// changed the set of keys and four inserts are four such writes whichever way
// they arrive. That is what keeps the publication count meaningful: it is the
// republication this design pays for, not the work the caller asked for.
//
// One shard rather than the default, because the claim is a number per shard
// and four keys spread over sixty-four shards would make it one publication per
// shard whichever route they took.
func TestAnAtomicBatchPublishesOncePerShardAndAPlainBatchPerKey(t *testing.T) {
	keys := []string{"a", "b", "c", "d"}

	for _, tc := range []struct {
		name             string
		atomicBatch      bool
		wantPublications uint64
	}{
		{"plain", false, uint64(len(keys))},
		{"atomic", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := rmk.New(rmk.Config{Shards: 1})
			hs := make([]uint64, len(keys))
			for i, k := range keys {
				hs[i] = e.Hash(k)
			}

			if _, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
				return engine.Record{Val: keys[i]}, engine.ActionSet, nil
			}, tc.atomicBatch); err != nil {
				t.Fatal(err)
			}

			stats := statsOf(e)
			if stats.Publications != tc.wantPublications {
				t.Errorf("a %s batch of %d keys in one shard made %d publications, want %d",
					tc.name, len(keys), stats.Publications, tc.wantPublications)
			}
			if stats.StructuralPublications != uint64(len(keys)) {
				t.Errorf("a %s batch of %d inserts counted %d structural writes, want %d",
					tc.name, len(keys), stats.StructuralPublications, len(keys))
			}
		})
	}
}

func statsOf(e engine.Engine) iqkvs.Stats {
	var s iqkvs.Stats
	e.Stats(&s)
	return s
}

func set(t *testing.T, e engine.Engine, key, value string) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

func del(t *testing.T, e engine.Engine, key string) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		t.Fatalf("deleting %q: %v", key, err)
	}
}

func update(t *testing.T, e engine.Engine, key string, now int64, fn engine.UpdateFunc) engine.Result {
	t.Helper()
	res, err := e.Update(e.Hash(key), key, now, fn)
	if err != nil {
		t.Fatalf("updating %q: %v", key, err)
	}
	return res
}

// A size hint is a hint, and a large one must not be a crash. The arena used
// to be sized straight from it at eight bytes an entry, so a hint near two to
// the forty-sixth panicked in the allocator and one past two to the sixtieth
// wrapped and built a sixteen-slot table that called itself sized for
// quintillions. Every sibling engine feeds this field to a map hint, where
// neither happens.
func TestALargeSizeHintIsNotACrash(t *testing.T) {
	for _, hint := range []int{
		1 << 20,
		1 << 30,
		1 << 46,
		1 << 60,
		1<<63 - 1,
	} {
		tbl := rmk.New(rmk.Config{Shards: 4, ExpectedEntries: hint})
		if _, err := tbl.Update(tbl.Hash("k"), "k", 0,
			func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
				return engine.Record{Val: "v"}, engine.ActionSet, nil
			}); err != nil {
			t.Errorf("hint %d: %v", hint, err)
			continue
		}
		if _, ok := tbl.Get(tbl.Hash("k"), "k", 0); !ok {
			t.Errorf("hint %d: the table built from it does not hold what it was given", hint)
		}
	}
}

// The orphan trigger is the only thing bounding the payload vector on a
// workload of many small deletions among a few large live entries. A delete
// leaves a payload slot no live entry uses, and it charges only its own tiny
// pair to waste, so the byte trigger cannot fire before the vector has grown
// far past the entries it holds.
//
// This is that workload, shaped so that only the orphan trigger can fire:
// forty live entries of forty thousand bytes hold the live figure near one and
// a half megabytes, while five thousand insert and delete pairs of empty
// values waste a few bytes each. The byte trigger needs more waste than the
// live bytes and more than a sixty-four kilobyte floor, so the test records
// the worst waste it ever saw and fails if that reached the live figure: a
// compaction here provably came from the orphan count and nothing else.
//
// Before this test, deleting the orphan clause of the compaction trigger, or
// the increment that feeds it, left the whole suite green.
func TestSmallDeletionsAmongLargeEntriesCompactOnTheOrphanCount(t *testing.T) {
	const (
		live       = 40
		liveValue  = 40000
		churnPairs = 5000
	)

	e := rmk.New(rmk.Config{Shards: 1})
	big := strings.Repeat("x", liveValue)
	for i := range live {
		set(t, e, "live/"+strconv.Itoa(i), big)
	}

	var worstWaste int64
	for i := range churnPairs {
		k := "churn/" + strconv.Itoa(i)
		set(t, e, k, "")
		del(t, e, k)
		if w := statsOf(e).ArenaWaste; w > worstWaste {
			worstWaste = w
		}
	}

	stats := statsOf(e)
	if stats.Compactions == 0 {
		t.Errorf("%d orphaned payload slots reclaimed nothing; the payload vector grows without bound on this workload", churnPairs)
	}
	// The byte trigger fires only on waste greater than the live bytes. The
	// live figure never dips below what it is at the end, so waste that never
	// reached it cannot have fired that trigger at any point in the run.
	if live := enginetest.TotalBytes(e); worstWaste >= live {
		t.Errorf("the waste reached %d bytes against %d bytes live, so the byte trigger may have fired and this test no longer isolates the orphan count",
			worstWaste, live)
	}

	// Compaction renumbers every identifier, so the large entries are the
	// check that it renumbered them consistently rather than merely ran.
	if e.Len() != live {
		t.Errorf("Len = %d after the churn, want %d", e.Len(), live)
	}
	for i := range live {
		k := "live/" + strconv.Itoa(i)
		if r, ok := e.Get(e.Hash(k), k, 0); !ok || r.Val != big {
			t.Errorf("%s did not survive the compactions: found=%v, %d bytes", k, ok, len(r.Val))
		}
	}
}

// The bake-off writes one value shared by every write in a cell, on the stated
// assumption that no engine in this repository looks at a value's contents.
// This one does: an overwrite that stores the bytes already stored is a
// metadata write, which appends nothing to the arena, wastes nothing and never
// compacts. So a harness cell of overwrites measures this table's cheapest
// write class while reporting it as the middle one, and while both classes
// shared a counter no number the harness reads could say so.
//
// The two runs below differ in every arena figure there is. The counters must
// separate them too, or the next harness defect is as invisible as that one
// was.
func TestAnOverwriteWithTheStoredBytesIsCountedApartFromOneWithNew(t *testing.T) {
	const (
		keys   = 200
		rounds = 40
	)
	value := strings.Repeat("v", 100)

	shared := rmk.New(rmk.Config{Shards: 1})
	distinct := rmk.New(rmk.Config{Shards: 1})
	for i := range keys {
		k := "key/" + strconv.Itoa(i)
		set(t, shared, k, value)
		set(t, distinct, k, value)
	}
	afterInsert := statsOf(shared)

	for round := range rounds {
		for i := range keys {
			k := "key/" + strconv.Itoa(i)
			set(t, shared, k, value)
			set(t, distinct, k, value+strconv.Itoa(round))
		}
	}

	const overwrites = uint64(keys * rounds)
	s, d := statsOf(shared), statsOf(distinct)

	if s.MetadataPublications != overwrites {
		t.Errorf("rewriting the stored bytes %d times made %d metadata writes", overwrites, s.MetadataPublications)
	}
	if s.PayloadPublications != 0 {
		t.Errorf("rewriting the stored bytes made %d payload writes, though nothing was ever appended", s.PayloadPublications)
	}
	if d.PayloadPublications != overwrites {
		t.Errorf("writing new bytes %d times made %d payload writes", overwrites, d.PayloadPublications)
	}
	if d.MetadataPublications != 0 {
		t.Errorf("writing new bytes made %d metadata writes", d.MetadataPublications)
	}

	// The counters have to follow the arena rather than merely differ from
	// each other. The run that appended nothing must show an arena that did
	// not move, and the run that appended a pair per write must have paid for
	// it in compactions.
	if s.ArenaBytes != afterInsert.ArenaBytes || s.ArenaWaste != 0 || s.Compactions != 0 {
		t.Errorf("rewriting the stored bytes moved the arena from %d to %d bytes, wasted %d and compacted %d times",
			afterInsert.ArenaBytes, s.ArenaBytes, s.ArenaWaste, s.Compactions)
	}
	if d.Compactions == 0 {
		t.Errorf("writing new bytes %d times never compacted, so that run did not do the work either", overwrites)
	}
}

func TestASnapshotIsOneInstantAcrossShards(t *testing.T) {
	enginetest.RunSnapshotIsOneInstant(t, func(*testing.T) engine.Engine {
		return rmk.New(rmk.Config{Shards: enginetest.SnapshotShards})
	})
}
