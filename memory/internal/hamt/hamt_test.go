package hamt_test

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs"

	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
	"github.com/iqhive/iqkvs/memory/internal/hamt"
)

func TestTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return hamt.New(hamt.Config{Shards: 4})
	})
}

func set(t *testing.T, e engine.Engine, key, value string) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

// write and erase are the versions a goroutine other than the test's own can
// call: they report failure rather than ending the test from the wrong
// goroutine.
func write(e engine.Engine, key, value string) bool {
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	})
	return err == nil
}

func erase(e engine.Engine, key string) bool {
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	return err == nil
}

// setExpiring writes a key that expires at exp, where zero is permanent.
func setExpiring(t *testing.T, e engine.Engine, key, value string, exp int64) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value, Exp: exp}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

func remove(t *testing.T, e engine.Engine, key string) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		t.Fatalf("deleting %q: %v", key, err)
	}
}

// A shard count is meaningless here and must not be silently honoured: the
// sweeper asks for as many partitions as this reports, and a table that claimed
// four while holding one tree would have three quarters of its entries never
// swept.
func TestShardsIsOneWhateverTheConfigurationSays(t *testing.T) {
	if got := hamt.New(hamt.Config{Shards: 64}).Shards(); got != 1 {
		t.Errorf("Shards is %d, want 1", got)
	}
}

// The whole point of publishing a root rather than mutating one: a reader that
// took a root goes on reading exactly what that root held, however completely
// the tree is rewritten underneath it. If it did not, a snapshot would be a
// promise the structure cannot keep, and a long enumeration would silently mix
// entries from different instants.
func TestAnOldRootKeepsReadingWhileTheTreeIsRewritten(t *testing.T) {
	e := hamt.New(hamt.Config{})
	const keys = 512

	count := keys
	for i := 0; i < count; i++ {

		set(t, e, "key"+strconv.Itoa(i), "original")

	}

	view := e.Snapshot()
	defer view.Release()

	// The writers report failures through a counter rather than through t,
	// because only the goroutine running the test may end it.
	var wg sync.WaitGroup
	var failures atomic.Int64
	stop := make(chan struct{})

	count2 := 4
	for w := 0; w < count2; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := 0; ; round++ {
				select {
				case <-stop:
					return
				default:
				}
				for i := w; i < keys; i += 4 {
					key := "key" + strconv.Itoa(i)
					if !write(e, key, "rewritten"+strconv.Itoa(round)) {
						failures.Add(1)
						return
					}
					if round%2 == 0 && !erase(e, key) {
						failures.Add(1)
						return
					}
					if !write(e, "extra"+strconv.Itoa(i), "v") {
						failures.Add(1)
						return
					}
				}
			}
		}()

	}

	// Read the old root over and over while all that goes on. Under -race this
	// is also the check that publication is a release and a load is an acquire:
	// a reader must see whole nodes or none.

	for remaining := 50; remaining > 0; remaining-- {

		count3 := keys
		for i := 0; i < count3; i++ {

			key := "key" + strconv.Itoa(i)
			r, ok := view.Get(e.Hash(key), key, 0)
			if !ok || r.Val != "original" {
				t.Fatalf("the old root now reads %q found=%v for %q", r.Val, ok, key)
			}

		}

		if got := view.Len(); got != keys {
			t.Fatalf("the old root now holds %d entries, want %d", got, keys)
		}
		seen := 0
		view.Range(0, func(_ string, r engine.Record) bool {
			if r.Val != "original" {
				t.Errorf("a range over the old root saw %q", r.Val)
				return false
			}
			seen++
			return true
		})
		if seen != keys {
			t.Fatalf("a range over the old root visited %d entries, want %d", seen, keys)
		}

	}

	close(stop)
	wg.Wait()
	if n := failures.Load(); n != 0 {
		t.Errorf("%d writes failed while the old root was being read", n)
	}

	// The live table is a different matter: it has moved on.
	if _, ok := view.Get(e.Hash("extra1"), "extra1", 0); ok {
		t.Error("the old root shows a key written after it was taken")
	}
}

// Range walks one immutable tree, which is what lets this table claim a
// consistent range. Two things follow, and both are worth protecting: a write
// made during the walk is not half seen, and a callback that writes cannot
// deadlock, because the walk holds no lock at all.
func TestRangeSeesOneInstantAndDoesNotDeadlockOnAWritingCallback(t *testing.T) {
	e := hamt.New(hamt.Config{})
	const keys = 200

	count4 := keys
	for i := 0; i < count4; i++ {

		set(t, e, "key"+strconv.Itoa(i), "v")

	}

	seen := 0
	e.Range(0, func(key string, _ engine.Record) bool {
		seen++
		if key == "added-during-the-walk" {
			t.Error("the walk saw a key written after it started")
		}
		// Writing from inside the callback: the tree being walked is not the
		// tree being written, so this neither blocks nor changes the walk.
		set(t, e, "added-during-the-walk", "v")
		return true
	})
	if seen != keys {
		t.Errorf("the walk visited %d entries, want %d", seen, keys)
	}
	if e.Len() != keys+1 {
		t.Errorf("the table holds %d entries, want %d", e.Len(), keys+1)
	}
	if !e.Traits().RangeIsConsistent {
		t.Error("the table walks one instant but does not claim it")
	}
}

// A snapshot holds every node it reaches alive. That is the retention hazard
// stated from the other side, and releasing it is what ends it.
func TestReleasedSnapshotDropsItsTree(t *testing.T) {
	e := hamt.New(hamt.Config{})
	set(t, e, "k", "v")

	view := e.Snapshot()
	if view.Len() != 1 {
		t.Fatalf("the snapshot holds %d entries", view.Len())
	}
	view.Release()

	if view.Len() != 0 {
		t.Error("a released snapshot still reports entries")
	}
	if _, ok := view.Get(e.Hash("k"), "k", 0); ok {
		t.Error("a released snapshot still answers reads")
	}
	view.Range(0, func(string, engine.Record) bool {
		t.Error("a released snapshot still yields entries")
		return false
	})
}

// A snapshot taken before everything was deleted still holds everything. This
// is the case that distinguishes a snapshot from a lucky read of a tree that
// has not been touched yet.
func TestSnapshotSurvivesDeletingEverything(t *testing.T) {
	e := hamt.New(hamt.Config{})
	const keys = 300

	count5 := keys
	for i := 0; i < count5; i++ {

		set(t, e, "key"+strconv.Itoa(i), "v")

	}

	view := e.Snapshot()
	defer view.Release()

	count6 := keys
	for i := 0; i < count6; i++ {

		remove(t, e, "key"+strconv.Itoa(i))

	}

	if e.Len() != 0 {
		t.Fatalf("the table holds %d entries after deleting them all", e.Len())
	}
	if view.Len() != keys {
		t.Errorf("the snapshot holds %d entries, want %d", view.Len(), keys)
	}

	count7 := keys
	for i := 0; i < count7; i++ {

		key := "key" + strconv.Itoa(i)
		if _, ok := view.Get(e.Hash(key), key, 0); !ok {
			t.Fatalf("the snapshot lost %q when the table did", key)
		}

	}

}

// The publication counters are the design's cost and advantage side by side. A
// write that only replaces a record copies a path and changes no shape; a write
// that adds or removes a key changes the shape. The copy-on-write table counts
// every write as structural because it rebuilds a whole shard, so these two
// columns are what the bake-off compares.
func TestPublicationsSeparateShapeFromPayload(t *testing.T) {
	e := hamt.New(hamt.Config{})

	count8 := 10
	for i := 0; i < count8; i++ {

		set(t, e, "key"+strconv.Itoa(i), "v")

	}

	count9 := 10
	for i := 0; i < count9; i++ {

		set(t, e, "key"+strconv.Itoa(i), "changed")

	}

	stats := &iqkvs.Stats{}
	e.Stats(stats)
	if stats.Publications != 20 {
		t.Errorf("Publications is %d, want 20", stats.Publications)
	}
	if stats.StructuralPublications != 10 {
		t.Errorf("StructuralPublications is %d, want 10: only the first write to each key "+
			"changed which keys exist", stats.StructuralPublications)
	}
	if stats.PayloadPublications != 10 {
		t.Errorf("PayloadPublications is %d, want 10", stats.PayloadPublications)
	}
	if stats.GCPointersPerEntry != e.Traits().GCPointersPerEntry {
		t.Errorf("Stats reports %v pointers per entry and Traits %v",
			stats.GCPointersPerEntry, e.Traits().GCPointersPerEntry)
	}
}

// An update that decides to change nothing must not publish a root. Publishing
// one would be harmless to a reader and ruinous to the numbers: a read-mostly
// store would report a publication rate matching its read rate, and the
// counter that exists to expose write cost would stop meaning anything.
func TestAnUnchangedUpdatePublishesNothing(t *testing.T) {
	e := hamt.New(hamt.Config{})
	set(t, e, "k", "v")

	before := &iqkvs.Stats{}
	e.Stats(before)

	for remaining2 := 5; remaining2 > 0; remaining2-- {

		if _, err := e.Update(e.Hash("k"), "k", 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
			return engine.Record{}, engine.ActionNone, nil
		}); err != nil {
			t.Fatal(err)
		}
		// A deletion of a key that is not there is not a change either.
		remove(t, e, "absent")

	}

	after := &iqkvs.Stats{}
	e.Stats(after)
	if after.Publications != before.Publications {
		t.Errorf("%d publications for writes that changed nothing",
			after.Publications-before.Publications)
	}
}

// Readers take no lock, so the only thing that makes a concurrent read correct
// is that the root they load names a tree nobody will touch again. This runs
// readers against a tree being rewritten by several writers and insists that
// every value read is one that was written whole.
func TestConcurrentReadersSeeWholeGenerations(t *testing.T) {
	e := hamt.New(hamt.Config{})
	const keys = 128

	count10 := keys
	for i := 0; i < count10; i++ {

		set(t, e, "key"+strconv.Itoa(i), "0")

	}

	var writers, readers sync.WaitGroup
	stop := make(chan struct{})
	var bad atomic.Int64

	count11 := 4
	for w := 0; w < count11; w++ {
		w := w
		writers.Add(1)
		go func() {
			defer writers.Done()

			count12 := 300
			for round := 0; round < count12; round++ {

				for i := w; i < keys; i += 4 {
					key := "key" + strconv.Itoa(i)
					if !write(e, key, strconv.Itoa(round)) {
						bad.Add(1)
						return
					}
				}

			}

		}()

	}

	for remaining3 := 8; remaining3 > 0; remaining3-- {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}

				count13 := keys
				for i := 0; i < count13; i++ {

					key := "key" + strconv.Itoa(i)
					r, ok := e.Get(e.Hash(key), key, 0)
					if !ok {
						bad.Add(1)
						return
					}
					if _, err := strconv.Atoi(r.Val); err != nil {
						bad.Add(1)
						return
					}

				}

			}
		}()

	}

	writers.Wait()
	close(stop)
	readers.Wait()

	if n := bad.Load(); n != 0 {
		t.Errorf("%d reads returned a value that was never written, or lost a key that was "+
			"present throughout", n)
	}
}

// The traits are what the descriptor is built from, so a claim made here is a
// claim the store makes to its caller. Each one is checked against the
// behaviour rather than trusted.
func TestTraitsDescribeTheTable(t *testing.T) {
	e := hamt.New(hamt.Config{})
	traits := e.Traits()

	if traits.Name == "" {
		t.Error("the table has no name for the descriptor")
	}
	if traits.Ordered {
		t.Error("Range yields keys in hash order, which is not bytewise order")
	}
	if !traits.Snapshot {
		t.Error("the table implements Snapshotter but does not claim it")
	}
	if _, ok := any(e).(engine.Snapshotter); !ok {
		t.Error("the table claims snapshots but does not implement Snapshotter")
	}
	// The trie retains pointers in both the leaves and their parent slots.
	if traits.GCPointersPerEntry <= 2 {
		t.Errorf("the table reports %v pointers per entry; a trie of pointers cannot cost "+
			"a map's two", traits.GCPointersPerEntry)
	}
	if traits.MaxEntries != 0 {
		t.Errorf("MaxEntries is %d; the tree has no structural limit", traits.MaxEntries)
	}
}

// An atomic batch is one publication, so it has one class, and that class is
// the largest change any key in it made rather than the one the last key
// happened to make. A batch that moved a key in and then overwrote another
// changed the shape of the tree, and a batch counted by its last key would
// report it in the column that means no key moved. The shape and payload
// columns are the pair this design's whole argument rests on, so a batch must
// not be able to hide a shape change in the payload column by ending with an
// overwrite.
func TestAnAtomicBatchTakesTheLargestChangeItMade(t *testing.T) {
	for _, tc := range []struct {
		name string
		keys []string
	}{
		{"the shape change first", []string{"fresh", "existing"}},
		{"the shape change last", []string{"existing", "fresh"}},
	} {
		tc := tc
		{
			t.Run(tc.name, func(t *testing.T) {
				e := hamt.New(hamt.Config{})
				set(t, e, "existing", "v")

				before := &iqkvs.Stats{}
				e.Stats(before)

				hs := make([]uint64, len(tc.keys))
				for i, k := range tc.keys {
					hs[i] = e.Hash(k)
				}
				if _, err := e.UpdateMany(hs, tc.keys, 0, func(int, engine.Record, bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: "written"}, engine.ActionSet, nil
				}, true); err != nil {
					t.Fatalf("applying the batch: %v", err)
				}

				after := &iqkvs.Stats{}
				e.Stats(after)
				if got := after.Publications - before.Publications; got != 1 {
					t.Fatalf("the batch published %d roots, want 1", got)
				}
				if got := after.StructuralPublications - before.StructuralPublications; got != 1 {
					t.Errorf("the batch counted %d structural publications, want 1: it moved a "+
						"key into the tree, whichever key it ended on", got)
				}
				if got := after.PayloadPublications - before.PayloadPublications; got != 0 {
					t.Errorf("the batch counted %d payload publications: a batch that added a "+
						"key was classified by its last key rather than by the most it did", got)
				}
			})
		}
	}
}

// The other half of the same rule: a batch that only replaced records must stay
// in the payload column. Taking the largest change a batch made must not become
// calling every batch structural, which would erase the distinction just as
// thoroughly from the other side.
func TestAnAtomicBatchOfOverwritesStaysPayload(t *testing.T) {
	e := hamt.New(hamt.Config{})
	keys := []string{"a", "b", "c"}
	for _, k := range keys {
		set(t, e, k, "v")
	}

	before := &iqkvs.Stats{}
	e.Stats(before)

	hs := make([]uint64, len(keys))
	for i, k := range keys {
		hs[i] = e.Hash(k)
	}
	if _, err := e.UpdateMany(hs, keys, 0, func(int, engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: "written"}, engine.ActionSet, nil
	}, true); err != nil {
		t.Fatalf("applying the batch: %v", err)
	}

	after := &iqkvs.Stats{}
	e.Stats(after)
	if got := after.PayloadPublications - before.PayloadPublications; got != 1 {
		t.Errorf("a batch of overwrites counted %d payload publications, want 1", got)
	}
	if got := after.StructuralPublications - before.StructuralPublications; got != 0 {
		t.Errorf("a batch that moved no key counted %d structural publications", got)
	}
}

// A sweep that reclaims nothing and republishes only because the expiry hint
// moved stored a tree in which no record changed and no key moved, so it
// belongs in neither write column. It reaches this case whenever the entry that
// set the hint was deleted rather than expired, because a deletion leaves the
// hint earlier than the true minimum, which is an ordinary sequence rather than
// a corner: a hundred entries deleted earliest-first and swept once each
// produced ninety-nine payload publications against no write that replaced a
// record at all. The payload column is documented as a write that replaced one
// entry's record, and a bake-off reading it would be reading sweeps.
func TestASweepThatOnlyMovesTheHintIsNotCountedAsAWrite(t *testing.T) {
	e := hamt.New(hamt.Config{})
	setExpiring(t, e, "early", "v", 1000)
	setExpiring(t, e, "late", "v", 3000)
	// Deleting the earliest-expiring entry leaves the published hint naming an
	// instant nothing expires at any more.
	remove(t, e, "early")

	before := &iqkvs.Stats{}
	e.Stats(before)

	reclaimed, next := e.SweepShard(0, 2000, 128, nil)
	if reclaimed != 0 {
		t.Fatalf("the sweep reclaimed %d entries; the test needs a sweep that reclaims none", reclaimed)
	}
	if next != 3000 {
		t.Fatalf("the sweep reports the next expiry as %d, want 3000", next)
	}

	after := &iqkvs.Stats{}
	e.Stats(after)
	if got := after.Publications - before.Publications; got != 1 {
		t.Fatalf("the sweep published %d roots, want 1: it has a corrected hint to store", got)
	}
	if got := after.PayloadPublications - before.PayloadPublications; got != 0 {
		t.Errorf("the sweep counted %d payload publications; it replaced no record, and the "+
			"payload column means a write that did", got)
	}
	if got := after.StructuralPublications - before.StructuralPublications; got != 0 {
		t.Errorf("the sweep counted %d structural publications; it moved no key", got)
	}
	if got := after.MetadataPublications - before.MetadataPublications; got != 1 {
		t.Errorf("the sweep counted %d metadata publications, want 1: a republished hint is "+
			"bookkeeping and the store has a column for it", got)
	}

	// The corrected hint is the point of publishing at all: the next sweep at
	// the same instant takes the cheap path and publishes nothing.
	if reclaimed, _ := e.SweepShard(0, 2000, 128, nil); reclaimed != 0 {
		t.Fatalf("the second sweep reclaimed %d entries", reclaimed)
	}
	final := &iqkvs.Stats{}
	e.Stats(final)
	if got := final.Publications - after.Publications; got != 0 {
		t.Errorf("a sweep after the hint was corrected published %d roots, want none", got)
	}
}
