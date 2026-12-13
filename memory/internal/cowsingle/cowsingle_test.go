package cowsingle_test

import (
	"errors"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/cowsingle"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
)

func TestTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return cowsingle.New(cowsingle.Config{Shards: 4})
	})
}

// The bake-off builds every candidate through the same constructor shape, so
// this table has to accept a shard count it cannot honour. It must ignore it
// rather than behave differently, or a harness that varies the shard count
// would quietly be measuring several different engines under one name.
func TestConfiguredShardCountIsIgnored(t *testing.T) {
	for _, shards := range []int{-1, 0, 1, 64} {
		e := cowsingle.New(cowsingle.Config{Shards: shards})
		if got := e.Shards(); got != 1 {
			t.Errorf("Shards(%d) built a table reporting %d partitions, want 1", shards, got)
		}
		set(t, e, "k", "v")
		if r, ok := e.Get(e.Hash("k"), "k", 0); !ok || r.Val != "v" {
			t.Errorf("Shards(%d) built an unusable table: %q found=%v", shards, r.Val, ok)
		}
	}
}

// The published map must be immutable once readers can see it. If a write
// modified it in place, a concurrent reader could observe a map mid-change,
// which is undefined behaviour rather than a stale read.
func TestWritesDoNotModifyAPublishedGeneration(t *testing.T) {
	e := cowsingle.New(cowsingle.Config{})

	set(t, e, "k", "first")
	view := e.Snapshot()
	defer view.Release()

	for i := range 100 {
		set(t, e, "k"+strconv.Itoa(i), "v")
	}
	set(t, e, "k", "second")

	r, found := view.Get(e.Hash("k"), "k", 0)
	if !found || r.Val != "first" {
		t.Errorf("the snapshot changed to %q found=%v; a published generation was modified", r.Val, found)
	}
	if view.Len() != 1 {
		t.Errorf("the snapshot holds %d entries, want 1", view.Len())
	}
}

// A released snapshot must stop answering, so that the generation it pinned can
// be collected. On this engine that generation is the entire store, so a view
// that kept answering after Release would pin every superseded copy of it.
func TestReleasedSnapshotAnswersNothing(t *testing.T) {
	e := cowsingle.New(cowsingle.Config{})
	set(t, e, "k", "v")

	view := e.Snapshot()
	view.Release()

	if _, found := view.Get(e.Hash("k"), "k", 0); found {
		t.Error("a released snapshot still answers reads")
	}
	if view.Len() != 0 {
		t.Errorf("a released snapshot reports %d entries", view.Len())
	}
	view.Range(0, func(string, engine.Record) bool {
		t.Error("a released snapshot still ranges")
		return false
	})
}

// Traits.RangeIsConsistent is load bearing: the descriptor is built from it, and
// a caller enumerating a store believes it. This is the claim, checked. Writes
// landing during a walk must be invisible to that walk, because the generation
// was loaded once and cannot change afterwards.
func TestRangeObservesOneInstant(t *testing.T) {
	e := cowsingle.New(cowsingle.Config{})
	const original = 100
	for i := range original {
		set(t, e, "k"+strconv.Itoa(i), "v")
	}

	seen := 0
	e.Range(0, func(string, engine.Record) bool {
		if seen == 0 {
			// A hundred writes, each of which republishes the whole store,
			// while the walk is in progress.
			for i := original; i < original*2; i++ {
				set(t, e, "k"+strconv.Itoa(i), "v")
			}
		}
		seen++
		return true
	})

	if seen != original {
		t.Errorf("Range visited %d entries, want %d: it did not observe one instant", seen, original)
	}
	if !e.Traits().RangeIsConsistent {
		t.Error("Traits does not report the consistency this engine actually provides")
	}
	if e.Len() != original*2 {
		t.Errorf("Len = %d after the concurrent writes, want %d", e.Len(), original*2)
	}
}

// A snapshot of an unsharded copy-on-write map is consistent across the whole
// store, not merely across a shard. That is the one thing this design is
// unambiguously best at, so it is worth a test that would fail if the snapshot
// were ever rebuilt from several pointers.
func TestSnapshotRangeSeesTheWholeStoreAtOneInstant(t *testing.T) {
	e := cowsingle.New(cowsingle.Config{})
	const original = 50
	for i := range original {
		set(t, e, "k"+strconv.Itoa(i), "before")
	}

	view := e.Snapshot()
	defer view.Release()

	for i := range original {
		set(t, e, "k"+strconv.Itoa(i), "after")
	}
	set(t, e, "added-later", "v")

	seen := 0
	view.Range(0, func(k string, r engine.Record) bool {
		seen++
		if r.Val != "before" {
			t.Errorf("%q reads %q in the snapshot; a later write showed through", k, r.Val)
		}
		return true
	})
	if seen != original {
		t.Errorf("the snapshot ranged over %d entries, want %d", seen, original)
	}
}

// Every write replaces the whole store, so publications track writes exactly.
// Reporting that is the point of this engine: it is the cost of the design, and
// the number the sharded table is meant to divide.
func TestPublicationsAreCounted(t *testing.T) {
	e := cowsingle.New(cowsingle.Config{})
	for i := range 10 {
		set(t, e, "k"+strconv.Itoa(i), "v")
	}

	stats := &iqkvs.Stats{}
	e.Stats(stats)
	if stats.Publications != 10 {
		t.Errorf("Publications = %d after ten writes, want 10", stats.Publications)
	}
	if stats.StructuralPublications != stats.Publications {
		t.Errorf("StructuralPublications = %d, Publications = %d; every write here is structural",
			stats.StructuralPublications, stats.Publications)
	}
}

// A batch is one clone and one publication however many keys it touches. That
// is what makes an atomic batch free relative to a non-atomic one on this
// engine, and it is a claim the doc comment makes, so it is checked.
func TestBatchPublishesOnce(t *testing.T) {
	for _, atomicBatch := range []bool{false, true} {
		e := cowsingle.New(cowsingle.Config{})
		keys := []string{"a", "b", "c", "d"}
		hs := make([]uint64, len(keys))
		for i, k := range keys {
			hs[i] = e.Hash(k)
		}

		_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: keys[i]}, engine.ActionSet, nil
		}, atomicBatch)
		if err != nil {
			t.Fatal(err)
		}

		stats := &iqkvs.Stats{}
		e.Stats(stats)
		if stats.Publications != 1 {
			t.Errorf("atomic=%v: a four-key batch published %d times, want 1", atomicBatch, stats.Publications)
		}
	}
}

// A non-atomic batch keeps what it had already decided when a later key is
// refused; an atomic one keeps nothing. The enginetest suite checks the atomic
// half, so this checks the other one: the flag must actually mean something.
func TestNonAtomicBatchKeepsItsEarlierWrites(t *testing.T) {
	e := cowsingle.New(cowsingle.Config{})
	keys := []string{"kept", "refused"}
	hs := []uint64{e.Hash(keys[0]), e.Hash(keys[1])}

	sentinel := errors.New("refused")
	_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
		if i == 1 {
			return engine.Record{}, engine.ActionNone, sentinel
		}
		return engine.Record{Val: "v"}, engine.ActionSet, nil
	}, false)
	if err == nil {
		t.Fatal("the batch reported success despite a refused key")
	}
	if _, ok := e.Get(e.Hash("kept"), "kept", 0); !ok {
		t.Error("a non-atomic batch discarded a write it had already accepted")
	}
	if _, ok := e.Get(e.Hash("refused"), "refused", 0); ok {
		t.Error("a refused key was written anyway")
	}
}

// Revisions come from one counter here, so they are globally ordered across
// keys, which no sharded engine promises. The front end must not rely on it,
// but the bake-off should know it is true of this candidate.
func TestRevisionsAreGloballyOrdered(t *testing.T) {
	e := cowsingle.New(cowsingle.Config{})
	var previous uint64
	for i := range 20 {
		k := "k" + strconv.Itoa(i)
		set(t, e, k, "v")
		r, _ := e.Get(e.Hash(k), k, 0)
		if r.Ver <= previous {
			t.Fatalf("%q got revision %d, which did not increase past %d", k, r.Ver, previous)
		}
		previous = r.Ver
	}
}

func set(t *testing.T, e engine.Engine, key, value string) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestASnapshotIsOneInstantAcrossShards(t *testing.T) {
	enginetest.RunSnapshotIsOneInstant(t, func(*testing.T) engine.Engine {
		return cowsingle.New(cowsingle.Config{Shards: enginetest.SnapshotShards})
	})
}
