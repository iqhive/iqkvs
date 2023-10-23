package cow_test

import (
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/cow"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
)

func TestTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return cow.New(cow.Config{Shards: 8})
	})
}

func TestSingleShardTable(t *testing.T) {
	// One shard is the worst case for write cost and the best for exposing an
	// ordering bug that many shards would hide.
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return cow.New(cow.Config{Shards: 1})
	})
}

// The published map must be immutable once readers can see it. If a write
// modified it in place, a concurrent reader could observe a map mid-change,
// which is undefined behaviour rather than a stale read.
func TestWritesDoNotModifyAPublishedGeneration(t *testing.T) {
	e := cow.New(cow.Config{Shards: 1})

	set(t, e, "k", "first")
	view := e.Snapshot()
	defer view.Release()

	count := 100
	for i := 0; i < count; i++ {

		set(t, e, "k"+strconv.Itoa(i), "v")

	}

	set(t, e, "k", "second")

	r, found := view.Get(e.Hash("k"), "k", 0)
	if !found || r.Val != "first" {
		t.Errorf("the snapshot changed to %q found=%v; a published generation was modified", r.Val, found)
	}
	if view.Len() != 1 {
		t.Errorf("the snapshot grew to %d entries", view.Len())
	}
}

// A snapshot holds its generations alive. Releasing it is what lets them go,
// and it is the other side of the retention hazard the documentation describes.
func TestReleasedSnapshotDropsItsReferences(t *testing.T) {
	e := cow.New(cow.Config{Shards: 2})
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

func TestPublicationsAreCounted(t *testing.T) {
	e := cow.New(cow.Config{Shards: 4})

	count2 := 10
	for i := 0; i < count2; i++ {

		set(t, e, "k"+strconv.Itoa(i), "v")

	}

	stats := &iqkvs.Stats{}
	e.Stats(stats)
	// Every write replaces a whole shard here, so publications track writes.
	// Reporting it is the point: a store whose publication count matches its
	// write count is a store using the wrong engine.
	if stats.Publications != 10 {
		t.Errorf("Publications = %d after ten writes", stats.Publications)
	}
	if stats.StructuralPublications != stats.Publications {
		t.Errorf("StructuralPublications = %d, Publications = %d; every write here is structural",
			stats.StructuralPublications, stats.Publications)
	}
}

// The atomic pointer readers load constantly must not share a cache line with
// the mutex writers take. If it did, every write would invalidate that line on
// every reading core, and the read path's freedom from shared writes would be
// lost to a neighbouring field.
func TestLayoutShardIsolatesThePublishedPointer(t *testing.T) {
	// The packing this pins is a property of the 64-bit builds these engines are
	// tuned for. On a 32-bit target a uint64 aligns to four bytes and a pointer
	// is four bytes wide, so the sizes, offsets and alignments differ by
	// construction, and asserting the 64-bit numbers there would be testing the
	// compiler rather than this code. The library must still build and pass on
	// those targets, which is what the cross-build job checks.
	if strconv.IntSize != 64 {
		t.Skip("the layout is pinned for 64-bit builds")
	}

	const cacheLine = 64

	shardType := cow.ShardTypeForTest()
	entries, ok := shardType.FieldByName("entries")
	if !ok {
		t.Fatal("the shard has no field named entries; update this test with the layout")
	}
	mu, ok := shardType.FieldByName("mu")
	if !ok {
		t.Fatal("the shard has no field named mu")
	}

	if entries.Offset < cacheLine {
		t.Errorf("the published pointer is at offset %d, inside the first cache line", entries.Offset)
	}
	if mu.Offset-entries.Offset < cacheLine {
		t.Errorf("the mutex is %d bytes after the published pointer; they share a cache line",
			mu.Offset-entries.Offset)
	}
}

func set(t *testing.T, e engine.Engine, key, value string) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
