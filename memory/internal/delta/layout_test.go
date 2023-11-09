package delta

import (
	"reflect"
	"testing"

	"github.com/iqhive/iqkvs/internal/goutil"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// ShardTypeForTest exposes the shard's layout to the package's external test,
// which is where the rest of the assertions live.
func ShardTypeForTest() reflect.Type { return goutil.TypeFor[shard]() }

// TestShardFitsWholeCacheLines protects the sharding itself.
//
// Sharding exists so that two goroutines writing unrelated keys do not touch
// the same memory. If a shard were not a whole number of cache lines, the next
// shard in the array would begin inside this one's last line and those two
// goroutines would contend for that line as surely as if they shared a lock,
// with nothing in the code to show why. The writer fields are sized to fill a
// line exactly, so this is also what fails when a ninth counter is added.
func TestShardFitsWholeCacheLines(t *testing.T) {
	size := goutil.TypeFor[shard]().Size()
	if size%cacheLine != 0 {
		t.Errorf("a shard is %d bytes, which is not a multiple of %d: two shards will share a cache line",
			size, cacheLine)
	}
}

// TestLayoutShardIsolatesThePublishedHead protects the read path's freedom from
// shared writes.
//
// Readers load the head constantly and write nothing, so the line holding it
// stays shared and clean however many cores read it. If the head shared a line
// with the writer's mutex or counters, every write would invalidate that line
// on every reading core, and the property this engine is built around would be
// lost to a neighbouring field rather than to anything visible in the code.
func TestLayoutShardIsolatesThePublishedHead(t *testing.T) {
	shardType := goutil.TypeFor[shard]()

	head, ok := shardType.FieldByName("head")
	if !ok {
		t.Fatal("the shard has no field named head; update this test with the layout")
	}
	mu, ok := shardType.FieldByName("mu")
	if !ok {
		t.Fatal("the shard has no field named mu")
	}

	if head.Offset < cacheLine {
		t.Errorf("the published head is at offset %d, inside the first cache line", head.Offset)
	}
	if mu.Offset-head.Offset < cacheLine {
		t.Errorf("the mutex is %d bytes after the published head; they share a cache line",
			mu.Offset-head.Offset)
	}
}

// TestLayoutEntIsOneCacheLine pins the size of a delta entry.
//
// Walking the chain is the cost this design pays on every miss, and the walk is
// a scan of these. One entry per line means a layer of m writes touches exactly
// m lines; a wider entry would straddle lines and make the walk cost more than
// the chain length suggests, which would show up as a read regression with no
// change on the read path to explain it.
func TestLayoutEntIsOneCacheLine(t *testing.T) {
	if size := goutil.TypeFor[ent]().Size(); size != cacheLine {
		t.Errorf("an ent is %d bytes, want %d", size, cacheLine)
	}
}

// TestLayoutLayerCarriesItsOwnSingleEntry protects the one-allocation write.
//
// The claim this engine makes against the copy-on-write table is that a write
// costs one small allocation rather than a shard clone. That holds only while
// the single-entry backing array lives inside the layer: if the array moved
// out, every write would allocate twice and the claim would quietly become
// half true.
func TestLayoutLayerCarriesItsOwnSingleEntry(t *testing.T) {
	layerType := goutil.TypeFor[layer]()
	one, ok := layerType.FieldByName("one")
	if !ok {
		t.Fatal("the layer no longer carries its own single-entry array")
	}
	if one.Type.Kind() != reflect.Array || one.Type.Len() != 1 {
		t.Errorf("the layer's inline entry array is %v", one.Type)
	}

	want := goutil.TypeFor[*layer]().Size() + goutil.TypeFor[[]ent]().Size() + goutil.TypeFor[ent]().Size()
	if size := layerType.Size(); size != want {
		t.Errorf("a layer is %d bytes, want %d; a field has been added without a note about what it costs per write",
			size, want)
	}
}

// TestOneWriteAllocatesOneLayer is the measurement behind the layout claim.
//
// The layout test says the array is inside the layer; this says the compiler
// and the allocator agree. Two allocations per write would still be correct and
// would still pass every behavioural test, so nothing else here would catch it.
func TestOneWriteAllocatesOneLayer(t *testing.T) {
	tbl := New(Config{Shards: 1, MaxChain: 1 << 20})
	h := tbl.Hash("k")

	allocs := testing.AllocsPerRun(200, func() {
		_, err := tbl.Update(h, "k", 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "v"}, engine.ActionSet, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
	// One layer and one view: the view is the publication, the layer is the
	// write. A shard clone would be neither, and would not be a constant.
	if allocs > 2 {
		t.Errorf("a write allocated %v objects, want at most 2 (the layer and the view it is published in)", allocs)
	}
}
