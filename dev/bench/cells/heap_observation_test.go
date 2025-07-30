package cells

import (
	"runtime"
	"runtime/metrics"
	"testing"
)

// layoutHeap is what the runtime reports about the live heap after a forced
// collection.
type layoutHeap struct {
	// live is the bytes the last collection marked live.
	live float64
	// scan is the bytes of that heap the collector had to examine: every byte
	// of a pointerful object up to and including its last pointer, and none
	// of an object that holds no pointers.
	scan float64
	// objects is the live objects the collection found.
	objects float64
}

// layoutSampleHeap forces a collection and reads the live heap.
//
// Two collections rather than one, so that anything a cleanup released after
// the first is gone by the second. The samples are allocated before the
// collections rather than after, because they hold a string each and would
// otherwise be the first scannable bytes counted after the collection.
//
// A metric the runtime does not know fails the cell rather than reading as
// zero, because a zero here is exactly what a pointer-free layout is expected
// to score, and a cell that reported it for every engine because the metric
// was missing would look like a result.
func layoutSampleHeap(tb testing.TB) layoutHeap {
	tb.Helper()
	samples := []metrics.Sample{
		{Name: "/gc/heap/live:bytes"},
		{Name: "/gc/scan/heap:bytes"},
		{Name: "/gc/heap/objects:objects"},
	}
	runtime.GC()
	runtime.GC()
	metrics.Read(samples)
	for _, s := range samples {
		if s.Value.Kind() != metrics.KindUint64 {
			tb.Fatalf("the runtime does not report %s as an integer on this toolchain, so the footprint cannot be derived", s.Name)
		}
	}
	return layoutHeap{
		live:    float64(samples[0].Value.Uint64()),
		scan:    float64(samples[1].Value.Uint64()),
		objects: float64(samples[2].Value.Uint64()),
	}
}
