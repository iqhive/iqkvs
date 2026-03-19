// Package sentinel holds a small, deliberately boring workload used to measure
// how noisy a machine is.
//
// Regression gates need a threshold, and the right threshold depends on the
// machine: too tight on a noisy runner and every pull request fails, too loose
// on a quiet one and real regressions pass. Rather than choose a number, the
// project measures the machine with these benchmarks running against
// themselves, and derives the gate from the observed spread (criterion 16, the benchmark policy).
//
// These must stay stable. Changing them invalidates the calibration.
package sentinel

import (
	"strconv"
	"sync"
	"testing"
)

const size = 1 << 16

func keys() []string {
	out := make([]string, size)
	for i := range out {
		out[i] = "key:" + strconv.Itoa(i)
	}
	return out
}

// BenchmarkMapGet is the cheapest realistic read: a native map lookup with no
// synchronisation. It sets the floor everything else is measured against.
func BenchmarkMapGet(b *testing.B) {
	ks := keys()
	m := make(map[string]int, size)
	for i, k := range ks {
		m[k] = i
	}

	var sink int
	i := 0
	b.ReportAllocs()
	for b.Loop() {
		sink += m[ks[i&(size-1)]]
		i++
	}
	runtimeSink = sink
}

// BenchmarkSyncMapGet measures the same read through the standard library's
// concurrent map, whose read path is the thing the engines have to beat.
func BenchmarkSyncMapGet(b *testing.B) {
	ks := keys()
	var m sync.Map
	for i, k := range ks {
		m.Store(k, i)
	}

	var sink int
	i := 0
	b.ReportAllocs()
	for b.Loop() {
		if v, ok := m.Load(ks[i&(size-1)]); ok {
			sink += v.(int)
		}
		i++
	}
	runtimeSink = sink
}

// BenchmarkParallelMapGet measures a read-only workload across every processor,
// which is where scheduling noise on a shared machine shows up most clearly.
func BenchmarkParallelMapGet(b *testing.B) {
	ks := keys()
	m := make(map[string]int, size)
	for i, k := range ks {
		m[k] = i
	}

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		// Each goroutine walks its own region, so no shared counter is
		// measured by accident.
		i := int(uintptr(len(ks)))
		sink := 0
		for pb.Next() {
			sink += m[ks[i&(size-1)]]
			i++
		}
		runtimeSink = sink
	})
}

// runtimeSink defeats dead-code elimination. It is written, never read.
var runtimeSink int
