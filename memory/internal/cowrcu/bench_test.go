package cowrcu

import (
	"strconv"
	"testing"

	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/internal/rcu"
	"github.com/iqhive/iqkvs/memory/internal/cow"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// benchKeys returns the keys the read and write benchmarks use. It is a
// function rather than a table because a package-level table would be
// package-level state, and because both engines must be filled from exactly the
// same set for their numbers to mean anything side by side.
func benchKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = "key-" + strconv.Itoa(i)
	}
	return keys
}

// BenchmarkReadPath prices this engine's read against RM-B's in one run.
//
// It runs in parallel because the cost being measured is coherence traffic,
// which does not exist at one core. A single-threaded run of this benchmark
// answers a question nobody asked.
func BenchmarkReadPath(b *testing.B) {
	const entries = 4096
	keys := benchKeys(entries)
	// One seed for both engines, so that the two are not being compared across
	// different key distributions.
	hasher := ihash.NewMaphash()

	recycled := New(Config{Shards: 64, Hasher: hasher, ExpectedEntries: entries})
	collected := cow.New(cow.Config{Shards: 64, Hasher: hasher, ExpectedEntries: entries})
	for _, e := range []engine.Engine{recycled, collected} {
		for _, k := range keys {
			if _, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
				return engine.Record{Val: k}, engine.ActionSet, nil
			}); err != nil {
				b.Fatal(err)
			}
		}
	}

	for _, c := range []struct {
		name string
		e    engine.Engine
	}{
		{"recycled", recycled},
		{"collected", collected},
	} {
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					k := keys[i&(entries-1)]
					i++
					if _, ok := c.e.Get(c.e.Hash(k), k, 0); !ok {
						b.Fatal("a seeded key was missing")
					}
				}
			})
		})
	}
}

// BenchmarkGuard prices the guard on its own, with no lookup behind it.
//
// The read benchmark says what a read costs; this says how much of that the
// guard is. Subtracting one from the other is what turns "recycling is slower"
// into "recycling is slower because of the compare-and-swap on the shared state
// word", which is the finding criterion 9 needs rather than a bare ratio.
func BenchmarkGuard(b *testing.B) {
	tbl := New(Config{Shards: 1})
	s := &tbl.shards[0]
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		var g rcu.Guard
		for pb.Next() {
			if s.ring.Acquire(&g) == nil {
				b.Fatal("nothing was published")
			}
			s.ring.Release(&g)
		}
	})
}

// BenchmarkWritePath prices the rebuild against RM-B's clone.
//
// Recycling is not free on the write path either: a cleared map is refilled one
// entry at a time where a clone copies the table in bulk, and the allocations
// this reports are the other half of the trade. A run where this engine
// allocates nothing per write and still loses on time is the expected shape of
// the result, and the question is then whether the collector time it saves
// shows up anywhere the bake-off measures.
func BenchmarkWritePath(b *testing.B) {
	const entries = 1024
	keys := benchKeys(entries)

	for _, c := range []struct {
		name string
		open func() engine.Engine
	}{
		{"recycled", func() engine.Engine {
			return New(Config{Shards: 16, ExpectedEntries: entries})
		}},
		{"collected", func() engine.Engine {
			return cow.New(cow.Config{Shards: 16, ExpectedEntries: entries})
		}},
	} {
		b.Run(c.name, func(b *testing.B) {
			e := c.open()
			for _, k := range keys {
				if _, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: k}, engine.ActionSet, nil
				}); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				k := keys[i&(entries-1)]
				if _, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: k}, engine.ActionSet, nil
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
