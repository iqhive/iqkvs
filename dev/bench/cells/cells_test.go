// Package cells holds the benchmark cells.
//
// Every measurement in this repository comes from here. A cell is a
// sub-benchmark whose name records every parameter, so that a number in a
// table can be traced to the exact configuration that produced it without
// reading any source (the design).
package cells

import (
	"bytes"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
)

// sink defeats dead-code elimination. It is written and never read.
var sink int

// scaleKeys shrinks a cell's keyspace when the run is a smoke test.
//
// Populating a hundred thousand keys before every cell dominates a short run,
// and `make verify` runs every cell once only to prove they still work. A
// measurement run does not pass -short and gets the full keyspace.
//
// It divides rather than caps. The ratio cells now sweep two key counts, and a
// cap would collapse both onto one number and so onto one cell name: two cells
// with one name is a result nobody can attribute, and the uniqueness test would
// only catch it under -short.
func scaleKeys(n int) int {
	if testing.Short() {
		return max(n/100, 100)
	}
	return n
}

// The key counts this file's cells run at on a measurement run, before
// [scaleKeys] shrinks them for a smoke pass.
//
// They are named because three readers need the same number: the cells that
// sweep them, the suite registrations whose matches select a cell by the
// keyspace in its name, and the tests below that hold a registration's cell
// count and its setup budget to what the cells actually do. A smoke pass
// scales them and renames every cell with them, which is why a test about the
// registered sweep works from these and not from [keyspaces].
const (
	largeKeys = 100_000
	smallKeys = 10_000
)

// registeredKeyspaces are the key counts the ratio cells sweep, largest first,
// as a measurement run sweeps them.
//
// Two rather than one, because an engine that copies the whole store on every
// write cannot be populated at a hundred thousand keys in any time worth
// spending, and skipping it there would leave it measured nowhere. The smaller
// sweep is where it is measured, against every other engine at the same size,
// which is what makes it a control for what sharding buys rather than a column
// on its own. See [engines.Factory.MaxPopulation] for the measurement that
// settles the sizes.
func registeredKeyspaces() []int { return []int{largeKeys, smallKeys} }

// keyspaces are the key counts a run of the ratio cells actually sweeps, which
// is [registeredKeyspaces] shrunk when the run is a smoke test.
func keyspaces() []int {
	out := registeredKeyspaces()
	for i, keys := range out {
		out[i] = scaleKeys(keys)
	}
	return out
}

// cell is one benchmark cell: the engine it builds and the parameters that
// name it. The families below return their cells rather than running them, so
// that the benchmark and the tests that hold a suite registration to this
// package read one list and cannot disagree about what the sweep is.
type cell struct {
	factory engines.Factory
	params  harness.Params
}

// ratioCells returns the cells of a ratio family in the order the benchmark
// runs them: each keyspace, each engine of the class, each ratio.
func ratioCells(class string, keyspaces, ratios []int, base harness.Params) []cell {
	out := make([]cell, 0, len(keyspaces)*len(ratios)*len(engines.OfClass(class)))
	for _, keys := range keyspaces {
		for _, f := range engines.OfClass(class) {
			for _, ratio := range ratios {
				p := base
				p.Keys, p.Engine, p.Ratio = keys, f.Name, ratio
				out = append(out, cell{factory: f, params: p})
			}
		}
	}
	return out
}

// readMostlyCellsAt returns the cells [BenchmarkReadMostly] runs at the given
// key counts.
func readMostlyCellsAt(keyspaces []int) []cell {
	return ratioCells(engines.ClassMap, keyspaces, []int{1_000_000, 100_000, 10_000, 1_000, 100, 10}, harness.Params{
		KeyLen: 16, ValueLen: 64,
		Dist: harness.Uniform, HitRate: 100, Write: harness.Overwrite,
	})
}

// balancedCellsAt returns the cells [BenchmarkBalanced] runs at the given key
// counts.
func balancedCellsAt(keyspaces []int) []cell {
	return ratioCells(engines.ClassMap, keyspaces, []int{100_000, 1_000, 100, 10, 1}, harness.Params{
		KeyLen: 16, ValueLen: 64,
		Dist: harness.Uniform, HitRate: 100, Write: harness.Overwrite,
	})
}

// writeTypeCellsAt returns the cells [BenchmarkWriteTypes] runs.
func writeTypeCellsAt(keys int) []cell {
	writes := []harness.WriteType{harness.Overwrite, harness.Insert, harness.Delete, harness.Churn}
	out := make([]cell, 0, len(writes)*len(engines.OfClass(engines.ClassMap)))
	for _, f := range engines.OfClass(engines.ClassMap) {
		for _, w := range writes {
			out = append(out, cell{factory: f, params: harness.Params{
				Engine: f.Name, Ratio: 10, Write: w,
				Keys: keys, KeyLen: 16, ValueLen: 64,
				Dist: harness.Uniform, HitRate: 100,
			}})
		}
	}
	return out
}

// distributionCellsAt returns the cells [BenchmarkDistributions] runs.
func distributionCellsAt(keys int) []cell {
	dists := []harness.Distribution{harness.Uniform, harness.Zipf, harness.Sequential}
	out := make([]cell, 0, len(dists)*len(engines.OfClass(engines.ClassMap)))
	for _, f := range engines.OfClass(engines.ClassMap) {
		for _, d := range dists {
			out = append(out, cell{factory: f, params: harness.Params{
				Engine: f.Name, Ratio: 10_000, Write: harness.Overwrite,
				Keys: keys, KeyLen: 16, ValueLen: 64,
				Dist: d, HitRate: 100,
			}})
		}
	}
	return out
}

// missCellsAt returns the cells [BenchmarkMisses] runs.
func missCellsAt(keys int) []cell {
	hits := []int{100, 50, 0}
	out := make([]cell, 0, len(hits)*len(engines.OfClass(engines.ClassMap)))
	for _, f := range engines.OfClass(engines.ClassMap) {
		for _, hit := range hits {
			out = append(out, cell{factory: f, params: harness.Params{
				Engine: f.Name, Ratio: 10_000, Write: harness.Overwrite,
				Keys: keys, KeyLen: 16, ValueLen: 64,
				Dist: harness.Uniform, HitRate: hit,
			}})
		}
	}
	return out
}

// valueSizeCellsAt returns the cells [BenchmarkValueSizes] runs.
func valueSizeCellsAt(keys int) []cell {
	sizes := []int{8, 64, 1024, 16384}
	out := make([]cell, 0, len(sizes)*len(engines.OfClass(engines.ClassMap)))
	for _, f := range engines.OfClass(engines.ClassMap) {
		for _, size := range sizes {
			out = append(out, cell{factory: f, params: harness.Params{
				Engine: f.Name, Ratio: 10_000, Write: harness.Overwrite,
				Keys: keys, KeyLen: 16, ValueLen: size,
				Dist: harness.Uniform, HitRate: 100,
			}})
		}
	}
	return out
}

// parallelCellsAt returns the cells [BenchmarkParallel] runs.
func parallelCellsAt(keys int) []cell {
	ratios := []int{100_000, 10}
	out := make([]cell, 0, len(ratios)*len(engines.OfClass(engines.ClassMap)))
	for _, f := range engines.OfClass(engines.ClassMap) {
		for _, ratio := range ratios {
			out = append(out, cell{factory: f, params: harness.Params{
				Engine: f.Name, Ratio: ratio, Write: harness.Overwrite,
				Keys: keys, KeyLen: 16, ValueLen: 64,
				Dist: harness.Uniform, HitRate: 100, Parallel: -1,
			}})
		}
	}
	return out
}

// evictingCellsAt returns the cells [BenchmarkEvicting] runs: the ratio sweep
// at one keyspace, then the two write types the cache is paid for on.
func evictingCellsAt(keys int) []cell {
	base := harness.Params{
		KeyLen: 16, ValueLen: 64,
		Dist: harness.Uniform, HitRate: 100, Write: harness.Overwrite,
	}
	out := ratioCells(engines.ClassEvicting, []int{keys}, []int{1_000_000, 10_000, 100, 1}, base)
	for _, f := range engines.OfClass(engines.ClassEvicting) {
		for _, w := range []harness.WriteType{harness.Insert, harness.Churn} {
			p := base
			p.Keys, p.Engine, p.Ratio, p.Write = keys, f.Name, 10, w
			out = append(out, cell{factory: f, params: p})
		}
	}
	return out
}

// runCells runs each cell of a family under the single-goroutine runner.
func runCells(b *testing.B, cells []cell) {
	b.Helper()
	for _, c := range cells {
		b.Run(c.params.Name(), func(b *testing.B) { runCell(b, c.factory, c.params) })
	}
}

// BenchmarkReadMostly measures the read-heavy ratios.
//
// Every ratio runs against every non-evicting engine, including the balanced
// one, because the crossover between them is a fact about the workload rather
// than about the names, and it is only visible if both are measured across the
// whole range (the design). Every ratio also runs at both key
// counts, so that the engine the larger one cannot afford still has a row where
// everything else has one.
func BenchmarkReadMostly(b *testing.B) {
	runCells(b, readMostlyCellsAt(keyspaces()))
}

// BenchmarkBalanced measures the ratios where writes are common, over the same
// engines and the same two key counts as [BenchmarkReadMostly].
func BenchmarkBalanced(b *testing.B) {
	runCells(b, balancedCellsAt(keyspaces()))
}

// BenchmarkWriteTypes measures every kind of write at one ratio.
//
// An engine can be excellent at overwriting and poor at inserting, because
// only one of them disturbs the structure. A suite that measured overwrites
// alone would report the good half.
func BenchmarkWriteTypes(b *testing.B) {
	runCells(b, writeTypeCellsAt(scaleKeys(largeKeys)))
}

// BenchmarkDistributions measures how much the access pattern matters.
func BenchmarkDistributions(b *testing.B) {
	runCells(b, distributionCellsAt(scaleKeys(largeKeys)))
}

// BenchmarkMisses measures reads that find nothing.
//
// A miss is the cheapest operation a store performs and the most common one in
// a cache that is not warm. An engine that is fast on hits and slow on misses
// looks good in a benchmark and bad in production.
func BenchmarkMisses(b *testing.B) {
	runCells(b, missCellsAt(scaleKeys(largeKeys)))
}

// BenchmarkValueSizes measures the cost of the copy an iqkvs read makes.
//
// The competitors here hand back the caller's own slice. The difference
// between them grows with the value, and the table has to show that rather
// than report one value size and imply the rest.
func BenchmarkValueSizes(b *testing.B) {
	runCells(b, valueSizeCellsAt(scaleKeys(smallKeys)))
}

// BenchmarkParallel measures how each engine scales across processors.
//
// This is what separates a sharded structure from a map under one lock, and it
// is also the noisiest measurement on a shared machine, which the calibration
// records.
//
// It runs the smaller keyspace where the ratio families run the larger one,
// and the reason is the shape of this cell rather than anything about what it
// measures. Fanning out with RunParallel means counting iterations with b.N,
// and the framework calls such a cell again for every larger count of its
// iteration ramp, so one execution builds this population as many times as the
// ramp has runs. At the larger keyspace that is past the cell budget on the
// engines whose structure is copied or layered on the way in, whatever the
// projection charges; at this one every engine's population is a small
// fraction of what one setup may take. What is given up is the scaling curve
// at a hundred thousand keys, and what it costs is nothing a decision's
// criterion or an experiment record's raw file is read from.
func BenchmarkParallel(b *testing.B) {
	for _, c := range parallelCellsAt(scaleKeys(smallKeys)) {
		b.Run(c.params.Name(), func(b *testing.B) { runParallelCell(b, c.factory, c.params) })
	}
}

// BenchmarkEvicting measures the engines that may discard an entry nobody
// deleted, and measures them apart from the rest.
//
// They are a separate benchmark and not a column in the sweeps above, because a
// cache and a map answer different questions: a cache's throughput is a
// function of the capacity it was given, so it can be made to beat any map here
// by being given a capacity too small to be useful. Ranking the two together in
// one table would reward it for losing data. The engines are told apart by
// [engines.Factory.Class] rather than by a list here, so an engine added to the
// evicting class is measured here without anything else being edited.
func BenchmarkEvicting(b *testing.B) {
	runCells(b, evictingCellsAt(scaleKeys(largeKeys)))
}

// population is everything a cell prepares before its timed loop.
//
// It is a value the cell takes apart rather than a set of locals, because the
// preparation runs inside the closure [harness.Setup] times and the loop needs
// what it built; and because a test can build one and time it, which is how
// the setup budget this file is held to is checked against the machine rather
// than assumed.
type population struct {
	engine engines.Engine
	keys   []string
	spare  []string
	value  []byte
	values [][]byte
	trace  harness.Trace
}

// needsSpare reports whether a cell touches keys the population does not hold.
//
// An insert and a churn write into a range above the populated one, and a miss
// rate reads from it. A cell that does neither never looks at the spare range,
// and rendering it would be as many keys again as the population itself,
// charged to a budget that bounds what every cell may spend before its loop.
// Whether it is built therefore follows the same two conditions the loop tests
// before it reads one.
func needsSpare(p harness.Params) bool {
	return p.Write == harness.Insert || p.Write == harness.Churn || p.HitRate < 100
}

// bulkPopulationBatch is how many keys one atomic batch of a population
// carries.
//
// A batch clones each shard it touches once however many keys land in it, so
// the cost of a population made this way falls with the batch size, and the
// items of one batch are held in memory at once, so it cannot simply be the
// whole key set. A thousand and some keys is what the layout cells use for the
// same population on the same engines, and a population that used a different
// size would be putting the store in a state no other cell of this repository
// puts it in.
const bulkPopulationBatch = 1024

// bulkSetter is the shape an engine has when it can be populated through the
// store's atomic batch. Every adapter over an iqkvs store has it.
type bulkSetter interface {
	SetBatch(items []iqkvs.SetItem)
}

// fill writes every key once, which is what puts the store in the state the
// cell measures from.
//
// One write at a time on every engine except those whose single write copies
// the whole shard it lands in. On those a population made that way costs the
// square of a shard's occupancy, which at this file's key count is seconds per
// cell and so past the cell budget by itself; they are populated through the
// store's atomic batch instead, which clones each shard once per batch.
//
// It is [engines.Factory.WriteCopiesShard] that says which engines those are.
// There are three of them, the read-mostly front end, the unsharded
// copy-on-write table and the one that recycles its superseded generations,
// and the third is the one this differs from the layout cells about: the
// layout cells populate it with single writes and these do not. The difference
// is the pass. A population inserts, and an insert supersedes no value, so no
// generation is put in the ring for the batch to size differently; a later
// overwrite pass through the batch would leave that engine the batch's residue,
// and this makes none. On those three the batch leaves what single writes
// leave, which is a map per shard holding every entry, and
// TestTheBatchPopulationLeavesWhatSingleWritesLeave is what holds that rather
// than this sentence.
func fill(f engines.Factory, e engines.Engine, keys []string, value []byte) {
	bulk, ok := e.(bulkSetter)
	if !f.WriteCopiesShard || !ok {
		for _, k := range keys {
			e.Set(k, value)
		}
		return
	}
	items := make([]iqkvs.SetItem, 0, bulkPopulationBatch)
	for start := 0; start < len(keys); start += bulkPopulationBatch {
		items = items[:0]
		for _, k := range keys[start:min(start+bulkPopulationBatch, len(keys))] {
			items = append(items, iqkvs.SetItem{Key: k, Value: value})
		}
		bulk.SetBatch(items)
	}
}

// populate builds a cell's engine, keys and trace.
//
// Everything here happens before the timer starts and none of it is measured.
// It is a function of its own so that the cells and the test that holds them
// to the setup budget prepare the same way, because a test that prepared some
// cheaper arrangement would be reporting a cost no cell pays.
func populate(f engines.Factory, p harness.Params) population {
	pop := population{engine: f.New(p.Keys)}
	pop.keys = p.KeySet()
	pop.value = p.Value()
	// Consecutive writes to a key must differ, or an engine that compares the
	// new value with the stored one measures its cheapest write class while
	// the cell's name claims another. See harness.Values.
	pop.values = p.Values()
	fill(f, pop.engine, pop.keys, pop.value)
	if needsSpare(p) {
		// Insert and churn need keys that are not there yet, drawn from a
		// range above the populated one so that an insert is genuinely an
		// insert, and a miss rate is produced by reading them, which makes a
		// miss absent by construction rather than by luck.
		pop.spare = make([]string, p.Keys)
		for i := range pop.spare {
			pop.spare[i] = harness.MakeKey(p.Keys+i, p.KeyLen)
		}
	}
	pop.trace = harness.NewTrace(p.Dist, p.Keys, 1<<16)
	return pop
}

// runCell runs one single-goroutine cell.
//
// Everything that can be built ahead of time is: the engine is populated, the
// trace is generated, and the value is allocated, all before the timer starts.
// Inside the loop there is one operation and the arithmetic that decides which
// one it is.
//
// All of it runs under [harness.SetupOnce], which is what holds this cell to
// the cell budget. This cell counts its iterations with b.Loop, so the
// framework runs the preparation once per execution and the budget for it is
// the cell budget less the loop and the margin. The guard fails the cell when
// the preparation outruns that and reports what it cost beside the cell's
// other metrics, so a population that grows past what a cell may spend on it
// stops the run rather than showing up as a suite that took longer than it
// said it would. These cells ran under no guard through the first campaign,
// and the suite that ran them came in over its projection with nothing in its
// own results to say why.
func runCell(b *testing.B, f engines.Factory, p harness.Params) {
	skipIfTooLargeToPopulate(b, f, p.Keys)

	var pop population
	harness.SetupOnce(b, func() {
		pop = populate(f, p)
		// Closed through the cleanup rather than a defer here, because the
		// guard ends the cell with b.Fatal when the preparation is over
		// budget and a defer written after this call would never be reached.
		b.Cleanup(pop.engine.Close)
	})
	e, keys, spare, value, values, trace := pop.engine, pop.keys, pop.spare, pop.value, pop.values, pop.trace

	reads, writes := 0, 0
	local := 0
	i := 0

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		k := trace.At(i)
		{

			takeBranch := harness.IsWrite(i, 0, p.Ratio)
			if takeBranch {
				applyWrite(e, p, keys, spare, k, values[writes%len(values)], writes)
				writes++
			}
			if !takeBranch {
				key := keys[k]
				if p.HitRate < 100 && (i*100/max(p.HitRate, 1))%100 >= p.HitRate {
					key = spare[k]
				}
				if v, ok := e.Get(key); ok {
					local += len(v)
				}
				reads++
			}
		}
		i++
	}
	b.StopTimer()
	sink = local

	report(b, reads, writes, p.Ratio)
	verify(b, e, keys, value)
}

// runParallelCell runs a cell across every processor.
//
// Each goroutine owns its own counter and its own region of the trace, so that
// no shared atomic is measured by accident, and the write slot is offset per
// goroutine so that the writes are spread rather than all landing on one.
//
// The preparation runs under [harness.Setup] for the reason runCell gives, and
// it matters more here: this cell counts its iterations with b.N rather than
// b.Loop, so the framework calls it again for every larger count of the
// iteration ramp and runs this preparation again each time. One execution
// therefore pays for the setup as many times as [harness.RampRuns] says, which
// is what the parallel suite's registration charges, and the guard is what
// holds each of those to the setup budget so that the sum stays inside the
// cell budget.
func runParallelCell(b *testing.B, f engines.Factory, p harness.Params) {
	skipIfTooLargeToPopulate(b, f, p.Keys)

	var pop population
	harness.Setup(b, func() {
		pop = populate(f, p)
		b.Cleanup(pop.engine.Close)
	})
	e, keys, value, values, trace := pop.engine, pop.keys, pop.value, pop.values, pop.trace

	var slot int
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		mine := slot
		slot++
		local := 0
		i := mine * 977 // a prime offset, so goroutines do not walk in step
		w := 0
		for pb.Next() {
			k := trace.At(i)
			switch {
			case harness.IsWrite(i, mine, p.Ratio):
				e.Set(keys[k], values[w%len(values)])
				w++
			default:
				if v, ok := e.Get(keys[k]); ok {
					local += len(v)
				}
			}
			i++
		}
		sink = local
	})
	b.StopTimer()
	verify(b, e, keys, value)
}

// skipIfTooLargeToPopulate ends the cell when the engine cannot be filled with
// this many keys in a time worth spending.
//
// It skips rather than shrinking the key set, because a cell that quietly ran a
// tenth of the keys its name claims would sit in a table beside cells that ran
// all of them, and the two columns would be read as a comparison. The engine
// this exists for is measured at the smaller keyspace the ratio cells sweep,
// where every other engine is measured too; the reason is [engines.Factory.MaxPopulation].
//
// A skipped cell prints its reason under -v and nothing at all without it, and
// a measurement run is not run under -v. The raw output of a suite therefore
// shows an absence rather than an explanation, which is why the suite
// registration says which engine the large keyspace omits and why.
func skipIfTooLargeToPopulate(b *testing.B, f engines.Factory, keys int) {
	b.Helper()
	if f.MaxPopulation > 0 && keys > f.MaxPopulation {
		b.Skipf("%s cannot be populated with %d keys in a time worth spending; it is measured at %d keys and below",
			f.Name, keys, f.MaxPopulation)
	}
}

// applyWrite performs the cell's write type.
func applyWrite(e engines.Engine, p harness.Params, keys, spare []string, k int, value []byte, n int) {
	switch p.Write {
	case harness.Insert:
		e.Set(spare[k], value)
	case harness.Delete:
		e.Delete(keys[k])
	case harness.Churn:
		switch n % 2 {
		case 0:
			e.Set(spare[k], value)
		default:
			e.Delete(spare[k])
		}
	default:
		e.Set(keys[k], value)
	}
}

// report records how many reads and writes actually happened.
//
// It is the evidence that the ratio was executed rather than assumed: a reader
// can divide the two and see the ratio the cell name claims.
//
// It also does that division itself and complains when the answer is not the
// ratio in the name. The cells now span engines whose operations differ by
// orders of magnitude, and a cell that completes fewer iterations than one
// period of its ratio executes exactly one write and still calls itself a
// million to one. That is a cell measuring something other than what its name
// says, and leaving a reader to notice it by dividing two fractions is how it
// stays unnoticed.
func report(b *testing.B, reads, writes, ratio int) {
	total := float64(reads + writes)
	if total == 0 {
		return
	}
	b.ReportMetric(float64(reads)/total, "reads/op")
	b.ReportMetric(float64(writes)/total, "writes/op")
	if ratio <= 0 {
		return
	}
	if writes == 0 {
		b.Errorf("the cell claims %d reads per write and executed no write at all", ratio)
		return
	}
	if got := reads / writes; got < ratio/2 || got > ratio*2 {
		b.Logf("the cell claims %d reads per write and executed %d, because %d iterations is fewer than the %d one period needs",
			ratio, got, reads+writes, ratio+1)
	}
}

// verify samples the engine after the timed region.
//
// A benchmark against a store that returns the wrong answer quickly measures
// nothing, and an engine that has been optimised into doing no work at all
// fails here rather than producing a remarkable number.
func verify(b *testing.B, e engines.Engine, keys []string, value []byte) {
	b.Helper()
	checked := 0
	for i := 0; i < len(keys); i += max(len(keys)/16, 1) {
		v, ok := e.Get(keys[i])
		if !ok {
			// Delete and churn cells legitimately remove keys.
			continue
		}
		// The length, not the contents: the writes cycle through a ring of
		// distinct values, so which one a key last received depends on the
		// interleaving. What matters is that the engine gave back something of
		// the right shape rather than nothing.
		if err := harness.Verify(value, v, ok); err != nil {
			b.Fatalf("key %d: %v", i, err)
		}
		checked++
	}
	if checked == 0 && len(keys) > 0 {
		b.Log("no key survived the run; this is expected only for a delete cell")
	}
}

// TestCellNamesAreUnique fails if two cells would produce the same name.
//
// Two cells with one name make a result ambiguous: benchstat pairs them, and a
// table renders whichever came last. The keyspaces are swept here as well as
// the engines and the writes, because the ratio cells now vary the key count
// and a scaling that collapsed the two onto one number would collide silently.
func TestCellNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for _, f := range engines.All() {
		for _, keys := range keyspaces() {
			for _, ratio := range []int{1_000_000, 100_000, 10_000, 1_000, 100, 10, 1} {
				for _, w := range []harness.WriteType{harness.Overwrite, harness.Insert, harness.Delete, harness.Churn} {
					p := harness.Params{
						Engine: f.Name, Ratio: ratio, Write: w,
						Keys: keys, KeyLen: 16, ValueLen: 64,
						Dist: harness.Uniform, HitRate: 100,
					}
					switch name := p.Name(); {
					case seen[name]:
						t.Errorf("two cells share the name %q", name)
					default:
						seen[name] = true
					}
				}
			}
		}
	}
	if len(seen) == 0 {
		t.Fatal("no cell names were generated")
	}
}

// TestEveryEngineIsMeasuredSomewhere protects the sweep against an engine that
// is registered, has a factory and is run by nothing.
//
// The benchmarks select their engines by class, which is what keeps a cache out
// of a table of maps. The cost of that is a class nobody selects: its engines
// would build, pass every test in the engines package, and never appear in a
// result. Adding a class must therefore be a decision about which benchmark
// runs it, and this is what forces that decision.
func TestEveryEngineIsMeasuredSomewhere(t *testing.T) {
	run := map[string]string{
		engines.ClassMap:      "the ratio, write, shape and parallel sweeps",
		engines.ClassEvicting: "BenchmarkEvicting",
	}
	for _, class := range engines.Classes() {
		if _, ok := run[class]; !ok {
			t.Errorf("engines are registered in class %q and no benchmark runs that class", class)
		}
	}
	for _, f := range engines.All() {
		if _, ok := run[f.Class]; !ok {
			t.Errorf("%s is in class %q, which nothing measures", f.Name, f.Class)
		}
	}
}

// TestTheKeyspacesReachEveryEngine checks that the engine the large sweep skips
// is measured by the small one.
//
// An engine too expensive to populate at a hundred thousand keys is skipped
// there, and a skip that nothing compensates for is an engine that was
// registered and never measured. The smaller keyspace exists for exactly that,
// so the smallest key count the ratio cells sweep must be within every engine's
// population limit.
func TestTheKeyspacesReachEveryEngine(t *testing.T) {
	small := keyspaces()[len(keyspaces())-1]
	for _, f := range engines.All() {
		if f.MaxPopulation > 0 && small > f.MaxPopulation {
			t.Errorf("%s can be populated with %d keys and the smallest keyspace the ratio cells sweep is %d",
				f.Name, f.MaxPopulation, small)
		}
	}
	if large := keyspaces()[0]; large <= small {
		t.Errorf("the keyspaces are %v, which is not a sweep of two sizes", keyspaces())
	}
}

// TestRatiosAreExecuted checks the rule that gives ratio cells their meaning.
//
// A cell claiming a hundred thousand reads per write must execute a hundred
// thousand reads per write. The temptation is to run a thousand and multiply,
// which measures a thousand reads and a compiler that has noticed.
func TestRatiosAreExecuted(t *testing.T) {
	for _, ratio := range []int{1, 10, 1000, 100_000} {
		reads, writes := 0, 0
		steps := ratio*10 + 10
		for i := range steps {
			switch {
			case harness.IsWrite(i, 0, ratio):
				writes++
			default:
				reads++
			}
		}
		if writes == 0 {
			t.Fatalf("ratio %d executed no writes in %d steps", ratio, steps)
		}
		got := reads / writes
		// One step of slack, because the sequence does not divide evenly.
		if got < ratio-1 || got > ratio+1 {
			t.Errorf("ratio %d produced %d reads per write", ratio, got)
		}
	}
}

// TestWriteSlotsAreSpread checks that parallel goroutines do not all write on
// the same operation, which would turn a spread of writes into a thundering
// herd once per period and measure the herd.
func TestWriteSlotsAreSpread(t *testing.T) {
	const ratio, goroutines = 9, 4
	firstWrite := map[int]int{}
	for slot := range goroutines {
		for i := range ratio + 1 {
			if harness.IsWrite(i, slot, ratio) {
				firstWrite[slot] = i
				break
			}
		}
	}
	seen := map[int]bool{}
	for _, at := range firstWrite {
		seen[at] = true
	}
	if len(seen) != goroutines {
		t.Errorf("%d goroutines write at %d distinct offsets: %v", goroutines, len(seen), firstWrite)
	}
}

// TestKeyNamesAreTheRequestedLength keeps a cell honest about what it measures:
// a cell asking for 64-byte keys must not be handed 5-byte ones.
func TestKeyNamesAreTheRequestedLength(t *testing.T) {
	for _, n := range []int{1, 8, 16, 64, 250} {
		for _, i := range []int{0, 1, 999, 1_000_000} {
			if got := harness.MakeKey(i, n); len(got) != n {
				t.Errorf("MakeKey(%d, %d) is %d bytes: %q", i, n, len(got), got)
			}
		}
	}
	// Two different indices must not collide after padding, or a cell asking
	// for a million keys would measure far fewer.
	seen := map[string]bool{}
	for i := range 10_000 {
		k := harness.MakeKey(i, 16)
		if seen[k] {
			t.Fatalf("key %d collides: %q", i, k)
		}
		seen[k] = true
	}
	_ = strconv.Itoa
}

// registeredCellNames returns the full name of every cell this file's
// benchmarks run on a measurement run, exactly as go test prints it above the
// processor suffix: the benchmark function, a slash, and the parameters.
//
// The registered key counts are used and not [keyspaces], because a suite's
// match selects a keyspace by the name the cell carries and a smoke pass
// renames every cell; a count taken under -short would be a count of a sweep
// no campaign runs.
func registeredCellNames() []string {
	ks := registeredKeyspaces()
	families := []struct {
		name  string
		cells []cell
	}{
		{"BenchmarkReadMostly", readMostlyCellsAt(ks)},
		{"BenchmarkBalanced", balancedCellsAt(ks)},
		{"BenchmarkWriteTypes", writeTypeCellsAt(largeKeys)},
		{"BenchmarkDistributions", distributionCellsAt(largeKeys)},
		{"BenchmarkMisses", missCellsAt(largeKeys)},
		{"BenchmarkValueSizes", valueSizeCellsAt(smallKeys)},
		{"BenchmarkParallel", parallelCellsAt(smallKeys)},
		{"BenchmarkEvicting", evictingCellsAt(largeKeys)},
	}
	out := make([]string, 0, 512)
	for _, fam := range families {
		for _, c := range fam.cells {
			out = append(out, fam.name+"/"+c.params.Name())
		}
	}
	return out
}

// TestEverySuiteOfThisFileCountsTheCellsItSelects holds each registration's
// cell count to the cells this file would actually run.
//
// The count is what a suite is projected from and what the runner admits it
// on, and the registry cannot count anything: the cells are built in this test
// package, which it cannot import, so the number is written into the
// registration and this is the only thing that can hold it true. Until now
// nothing did for these families, and the registrations carried arithmetic
// over list lengths restated from here by hand; a ratio added there and not
// here would have been a suite running more cells than it was admitted for.
func TestEverySuiteOfThisFileCountsTheCellsItSelects(t *testing.T) {
	names := registeredCellNames()
	for _, name := range []string{"rm", "bal", "ratiosmall", "writes", "shape", "parallel", "cache"} {
		s := mustSuite(t, name)
		p, err := suites.Project(s)
		if err != nil {
			t.Errorf("suite %s cannot be projected: %v", name, err)
			continue
		}
		got := 0
		for _, cellName := range names {
			if s.Selects(cellName) {
				got++
			}
		}
		if got != p.Cells {
			t.Errorf("suite %s is registered at %d cells and its match selects %d of the cells this file runs", name, p.Cells, got)
		}
		if got == 0 {
			t.Errorf("suite %s selects none of the cells this file runs, and a run that selects nothing records an absence", name)
		}
	}
}

// TestTheReleaseCompositeSelectsExactlyItsMembersCells checks the one thing a
// composite cannot be projected into being.
//
// A composite is projected as the sum of its members and run as its own match,
// and the two are written independently: the members' matches select one
// keyspace of two families each, and the composite restates the union in a
// pattern of its own. A composite whose match selected a cell no member counts
// would run cells nobody projected, and one that selected fewer would record
// an absence while the projection said otherwise.
func TestTheReleaseCompositeSelectsExactlyItsMembersCells(t *testing.T) {
	release := mustSuite(t, "release")
	members := make([]suites.Suite, 0, len(release.Members))
	for _, m := range release.Members {
		members = append(members, mustSuite(t, m))
	}
	if len(members) == 0 {
		t.Fatal("the release suite has no members, and a composite is the sum of its members")
	}
	for _, name := range registeredCellNames() {
		byMembers := 0
		for _, m := range members {
			if m.Selects(name) {
				byMembers++
			}
		}
		switch {
		case byMembers > 1:
			t.Errorf("%d members of release select %s, so the composite's projection counts it more than once", byMembers, name)
		case byMembers == 1 && !release.Selects(name):
			t.Errorf("release projects %s through a member and its own match does not select it", name)
		case byMembers == 0 && release.Selects(name):
			t.Errorf("release selects %s and no member counts it, so it would run a cell nothing projected", name)
		}
	}
}

// TestNoCellOfThisFileIsRunTwiceByOneCampaign checks that the suites drawing
// on this package divide its cells rather than overlap on them.
//
// The campaign's total is the sum of its suites' projections, so a cell two
// campaign suites both select is measured twice and paid for twice, and the
// two results land in one directory under one name. The division here is by
// keyspace and by family, and it is written as three independent matches, so
// nothing but this holds them apart.
func TestNoCellOfThisFileIsRunTwiceByOneCampaign(t *testing.T) {
	campaign := make([]suites.Suite, 0, 8)
	for _, s := range suites.CampaignSuites() {
		if s.Package == "./bench/cells" {
			campaign = append(campaign, s)
		}
	}
	if len(campaign) == 0 {
		t.Fatal("no campaign suite runs the cells package")
	}
	for _, name := range registeredCellNames() {
		var by []string
		for _, s := range campaign {
			if s.Selects(name) {
				by = append(by, s.Name)
			}
		}
		if len(by) > 1 {
			t.Errorf("a campaign runs %s through %v, so it is measured once for each", name, by)
		}
	}
}

// TestThePopulationOfACellFitsTheSetupBudget times the preparation of a cell
// of this file, on every engine, at the largest keyspace the cells sweep, and
// holds it under the budget the guard enforces.
//
// This is the one place the projection meets a measurement. Every other number
// in the budget is chosen so that the arithmetic holds, and the population is
// the one term that is a property of the machine and of the engines rather
// than of the arithmetic; a population that grows past the budget is a cell
// that fails at run time, halfway through a campaign, with the rest of the
// campaign still to run. It is timed here instead, where it costs a test.
//
// The arms are timed separately because they cost differently and are held to
// different budgets: a cell that overwrites into the keys it populated builds
// one key set, one that inserts, churns or misses builds a second set of the
// same size above it, which is what [needsSpare] decides, and a cell whose
// iteration ramp runs the preparation again on every run has a share of the
// budget where a cell that prepares once has the whole of it.
//
// The bound is the guard's, and the time is logged beside the allowance the
// projection charges, so that a reader can see where a population sits against
// both rather than only whether it passed.
func TestThePopulationOfACellFitsTheSetupBudget(t *testing.T) {
	if cellsRaceDetector || testing.CoverMode() != "" {
		t.Skip("the setup budget is a statement about the plain build a campaign runs; the race detector and a coverage build instrument every operation the population makes, and the guard in harness.Setup holds the budget at run time")
	}
	if testing.Short() {
		t.Skip("a smoke pass populates a hundredth of the keys, which says nothing about the budget the registered sweep is held to")
	}
	arms := []struct {
		keys   int
		write  harness.WriteType
		budget time.Duration
	}{
		// The ratio families and the cache populate the large keyspace and
		// overwrite into it, and they count their iterations with b.Loop, so
		// one execution prepares once.
		{largeKeys, harness.Overwrite, harness.SetupsBudget(1)},
		// The write-type family renders the spare range as well, at the same
		// keyspace and the same way.
		{largeKeys, harness.Churn, harness.SetupsBudget(1)},
		// The parallel family counts its iterations with b.N, because it fans
		// out with RunParallel, so the framework runs this preparation again
		// for every larger count of the ramp and one execution pays for it as
		// many times. It is held to the share of the budget that leaves, and
		// it is why that family runs the small keyspace.
		{smallKeys, harness.Overwrite, harness.SetupBudget},
	}
	for _, f := range engines.All() {
		for _, arm := range arms {
			budget := arm.budget
			p := harness.Params{
				Engine: f.Name, Ratio: 10, Write: arm.write,
				Keys: arm.keys, KeyLen: 16, ValueLen: 64,
				Dist: harness.Uniform, HitRate: 100,
			}
			if f.MaxPopulation > 0 && p.Keys > f.MaxPopulation {
				continue
			}
			t.Run(p.Name(), func(t *testing.T) {
				start := time.Now()
				pop := populate(f, p)
				took := time.Since(start)
				pop.engine.Close()
				t.Logf("the preparation took %v of the %v this cell's setup may take, which leaves %v, and the projection charges it %v or %v where a registration says the population is large",
					took.Round(time.Millisecond), budget, (budget - took).Round(time.Millisecond),
					harness.SetupAllowance, harness.PopulationAllowance)
				if took > budget {
					t.Errorf("the preparation took %v, over the %v this cell's setup may take; populate fewer keys or populate them faster",
						took.Round(time.Millisecond), budget)
				}
				// The margin is logged rather than asserted on, and the
				// reason is that there is no number to assert: what a
				// population costs moves with the machine and with the load
				// on it, and a threshold under the guard's would be a second
				// budget nobody chose. What the line above gives a reader is
				// how close the slowest engine of the class sits to the
				// guard, which on the engine whose index is cloned for every
				// key added is close enough that the campaign's own margin is
				// a fraction of the guard rather than a multiple of it.
			})
		}
	}
}

// TestTheTwoGuardsHoldTheirOwnBudgets pins the distinction this file's cells
// rest on, which is that a cell preparing once has the whole of what the loop
// and the margin leave and a cell the iteration ramp repeats has a share of it.
//
// Both guards were added with the split and neither had a test anywhere: the
// release family's cells moved from [harness.Setup] to [harness.SetupOnce] and
// the only thing that exercised the new one was a campaign. The two differ by a
// factor of the ramp's run count, so a preparation between the two budgets is
// what tells them apart, and that is what this prepares: long enough for the
// strict guard to refuse it and well inside the lenient one. A benchmark that
// fails returns no iterations, which is how the refusal is read here without
// failing this test.
//
// It also checks that the guard reports what the preparation cost, because the
// runner now compares that figure with what a suite's registration charged, and
// a guard that stopped reporting would leave every suite unchecked while every
// test stayed green.
func TestTheTwoGuardsHoldTheirOwnBudgets(t *testing.T) {
	if testing.Short() {
		t.Skip("the guards are budgets in wall-clock time and a smoke pass is not the place to spend one")
	}
	// Between the two budgets, and nearer the strict one than the lenient one
	// so that a slow machine cannot carry it past the lenient guard as well.
	prepare := harness.SetupBudget + harness.SetupBudget/4
	if prepare >= harness.SetupsBudget(1) {
		t.Fatalf("a preparation of %v is not between the %v the strict guard allows and the %v the lenient one does",
			prepare, harness.SetupBudget, harness.SetupsBudget(1))
	}
	strict := testing.Benchmark(func(b *testing.B) {
		harness.Setup(b, func() { time.Sleep(prepare) })
		for b.Loop() {
			sink++
		}
	})
	if strict.N != 0 {
		t.Errorf("a preparation of %v ran %d iterations under the guard for a cell the ramp repeats, which allows %v",
			prepare, strict.N, harness.SetupBudget)
	}
	lenient := testing.Benchmark(func(b *testing.B) {
		harness.SetupOnce(b, func() { time.Sleep(prepare) })
		for b.Loop() {
			sink++
		}
	})
	if lenient.N == 0 {
		t.Fatalf("a preparation of %v was refused by the guard for a cell that prepares once, which allows %v",
			prepare, harness.SetupsBudget(1))
	}
	got, ok := lenient.Extra[harness.SetupUnit]
	if !ok {
		t.Fatalf("the guard reported %v and not %s, which is the figure the runner compares with what a registration charged",
			lenient.Extra, harness.SetupUnit)
	}
	if want := float64(prepare) / float64(time.Millisecond); got < want {
		t.Errorf("the guard reported %.1f%s for a preparation of %v", got, harness.SetupUnit, prepare)
	}
}

// TestTheSetupBudgetsAddUpToTheCellBudget holds the arithmetic the two guards
// are derived from, at the two setup counts the cells of this module use.
//
// The ceiling is on one execution and not on one setup, so what has to add up
// is every setup an execution runs, the timed loop and the margin. Writing that
// out here is what catches a change to one of the budget's constants that
// leaves the guards allowing an execution past the ceiling: the arithmetic is
// in the harness and the callers are in this package, and until now nothing on
// this side of it checked that the two agree.
func TestTheSetupBudgetsAddUpToTheCellBudget(t *testing.T) {
	cases := []struct {
		setups int
		budget time.Duration
	}{
		{0, harness.SetupsBudget(1)},
		{1, harness.SetupsBudget(1)},
		{harness.RampRuns, harness.SetupBudget},
	}
	for _, c := range cases {
		got := harness.SetupsBudget(c.setups)
		if got != c.budget {
			t.Errorf("a cell running %d setup(s) is allowed %v a setup and the budget says %v", c.setups, got, c.budget)
		}
		whole := time.Duration(max(c.setups, 1))*got + harness.LoopBudget + harness.CellMargin
		if whole > harness.CellBudget {
			t.Errorf("a cell running %d setup(s) at %v, a loop of %v and a margin of %v comes to %v, over the %v cell budget",
				c.setups, got, harness.LoopBudget, harness.CellMargin, whole, harness.CellBudget)
		}
	}
	if harness.SetupAllowance > harness.SetupsBudget(1) || harness.PopulationAllowance > harness.SetupsBudget(1) {
		t.Errorf("the projection charges a setup %v or %v and the most lenient guard allows %v, so it would be charging for a cell that cannot run",
			harness.SetupAllowance, harness.PopulationAllowance, harness.SetupsBudget(1))
	}
}

// TestTheBatchPopulationLeavesWhatSingleWritesLeave holds the equivalence
// [fill] asserts on the engines it populates through the store's atomic batch.
//
// Those engines are populated a batch at a time because a population made one
// write at a time costs the square of a shard's occupancy on them, which is
// past the cell budget by itself. That is a different code path through the
// store from the one every other engine's population takes, and every cell of
// this file measures from the state it leaves, so a batch that left a
// different store from single writes would be a sweep whose rows are not
// comparable across engines. The claim was a sentence in the comment on fill
// and was held by nothing; the layout cells hold the same claim for their own
// path with a test, and this is the equivalent for this one.
//
// It runs at a small key count, because the equivalence is a property of the
// two code paths and not of the size: the batch applies the same update to the
// same shard the single write would, and a count large enough to be slow would
// only be the same comparison at a cost this test has no reason to pay.
func TestTheBatchPopulationLeavesWhatSingleWritesLeave(t *testing.T) {
	const keys = 2_000
	p := harness.Params{Ratio: 10, Write: harness.Overwrite, Keys: keys, KeyLen: 16, ValueLen: 64, Dist: harness.Uniform, HitRate: 100}
	set := p.KeySet()
	value := p.Value()
	absent := harness.MakeKey(keys, p.KeyLen)
	batched := 0
	for _, f := range engines.All() {
		if !f.WriteCopiesShard {
			continue
		}
		t.Run(f.Name, func(t *testing.T) {
			bulk := f.New(keys)
			defer bulk.Close()
			if _, ok := bulk.(bulkSetter); !ok {
				t.Skipf("%s copies a shard on every write and takes no batch, so fill writes it one key at a time and there is no second path to compare", f.Name)
			}
			batched++
			fill(f, bulk, set, value)

			single := f.New(keys)
			defer single.Close()
			for _, k := range set {
				single.Set(k, value)
			}

			if a, b := bulk.Len(), single.Len(); a != b {
				t.Errorf("the batch population left %d entries and single writes left %d", a, b)
			}
			for _, k := range set {
				got, ok := bulk.Get(k)
				want, wantOK := single.Get(k)
				if ok != wantOK {
					t.Fatalf("the batch population %s %s and single writes %s it", presence(ok), k, presence(wantOK))
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("the batch population and single writes left different values under %s", k)
				}
			}
			if _, ok := bulk.Get(absent); ok {
				t.Errorf("the batch population holds %s, which neither path wrote", absent)
			}
		})
	}
	if batched == 0 {
		t.Error("no engine was populated through the batch, so this test compared nothing; fill takes that path for every engine whose single write copies a shard")
	}
}

// presence renders whether a read found an entry, so that the failure above
// reads as a sentence rather than as two booleans.
func presence(found bool) string {
	if found {
		return "holds"
	}
	return "does not hold"
}

// TestTheSweeperRegistrationRestatesTheCellsOwnWait compares the wait the
// sweeper suite's registration charges one execution with the wait the sweeper
// cells actually take.
//
// The registration cannot read the cells, which are in this test package, so
// it restates the deadline, the pass interval and the pass count beside a
// comment saying a change to one without the other would show up. Nothing made
// it show up: the two sets of constants sat in different packages with nothing
// comparing them, and the passes in particular are a literal there and derived
// from the keyspace, the shard count and the budget here. This is the
// comparison, and it lives in this package because this is the side of it the
// registry cannot import.
func TestTheSweeperRegistrationRestatesTheCellsOwnWait(t *testing.T) {
	s := mustSuite(t, "sweeper")
	p := expirySweeperParams("balanced", "", expirySweeperKeys)
	_, window := expirySweeperWindow(p)
	want := p.TTL + window
	found := false
	for _, sh := range s.Shapes {
		if sh.Wait == 0 {
			continue
		}
		found = true
		if sh.Wait != want {
			t.Errorf("the sweeper registration charges %v of waiting an execution and the refresh cell waits %v: the deadline %v and a watch of %v over %d shards at a budget of %d",
				sh.Wait, want, p.TTL, window, p.Shards, p.SweepBudget)
		}
	}
	if !found {
		t.Error("the sweeper registration shapes no cell with a wait, and its refresh cells spend the deadline and the watch on the wall clock")
	}
}

// mustSuite returns a registered suite, failing the test when the name is not
// one, because a test that silently skipped a missing registration would pass
// after the registration it is about was deleted.
func mustSuite(t *testing.T, name string) suites.Suite {
	t.Helper()
	s, ok := suites.Lookup(name)
	if !ok {
		t.Fatalf("no suite is registered as %q", name)
	}
	return s
}
