package cells

import (
	"context"
	"errors"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/memory"
)

// BenchmarkBalsweepGrowth is growth under load: a fresh store, built for a
// number of keys, filled with that many one at a time while readers on the
// other processors read the same keys, cycle after cycle, per candidate,
// built either for the keys it receives or for a sixteenth of them, except
// on the candidate whose table cannot be presized, which runs once under a
// name that says so.
//
// It is the cell that stands where the resize sweep of criterion 12a
// will go, and it is not that sweep. The strategies live behind a type in
// memory/internal/swisslock that no configuration of the memory package
// reaches, and the development module cannot import that package, so no cell
// here can select one; register_balsweep.go records that as the gap it is.
// What this cell measures is what a resize costs the operations that meet it
// under the growth each engine ships with: the writer's tail is the inserts,
// among them the ones that grew a shard, and the readers' tail is the reads,
// among them the ones that waited on a shard being grown. The row built for
// its keys is the sizing strategy of the four, sizing once from an expected
// capacity, on every engine; the undersized row is each engine's own growth,
// several doublings of every shard inside the loop. The two are read against
// each other, and when the strategy becomes selectable this cell gains the
// axis and these rows are its first two points.
//
// A fresh store per cycle rather than a cleared one, because what a clear
// leaves behind differs by engine: one table restores the size it was built
// for and another starts from its minimum, and a row named for a size has to
// be a store built at it. The store the readers were reading is closed one
// cycle after it was replaced, when no reader can still hold it; a read that
// nonetheless finds its store closed is counted and never sampled.
func BenchmarkBalsweepGrowth(b *testing.B) { balsweepRunCells(b, balsweepGrowthCells()) }

// balsweepGrowth is one growth cell.
type balsweepGrowth struct {
	engine balsweepEngine
	// keys is how many keys a cycle inserts.
	keys int
	// expected is what the store is built for.
	expected int
}

// expectLabel renders the size the store was built for, as
// [balsweepExpectLabel] renders it for every row of the suite that names
// one.
func (g balsweepGrowth) expectLabel() string { return balsweepExpectLabel(g.engine, g.expected) }

// name renders the growth cell's parameters.
func (g balsweepGrowth) name() string {
	return "engine=" + g.engine.name +
		"/keys=" + strconv.Itoa(g.keys) +
		"/klen=" + strconv.Itoa(balsweepKeyLen) +
		"/val=" + strconv.Itoa(balsweepValueLen) +
		"/expect=" + g.expectLabel() +
		"/readers=" + strconv.Itoa(balsweepProcessors-1) +
		"/p=" + strconv.Itoa(balsweepProcessors) +
		balsweepShardSegment(g.engine, balsweepShards, false)
}

// balsweepGrowthSizings returns the two sizes a store is built for, as
// fractions of the keys it receives: all of them, and a sixteenth.
func balsweepGrowthSizings(keys int) []int {
	return []int{keys, max(keys/balsweepGrowthUndersize, 1)}
}

// balsweepGrowthSizingsFor returns the sizes the growth cell builds one
// candidate's store for: both, or one row built for nothing in particular on
// an engine whose table cannot be presized, for the reason [balsweepIgnored]
// gives; the first check of this suite found that engine run at both sizes,
// one state under two names. Zero is the store's default, which on that
// engine is what every size is.
func balsweepGrowthSizingsFor(e balsweepEngine, keys int) []int {
	if balsweepIgnoresExpected(e) {
		return []int{0}
	}
	return balsweepGrowthSizings(keys)
}

// balsweepGrowthCells builds the growth cells.
func balsweepGrowthCells() []balsweepCell {
	engines := balsweepEngines()
	keys := scaleKeys(balsweepGrowthKeys)
	out := make([]balsweepCell, 0, len(engines)*len(balsweepGrowthSizings(keys)))
	for _, e := range engines {
		for _, expected := range balsweepGrowthSizingsFor(e, keys) {
			g := balsweepGrowth{engine: e, keys: keys, expected: expected}
			out = append(out, balsweepCell{name: g.name(), run: func(b *testing.B) { balsweepRunGrowth(b, g) }})
		}
	}
	return out
}

// balsweepReaders is the readers of the growth cell: one goroutine per
// processor the writer does not have, each reading the current store through
// the pointer the writer replaces, with its own stream, its own ring and its
// own counts. The second check of this suite found the readers walking one
// trace a prime stride apart, which is the pattern the file comment says no
// parallel cell here walks.
type balsweepReaders struct {
	stop atomic.Bool
	wg   sync.WaitGroup

	mu     sync.Mutex
	tails  []*balsweepTail
	reads  uint64
	found  uint64
	closed uint64
	total  int
}

// balsweepStartReaders starts n readers over the store at cur, each on its
// own stream and its own ring, both built by the caller before the timer
// starts.
func balsweepStartReaders(n int, cur *atomic.Pointer[memory.Balanced], keys []string, streams []balsweepStream, tails []*balsweepTail) *balsweepReaders {
	r := &balsweepReaders{}
	ctx := context.Background()
	for g := range n {
		taskGroup := &r.wg
		taskGroup.Add(1)
		go func() {
			defer taskGroup.Done()
			tail, stream := tails[g], streams[g]
			var reads, found, closed uint64
			local := 0
			for i := 0; !r.stop.Load(); i++ {
				s := cur.Load()
				key := keys[stream.at(i)]
				var (
					v   []byte
					ok  bool
					err error
				)
				switch {
				case tail.sample():
					t := time.Now()
					v, ok, err = s.Get(ctx, key)
					if err == nil {
						tail.add(int64(time.Since(t)))
					}
				default:
					v, ok, err = s.Get(ctx, key)
				}
				switch {
				case errors.Is(err, iqkvs.ErrClosed):
					closed++
				case err != nil:
					panic(err)
				case ok:
					found++
					local += len(v)
				}
				reads++
			}
			r.mu.Lock()
			r.tails = append(r.tails, tail)
			r.reads += reads
			r.found += found
			r.closed += closed
			r.total += local
			r.mu.Unlock()
		}()
	}
	return r
}

// stopAll ends the readers and waits for them.
func (r *balsweepReaders) stopAll() {
	r.stop.Store(true)
	r.wg.Wait()
}

// balsweepRunGrowth runs one growth cell.
func balsweepRunGrowth(b *testing.B, g balsweepGrowth) {
	if n := runtime.NumCPU(); n < balsweepProcessors {
		b.Skipf("the cell needs %d processors and this machine has %d", balsweepProcessors, n)
	}
	ctx := context.Background()
	kp := harness.Params{Keys: g.keys, KeyLen: balsweepKeyLen, ValueLen: balsweepValueLen}
	var (
		keys    []string
		values  [][]byte
		cur     atomic.Pointer[memory.Balanced]
		readers *balsweepReaders
	)
	build := func() *memory.Balanced {
		s, err := balsweepBuild(balsweepConfig{engine: g.engine, expected: g.expected, shards: balsweepShardsFor(g.engine, balsweepShards)})
		if err != nil {
			b.Fatal(err)
		}
		return s
	}
	harness.Setup(b, func() {
		prev := runtime.GOMAXPROCS(balsweepProcessors)
		b.Cleanup(func() { runtime.GOMAXPROCS(prev) })
		keys, values = kp.KeySet(), kp.Values()
		streams := balsweepStreams(harness.Uniform, g.keys, balsweepProcessors-1)
		cur.Store(build())
		readers = balsweepStartReaders(balsweepProcessors-1, &cur, keys, streams, balsweepTails(balsweepProcessors-1, balsweepReadSampleEvery))
		b.Cleanup(readers.stopAll)
	})

	wr := balsweepNewTail(balsweepWriteSampleEvery)
	var retired []*memory.Balanced
	var resizes uint64
	pos, cycles, inserts := 0, 0, 0
	b.ReportAllocs()
	for b.Loop() {
		if pos == g.keys {
			old := cur.Load()
			resizes += old.Stats().Resizes
			cur.Store(build())
			// The store retired a whole cycle ago is closed now, when every
			// reader that loaded it has long since returned.
			for _, s := range retired {
				balsweepClose(b, s)
			}
			retired = append(retired[:0], old)
			cycles++
			pos = 0
		}
		s := cur.Load()
		var err error
		{

			takeBranch := wr.sample()
			if takeBranch {
				t := time.Now()
				err = s.Set(ctx, keys[pos], values[pos%len(values)])
				wr.add(int64(time.Since(t)))
			}
			if !takeBranch {
				err = s.Set(ctx, keys[pos], values[pos%len(values)])
			}
		}
		if err != nil {
			b.Fatal(err)
		}
		pos++
		inserts++
	}
	b.StopTimer()
	readers.stopAll()
	last := cur.Load()
	b.Cleanup(func() {
		balsweepClose(b, last)
		for _, s := range retired {
			balsweepClose(b, s)
		}
	})
	sink = readers.total

	balsweepReportTail(b, "write", []*balsweepTail{wr}, balsweepLoopOf(balsweepResizeSuite))
	balsweepReportTail(b, "read", readers.tails, balsweepLoopOf(balsweepResizeSuite))
	b.ReportMetric(float64(cycles), "cycles")
	b.ReportMetric(float64(resizes)/float64(max(cycles, 1)), "resizes-claim/cycle")
	b.ReportMetric(float64(readers.reads)/float64(max(inserts, 1)), "reads/write")
	b.ReportMetric(float64(readers.found)/float64(max(readers.reads, 1)), "found/read")
	b.ReportMetric(float64(readers.closed)/float64(max(readers.reads, 1)), "closed/read")

	if got := runtime.GOMAXPROCS(0); got != balsweepProcessors {
		b.Fatalf("the cell is named for %d processors and ran under %d", balsweepProcessors, got)
	}
	n, err := last.Len(ctx)
	if err != nil {
		b.Fatal(err)
	}
	if n != int64(pos) {
		b.Fatalf("the current store holds %d keys and the writer inserted %d into it", n, pos)
	}
	for i := 0; i < pos; i += max(pos/16, 1) {
		v, found, err := last.Get(ctx, keys[i])
		if err != nil {
			b.Fatal(err)
		}
		if err := harness.Verify(values[0], v, found); err != nil {
			b.Fatalf("key %d: %v", i, err)
		}
	}
}
