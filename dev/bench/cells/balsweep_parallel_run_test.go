package cells

import (
	"context"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory"
)

// balsweepPoolBase returns the index of the first fresh key of a cell, above
// the populated keys and the spare range.
func balsweepPoolBase(p harness.Params) int { return 2 * p.Keys }

// balsweepRingBase returns the index of the first ring key of one goroutine
// of the churn row, in the index space [balsweepRingShift] gives it above
// the pool's; TestBalsweepKeyRangesAreDisjoint holds the rings apart from
// the pool, the populated keys, the spare range and each other.
func balsweepRingBase(p harness.Params, slot int) int {
	return balsweepPoolBase(p) + (slot+1)<<balsweepRingShift
}

// balsweepRenderKeys renders the n keys from index base into out, reusing
// its capacity and buf's. Every key is laid out in one buffer, converted to
// one string, and the keys are that string cut at the key length, so a pool
// of hundreds of thousands of keys costs one allocation of their bytes and
// none per key, which is what lets a fresh-key row build its pool inside the
// setup budget. Each key is what [harness.MakeKey] renders for its index,
// and the index has to fit the key length or the render would truncate and
// two keys could collide, so an index that does not fit panics rather than
// renders; TestBalsweepRenderedKeysAreMakeKeys holds both.
func balsweepRenderKeys(p harness.Params, base, n int, out []string, buf []byte) ([]string, []byte) {
	buf = buf[:0]
	for i := range n {
		start := len(buf)
		buf = append(buf, 'k')
		buf = strconv.AppendInt(buf, int64(base+i), 10)
		if len(buf)-start > p.KeyLen {
			panic("balsweep: key index " + strconv.Itoa(base+i) + " does not fit a key of " + strconv.Itoa(p.KeyLen) + " bytes")
		}
		for len(buf)-start < p.KeyLen {
			buf = append(buf, 'x')
		}
	}
	all := string(buf)
	out = out[:0]
	for i := range n {
		out = append(out, all[i*p.KeyLen:(i+1)*p.KeyLen])
	}
	return out, buf
}

// balsweepPoolKeys renders a fresh-key row's pool of n keys.
func balsweepPoolKeys(p harness.Params, n int) []string {
	out, _ := balsweepRenderKeys(p, balsweepPoolBase(p), n, nil, nil)
	return out
}

// balsweepChurnRings renders the churn row's ring for each of n goroutines.
func balsweepChurnRings(p harness.Params, n, ring int) [][]string {
	out := make([][]string, n)
	for g := range out {
		out[g], _ = balsweepRenderKeys(p, balsweepRingBase(p, g), ring, nil, nil)
	}
	return out
}

// balsweepKeyPool is the pool of fresh keys the goroutines of a fresh-key
// row share, claimed a chunk at a time through one counter; [balsweepFreshChunk]
// says why it is shared and why a chunk.
type balsweepKeyPool struct {
	keys []string
	next atomic.Int64
}

// claim takes the next chunk of the pool for one goroutine, and reports
// false when the pool is spent. The chunk is cut at the pool's end, so the
// last claim may be short and none reaches past it.
func (pl *balsweepKeyPool) claim() (lo, hi int, ok bool) {
	hi = int(pl.next.Add(balsweepFreshChunk))
	lo = hi - balsweepFreshChunk
	if lo >= len(pl.keys) {
		return 0, 0, false
	}
	return lo, min(hi, len(pl.keys)), true
}

// balsweepWriter makes one goroutine's writes and keeps the state its write
// class needs: the chunk of the pool it is on for a fresh-key class, and its
// ring for the churn.
//
// It is a type rather than the loop body so that a test can drive each class
// on a real store through a pool's end and a ring's turn, which no smoke pass
// reaches, and hold every write to the class its row claims.
type balsweepWriter struct {
	store  *memory.Balanced
	write  harness.WriteType
	keys   []string
	values [][]byte
	ttl    time.Duration

	// pool is the fresh keys the insert, delete and TTL churn classes draw
	// on, and pos and end the chunk the goroutine has claimed and how far
	// along it the goroutine is.
	pool     *balsweepKeyPool
	pos, end int
	// churn is the churn class's ring and window.
	churn *balsweepChurn

	// writes is how many writes the goroutine made, and starved how many it
	// could not make because the pool was spent, which the cell fails on.
	writes, starved uint64
}

// prepare makes the next write possible, and reports false when it cannot
// be: a fresh-key class claims the next chunk of the pool when its own is
// used up, which is one atomic add and is made outside any sample, and the
// pool answers that it is spent when the loop has outrun the floor it was
// sized on. Every other class needs nothing.
func (w *balsweepWriter) prepare() bool {
	if w.pool == nil || w.pos < w.end {
		return true
	}
	lo, hi, ok := w.pool.claim()
	if !ok {
		return false
	}
	w.pos, w.end = lo, hi
	return true
}

// do makes write number n of the cell's class, on key index k where the
// class draws its key from the goroutine's stream. The caller has called
// prepare and it answered true.
func (w *balsweepWriter) do(ctx context.Context, k int, n uint64) error {
	w.writes++
	v := w.values[n%uint64(len(w.values))]
	switch w.write {
	case harness.Insert:
		key := w.pool.keys[w.pos]
		w.pos++
		return w.store.Set(ctx, key, v)
	case harness.Delete:
		key := w.pool.keys[w.pos]
		w.pos++
		return w.store.Delete(ctx, key)
	case balsweepTTLChurn:
		key := w.pool.keys[w.pos]
		w.pos++
		return w.store.SetTTL(ctx, key, v, w.ttl)
	case harness.Churn:
		return w.churn.do(ctx, w.store)
	default:
		return w.store.Set(ctx, w.keys[k], v)
	}
}

// live returns how many keys the goroutine's churn holds in the store, and
// zero for every other class.
func (w *balsweepWriter) live() int64 {
	if w.churn == nil {
		return 0
	}
	return int64(w.churn.live())
}

// balsweepRunParallel runs one parallel cell.
//
// The goroutines are held to the processor count by setting GOMAXPROCS for
// the duration of the cell, first thing in the setup and restored by a
// cleanup, for the reasons the statistics cell gives; a machine with fewer
// processors than the campaign's cap is refused rather than time-shared.
// Everything before the loop is inside the setup guard, whose budget is per
// setup while the iteration ramp repeats the setup on every step, which is
// why the population is single writes and a pool or a ring is built only for
// a cell that needs one.
//
// The setup builds, for every goroutine slot the cell runs, a stream, a
// writer and two rings, and a goroutine takes its own by the slot it draws as
// it starts, so that the timed region allocates nothing per goroutine: what
// it allocates is the store's, and what a run costs beyond its operations is
// the framework's own start of the goroutines. Each goroutine keeps its own
// counts, so that nothing shared is written on the operation path except by
// the store and, once a chunk, the pool's counter, and they are summed and
// the rings pooled once the goroutines are done. The framework starts one
// goroutine per processor, and a goroutine whose slot is past the count the
// cell runs works none: on the TTL churn row that is the goroutine whose
// processor the sweeper and the clock get, and on any other row it is a
// count the check after the loop fails on. Every read is of a key the cell
// populated and never removes, so every read must hit, and the cell says so
// from the inside; what it checks of the writes depends on the class, and
// [balsweepExpectedEntries] says what.
func balsweepRunParallel(b *testing.B, c balsweepParallel) {
	if n := runtime.NumCPU(); n < balsweepProcessors {
		b.Skipf("the cell needs %d processors and this machine has %d", balsweepProcessors, n)
	}
	ctx := context.Background()
	p := c.params
	workers := c.workers()
	var (
		s          *memory.Balanced
		keys       []string
		values     [][]byte
		pool       *balsweepKeyPool
		writers    []*balsweepWriter
		streams    []balsweepStream
		readTails  []*balsweepTail
		writeTails []*balsweepTail
		before     iqkvs.Stats
		built      int
	)
	harness.Setup(b, func() {
		prev := runtime.GOMAXPROCS(balsweepProcessors)
		b.Cleanup(func() { runtime.GOMAXPROCS(prev) })
		built = runtime.GOMAXPROCS(0)

		cfg := balsweepConfig{
			engine:   c.engine,
			expected: balsweepExpectedFor(c.engine, c.expected()),
			shards:   balsweepShardsFor(c.engine, c.shards),
		}
		if c.oneShard {
			if !balsweepShardsReach(c.engine, c.shards) {
				b.Fatalf("the row pins every key to one shard of %s at %d shards, whose reads and writes do not meet the shard the hasher chooses at that count", c.engine.name, c.shards)
			}
			cfg.hasher = balsweepPinToOneShard(ihash.NewMaphash(), c.shards)
		}
		if c.sweeps() {
			cfg.expiration = memory.ExpirationConfig{ClockResolution: balsweepClockResolution, SweepInterval: c.sweep}
		}
		var err error
		if s, err = balsweepBuild(cfg); err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { balsweepClose(b, s) })

		keys, values = p.KeySet(), p.Values()
		if err := balsweepPopulate(s, keys, values[0]); err != nil {
			b.Fatal(err)
		}
		var rings [][]string
		switch p.Write {
		case harness.Insert, harness.Delete, balsweepTTLChurn:
			if need := balsweepFreshNeeded(b.N); need > c.pool {
				b.Fatalf("a run of %d iterations can claim %d fresh keys and the pool holds %d, sized for a loop of %v at %v an operation; "+
					"run the family at its registered loop or lower the floor", b.N, need, c.pool, c.loop(), balsweepFreshFloor)
			}
			pool = &balsweepKeyPool{keys: balsweepPoolKeys(p, c.pool)}
			if p.Write == harness.Delete {
				if err := balsweepPopulate(s, pool.keys, values[0]); err != nil {
					b.Fatal(err)
				}
			}
		case harness.Churn:
			rings = balsweepChurnRings(p, workers, c.ring)
		default:
			// An overwrite, and the hot key, write the populated keys and
			// need no keys of their own.
		}
		if c.oneShard {
			balsweepCheckOneShard(b, cfg.hasher, c.shards, keys)
		}
		streams = balsweepStreams(p.Dist, p.Keys, workers)
		readTails, writeTails = balsweepTails(workers, balsweepReadSampleEvery), balsweepTails(workers, balsweepWriteSampleEvery)
		writers = c.writers(s, keys, values, pool, rings)
		statsVerify(b, s, keys, values[0])
		before = s.Stats()
	})

	var (
		mu      sync.Mutex
		spawned int
		working int
		reads   uint64
		hits    uint64
		writes  uint64
		starved uint64
		live    int64
		total   int
	)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		mu.Lock()
		mine := spawned
		spawned++
		mu.Unlock()
		if mine >= workers {
			return
		}

		w, stream, rd, wr := writers[mine], streams[mine], readTails[mine], writeTails[mine]
		local := 0
		var r, h uint64
		for i := 0; pb.Next(); i++ {
			k := stream.at(i)
			switch {
			case harness.IsWrite(i, mine, p.Ratio):
				if !w.prepare() {
					w.starved++
					continue
				}
				var err error
				switch {
				case wr.sample():
					t := time.Now()
					err = w.do(ctx, k, w.writes)
					wr.add(int64(time.Since(t)))
				default:
					err = w.do(ctx, k, w.writes)
				}
				if err != nil {
					panic(err)
				}
			default:
				var (
					v     []byte
					found bool
					err   error
				)
				switch {
				case rd.sample():
					t := time.Now()
					v, found, err = s.Get(ctx, keys[k])
					rd.add(int64(time.Since(t)))
				default:
					v, found, err = s.Get(ctx, keys[k])
				}
				if err != nil {
					panic(err)
				}
				if found {
					local += len(v)
					h++
				}
				r++
			}
		}
		mu.Lock()
		working++
		reads += r
		hits += h
		writes += w.writes
		starved += w.starved
		live += w.live()
		total += local
		mu.Unlock()
	})
	b.StopTimer()
	sink = total
	after := s.Stats()
	elapsed := b.Elapsed()
	loop := c.loop()

	if ops := reads + writes; ops > 0 {
		b.ReportMetric(float64(reads)/float64(ops), "reads/op")
		b.ReportMetric(float64(writes)/float64(ops), "writes/op")
	}
	balsweepReportTail(b, "read", readTails, loop)
	balsweepReportTail(b, "write", writeTails, loop)
	if pool != nil {
		b.ReportMetric(float64(writes)/float64(c.pool), "poolused")
	}
	if pool != nil || p.Write == harness.Churn {
		// The store's own count of the markers the deletes left, under a
		// unit that says it is a claim: only some engines count them, and
		// one that does not reports zero whatever its table holds.
		b.ReportMetric(float64(after.Tombstones), "tombstones-claim")
		b.ReportMetric(float64(after.Resizes-before.Resizes), "resizes")
	}
	reclaimed := after.SweepReclaimed - before.SweepReclaimed
	sweeps := after.SweepRuns - before.SweepRuns
	if c.sweeps() {
		b.ReportMetric(float64(reclaimed)/float64(max(writes, 1)), "reclaimed/write")
		b.ReportMetric(float64(sweeps), "sweeps")
		b.ReportMetric(float64(after.ExpiryBacklog), "backlog")
	}

	balsweepCheckProcessors(b, built, spawned, working, workers)
	if pool != nil {
		balsweepCheckPoolOutlasted(b, c, pool, writes, starved)
	}
	balsweepCheckRatio(b, p.Ratio, reads, writes)
	if hits != reads {
		b.Fatalf("every read is of a key the cell populated and never removes, and %d of %d missed", reads-hits, reads)
	}
	if window := balsweepReclaimWindow(c.ttl, c.sweep); c.sweeps() && elapsed >= window && (sweeps == 0 || reclaimed == 0) {
		b.Fatalf("the row is named for TTL churn and the loop ran for %v, longer than the %v window of a deadline of %v, the clock's %v resolution twice over, "+
			"two passes at %v and %v of slack on each of the store's two tickers, yet the store made %d passes and reclaimed %d entries, so nothing churned",
			elapsed, window, c.ttl, balsweepClockResolution, c.sweep, balsweepTickSlack, sweeps, reclaimed)
	}
	balsweepCheckPopulation(b, s, p, c.pool, writes, live)
	statsVerify(b, s, keys, values[0])
	b.ReportMetric(float64(after.Entries), "entries-claim")
}

// writers builds one writer per goroutine slot, in the setup, each holding
// what its class needs: the shared pool for a fresh-key class and its own
// ring for the churn, so that a goroutine takes its writer by its slot and
// the loop allocates none of them.
func (c balsweepParallel) writers(s *memory.Balanced, keys []string, values [][]byte, pool *balsweepKeyPool, rings [][]string) []*balsweepWriter {
	out := make([]*balsweepWriter, c.workers())
	for g := range out {
		w := &balsweepWriter{store: s, write: c.params.Write, keys: keys, values: values, ttl: c.ttl, pool: pool}
		if rings != nil {
			w.churn = &balsweepChurn{ring: rings[g], window: c.window, values: values}
		}
		out[g] = w
	}
	return out
}

// balsweepCheckProcessors asserts, from inside a parallel cell, that the
// processor count the campaign caps every cell at is the count the store was
// built under and the number of goroutines the framework started, and that
// the goroutines that worked were as many as the cell's parallel field says.
//
// The first is what makes the count a fact about the store, since a table
// that sizes something from the runtime's count sizes it from this one; the
// second is what makes it a fact about the load, since the framework starts
// one goroutine per processor and each takes a slot as it starts, whatever
// the ramp then lets it do; and the third is what makes the parallel field a
// fact, because the TTL churn row runs fewer goroutines than it has
// processors and every other row runs one on each, and a goroutine whose
// slot is past the count works none.
func balsweepCheckProcessors(b *testing.B, built, spawned, working, workers int) {
	b.Helper()
	if built != balsweepProcessors {
		b.Fatalf("the cell runs on %d processors and the store was built under %d", balsweepProcessors, built)
	}
	if spawned != balsweepProcessors {
		b.Fatalf("the cell runs on %d processors and the loop started %d goroutines", balsweepProcessors, spawned)
	}
	if working != workers {
		b.Fatalf("the cell is named for %d goroutines and %d worked", workers, working)
	}
}

// balsweepCheckPoolOutlasted asserts, from inside a fresh-key row once its
// loop is over, that the pool outlasted the loop: the writes the goroutines
// counted are no more than the pool holds, the keys they claimed are no more
// than the pool holds, and no goroutine found the pool spent. It is the
// outcome the floor is an argument for, asserted over what the loop did
// rather than argued from what it should cost.
//
// The row asserts it twice, because the two checks fail for different
// reasons. The setup reads the framework's iteration count, which is exactly
// the operations the run will make, and refuses a run that could claim more
// than the pool before it starts; a machine that beats the floor fails there,
// by name, and the failure names the floor and the pool. This check reads
// the counts the loop kept, and a run that passed the setup's check and still
// spent its pool has outrun the arithmetic that check rests on, which is a
// fault in the chunk or the padding and not in the floor, and it says so.
// The pool cannot be lapped whichever fails: a claim past its end is refused
// rather than wrapped, which TestBalsweepFreshPoolOutlastsTheLoop holds, so
// the checks are what turn a refused claim into a failed row rather than a
// row that measured fewer writes than its name says.
func balsweepCheckPoolOutlasted(b *testing.B, c balsweepParallel, pool *balsweepKeyPool, writes, starved uint64) {
	b.Helper()
	claimed := pool.next.Load()
	if starved > 0 || writes > uint64(c.pool) || claimed > int64(c.pool) {
		b.Fatalf("the loop made %d writes, its goroutines reserved %d keys in chunks and %d writes found the pool spent, on a pool of %d fresh keys over %d iterations that the setup's check passed at %v an operation; "+
			"the goroutines reserved more than the arithmetic allows, so the chunk or the padding is wrong",
			writes, claimed, starved, c.pool, b.N, balsweepFreshFloor)
	}
}

// balsweepReclaimWindow returns how long a TTL churn row's loop must have
// run before the row requires that the store reclaimed something, from the
// deadline it writes and the interval its sweeper passes at.
//
// A deadline falls due within the time to live and the clock's rounding of
// it up to the resolution. The store reads the clock coarsely, from a ticker
// of its own at the resolution, so the store sees the deadline as due within
// a resolution more. The sweeper's next pass after that is within an
// interval, and a pass that began just before the clock moved read the old
// time, so the pass after it is the one that is sure to reclaim, which is a
// second interval. And each of the two tickers, the clock's and the
// sweeper's, may land late by [balsweepTickSlack]. The third check of this
// suite found the row waiting a deadline, the rounding and two passes, which
// counted neither the clock's own tick nor any slack, and the store-alone
// test of that window failed now and then on an idle machine.
func balsweepReclaimWindow(ttl, sweep time.Duration) time.Duration {
	return balsweepReclaimWindowLate(ttl, sweep, balsweepTickSlack)
}

// balsweepReclaimWindowLate is [balsweepReclaimWindow] for tickers that each
// land late by late rather than by [balsweepTickSlack]. The row waits the
// window at the slack it grants; the store-alone test waits it at what it
// measured, where that is more; see [balsweepWakeProbe].
func balsweepReclaimWindowLate(ttl, sweep, late time.Duration) time.Duration {
	return ttl + 2*balsweepClockResolution + 2*sweep + 2*late
}

// balsweepCheckRatio asserts, from inside the cell, that the ratio the cell
// delivered is the one its name promises, once it has made enough operations
// for every goroutine to have completed whole periods of it.
func balsweepCheckRatio(b *testing.B, ratio int, reads, writes uint64) {
	b.Helper()
	if reads+writes < balsweepRatioCheckOps {
		return
	}
	if writes == 0 {
		b.Fatalf("the cell claims %d reads per write and executed no write at all over %d operations", ratio, reads)
	}
	got := reads / writes
	if got < uint64(ratio)/2 || got > uint64(ratio)*2 {
		b.Fatalf("the cell claims %d reads per write and executed %d over %d operations", ratio, got, reads+writes)
	}
}

// balsweepExpectedEntries returns the least and the most keys the store may
// hold once a parallel cell's loop is over, given what its writes were: the
// populated keys after overwrites; those plus every insert; those plus the
// pool less every delete; those plus every goroutine's live window after a
// churn; and, after a TTL churn, between the populated keys and those plus
// every write, because how many of the fresh keys have expired depends on
// the clock and a count does not see an expired one.
func balsweepExpectedEntries(p harness.Params, pool int, writes uint64, live int64) (lo, hi int64) {
	base := int64(p.Keys)
	switch p.Write {
	case harness.Insert:
		return base + int64(writes), base + int64(writes)
	case harness.Delete:
		return base + int64(pool) - int64(writes), base + int64(pool) - int64(writes)
	case balsweepTTLChurn:
		return base, base + int64(writes)
	case harness.Churn:
		return base + live, base + live
	default:
		return base, base
	}
}

// balsweepCheckPopulation asserts, from inside the cell, that the store holds
// what the writes the cell is named for should have left, as
// [balsweepExpectedEntries] says: an insert row that had been overwriting, a
// delete row that had been deleting nothing, or a churn that had lost its
// count fails here rather than reporting a fast write under the wrong name.
func balsweepCheckPopulation(b *testing.B, s *memory.Balanced, p harness.Params, pool int, writes uint64, live int64) {
	b.Helper()
	n, err := s.Len(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	lo, hi := balsweepExpectedEntries(p, pool, writes, live)
	if n < lo || n > hi {
		b.Fatalf("the store holds %d keys after %d %s writes over %d populated ones with a pool of %d and %d live churn keys, and should hold between %d and %d; the writes did not do what their name says",
			n, writes, p.Write, p.Keys, pool, live, lo, hi)
	}
}
