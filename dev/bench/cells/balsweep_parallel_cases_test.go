package cells

import (
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
)

// balsweepStream is one goroutine's own sequence of key indices, precomputed
// for the reason the harness precomputes its trace, and indexed with a mask
// for the same reason.
type balsweepStream struct {
	idx  []int
	mask int
}

// at returns the key index for step i of the stream.
func (s balsweepStream) at(i int) int { return s.idx[i&s.mask] }

// balsweepStreamSalt is what separates one stream's generator from the next.
// Stream nought is unsalted, so that its sequence is the one the harness's
// own trace of the same distribution begins with, and a cell on one goroutine
// and the first goroutine of a parallel cell walk one sequence; the
// multiplier is the one the splitmix generators use to spread consecutive
// integers across the word, and it is the salt the eviction traces' streams
// use.
func balsweepStreamSalt(stream int) uint64 { return uint64(stream) * 0x9E3779B97F4A7C15 }

// balsweepStreams draws n streams of the distribution over the key space,
// one for each goroutine of a parallel cell, each of [balsweepStreamLen]
// steps.
//
// Each stream is drawn from the generator the harness seeds its trace with,
// salted with the stream's number, and it draws the way the harness draws:
// the same uniform choice, the same Zipf sampler at the same exponent, so
// that the aggregate of the streams has the distribution's locality and
// nothing else, and stream nought is the harness's trace itself for as long
// as the shorter of the two runs; TestBalsweepStreamsAreTheirOwn holds both.
// The hot key is one key, so every stream of it is that key on every step.
// The harness should grow a streams builder for its own traces, as it has
// for the eviction traces, and this asks for one rather than copying the
// harness's trace type, which keeps its fields to itself.
func balsweepStreams(dist harness.Distribution, keys, n int) []balsweepStream {
	out := make([]balsweepStream, n)
	for g := range out {
		idx := make([]int, balsweepStreamLen)
		r := rand.New(rand.NewPCG(harness.Seed^balsweepStreamSalt(g), uint64(keys)))
		switch {
		case dist == balsweepHotKey || keys <= 1:
			// Every step is key nought, which is what a sequential trace
			// over one key is; the slice is already that.
		case dist == harness.Sequential:
			for i := range idx {
				idx[i] = i % keys
			}
		case dist == harness.Zipf:
			z := rand.NewZipf(r, 1.1, 1, uint64(keys-1))
			for i := range idx {
				idx[i] = int(z.Uint64())
			}
		default:
			for i := range idx {
				idx[i] = r.IntN(keys)
			}
		}
		out[g] = balsweepStream{idx: idx, mask: balsweepStreamLen - 1}
	}
	return out
}

// balsweepCell is one sub-benchmark: its name and what it runs. The
// benchmarks build their cells through functions that return these so that
// the tests of name uniqueness and of the registered counts enumerate exactly
// what the benchmarks run.
type balsweepCell struct {
	name string
	run  func(b *testing.B)
}

// balsweepRunCells runs a list of cells under their names.
func balsweepRunCells(b *testing.B, cells []balsweepCell) {
	b.Helper()
	for _, c := range cells {
		b.Run(c.name, c.run)
	}
}

// balsweepParams returns the harness parameters of one parallel cell: the
// headline shape at the suite's ratio and key count, on the campaign's
// processors.
func balsweepParams(engine string, write harness.WriteType, dist harness.Distribution) harness.Params {
	return harness.Params{
		Engine: engine, Ratio: balsweepRatio, Write: write,
		Keys: scaleKeys(balsweepKeys), KeyLen: balsweepKeyLen, ValueLen: balsweepValueLen,
		Dist: dist, HitRate: 100, Parallel: balsweepProcessors,
	}
}

// balsweepParallel is one parallel cell: the engine, the harness parameters,
// and what the suite adds to them.
type balsweepParallel struct {
	engine balsweepEngine
	params harness.Params
	// suite is the suite the cell is registered under, from which it reads
	// the loop it runs at.
	suite string
	// shards is the store's shard count, always passed and always named.
	shards int
	// factor is what shards is a multiple of the processor cap by when the
	// design names that multiple, and zero otherwise.
	factor int
	// oneShard pins every key to one shard.
	oneShard bool
	// pool is how many fresh keys the insert, delete and TTL churn rows draw
	// on, and zero on every other row.
	pool int
	// ttl and sweep are the TTL churn row's deadline and pass interval, and
	// zero on every other row.
	ttl, sweep time.Duration
	// ring and window are the churn row's ring and live window per
	// goroutine, and zero on every other row.
	ring, window int
}

// sweeps reports whether the cell sets deadlines the store's sweeper reclaims
// while the loop runs, which is what decides whether a shard count that
// partitions the sweeper alone is a count the row met.
func (c balsweepParallel) sweeps() bool { return c.ttl > 0 }

// loop returns the loop the cell's suite registers, which its pool is sized
// to and its tails are asserted against.
func (c balsweepParallel) loop() time.Duration { return balsweepLoopOf(c.suite) }

// workers returns how many goroutines the cell runs, which is what its name
// says under the harness's parallel field: one on every processor, except on
// the TTL churn row, which leaves one processor to the store's sweeper and
// its clock for the reason [balsweepTTLWorkers] gives.
func (c balsweepParallel) workers() int { return c.params.Parallel }

// expected returns the size the cell's store is built for: the populated
// keys, and on the delete row the pool as well, because that row's store
// holds the pool from the start where every other row's holds the populated
// keys alone when its loop begins.
func (c balsweepParallel) expected() int {
	if c.params.Write == harness.Delete {
		return c.params.Keys + c.pool
	}
	return c.params.Keys
}

// name renders the cell's parameters in the harness's style with the suite's
// additions after them, each named only when it applies, so that a row says
// what its store ran at and nothing it did not. The shard count is the
// statement [balsweepShardSegment] renders of it and the expected size the
// label [balsweepExpectLabel] gives, so that a row on a table a field does
// not reach says so rather than naming a value, and a row on the table the
// count reaches through its stripes says what the count sized; the pool, the
// deadline and the ring say what the store holds beyond the populated keys,
// because the rows that carry them are the rows whose store is not the
// populated keys alone.
func (c balsweepParallel) name() string {
	s := c.params.Name() + balsweepShardSegment(c.engine, c.shards, c.sweeps()) +
		"/expect=" + balsweepExpectLabel(c.engine, c.expected())
	if c.factor > 0 {
		s += "/xprocs=" + strconv.Itoa(c.factor)
	}
	if c.oneShard {
		s += "/hash=" + balsweepOneShard
	}
	if c.pool > 0 {
		s += "/pool=" + balsweepCompact(c.pool)
	}
	if c.ttl > 0 {
		s += "/ttl=" + c.ttl.String() + "/sweep=" + c.sweep.String()
	}
	if c.ring > 0 {
		s += "/ring=" + strconv.Itoa(c.ring) + "/window=" + strconv.Itoa(c.window)
	}
	return s
}

// balsweepCompact renders a round number the way the harness renders a key
// count in a name, as a mantissa and a power of ten, so that a pool of three
// hundred thousand keys reads beside a key count of ten thousand in the same
// notation. The harness keeps its renderer to itself, and this asks for it
// rather than reading the count back out of a rendered name.
func balsweepCompact(n int) string {
	if n <= 0 {
		return strconv.Itoa(n)
	}
	zeroes := 0
	for m := n; m%10 == 0; m /= 10 {
		zeroes++
	}
	if zeroes < 3 {
		return strconv.Itoa(n)
	}
	mantissa := n
	for range zeroes {
		mantissa /= 10
	}
	if mantissa == 1 {
		return "1e" + strconv.Itoa(zeroes)
	}
	return strconv.Itoa(mantissa) + "e" + strconv.Itoa(zeroes)
}

// cell returns the cell that runs this configuration.
func (c balsweepParallel) cell() balsweepCell {
	return balsweepCell{name: c.name(), run: func(b *testing.B) { balsweepRunParallel(b, c) }}
}

// balsweepCellsOf returns the cells that run a family's configurations, in
// the family's order. The families build configurations rather than cells so
// that the tests of what a row names can read the configuration behind each
// name.
func balsweepCellsOf(configs []balsweepParallel) []balsweepCell {
	out := make([]balsweepCell, 0, len(configs))
	for _, c := range configs {
		out = append(out, c.cell())
	}
	return out
}

// balsweepParallelConfigs returns every parallel configuration the suite
// runs, family by family in the order the benchmarks are declared, for the
// tests that hold each row's name to what it builds.
func balsweepParallelConfigs() []balsweepParallel {
	families := [][]balsweepParallel{
		balsweepShardConfigs(), balsweepContentionConfigs(), balsweepWriteTailConfigs(),
		balsweepFreshConfigs(), balsweepTTLConfigs(),
	}
	n := 0
	for _, f := range families {
		n += len(f)
	}
	out := make([]balsweepParallel, 0, n)
	for _, f := range families {
		out = append(out, f...)
	}
	return out
}

// BenchmarkBalsweepShards is B-BAL-09: the Balanced candidates at every shard
// count the design names, at ten reads per write on the campaign's
// processors, with the write tail beside the mean (criterion 24).
//
// The count is what a caller sets, and the design asks for it a second
// way, as the processor count times a factor, because that is what decides
// how often two of the processors meet in one shard and it is what somebody
// with a different machine needs to read the sweep by. At the campaign's cap
// the two lists coincide, so each cell names its count and, where the count
// is the cap times one of the factors, the factor too.
//
// Every candidate the count reaches at every count is swept over the whole
// list. The candidate whose table drops the count runs once, under the label
// that says so, for the reason [balsweepIgnored] gives. The candidate whose
// table hands the count to its sweeper alone up to a bound runs once at the
// default count, which is at or below the bound, under the label
// [balsweepSweeperOnly] gives, and then at each count of the list above the
// bound, where the count sizes the table's accounting stripes and the row
// says so under [balsweepStripes]: the second check of this suite found that
// candidate swept over eight counts with every row the same table, and the
// fourth found it run once where its counts above the bound each build
// a table of their own.
//
// The row at the default count on every candidate is also the overwrite row
// of the write tail by class: it is the uniform overwrite at the default
// count with the write tail beside the mean, which is what that family's
// overwrite row was, and the fifth round cut the copy that family ran under
// a second name to pay for the rows above the bound.
func BenchmarkBalsweepShards(b *testing.B) { balsweepRunCells(b, balsweepShardCells()) }

// balsweepShardCountsFor returns the counts the sweep runs one candidate at:
// the whole list on a candidate the count reaches at every count; one row on
// a candidate the count never reaches; and, on the candidate the count
// reaches above a bound alone, one row at or below the bound and every count
// of the list above it. The one row is built at the file's default count so
// that it is the store every other row of that engine is, and it carries the
// label and no count; TestBalsweepStripeRowsAreTheCountsAboveTheBound holds
// the third case to the bound.
func balsweepShardCountsFor(e balsweepEngine) []int {
	switch {
	case balsweepIgnoresShards(e), balsweepIgnoresExpected(e):
		return []int{balsweepShards}
	case balsweepSweeperOnlyShards(e):
		out := []int{balsweepShards}
		for _, n := range balsweepShardCounts() {
			if balsweepStripesSized(e, n) {
				out = append(out, n)
			}
		}
		return out
	}
	return balsweepShardCounts()
}

// balsweepShardCells builds the shard sweep.
func balsweepShardCells() []balsweepCell { return balsweepCellsOf(balsweepShardConfigs()) }

// balsweepShardConfigs returns the shard sweep's configurations.
func balsweepShardConfigs() []balsweepParallel {
	engines, counts := balsweepEngines(), balsweepShardCounts()
	out := make([]balsweepParallel, 0, len(engines)*len(counts))
	for _, e := range engines {
		for _, shards := range balsweepShardCountsFor(e) {
			c := balsweepParallel{
				engine: e,
				params: balsweepParams(e.name, harness.Overwrite, harness.Uniform),
				suite:  balsweepShardSuite,
				shards: shards,
			}
			if balsweepShardsReach(e, shards) {
				c.factor = balsweepFactorOf(shards)
			}
			out = append(out, c)
		}
	}
	return out
}

// BenchmarkBalsweepContention is the contention family the balanced engine selection's criterion
// weights: every key in one shard, a Zipf key set, and every operation on one
// key, each at ten reads per write on the campaign's processors.
//
// The one-shard cell is the same workload as the shard sweep's cell at the
// default count with the hasher replaced, so its row reads directly against
// that row: the difference between the two is what a store pays when its
// shards stop being independent. The Zipf and hot key cells read against the
// same row on the other axis, locality: the Zipf row is what a store pays
// when a few keys take most of the traffic, which is the shape of production
// traffic and the row the design's mixes over the three distributions
// ask for at this ratio, and the hot key row is what it pays when the
// contention is on one entry rather than one shard, which for a read that
// retries against a writer in flight is where the retries can stop
// terminating.
//
// The one-shard row exists only on a candidate whose reads and writes meet
// the shard the configured hasher chooses, for the reason
// [balsweepShardsReach] gives.
func BenchmarkBalsweepContention(b *testing.B) { balsweepRunCells(b, balsweepContentionCells()) }

// balsweepSkewedDistributions returns the distributions the contention family
// runs every candidate under, in order of increasing concentration: Zipf, and
// the single hot key.
func balsweepSkewedDistributions() []harness.Distribution {
	return []harness.Distribution{harness.Zipf, balsweepHotKey}
}

// balsweepContentionCells builds the contention cells.
func balsweepContentionCells() []balsweepCell { return balsweepCellsOf(balsweepContentionConfigs()) }

// balsweepContentionConfigs returns the contention family's configurations:
// the one-shard row for every candidate whose shard the configured hasher
// chooses, then each skewed distribution's row for every candidate.
func balsweepContentionConfigs() []balsweepParallel {
	pinned, all := balsweepShardReachingEngines(), balsweepEngines()
	out := make([]balsweepParallel, 0, len(pinned)+len(balsweepSkewedDistributions())*len(all))
	for _, e := range pinned {
		out = append(out, balsweepParallel{
			engine:   e,
			params:   balsweepParams(e.name, harness.Overwrite, harness.Uniform),
			suite:    balsweepTailSuite,
			shards:   balsweepShards,
			oneShard: true,
		})
	}
	for _, dist := range balsweepSkewedDistributions() {
		for _, e := range all {
			out = append(out, balsweepParallel{
				engine: e,
				params: balsweepParams(e.name, harness.Overwrite, dist),
				suite:  balsweepTailSuite,
				shards: balsweepShards,
			})
		}
	}
	return out
}

// balsweepWriteTypes returns the write classes the write tail cell runs at
// the campaign's bench time: the churn through a ring per goroutine, which
// is the one class whose store stays the size it was populated at that no
// other family of the suite runs. The overwrite of a populated key is the
// other such class, and its row is the shard sweep's row at the default
// count on every candidate, for the reason BenchmarkBalsweepShards gives.
func balsweepWriteTypes() []harness.WriteType {
	return []harness.WriteType{harness.Churn}
}

// balsweepFreshWrites returns the write classes the fresh-key cell runs at
// its own suite's shorter loop, in the harness's order: the two whose every
// write is of a key the store has not held in this loop, or holds and will
// not again. The TTL churn, whose writes are of the first kind under a
// deadline, is BenchmarkBalsweepTTLChurn's, for the reason it gives.
func balsweepFreshWrites() []harness.WriteType {
	return []harness.WriteType{harness.Insert, harness.Delete}
}

// BenchmarkBalsweepWriteTail is the write tail by write type on a store of
// the populated keys, per candidate: a churn, at ten reads per write on the
// campaign's processors, with the p99 and p99.9 of the named write beside
// its mean. The overwrite, which is the other class that leaves the store
// the size it was populated at, is the shard sweep's row at the default
// count, which is that class at that count with the same tail beside it;
// the fifth round cut the copy this family ran, which was that row under a
// second name, to pay for the sweep's rows above the stripe bound.
//
// A mixed cell reports the average of writes that cost different things, and
// an engine can be excellent at overwriting and poor at inserting because only
// one of them disturbs the structure. Each row here samples the write it is
// named for and nothing else. The churn row's every write changes the set of
// keys: each goroutine keeps
// a window of live keys of its own on a ring, an insert is of the next ring
// key, which the store does not hold, and a delete of the oldest live one,
// which it does, so the store stays the populated keys plus the windows and
// the row names the ring and the window; the second check of this suite
// found the first draft's churn setting and deleting a random spare key, so
// that a set of a key already present was an overwrite and a delete of one
// absent was nothing. The insert, delete and TTL churn rows are
// BenchmarkBalsweepFreshTail's, because their store cannot stay the size it
// was populated at and their loop has to be sized to a pool.
func BenchmarkBalsweepWriteTail(b *testing.B) { balsweepRunCells(b, balsweepWriteTailCells()) }

// balsweepWriteTailCells builds the write tail cells.
func balsweepWriteTailCells() []balsweepCell { return balsweepCellsOf(balsweepWriteTailConfigs()) }

// balsweepWriteTailConfigs returns the write tail family's configurations.
func balsweepWriteTailConfigs() []balsweepParallel {
	engines, writes := balsweepEngines(), balsweepWriteTypes()
	out := make([]balsweepParallel, 0, len(engines)*len(writes))
	for _, e := range engines {
		for _, w := range writes {
			c := balsweepParallel{
				engine: e,
				params: balsweepParams(e.name, w, harness.Uniform),
				suite:  balsweepTailSuite,
				shards: balsweepShards,
			}
			if w == harness.Churn {
				c.ring, c.window = balsweepChurnRing, balsweepChurnWindow
			}
			out = append(out, c)
		}
	}
	return out
}

// BenchmarkBalsweepFreshTail is the write tail of the classes whose every
// write puts a key in or takes one out and sets no deadline, per candidate:
// an insert and a delete, each at ten reads per write on the campaign's
// processors, with the p99 and p99.9 of the named write beside its mean, on
// a store that holds the populated keys and a named pool of fresh keys.
//
// A first insert has to be of a key the store has never held and a delete
// of one it holds, so each write of these classes consumes a key from a
// finite supply and none can be repeated, which is why no store of a fixed
// size can carry them for a loop. The second draft turned a private range
// over inside the timed region, so that every lap of named writes was
// matched by a lap of the other class, the store did two writes for every
// ten reads while the name said one, and the read tail was taken while other
// goroutines burst writes the row did not name. Now every write is drawn
// from a pool of fresh keys that no goroutine ever turns: the pool is sized
// by [balsweepPoolFor] to outlast the loop the row's suite registers, and
// that it did is asserted rather than argued, by the setup against the
// framework's iteration count before the loop starts, by the pool on every
// claim inside it, and by [balsweepCheckPoolOutlasted] over the loop's own
// counts once it is over. The insert row's store is
// built for the populated keys, as every row's is that holds them alone when
// its loop begins, and grows by the inserts, so that an insert meets whatever
// growth a store built for its contents undergoes, and the row reports the
// resizes the loop met; the delete row's store is built for and holds the
// populated keys and the whole pool, and shrinks by the deletes, and its
// name says what it was built for where the insert row's says what its was.
// Every row reports what the store held when the loop ended and what
// fraction of the pool the loop used, so that the margin the floor leaves is
// visible in the row.
func BenchmarkBalsweepFreshTail(b *testing.B) { balsweepRunCells(b, balsweepFreshCells()) }

// BenchmarkBalsweepTTLChurn is the TTL churn the balanced engine selection's criterion weights,
// per candidate: a deadline written on every fresh key from a named pool,
// under the store's sweeper passing at a named interval, at ten reads per
// write on one goroutine fewer than the campaign's processors, with the p99
// and p99.9 of the deadline write beside its mean.
//
// The store holds the populated keys and the fresh keys whose deadline has
// not yet fallen due, the rest having expired and been reclaimed by the
// sweeper while the loop ran, which is the churn the decision names; the row
// checks from the inside that reclamation happened once the loop has run for
// the window [balsweepReclaimWindow] gives, and reports what fraction of the
// writes were reclaimed, how many passes the sweeper made and the backlog it
// left. It is a family of its own, in a suite of its own, for two reasons
// the fresh-key family does not share. Its goroutines are one fewer than the
// processors, so that the sweeper and the store's clock have a processor to
// fire on, for the reason [balsweepTTLWorkers] gives. And its loop is longer
// than the fresh-key family's, because the window the row waits before it
// requires reclamation has to fall inside the loop with room for the churn
// to run after it, and the fresh-key family's loop is sized to a pool the
// delete row's setup has to populate, which this row's setup does not;
// register_balsweep.go sizes both loops and says why each is what it is.
func BenchmarkBalsweepTTLChurn(b *testing.B) { balsweepRunCells(b, balsweepTTLCells()) }

// balsweepLoopOf returns the loop a suite of the suite is registered to run
// for, read from the registry so that a registration and what the cells
// size or assert against it cannot be changed apart. A suite that is not
// registered is a bug the count test catches first, and this panics naming
// it rather than answering with a loop of nothing.
func balsweepLoopOf(suite string) time.Duration {
	s, ok := suites.Lookup(suite)
	if !ok {
		panic("balsweep: no suite is registered as " + suite)
	}
	return s.BenchTime
}

// balsweepFreshNeeded returns how many keys of the pool a run of n
// iterations can claim: a write for every period of the ratio, one more per
// goroutine for the period each is in when the run ends, and the keys each
// goroutine's last chunk may leave unclaimed, the goroutines counted as one
// per processor, which is the most any row runs.
func balsweepFreshNeeded(n int) int {
	return n/(balsweepRatio+1) + balsweepProcessors + balsweepProcessors*(balsweepFreshChunk-1)
}

// balsweepPoolFor returns how many fresh keys a row that draws every write
// from a pool builds when it runs for the loop: a key for every write the
// largest run of that loop could make at [balsweepFreshFloor] an operation,
// padded and rounded.
//
// The framework predicts each run of the ramp from the one before it, as a
// fifth more iterations than the previous run's rate says the loop needs,
// and no run's rate is below the floor by the floor's definition, so no run
// is more than a fifth over the loop divided by the floor; the run before
// the last is shorter still, and each run's setup builds the pool afresh.
// That is the arithmetic, and TestBalsweepFreshPoolOutlastsTheLoop holds the
// pool to it at each registered loop. Under the smoke flag the pool is
// scaled down the way every key count here is, because the smoke pass makes
// one iteration, and it is kept large enough for every goroutine to claim a
// chunk.
func balsweepPoolFor(loop time.Duration) int {
	runs := int64(loop) * 6 / 5 / int64(balsweepFreshFloor)
	needed := balsweepFreshNeeded(int(runs))
	pool := (needed + balsweepFreshPoolRound - 1) / balsweepFreshPoolRound * balsweepFreshPoolRound
	if testing.Short() {
		return max(scaleKeys(pool), 2*balsweepProcessors*balsweepFreshChunk)
	}
	return pool
}

// balsweepPoolSuites returns the suites whose rows draw on a pool, so that a
// test of the pools walks one list.
func balsweepPoolSuites() []string { return []string{balsweepFreshSuite, balsweepTTLSuite} }

// balsweepLargestPool returns the largest pool any row builds, which is what
// the tests of the key ranges and of the key length hold apart and hold to
// the length.
func balsweepLargestPool() int {
	largest := 0
	for _, suite := range balsweepPoolSuites() {
		largest = max(largest, balsweepPoolFor(balsweepLoopOf(suite)))
	}
	return largest
}

// balsweepFreshCells builds the fresh-key cells.
func balsweepFreshCells() []balsweepCell { return balsweepCellsOf(balsweepFreshConfigs()) }

// balsweepFreshConfigs returns the fresh-key family's configurations, each
// with the pool its suite's loop needs.
func balsweepFreshConfigs() []balsweepParallel {
	engines, writes := balsweepEngines(), balsweepFreshWrites()
	pool := balsweepPoolFor(balsweepLoopOf(balsweepFreshSuite))
	out := make([]balsweepParallel, 0, len(engines)*len(writes))
	for _, e := range engines {
		for _, w := range writes {
			out = append(out, balsweepParallel{
				engine: e,
				params: balsweepParams(e.name, w, harness.Uniform),
				suite:  balsweepFreshSuite,
				shards: balsweepShards,
				pool:   pool,
			})
		}
	}
	return out
}

// balsweepTTLCells builds the TTL churn cells.
func balsweepTTLCells() []balsweepCell { return balsweepCellsOf(balsweepTTLConfigs()) }

// balsweepTTLConfigs returns the TTL churn family's configurations: one row
// per candidate, on [balsweepTTLWorkers] goroutines, with the pool its
// suite's loop needs and the deadline and interval the file names.
func balsweepTTLConfigs() []balsweepParallel {
	engines := balsweepEngines()
	pool := balsweepPoolFor(balsweepLoopOf(balsweepTTLSuite))
	out := make([]balsweepParallel, 0, len(engines))
	for _, e := range engines {
		p := balsweepParams(e.name, balsweepTTLChurn, harness.Uniform)
		p.Parallel = balsweepTTLWorkers
		out = append(out, balsweepParallel{
			engine: e,
			params: p,
			suite:  balsweepTTLSuite,
			shards: balsweepShards,
			pool:   pool,
			ttl:    balsweepTTL,
			sweep:  balsweepSweepInterval,
		})
	}
	return out
}
