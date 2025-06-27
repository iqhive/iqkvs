package cells

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/generic"
	"iter"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// batchKeyLen and batchValueLen are the key and value lengths every cell here
// uses, which are the headline shape's, so that a row here lines up with the
// same engine's row in the ratio sweeps in everything but what the cell varies.
const (
	batchKeyLen   = 16
	batchValueLen = 64
)

// batchSmallKeys is the key count of the small store, and of the store the
// coalescing and context cells run on. It is the smaller of the two counts the
// ratio sweeps run and the count every other component suite runs, so every
// row here has a neighbour there.
const batchSmallKeys = 10_000

// batchSmallShards is the shard count the small store is built with, which is
// the value a caller who configures nothing gets today, restated here because
// the memory package does not export it. It is passed rather than left to the
// default so that the name says what the store ran at whatever the default
// becomes.
const batchSmallShards = 64

// batchLargeKeys is the key count of the large store the batched read runs at.
const batchLargeKeys = 100_000

// batchLargeShards is the shard count the large store is built with.
//
// It is the count the population test holds inside the setup budget at the
// large key count, and the default count is what it does not try. A single
// write on a copy-on-write engine clones the shard it lands in, which is one
// map allocation and a copy of the shard's entries, so a population of K keys
// one write at a time costs K allocations and about K squared over twice the
// shard count in entry copies. The allocations grow with the key count and
// the copies with its square, and the shard count is the one term of the
// copies a configuration can raise, so raising it with the key count is what
// keeps the copy behind each write from growing with the store. That is the
// shape of the cost and not a measurement of it: nothing here times the
// default count at this key count, and no comment says what it would take;
// what the raised count takes is what TestBatchPopulationFitsTheSetupBudget
// holds to the guard. The memory package's own measurement of this decision
// raises its shard count for the same reason. It is a second axis beside the
// key count, the name carries it, and the registration says what a reader
// should make of it.
const batchLargeShards = 8192

// batchTraceLen is how many probe positions the batched read precomputes, and
// every batch size the cell sweeps divides it, which TestBatchSizesDivideTheTrace
// holds, so that a batch is a window into the probe and never straddles its
// end. It is a power of two because the harness rounds a trace up to one, and
// it is longer than the large store, so the keys the timed loop reads are
// drawn from the whole store and not from a resident subset of it: on the
// small store the probe covers the store many times over before it repeats,
// and on the large one a uniform draw of this length touches most of the
// store before the probe wraps, which is what keeps the reads from settling
// into cache. That a wrap is nearer on the large store than the small is a
// difference in how often a key repeats and not in which keys are read.
const batchTraceLen = 1 << 17

// batchQueueDepth is the depth of the managed writer's queue in every cell that
// has one. It sits between the two burst sizes the sweep runs: the smaller
// burst is absorbed whole and the caller never waits, and the larger, on a
// burst of distinct keys, fills the queue and makes the caller wait on the
// drain, which are the two things a bursty writer can meet. On a burst that
// rewrites one key with the merge on, the queue never fills whatever the
// burst's length, because a repeated key replaces its waiting entry and claims
// no place; that row shows the merge and not the depth, and its applied count
// says so.
const batchQueueDepth = 256

// batchSampleStep is the stride of the verification sample: one key in every
// sixteenth of the key set, as the ratio cells' verify samples.
const batchSampleStep = 16

// batchStore is what the cells drive: the reads and writes every store has,
// the batched read the first cell times, the counters that say how many writes
// reached the store, the read that copies no value, and the flush that drains
// a managed writer. Both shipped front ends have all of it, and a store that
// lost any of it would fail to build here rather than be measured without it.
type batchStore interface {
	iqkvs.ManagedStore
	iqkvs.BatchReader
	iqkvs.Statser
	iqkvs.Exister
	iqkvs.Flusher
}

// batchEngine is one front end the cells run: the name its rows carry, which
// is the name the sweeps use for the same store, how to build it from a
// configuration together with the managed writer the configuration asked for,
// and whether every write it applies is a publication of the shard the write
// lands in. The read-mostly front end's table clones and publishes a shard per
// write and counts each, and the balanced front end's writes in place and
// counts nothing, which is the difference between the two ends of what a table
// can do to a write; TestBatchEnginesPublishAsTheyClaim holds the flag to the
// table's own counter.
type batchEngine struct {
	name      string
	publishes bool
	new       func(cfg memory.Config) (batchStore, *memory.Writer)
}

// batchEngines returns the two shipped front ends, in a fixed order.
//
// The writer is returned beside the store because it is reached through a
// method of the concrete type and not through any interface, and the
// coalescing cell needs it; the other cells ignore it, and on a configuration
// with no queue it is a pass-through that starts nothing.
func batchEngines() []batchEngine {
	return []batchEngine{
		{name: "readmostly", publishes: true, new: func(cfg memory.Config) (batchStore, *memory.Writer) {
			s := memory.NewReadMostly(cfg)
			return s, s.Writer()
		}},
		{name: "balanced", new: func(cfg memory.Config) (batchStore, *memory.Writer) {
			s := memory.NewBalanced(cfg)
			return s, s.Writer()
		}},
	}
}

// batchEngineNamed returns the engine a cell was enumerated for. A name the
// list does not carry fails the cell, because a cell run against a store its
// name does not describe would sit in the table as that store's row.
func batchEngineNamed(tb testing.TB, name string) batchEngine {
	tb.Helper()
	for _, e := range batchEngines() {
		if e.name == name {
			return e
		}
	}
	tb.Fatalf("no front end is called %q", name)
	return batchEngine{}
}

// batchShape is the store a cell runs on: the front end, the key count and the
// shard count. It is the prefix of every cell name here.
type batchShape struct {
	Engine string
	Keys   int
	Shards int
}

// prefix renders the shape through the harness's own store-shape renderer, so
// that the key count is written the way every other cell writes it and the
// shard count appears exactly when it is set.
func (s batchShape) prefix() string {
	return harness.ExpiryParams{
		Engine: s.Engine, Keys: s.Keys, KeyLen: batchKeyLen, ValueLen: batchValueLen, Shards: s.Shards,
	}.Name()
}

// config returns the configuration the shape sets on a store, which is the
// size and the shard count and nothing else, so that the only thing varying
// between two rows of one cell is what the cell varies.
func (s batchShape) config() memory.Config {
	return memory.Config{ExpectedEntries: s.Keys, Shards: s.Shards}
}

// keySet builds the shape's keys from the harness's generator, so that a key
// here is the same key everywhere else.
func (s batchShape) keySet() []string {
	return harness.Params{Keys: s.Keys, KeyLen: batchKeyLen}.KeySet()
}

// batchValues returns the ring of distinct values the cells write; see
// [harness.Params.Values] for why a ring and not one value.
func batchValues() [][]byte {
	return harness.Params{ValueLen: batchValueLen}.Values()
}

// batchOnOff renders a boolean axis the way the harness renders one.
func batchOnOff(on bool) string {
	if on {
		return "on"
	}
	return "off"
}

// batchPopulate writes every key with the value, one write at a time, which is
// the way a caller writes and leaves the store in the state a caller's writes
// leave; it is the one of the store's ways in that the population test holds
// to the budget, and the file comment names the others. It returns the first
// refusal rather than failing, so that a test can drive it without a benchmark
// to fail.
func batchPopulate(s iqkvs.Writer, keys []string, value []byte) error {
	ctx := context.Background()
	for _, k := range keys {
		if err := s.Set(ctx, k, value); err != nil {
			return err
		}
	}
	return nil
}

// batchVerify samples the store, reading one key in every sixteenth through the
// plain read on a background context, and holds each to the value length.
//
// It runs before and after every timed region, so that a cell against a store
// that answers wrongly, or one whose arm has been optimised into doing no
// work, fails here rather than producing a remarkable number. The length and
// not the contents, because the writes cycle through a ring of distinct values
// and which one a key last received depends on the interleaving.
func batchVerify(tb testing.TB, s batchStore, keys []string, value []byte) {
	tb.Helper()
	ctx := context.Background()
	for i := 0; i < len(keys); i += max(len(keys)/batchSampleStep, 1) {
		v, found, err := s.Get(ctx, keys[i])
		if err != nil {
			tb.Fatalf("key %d: %v", i, err)
		}
		if err := harness.Verify(value, v, found); err != nil {
			tb.Fatalf("key %d: %v", i, err)
		}
	}
}

// batchCloser closes the store a cell built, if it built one.
//
// It is deferred before the guard runs rather than after, because the guard
// ends the cell from inside its closure when the setup is over budget, and a
// store built inside the closure would otherwise be left with its goroutines
// running for the rest of the process.
func batchCloser(s *batchStore) func() {
	return func() {
		if *s != nil {
			_ = (*s).Close()
		}
	}
}

// --- the batched read, B-MEM-10 ---------------------------------------------

// The two arms of the batched read.
//
// The getmany arm is the store's own batched read, which hashes every key of a
// window, then probes every key, then builds every result, so that a probe
// that misses the cache is still outstanding while the next is issued. The
// loop arm is a loop of the store's single read, which hashes, probes, copies
// and returns one key before it asks for the next, so each miss is waited on
// before the following one is issued. Both go through the public surface, both
// check the context, once per call on the first and once per key on the
// second, and both produce the same results, which TestBatchArmsAgree holds;
// the loop arm appends into the same result slice so that the two differ in
// the read path and in nothing else, and each row's allocation column says
// what its arm copied.
//
// The memory package keeps a third arm, a fused variant that hashes and probes
// in one loop and builds its results in a pass of their own, which attributes
// the phased read's effect to one of its two splits. It is an unexported method
// of the store's test file and reaches no public surface, so nothing outside
// that package can run it and it is not an arm here; the registration records
// the gap.
const (
	batchArmGetMany = "getmany"
	batchArmLoop    = "loop"
)

// batchArms returns the arms in the order a table should show them.
func batchArms() []string { return []string{batchArmGetMany, batchArmLoop} }

// batchSizes returns the batch lengths the read cell sweeps, which are the
// five the design's B-MEM-10 line names.
//
// One key is the call that carries the whole apparatus and overlaps nothing,
// which the store's own documentation names as the shape the batch has
// everything to lose on. Eight is a part of the window the three phases work,
// where a caller reading a handful of keys sits and where fewer probes are in
// flight than the window holds. Sixty-four is the batch the batch result shape's criterion
// names and is two full windows, so every probe of each window is in flight
// together and the call's own cost is spread over two of them. Two hundred and
// fifty-six is several windows, which is what a caller reading a page of keys
// hands the store. A thousand and twenty-four is the largest the design
// names, and it is a different regime again: the results one call builds are
// themselves more than a core's first-level cache holds, so the build phase
// contends with the probe phase for the cache that the phased read exists to
// use well. The window itself is not a point of the sweep, because the phases
// run the same per window whatever the count of windows, so the one-window
// call sits between the eight and the sixty-four in everything but how far
// the call's own cost is spread.
func batchSizes() []int { return []int{1, 8, 64, 256, 1024} }

// batchHitRates returns the hit rates the read cell sweeps: every key present,
// every other key absent, and every key absent. A miss and a hit take
// different paths through a table, so a batch of each is measured on its own,
// and a batch of misses is what a cache that is not warm hands the store.
func batchHitRates() []int { return []int{100, 50, 0} }

// batchStoreSizes returns the two store sizes the read cell sweeps, small
// first, each with the shard count it is built at.
func batchStoreSizes() []batchShape {
	return []batchShape{
		{Keys: scaleKeys(batchSmallKeys), Shards: batchSmallShards},
		{Keys: scaleKeys(batchLargeKeys), Shards: batchLargeShards},
	}
}

// batchHits reports whether probe position i of a cell named for the given hit
// rate reads a key that is present.
//
// The rule spreads the misses evenly rather than grouping them: a position is
// a hit when the count of hits owed by that position has grown, so a cell at
// fifty per cent alternates and a window of any length holds its share of
// misses rather than a window of nothing but. Over any hundred consecutive
// positions it delivers the named percentage exactly, which
// TestBatchHitsDeliverTheNamedRate holds, because a name that promises a rate
// the cell does not deliver is a name a reader cannot trust.
func batchHits(i, hit int) bool { return (i+1)*hit/100 > i*hit/100 }

// batchGetManyParams is one cell of the batched read.
type batchGetManyParams struct {
	batchShape
	// Batch is how many keys one call reads.
	Batch int
	// Hit is the percentage of keys read that are present.
	Hit int
	// Arm is which of [batchArms] reads them.
	Arm string
}

// Name renders the cell's parameters as a sub-benchmark path. The hit rate is
// always named, a hundred included, because it is the cell's axis and a row
// without it would look like a row that had not been given one.
func (p batchGetManyParams) Name() string {
	return p.prefix() + "/batch=" + strconv.Itoa(p.Batch) + "/hit=" + strconv.Itoa(p.Hit) + "/arm=" + p.Arm
}

// batchGetManyCells returns every cell of the batched read, in the order the
// benchmark runs them: the two arms of one configuration are adjacent, because
// the decision is made between them.
func batchGetManyCells() []batchGetManyParams {
	out := make([]batchGetManyParams, 0,
		len(batchEngines())*len(batchStoreSizes())*len(batchHitRates())*len(batchSizes())*len(batchArms()))
	for _, e := range batchEngines() {
		for _, size := range batchStoreSizes() {
			for _, hit := range batchHitRates() {
				for _, n := range batchSizes() {
					for _, arm := range batchArms() {
						out = append(out, batchGetManyParams{
							batchShape: batchShape{Engine: e.name, Keys: size.Keys, Shards: size.Shards},
							Batch:      n, Hit: hit, Arm: arm,
						})
					}
				}
			}
		}
	}
	return out
}

// batchGetManyPaths returns the full name of every batched read cell.
func batchGetManyPaths() []string {
	cells := batchGetManyCells()
	out := make([]string, 0, len(cells))
	for _, p := range cells {
		out = append(out, "BenchmarkBatchGetMany/"+p.Name())
	}
	return out
}

// batchProbeSet is what a batched read cell prepares before its timer: the
// store, its keys, the flat sequence of keys the loop reads in windows of the
// batch, and the running count of hits at each window boundary.
type batchProbeSet struct {
	store batchStore
	keys  []string
	// probe is [batchTraceLen] keys, present or absent by [batchHits], drawn
	// uniformly over the store by the harness's fixed-seed trace.
	probe []string
	// cum[w] is how many of the first w windows' positions are present, so the
	// hits a run of n windows should have found is a division and a lookup.
	cum []int
}

// windows returns how many batches the probe holds.
func (ps batchProbeSet) windows(batch int) int { return len(ps.probe) / batch }

// window returns the keys of batch w.
func (ps batchProbeSet) window(w, batch int) []string { return ps.probe[w*batch : (w+1)*batch] }

// expectedHits returns how many hits n consecutive windows of the batch,
// starting from the first and wrapping, contain.
func (ps batchProbeSet) expectedHits(n, batch int) int {
	windows := ps.windows(batch)
	return (n/windows)*ps.cum[windows] + ps.cum[n%windows]
}

// batchPrepareGetMany builds everything a batched read cell needs, in the
// order its guard times it: the store, the keys, the population, the probe and
// the running hit counts, then the verification of the store and of the arms'
// agreement on the first window. It is one function so that the population
// test times exactly what the cell's guard times.
func batchPrepareGetMany(tb testing.TB, e batchEngine, p batchGetManyParams) batchProbeSet {
	tb.Helper()
	s, _ := e.new(p.config())
	keys := p.keySet()
	values := batchValues()
	if err := batchPopulate(s, keys, values[0]); err != nil {
		tb.Fatal(err)
	}

	// A miss rate is produced by reading keys from a range above the populated
	// one, which are absent by construction rather than by luck. The spare
	// range is built only for a cell that will miss.
	var spare []string
	if p.Hit < 100 {
		spare = make([]string, len(keys))
		for i := range spare {
			spare[i] = harness.MakeKey(len(keys)+i, batchKeyLen)
		}
	}
	trace := harness.NewTrace(harness.Uniform, len(keys), batchTraceLen)
	probe := make([]string, trace.Len())
	for i := range probe {
		switch {
		case batchHits(i, p.Hit):
			probe[i] = keys[trace.At(i)]
		default:
			probe[i] = spare[trace.At(i)]
		}
	}
	windows := len(probe) / p.Batch
	cum := make([]int, windows+1)
	for w := range windows {
		hits := 0
		for i := w * p.Batch; i < (w+1)*p.Batch; i++ {
			if batchHits(i, p.Hit) {
				hits++
			}
		}
		cum[w+1] = cum[w] + hits
	}

	ps := batchProbeSet{store: s, keys: keys, probe: probe, cum: cum}
	batchVerify(tb, s, keys, values[0])
	batchCheckArmsAgree(tb, s, ps.window(0, p.Batch), func(i int) bool { return batchHits(i, p.Hit) })
	return ps
}

// batchLoopRead is the loop arm: the store's single read once per key,
// appended into the same result shape the batched read fills.
func batchLoopRead(ctx context.Context, s batchStore, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	for _, k := range keys {
		v, found, err := s.Get(ctx, k)
		if err != nil {
			return dst, err
		}
		dst = append(dst, iqkvs.GetResult{Key: k, Value: v, Found: found})
	}
	return dst, nil
}

// batchCheckArmsAgree reads probe through both arms and holds them to one
// another and to what present says of each position: the same key, the same
// presence, the same bytes, and a value of the cell's length on every hit.
//
// It is the check a cell makes before its timer and the property
// TestBatchArmsAgree holds on a probe with hits, misses, a repeat and a length
// that is not a multiple of the window. Two arms that read different things
// cannot be compared, and an arm that has been optimised into reading nothing
// fails here rather than winning.
func batchCheckArmsAgree(tb testing.TB, s batchStore, probe []string, present func(i int) bool) {
	tb.Helper()
	ctx := context.Background()
	batched, err := s.GetMany(ctx, probe, nil)
	if err != nil {
		tb.Fatal(err)
	}
	looped, err := batchLoopRead(ctx, s, probe, nil)
	if err != nil {
		tb.Fatal(err)
	}
	if len(batched) != len(probe) || len(looped) != len(probe) {
		tb.Fatalf("%d keys were read and the arms returned %d and %d results", len(probe), len(batched), len(looped))
	}
	for i := range probe {
		b, l := batched[i], looped[i]
		if b.Key != probe[i] || l.Key != probe[i] {
			tb.Fatalf("result %d is for %q and %q, and the key read was %q", i, b.Key, l.Key, probe[i])
		}
		if b.Found != present(i) || l.Found != present(i) {
			tb.Fatalf("result %d is found=%v by the batch and found=%v by the loop, and the key is present=%v",
				i, b.Found, l.Found, present(i))
		}
		if b.Err != nil || l.Err != nil {
			tb.Fatalf("result %d carries an error: batch %v, loop %v", i, b.Err, l.Err)
		}
		if !bytes.Equal(b.Value, l.Value) {
			tb.Fatalf("result %d differs between the arms: the batch read %d bytes and the loop %d", i, len(b.Value), len(l.Value))
		}
		if present(i) && len(b.Value) != batchValueLen {
			tb.Fatalf("result %d is %d bytes, and every value is %d", i, len(b.Value), batchValueLen)
		}
	}
}

// batchCheckResults holds the results of one window, read at probe position
// base, to what the cell's rule says of every position and to the value length.
func batchCheckResults(tb testing.TB, ps batchProbeSet, base int, dst []iqkvs.GetResult, hit int) {
	tb.Helper()
	for i, r := range dst {
		if want := ps.probe[base+i]; r.Key != want {
			tb.Fatalf("the last window's result %d is for %q, and the key read was %q", i, r.Key, want)
		}
		if want := batchHits(base+i, hit); r.Found != want {
			tb.Fatalf("the last window's result %d is found=%v, and the key is present=%v", i, r.Found, want)
		}
		if r.Found && len(r.Value) != batchValueLen {
			tb.Fatalf("the last window's result %d is %d bytes, and every value is %d", i, len(r.Value), batchValueLen)
		}
	}
}

// BenchmarkBatchGetMany measures the batched read against a loop of single
// reads, per front end, at both store sizes, across the batch lengths a caller
// uses and from every key present to none (B-MEM-10).
//
// The two arms of one configuration are adjacent rows and run in the same
// invocation, because the comparison between them is the whole of the
// decision and a comparison across two runs of a shared machine is a
// comparison of the machine's two moods. Each row reports how many keys a call
// read and how many it found beside its time, so that the per-key cost the
// criterion is written in can be computed from either, and so that an arm
// that read fewer keys than its name claims, or found fewer than the rule
// owed it, fails in the cell rather than in a table.
//
// What the shape of each arm is, and what would tell them apart, is on
// [batchArms]. No figure for either is here: what the phased read is worth is
// what these rows are for, on a machine that can hold still.
func BenchmarkBatchGetMany(b *testing.B) {
	for _, p := range batchGetManyCells() {
		b.Run(p.Name(), func(b *testing.B) { batchRunGetMany(b, batchEngineNamed(b, p.Engine), p) })
	}
}

// batchRunGetMany runs one batched read cell on a single goroutine.
//
// The loop reads one window per iteration and consumes every result into a
// local, so that neither arm can be optimised into returning results nobody
// looks at. The window advances through the probe and wraps, so consecutive
// iterations read different keys and the store is walked rather than a hot
// subset of it. The result slice is reused across iterations, which is the
// buffer reuse the batch result shape's chosen shape exists to offer; both arms reuse it.
func batchRunGetMany(b *testing.B, e batchEngine, p batchGetManyParams) {
	ctx := context.Background()
	var ps batchProbeSet
	defer batchCloser(&ps.store)()
	harness.Setup(b, func() { ps = batchPrepareGetMany(b, e, p) })

	windows := ps.windows(p.Batch)
	dst := make([]iqkvs.GetResult, 0, p.Batch)
	found, local, w := 0, 0, 0
	consume := func() {
		for i := range dst {
			if dst[i].Found {
				found++
				local += len(dst[i].Value)
			}
		}
		if w++; w == windows {
			w = 0
		}
	}

	b.ReportAllocs()
	switch p.Arm {
	case batchArmGetMany:
		for b.Loop() {
			var err error
			if dst, err = ps.store.GetMany(ctx, ps.window(w, p.Batch), dst[:0]); err != nil {
				b.Fatal(err)
			}
			consume()
		}
	case batchArmLoop:
		for b.Loop() {
			var err error
			if dst, err = batchLoopRead(ctx, ps.store, ps.window(w, p.Batch), dst[:0]); err != nil {
				b.Fatal(err)
			}
			consume()
		}
	default:
		b.Fatalf("no arm is called %q", p.Arm)
	}
	b.StopTimer()
	sink = local

	n := b.N
	read := n * p.Batch
	b.ReportMetric(float64(p.Batch), "keys/op")
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(read), "ns/key")
	b.ReportMetric(100*float64(found)/float64(read), "hit%")
	if want := ps.expectedHits(n, p.Batch); found != want {
		b.Fatalf("the cell read %d windows of %d keys and found %d, and the rule owed it %d; the arm did not do the work its name claims",
			n, p.Batch, found, want)
	}
	last := (w + windows - 1) % windows
	batchCheckResults(b, ps, last*p.Batch, dst, p.Hit)
	batchVerify(b, ps.store, ps.keys, batchValues()[0])
}

// --- write coalescing, B-MEM-07 ----------------------------------------------

// The shapes of a burst and the ways a burst reaches the store.
//
// A burst is one call's worth of writes issued back to back, followed by a
// flush when they went through a queue, so that the timed region is the burst
// from the first write to the moment every write is visible, which is what a
// caller who hands a burst to the managed writer waits for. A same burst
// rewrites one key throughout, which is the shape coalescing exists for: while
// two writes to one key are waiting together the later replaces the earlier and
// only the later is applied. A distinct burst writes as many different keys as
// it has writes, on which nothing can merge and the merge's map lookup on
// every write is pure overhead. The sync writer is the store's own synchronous
// write, which coalescing never applies to, and it is the control: it says
// what the burst costs when nothing is queued at all. The queue writer is the
// managed writer at [batchQueueDepth], with the merge off and with it on, and
// those two rows against each other on each shape are the decision.
const (
	batchBurstSame     = "same"
	batchBurstDistinct = "distinct"
	batchWriterSync    = "sync"
	batchWriterQueue   = "queue"
)

// batchBurstShapes returns the burst shapes in a fixed order.
func batchBurstShapes() []string { return []string{batchBurstSame, batchBurstDistinct} }

// batchBurstSizes returns how many writes a burst makes: one that the queue
// absorbs whole, and one longer than the queue, so that a burst of distinct
// keys fills it and the caller waits on the drain, on either side of
// [batchQueueDepth].
func batchBurstSizes() []int { return []int{64, 1024} }

// batchWriterMode is one way a burst reaches the store.
type batchWriterMode struct {
	Writer   string
	Depth    int
	Coalesce bool
}

// batchWriterModes returns the three modes in the order a table should show
// them: the control, then the queue without the merge, then the queue with it.
func batchWriterModes() []batchWriterMode {
	return []batchWriterMode{
		{Writer: batchWriterSync},
		{Writer: batchWriterQueue, Depth: batchQueueDepth},
		{Writer: batchWriterQueue, Depth: batchQueueDepth, Coalesce: true},
	}
}

// queued reports whether the mode goes through the managed writer.
func (m batchWriterMode) queued() bool { return m.Writer == batchWriterQueue }

// batchCoalesceParams is one cell of the coalescing sweep.
type batchCoalesceParams struct {
	batchShape
	// Burst is which of the burst shapes the cell writes.
	Burst string
	// N is how many writes a burst makes.
	N int
	batchWriterMode
}

// Name renders the cell's parameters as a sub-benchmark path. The depth and
// the merge are named only on the queue rows, because the control has neither.
func (p batchCoalesceParams) Name() string {
	s := p.prefix() + "/burst=" + p.Burst + "/n=" + strconv.Itoa(p.N) + "/writer=" + p.Writer
	if p.queued() {
		s += "/depth=" + strconv.Itoa(p.Depth) + "/coalesce=" + batchOnOff(p.Coalesce)
	}
	return s
}

// config returns the configuration the cell sets on its store: the shape, and
// on the queue rows the writer's depth and merge.
func (p batchCoalesceParams) config() memory.Config {
	cfg := p.batchShape.config()
	if p.queued() {
		cfg.Writer = memory.WriterConfig{QueueDepth: p.Depth, Coalescing: p.Coalesce}
	}
	return cfg
}

// batchCoalesceShape is the store every coalescing cell runs on: the small
// store, at its full key count under -short as well.
//
// The count is not scaled for the smoke pass because a distinct burst needs a
// key set at least as long as the burst, or the burst would repeat keys and
// merge on a row whose name says nothing can. The population is ten thousand
// single writes into a store of the default shard count, which is the small
// store TestBatchPopulationFitsTheSetupBudget holds to the guard on either
// front end, and the guard on every cell here holds it again under -short.
func batchCoalesceShape(engine string) batchShape {
	return batchShape{Engine: engine, Keys: batchSmallKeys, Shards: batchSmallShards}
}

// batchCoalesceCells returns every cell of the coalescing sweep, in the order
// the benchmark runs them: the three modes of one burst are adjacent.
func batchCoalesceCells() []batchCoalesceParams {
	out := make([]batchCoalesceParams, 0,
		len(batchEngines())*len(batchBurstShapes())*len(batchBurstSizes())*len(batchWriterModes()))
	for _, e := range batchEngines() {
		for _, shape := range batchBurstShapes() {
			for _, n := range batchBurstSizes() {
				for _, mode := range batchWriterModes() {
					out = append(out, batchCoalesceParams{
						batchShape: batchCoalesceShape(e.name), Burst: shape, N: n, batchWriterMode: mode,
					})
				}
			}
		}
	}
	return out
}

// batchCoalescePaths returns the full name of every coalescing cell.
func batchCoalescePaths() []string {
	cells := batchCoalesceCells()
	out := make([]string, 0, len(cells))
	for _, p := range cells {
		out = append(out, "BenchmarkBatchCoalesce/"+p.Name())
	}
	return out
}

// batchPermutation returns the keys' indices in a fixed pseudo-random order,
// seeded from the harness's seed and the key count, so that a distinct burst
// is a window of consecutive positions in it: any window shorter than the key
// set holds no index twice, which is what makes the burst distinct by
// construction rather than by luck.
func batchPermutation(keys int) []int {
	r := rand.New(rand.NewPCG(harness.Seed, uint64(keys)))
	out := make([]int, keys)
	for i := range out {
		out[i] = i
	}
	r.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out
}

// batchBurst is the burst a coalescing cell writes, bound to its store's keys,
// its value ring and its order, so that the timed loop is one call per burst.
type batchBurst struct {
	shape  string
	n      int
	keys   []string
	order  []int
	values [][]byte
}

// key returns the key write j of burst c goes to. A same burst goes to one key
// throughout, chosen per burst so that consecutive bursts rewrite different
// keys; a distinct burst walks the permutation.
func (bu batchBurst) key(c, j int) string {
	if bu.shape == batchBurstSame {
		return bu.keys[bu.order[c%len(bu.keys)]]
	}
	return bu.keys[bu.order[(c*bu.n+j)%len(bu.keys)]]
}

// value returns the value write j of burst c carries. Consecutive writes cycle
// the ring, so no two consecutive writes to a key carry the same value and an
// engine that compares the new value with the stored one takes no shortcut;
// see [harness.Params.Values].
func (bu batchBurst) value(c, j int) []byte { return bu.values[(c+j)%len(bu.values)] }

// write issues burst c through set, and then through flush when there is one,
// which is the queue rows' wait for every write to be visible.
func (bu batchBurst) write(ctx context.Context, c int, set func(context.Context, string, []byte) error, flush func(context.Context) error) error {
	for j := range bu.n {
		if err := set(ctx, bu.key(c, j), bu.value(c, j)); err != nil {
			return err
		}
	}
	if flush != nil {
		return flush(ctx)
	}
	return nil
}

// check holds the store to what bursts bursts through mode should have left
// it with, given that applied writes reached it and the table counted
// published publications, on a front end that publishes or not.
//
// The applied count is the store's own set counter, which every write that
// lands moves whatever the statistics mode, taken as a difference across the
// timed region. On the control and on every distinct row it must equal the
// writes made: nothing was there to merge, and a write that was merged, lost
// or applied twice is a defect the row would otherwise carry as its number.
// On a same row through a queue that merges it must be at least one per
// burst, because a flush drains every burst, and at most the writes made;
// where in that range it fell is what the row reports as applied/op, and it
// is a property of how far the drain goroutine got, which is the thing the
// merge exists to exploit and not something the cell can fix. On a same row
// through a queue that does not merge it must again equal the writes made,
// because a default queue applies everything it accepted.
//
// The published count is the table's own publication counter over the same
// region. On a front end that publishes, every applied write replaced the
// shard it landed in and the table counted the replacement, so the two must
// be equal: the shipped writer applies each queued write on its own through
// the store's synchronous write and never applies several as one, so nothing
// but the merge can make the publications fewer than the writes, and the
// merge makes them fewer by making the applications fewer. A row on which
// the two differ is a table doing something its front end does not describe.
// On a front end that writes in place the table counts nothing and the
// counter is left where it was, so nothing is held.
//
// The last burst's keys are then read back and held to the last value each
// was given, exactly: on a same row the burst's final value, and on a distinct
// row each key's own, which a merge that kept the wrong write or a queue that
// reordered one key's writes would fail.
func (bu batchBurst) check(ctx context.Context, s batchStore, mode batchWriterMode, bursts int, applied, published uint64, publishes bool) error {
	writes := uint64(bursts) * uint64(bu.n)
	merges := mode.queued() && mode.Coalesce && bu.shape == batchBurstSame
	switch {
	case !merges && applied != writes:
		return fmt.Errorf("%d writes were made and %d reached the store, on a row where nothing can merge", writes, applied)
	case merges && (applied < uint64(bursts) || applied > writes):
		return fmt.Errorf("%d bursts of %d writes were made and %d reached the store, which is outside one per burst to one per write",
			bursts, bu.n, applied)
	case publishes && published != applied:
		return fmt.Errorf("%d writes reached the store and its table counted %d publications, on a front end that publishes a shard per write",
			applied, published)
	}
	c := bursts - 1
	for j := range bu.n {
		if bu.shape == batchBurstSame && j != bu.n-1 {
			continue
		}
		key, want := bu.key(c, j), bu.value(c, j)
		got, found, err := s.Get(ctx, key)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("key %q was written in the last burst and is not in the store", key)
		}
		if !bytes.Equal(got, want) {
			return fmt.Errorf("key %q holds %q and the last write to it in the last burst was %q", key, got, want)
		}
	}
	return nil
}

// BenchmarkBatchCoalesce measures what a burst of writes costs through the
// store's synchronous write, through the managed writer, and through the
// managed writer with coalescing on, per front end, for a burst that rewrites
// one key and a burst of distinct keys, at a burst the queue absorbs and one
// that overflows it (B-MEM-07).
//
// The three rows of one burst are adjacent, because the decision is made
// between the two queue rows with the control beside them. Every row reports
// how many writes the burst made, how many reached the store and how many
// publications the table counted, so that a reader can see on the same row
// whether the merge merged anything, and can see that on the rows where
// nothing can merge everything landed. The publications are the figure the
// design's B-MEM-07 line asks for, per burst here with the burst's
// time beside it rather than per second, and they are a figure of the
// read-mostly front end alone: its table replaces and counts a shard per
// write, where the balanced front end's writes in place and counts nothing,
// so its column reads zero by the table's design and not by the merge's
// doing. What the merge is worth is the difference between the two queue rows
// on the same burst, and which shape it wins on is what the two shapes are
// for; the shape is in the name, as the task that built this asked.
//
// Two halves of the record's criterion are not rows here. the capacity and coalescing rules
// describes an explicit batch as the second place coalescing would apply,
// and that half is not implemented: the store applies a batch as it is
// called, entry by entry, whatever the writer's field says. The
// design describes the writer's option as group commit, several
// queued writes applied and published as one, and that is not what the
// shipped writer does either: its drain takes one write at a time and applies
// it through the store's synchronous write, its configuration has no commit
// window or batch size to set, and the per-key merge is the one knob it
// offers, so every queue row here publishes once per applied write and the
// merge is what the rows measure. The registration records both gaps, with
// the reader the design runs beside the ingest.
func BenchmarkBatchCoalesce(b *testing.B) {
	for _, p := range batchCoalesceCells() {
		b.Run(p.Name(), func(b *testing.B) { batchRunCoalesce(b, batchEngineNamed(b, p.Engine), p) })
	}
}

// batchRunCoalesce runs one coalescing cell on a single goroutine, with the
// managed writer's drain goroutine beside it on the queue rows.
//
// The write and the flush are bound once, before the loop, so that a burst
// is a loop of one indirect call per write on every row and the rows differ in
// where that call goes and in nothing else. The set counter and the table's
// publication counter are read before the timer and after it, so that the
// population is not mistaken for the cell's own writes or its own
// publications.
func batchRunCoalesce(b *testing.B, e batchEngine, p batchCoalesceParams) {
	ctx := context.Background()
	var (
		s      batchStore
		w      *memory.Writer
		burst  batchBurst
		values [][]byte
		before iqkvs.Stats
	)
	defer batchCloser(&s)()
	harness.Setup(b, func() {
		s, w = e.new(p.config())
		keys := p.keySet()
		values = batchValues()
		if err := batchPopulate(s, keys, values[0]); err != nil {
			b.Fatal(err)
		}
		burst = batchBurst{shape: p.Burst, n: p.N, keys: keys, order: batchPermutation(len(keys)), values: values}
		batchVerify(b, s, keys, values[0])
		before = s.Stats()
	})

	set, flush := s.Set, (func(context.Context) error)(nil)
	if p.queued() {
		set, flush = w.Set, s.Flush
	}
	c := 0
	b.ReportAllocs()
	for b.Loop() {
		if err := burst.write(ctx, c, set, flush); err != nil {
			b.Fatal(err)
		}
		c++
	}
	b.StopTimer()

	after := s.Stats()
	applied, published := after.Sets-before.Sets, after.Publications-before.Publications
	b.ReportMetric(float64(p.N), "writes/op")
	b.ReportMetric(float64(applied)/float64(b.N), "applied/op")
	b.ReportMetric(float64(published)/float64(b.N), "published/op")
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*p.N), "ns/write")
	if err := burst.check(ctx, s, p.batchWriterMode, b.N, applied, published, e.publishes); err != nil {
		b.Fatal(err)
	}
	batchVerify(b, s, burst.keys, values[0])
}

// --- the context check, B-MEM-09 ---------------------------------------------

// The contexts a read is made on, and the two families that read on them.
//
// A background context's Err is a method that returns nil and reads nothing.
// A context with a deadline that is not near is what a request handler holds
// for the whole of a request, and its Err is a read of the cancellation state
// the runtime keeps for it: the common case of the feature, on which a caller
// pays for the check and never cancels. A cancelled context is the case the
// feature exists for, on which a store that checks refuses the read before
// touching the table and the row measures the refusal, and on which a store
// configured not to check serves the read as if nothing had happened.
//
// The check family calls the context's Err and nothing else. That is the read
// the store's own check makes, in memory/memory.go, after a nil comparison and
// a load of its closed flag that neither setting of the option removes, and it
// is the measurement the memory engines' context semantics's criterion is written in: the difference
// between that call on a background context and on a cancellable one, against
// a threshold of a nanosecond. The store family makes the whole copying read
// through each front end with the check on and with it off, which is what a
// caller pays end to end and where the check is the smallest share of what is
// timed. The criterion's threshold is a fraction of what one read costs, so
// the store rows can say what the feature costs a caller and cannot decide
// the criterion, and the check rows can decide the criterion and say nothing
// about a store; the registration says which row answers which.
const (
	batchCtxBackground = "background"
	batchCtxDeadline   = "deadline"
	batchCtxCancelled  = "cancelled"
)

// batchContexts returns the contexts in a fixed order.
func batchContexts() []string {
	return []string{batchCtxBackground, batchCtxDeadline, batchCtxCancelled}
}

// batchChecks returns the two states of the store's check, on first because
// on is the default the record has to justify.
func batchChecks() []bool { return []bool{true, false} }

// batchContextFor builds the named context. The deadline is an hour away, so
// that no read in any run of the cell meets it, and both derived contexts are
// released when the test ends.
//
// The three are three concrete types behind the one interface, chosen by a
// string at run time, which is what keeps the compiler from resolving a call
// on the result to one type: TestBatchContextCheckRowsAreWhatTheyClaim holds
// them distinct, because the check family's rows depend on it.
func batchContextFor(tb testing.TB, name string) context.Context {
	tb.Helper()
	switch name {
	case batchCtxBackground:
		return context.Background()
	case batchCtxDeadline:
		ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
		tb.Cleanup(cancel)
		return ctx
	case batchCtxCancelled:
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		return ctx
	}
	tb.Fatalf("no context is called %q", name)
	return nil
}

// batchContextCheckParams is one cell of the check family: the context the
// call is made on, and nothing else, because the call reaches no store.
type batchContextCheckParams struct {
	// Ctx is which of [batchContexts] the calls are made on.
	Ctx string
}

// Name renders the cell's parameters as a sub-benchmark path. There is no
// store prefix, because there is no store.
func (p batchContextCheckParams) Name() string { return "ctx=" + p.Ctx }

// batchContextCheckCells returns every cell of the check family, one per
// context, in the order the contexts are listed.
func batchContextCheckCells() []batchContextCheckParams {
	out := make([]batchContextCheckParams, 0, len(batchContexts()))
	for _, ctx := range batchContexts() {
		out = append(out, batchContextCheckParams{Ctx: ctx})
	}
	return out
}

// batchContextCheckPaths returns the full name of every check cell.
func batchContextCheckPaths() []string {
	cells := batchContextCheckCells()
	out := make([]string, 0, len(cells))
	for _, p := range cells {
		out = append(out, "BenchmarkBatchContextCheck/"+p.Name())
	}
	return out
}

// BenchmarkBatchContextCheck measures what reading a context's Err costs on
// its own, on a background context, on one with a distant deadline and on a
// cancelled one (B-MEM-09).
//
// It is the criterion's own measurement. the memory engines' context semantics decides the default on the
// difference between the background row and the deadline row, against a
// threshold that is a fraction of what any whole operation costs, which is
// why the store family beside this one cannot decide it. The call is the one
// the store's check makes, in memory/memory.go, and it is made here with no
// store around it so that nothing but the call is in the loop. Each row
// reports how many of its calls returned an error and holds the count to
// every call on the cancelled row and none on the others, so that a row whose
// context was not what its name says fails rather than reporting a number.
func BenchmarkBatchContextCheck(b *testing.B) {
	for _, p := range batchContextCheckCells() {
		b.Run(p.Name(), func(b *testing.B) { batchRunContextCheck(b, p) })
	}
}

// batchRunContextCheck runs one check cell on a single goroutine.
//
// The context is built by name through a switch that returns three concrete
// types and is held in a variable the setup closure writes, so that the
// compiler cannot resolve the call to one type and inline the background
// context's Err into nothing, which would leave the row timing an empty loop.
// The result of every call is consumed into the refusal count, which the row
// reports and holds to its name.
func batchRunContextCheck(b *testing.B, p batchContextCheckParams) {
	var ctx context.Context
	harness.Setup(b, func() { ctx = batchContextFor(b, p.Ctx) })

	refused := 0
	b.ReportAllocs()
	for b.Loop() {
		if ctx.Err() != nil {
			refused++
		}
	}
	b.StopTimer()
	sink = refused

	b.ReportMetric(float64(refused)/float64(b.N), "refused/op")
	want := 0
	if p.Ctx == batchCtxCancelled {
		want = b.N
	}
	if refused != want {
		b.Fatalf("the row's context is %s and %d of %d calls returned an error, and the row owed %d", p.Ctx, refused, b.N, want)
	}
}

// batchContextParams is one cell of the store family.
type batchContextParams struct {
	batchShape
	// Ctx is which of [batchContexts] the reads are made on.
	Ctx string
	// Check is whether the store is built to check the context.
	Check bool
}

// Name renders the cell's parameters as a sub-benchmark path.
func (p batchContextParams) Name() string {
	return p.prefix() + "/ctx=" + p.Ctx + "/check=" + batchOnOff(p.Check)
}

// config returns the configuration the cell sets on its store: the shape and
// the check, and nothing else.
func (p batchContextParams) config() memory.Config {
	cfg := p.batchShape.config()
	check := p.Check
	cfg.CheckContext = &check
	return cfg
}

// refuses reports whether the row's reads are the ones the store turns away
// before touching the table: a cancelled context on a store that checks.
func (p batchContextParams) refuses() bool { return p.Ctx == batchCtxCancelled && p.Check }

// batchContextCells returns every cell of the store family, in the order the
// benchmark runs them: the two checks of one context are adjacent.
func batchContextCells() []batchContextParams {
	out := make([]batchContextParams, 0, len(batchEngines())*len(batchContexts())*len(batchChecks()))
	for _, e := range batchEngines() {
		for _, ctx := range batchContexts() {
			for _, check := range batchChecks() {
				out = append(out, batchContextParams{
					batchShape: batchShape{Engine: e.name, Keys: scaleKeys(batchSmallKeys), Shards: batchSmallShards},
					Ctx:        ctx, Check: check,
				})
			}
		}
	}
	return out
}

// batchContextPaths returns the full name of every store-family context cell.
func batchContextPaths() []string {
	cells := batchContextCells()
	out := make([]string, 0, len(cells))
	for _, p := range cells {
		out = append(out, "BenchmarkBatchContext/"+p.Name())
	}
	return out
}

// batchCheckContextRow asserts, from the inside, that the store checks the
// context exactly when the row says it does, by reading one key on a cancelled
// context through the copying read and through the read that copies nothing:
// a store that checks refuses each with the context's own error, and a store
// that does not serves each. Both reads rather than the one the rows time,
// because the setting is the store's and a store that checked on one read and
// not the other would be a store the row's name does not describe.
//
// It is asserted on behaviour because the descriptor does not say. the memory engines' context semantics
// asks that the choice be visible there, and it is not; until it is, this is
// what stops a row named for one setting from measuring the other.
func batchCheckContextRow(tb testing.TB, s batchStore, key string, check bool) {
	tb.Helper()
	ctx := batchContextFor(tb, batchCtxCancelled)
	_, found, err := s.Get(ctx, key)
	batchCheckRefusal(tb, "get", check, found, err)
	found, err = s.Exists(ctx, key)
	batchCheckRefusal(tb, "exists", check, found, err)
}

// batchCheckRefusal holds one read on a cancelled context to the row's check.
func batchCheckRefusal(tb testing.TB, api string, check, found bool, err error) {
	tb.Helper()
	switch {
	case check && err == nil:
		tb.Fatalf("the store is built to check the context and its %s served a read on a cancelled one", api)
	case check && !errors.Is(err, context.Canceled):
		tb.Fatalf("the store refused a %s on a cancelled context with %v, which is not the context's own error", api, err)
	case !check && err != nil:
		tb.Fatalf("the store is built not to check the context and its %s refused a read on a cancelled one: %v", api, err)
	case !check && !found:
		tb.Fatalf("the store is built not to check the context and its %s did not find a key that is there", api)
	}
}

// BenchmarkBatchContext measures what a copying read costs a caller end to
// end, per front end, on a background context, on one with a distant deadline
// and on a cancelled one, with the check on and with it off (B-MEM-09).
//
// The two check rows of one context are adjacent, because what a caller who
// never cancels pays for the feature is the difference between them on the
// background context and on the one with a deadline. That difference is the
// check's share of a whole read, and it is what these rows are for; whether
// the check itself differs between the two contexts by less than the
// criterion's threshold is a fraction of one read's cost, below what a row
// timing the whole read resolves, and is what the check family answers. The
// cancelled rows are the feature working, a read refused before the table is
// touched, and the feature switched off, a read served on a context the
// caller has abandoned, which are two different reads, and each row says
// which by reporting how many of its reads were refused. Every row proves in
// its setup that the store checks exactly when its name says, because the
// descriptor does not report it.
func BenchmarkBatchContext(b *testing.B) {
	for _, p := range batchContextCells() {
		b.Run(p.Name(), func(b *testing.B) { batchRunContext(b, batchEngineNamed(b, p.Engine), p) })
	}
}

// batchRunContext runs one store-family context cell on a single goroutine.
//
// Every read that returns an error is counted as refused and every read that
// finds its key as found, and the two are held after the loop to what the row
// promises: every read refused on the row that refuses, and every read found
// on every other, because every key read was written. A row on which a read
// was neither would be a store answering wrongly, and it fails rather than
// reporting a number.
func batchRunContext(b *testing.B, e batchEngine, p batchContextParams) {
	var (
		s     batchStore
		keys  []string
		trace harness.Trace
		ctx   context.Context
		value []byte
	)
	defer batchCloser(&s)()
	harness.Setup(b, func() {
		s, _ = e.new(p.config())
		keys = p.keySet()
		value = batchValues()[0]
		if err := batchPopulate(s, keys, value); err != nil {
			b.Fatal(err)
		}
		trace = harness.NewTrace(harness.Uniform, len(keys), 1<<16)
		ctx = batchContextFor(b, p.Ctx)
		batchVerify(b, s, keys, value)
		batchCheckContextRow(b, s, keys[0], p.Check)
	})

	i, found, refused, local := 0, 0, 0, 0
	b.ReportAllocs()
	for b.Loop() {
		v, ok, err := s.Get(ctx, keys[trace.At(i)])
		switch {
		case err != nil:
			refused++
		case ok:
			found++
			local += len(v)
		}
		i++
	}
	b.StopTimer()
	sink = local

	b.ReportMetric(float64(refused)/float64(b.N), "refused/op")
	switch {
	case p.refuses() && (refused != b.N || found != 0):
		b.Fatalf("the row refuses every read and %d of %d were refused and %d found", refused, b.N, found)
	case !p.refuses() && (refused != 0 || found != b.N):
		b.Fatalf("the row serves every read and %d of %d were refused and %d found", refused, b.N, found)
	}
	batchVerify(b, s, keys, value)
}

// --- the tests that hold the cells to their names and their suites ----------

// batchSuiteCells names the three suites this file's cells run under and the
// cells each exists to run, so that the handshake below can hold each suite to
// its own cells and to nobody else's. The context suite runs two families,
// the check on its own and the check inside a read, and lists both.
func batchSuiteCells() map[string]func() []string {
	return map[string]func() []string{
		"getmany":  batchGetManyPaths,
		"coalesce": batchCoalescePaths,
		"ctx":      func() []string { return append(batchContextCheckPaths(), batchContextPaths()...) },
	}
}

// batchLeafPaths returns the full name of every cell this file runs.
func batchLeafPaths() []string {
	out := make([]string, 0, len(batchGetManyCells())+len(batchCoalesceCells())+len(batchContextCheckCells())+len(batchContextCells()))
	for _, paths := range batchSuiteCells() {
		out = append(out, paths()...)
	}
	return out
}

// TestBatchCellNamesAreUnique fails if two of this file's cells would share a
// name, for the reason TestCellNamesAreUnique gives: benchstat would pair them
// and a table would render whichever came last.
func TestBatchCellNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for _, name := range batchLeafPaths() {
		if seen[name] {
			t.Errorf("two cells share the name %q", name)
		}
		seen[name] = true
	}
	if len(seen) == 0 {
		t.Fatal("no cell names were generated")
	}
}

// TestBatchSuitesStateTheCellsTheyRun holds each of this file's three suites
// to the cell count its registration states, by enumerating every cell this
// file would run and counting those the suite's match selects, which is the
// handshake the budget rests on. Each suite must select every cell it exists
// to run and none of the other two's, so that no cell is counted twice and
// none is counted by nobody.
func TestBatchSuitesStateTheCellsTheyRun(t *testing.T) {
	for name, paths := range batchSuiteCells() {
		s, ok := suites.Lookup(name)
		if !ok {
			t.Errorf("no suite is registered as %q", name)
			continue
		}
		p, err := suites.Project(s)
		if err != nil {
			t.Error(err)
			continue
		}
		want := paths()
		got := 0
		for _, path := range want {
			if s.Selects(path) {
				got++
			}
		}
		if got != len(want) {
			t.Errorf("suite %s selects %d of the %d cells it exists to run", name, got, len(want))
		}
		if got != p.Cells {
			t.Errorf("suite %s is registered with %d cells and runs %d", name, p.Cells, got)
		}
		for other, otherPaths := range batchSuiteCells() {
			if other == name {
				continue
			}
			for _, path := range otherPaths() {
				if s.Selects(path) {
					t.Errorf("suite %s selects %s, which belongs to suite %s", name, path, other)
				}
			}
		}
	}
}

// TestBatchEnginesAreTheShippedFrontEnds holds this file's store names to the
// names every other sweep uses for the same two stores, so that a row here
// lines up with the same engine's row elsewhere, and holds the list to exactly
// the two shipped front ends: each must resolve, through the harness, to a
// store built by one of the two shipped constructors with no kind named, which
// is what a caller of the library builds. It also asks the engines package the
// three questions a cell that names a shard count has to ask, because every
// row here carries the shard count and the key count its store was built at,
// and a front end whose table ignored either would make the name a lie.
func TestBatchEnginesAreTheShippedFrontEnds(t *testing.T) {
	names := batchEngines()
	if len(names) != 2 {
		t.Fatalf("the cells run %d front ends, and the memory package ships two", len(names))
	}
	seen := map[string]bool{}
	for _, e := range names {
		f, ok := engines.Lookup(e.name)
		if !ok {
			t.Errorf("the cells run %q, which no sweep names", e.name)
			continue
		}
		if f.Class != engines.ClassMap {
			t.Errorf("%s is in class %q, and these cells run only the maps", e.name, f.Class)
		}
		if f.IgnoresShards || f.IgnoresExpectedEntries || f.ShardsPartitionOnlyTheSweeper {
			t.Errorf("%s does not take the shard count or the entry count its rows name to its table", e.name)
		}
		resolved, err := harness.ExpiryEngineOf(e.name)
		if err != nil {
			t.Errorf("%s: %v", e.name, err)
			continue
		}
		if resolved.Kind != memory.EngineDefault {
			t.Errorf("%s resolves to the %s kind, and the cells claim to run a shipped front end", e.name, resolved.Kind)
		}
		if seen[e.name] {
			t.Errorf("%s is listed twice", e.name)
		}
		seen[e.name] = true
	}
	if !seen["readmostly"] || !seen["balanced"] {
		t.Errorf("the cells run %v, and the two shipped front ends are readmostly and balanced", seen)
	}
}

// TestBatchHitsDeliverTheNamedRate drives the hit rule over whole periods at
// every rate the sweep uses and requires the delivered rate to be the named
// one exactly, in whole hits, and requires the half rate to alternate, which
// is what keeps a window of any length from being a window of nothing but
// misses.
func TestBatchHitsDeliverTheNamedRate(t *testing.T) {
	const positions = 100_000
	for _, hit := range batchHitRates() {
		hits := 0
		for i := range positions {
			if batchHits(i, hit) {
				hits++
			}
		}
		if hits*100 != hit*positions {
			t.Errorf("a cell named for %d%% hits delivers %.2f%%", hit, 100*float64(hits)/positions)
		}
	}
	for i := range 1000 {
		if batchHits(i, 50) == batchHits(i+1, 50) {
			t.Fatalf("at fifty per cent positions %d and %d are both present=%v; the rule does not alternate", i, i+1, batchHits(i, 50))
		}
	}
}

// TestBatchSizesDivideTheTrace holds every batch length to dividing the probe,
// so that a window never straddles the probe's end, and holds the harness to
// building a trace of exactly that length, so that the windows the cell
// counts are the windows it reads.
func TestBatchSizesDivideTheTrace(t *testing.T) {
	for _, n := range batchSizes() {
		if batchTraceLen%n != 0 {
			t.Errorf("a batch of %d does not divide the probe of %d positions", n, batchTraceLen)
		}
	}
	if got := harness.NewTrace(harness.Uniform, 16, batchTraceLen).Len(); got != batchTraceLen {
		t.Errorf("the harness built a trace of %d positions for a request of %d", got, batchTraceLen)
	}
}

// TestBatchArmsAgree reads a probe with hits, misses, a repeat and a length
// that is not a multiple of the window through both arms and holds them to
// one another and to the truth, on both front ends. An agreement that held only
// on whole windows of present keys would be an agreement about nothing a
// caller does.
func TestBatchArmsAgree(t *testing.T) {
	const keys = 3*32 + 7
	for _, e := range batchEngines() {
		t.Run(e.name, func(t *testing.T) {
			shape := batchShape{Engine: e.name, Keys: keys, Shards: batchSmallShards}
			s, _ := e.new(shape.config())
			defer s.Close()
			names := shape.keySet()
			if err := batchPopulate(s, names, batchValues()[0]); err != nil {
				t.Fatal(err)
			}
			probe := make([]string, 0, keys+3)
			present := make([]bool, 0, keys+3)
			for i, k := range names {
				if i%3 == 2 {
					probe = append(probe, harness.MakeKey(keys+i, batchKeyLen))
					present = append(present, false)
					continue
				}
				probe = append(probe, k)
				present = append(present, true)
			}
			probe = append(probe, names[0], harness.MakeKey(2*keys, batchKeyLen), names[0])
			present = append(present, true, false, true)
			batchCheckArmsAgree(t, s, probe, func(i int) bool { return present[i] })
		})
	}
}

// TestBatchExpectedHitsCountWhatTheWindowsHold drives the running count a cell
// holds its arm to, over runs that wrap the probe and runs that stop inside
// it, against a count taken by walking the positions, at each batch length
// and rate.
func TestBatchExpectedHitsCountWhatTheWindowsHold(t *testing.T) {
	e := batchEngineNamed(t, "balanced")
	for _, hit := range batchHitRates() {
		for _, n := range batchSizes() {
			p := batchGetManyParams{batchShape: batchShape{Engine: e.name, Keys: 64, Shards: batchSmallShards}, Batch: n, Hit: hit, Arm: batchArmGetMany}
			ps := batchPrepareGetMany(t, e, p)
			windows := ps.windows(n)
			for _, runs := range []int{1, windows - 1, windows, windows + 1, 2*windows + 3} {
				want := 0
				for i := range runs * n {
					if batchHits(i%len(ps.probe), hit) {
						want++
					}
				}
				if got := ps.expectedHits(runs, n); got != want {
					t.Errorf("batch=%d hit=%d: %d windows hold %d hits and the count says %d", n, hit, runs, want, got)
				}
			}
			_ = ps.store.Close()
		}
	}
}

// TestBatchPopulationFitsTheSetupBudget times the whole preparation of the
// batched read cell on each front end at each registered store size, which the
// smoke pass at a hundredth of the count cannot see, and holds it under the
// setup budget the guard enforces. It is the arithmetic beside
// [batchLargeShards] held to the machine at the shard counts the cells run,
// and it is what stops a registration whose every cell would fail its own
// guard at full size; it times no other shard count, no other way into the
// store and no larger key count, and no comment here claims what any of those
// would take. The other two families run the small store alone, whose
// preparation is the small store's timed here without the probe.
//
// The bound is the guard's, because that is what fails a cell; the time is
// logged beside the allowance the projection charges, so that a reader can
// see where it sits against both.
func TestBatchPopulationFitsTheSetupBudget(t *testing.T) {
	if cellsRaceDetector || testing.CoverMode() != "" {
		t.Skip("the setup budget is a statement about the plain build the campaign runs; the race detector and a coverage build instrument every operation the population makes, and the guard in harness.Setup holds the budget at run time")
	}
	for _, e := range batchEngines() {
		for _, size := range []batchShape{
			{Keys: batchSmallKeys, Shards: batchSmallShards},
			{Keys: batchLargeKeys, Shards: batchLargeShards},
		} {
			p := batchGetManyParams{
				batchShape: batchShape{Engine: e.name, Keys: size.Keys, Shards: size.Shards},
				Batch:      batchSizes()[len(batchSizes())-1], Hit: 50, Arm: batchArmGetMany,
			}
			t.Run(p.prefix(), func(t *testing.T) {
				start := time.Now()
				ps := batchPrepareGetMany(t, e, p)
				took := time.Since(start)
				_ = ps.store.Close()
				t.Logf("the preparation took %v of the %v setup budget and the %v allowance", took.Round(time.Millisecond), harness.SetupBudget, harness.SetupAllowance)
				if took > harness.SetupBudget {
					t.Errorf("the preparation took %v, over the %v setup budget; populate fewer keys or populate them faster", took.Round(time.Millisecond), harness.SetupBudget)
				}
			})
		}
	}
}

// TestBatchCoalesceRowsDoWhatTheyClaim drives every mode and shape of the
// coalescing cell through the cell's own burst on both front ends, at a size a
// test affords and for several bursts, and holds each to the check the cell
// applies: every write reached the store where nothing can merge, the merge
// stayed within one per burst and one per write where it can, the table
// counted a publication per applied write where its front end publishes, and
// the last burst's keys hold the last value each was given.
func TestBatchCoalesceRowsDoWhatTheyClaim(t *testing.T) {
	const keys, n, depth, bursts = 512, 64, 16, 5
	ctx := context.Background()
	for _, e := range batchEngines() {
		for _, shape := range batchBurstShapes() {
			for _, mode := range batchWriterModes() {
				if mode.queued() {
					mode.Depth = depth
				}
				p := batchCoalesceParams{
					batchShape: batchShape{Engine: e.name, Keys: keys, Shards: batchSmallShards},
					Burst:      shape, N: n, batchWriterMode: mode,
				}
				t.Run(p.Name(), func(t *testing.T) {
					if err := p.config().Validate(memory.EngineDefault); err != nil {
						t.Fatalf("the store refuses the row's configuration: %v", err)
					}
					s, w := e.new(p.config())
					defer s.Close()
					names := p.keySet()
					values := batchValues()
					if err := batchPopulate(s, names, values[0]); err != nil {
						t.Fatal(err)
					}
					burst := batchBurst{shape: shape, n: n, keys: names, order: batchPermutation(keys), values: values}
					before := s.Stats()
					set, flush := s.Set, (func(context.Context) error)(nil)
					if p.queued() {
						set, flush = w.Set, s.Flush
					}
					for c := range bursts {
						if err := burst.write(ctx, c, set, flush); err != nil {
							t.Fatal(err)
						}
					}
					after := s.Stats()
					if err := burst.check(ctx, s, mode, bursts, after.Sets-before.Sets, after.Publications-before.Publications, e.publishes); err != nil {
						t.Error(err)
					}
				})
			}
		}
	}
}

// TestBatchContextRowsAreWhatTheyClaim builds a store each way and reads on
// each context through the copying read, and holds the outcome to the rule the
// cell applies: refused exactly on a cancelled context through a store that
// checks, and found everywhere else.
func TestBatchContextRowsAreWhatTheyClaim(t *testing.T) {
	for _, e := range batchEngines() {
		for _, name := range batchContexts() {
			for _, check := range batchChecks() {
				p := batchContextParams{batchShape: batchShape{Engine: e.name, Keys: 16, Shards: batchSmallShards}, Ctx: name, Check: check}
				t.Run(p.Name(), func(t *testing.T) {
					s, _ := e.new(p.config())
					defer s.Close()
					names := p.keySet()
					if err := batchPopulate(s, names, batchValues()[0]); err != nil {
						t.Fatal(err)
					}
					batchCheckContextRow(t, s, names[0], check)
					_, found, err := s.Get(batchContextFor(t, name), names[1])
					switch {
					case p.refuses() && !errors.Is(err, context.Canceled):
						t.Errorf("the row refuses every read and a read on the %s context returned %v", name, err)
					case !p.refuses() && (err != nil || !found):
						t.Errorf("the row serves every read and a read on the %s context returned found=%v, %v", name, found, err)
					}
				})
			}
		}
	}
}

// TestBatchContextCheckRowsAreWhatTheyClaim builds each context the check
// family runs on and holds its Err to the row's claim, nil on the two the
// store serves and the context's own cancellation on the third, and holds the
// three to three distinct concrete types, which is what keeps the compiler
// from resolving the cell's call to one of them and timing an empty loop.
func TestBatchContextCheckRowsAreWhatTheyClaim(t *testing.T) {
	types := map[string]string{}
	for _, name := range batchContexts() {
		ctx := batchContextFor(t, name)
		err := ctx.Err()
		switch {
		case name == batchCtxCancelled && !errors.Is(err, context.Canceled):
			t.Errorf("the %s context's Err is %v, and the row claims the context's own cancellation", name, err)
		case name != batchCtxCancelled && err != nil:
			t.Errorf("the %s context's Err is %v, and the row claims nil", name, err)
		}
		types[name] = fmt.Sprintf("%T", ctx)
	}
	for a, ta := range types {
		for b, tb := range types {
			if a < b && ta == tb {
				t.Errorf("the %s and %s contexts are both %s, and the check rows need the call left unresolved", a, b, ta)
			}
		}
	}
}

// TestBatchEnginesPublishAsTheyClaim writes one key on each front end and
// holds the engine's flag to the table's own publication counter: a front end
// that claims to publish per write moves the counter by one per write, and
// one that does not leaves it where it was. The coalescing rows hold their
// publication column to the flag, so a flag that did not match the table
// would fail every such row rather than one test.
func TestBatchEnginesPublishAsTheyClaim(t *testing.T) {
	const writes = 3
	ctx := context.Background()
	for _, e := range batchEngines() {
		t.Run(e.name, func(t *testing.T) {
			shape := batchShape{Engine: e.name, Keys: 16, Shards: batchSmallShards}
			s, _ := e.new(shape.config())
			defer s.Close()
			names := shape.keySet()
			values := batchValues()
			before := s.Stats().Publications
			for i := range writes {
				if err := s.Set(ctx, names[i], values[i%len(values)]); err != nil {
					t.Fatal(err)
				}
			}
			moved := s.Stats().Publications - before
			switch {
			case e.publishes && moved != writes:
				t.Errorf("%s claims a publication per write and its table counted %d for %d writes", e.name, moved, writes)
			case !e.publishes && moved != 0:
				t.Errorf("%s claims to publish nothing and its table counted %d for %d writes", e.name, moved, writes)
			}
		})
	}
}

// hashShards is the shard count every cell of this suite that depends on one
// runs at: the distribution and isolation cells bin over it, and the
// end-to-end cells on the sharded kinds configure their stores with it rather
// than taking the memory package's default. It is the value a caller who
// configures nothing gets, restated here because the package does not export
// it, and every cell that uses it both names it and passes it, so that when
// criteria 5 and 24 move the default a statistic taken at sixty-four
// can be told from one taken at the new value and a read measured at one can
// be lined up with a distribution measured at the same. The end-to-end cells
// on the trie, which has no partitions, neither name it nor pass it;
// hashUnshardedKinds says why.
const hashShards = 64

// hashGroups is how many group bins the distribution cells use for the bits
// the swiss tables index by. A shard of a hundred thousand keys over
// sixty-four shards holds about fifteen hundred entries, which the swiss table
// spreads over two hundred and fifty-six groups, eight bits above the control
// byte; four thousand bins read twelve, so that a hash whose bits are sound
// only up to the width one shard's table needs is still caught, and a bin
// still expects some two dozen keys, which is enough for the statistic to
// mean something.
const hashGroups = 4096

// hashCtrlBits is the width of the swiss table's control byte. The table
// takes its group index from the hash shifted right by this much and its
// control byte from the bits below it, so the distribution cells bin the same
// way. It restates memory/internal/swiss's ctrlBits, which that package does
// not export; if the layout there changes, the group and ctrl statistics here
// measure bits the table no longer reads, and this is where to look.
const hashCtrlBits = 7

// hashBuckets is how many bins the distribution cells use for the low bits
// the flat tables index by. The cache-line table is one bucket array over the
// whole store rather than one per shard, and at a hundred thousand keys it
// has thirty-two thousand buckets of six slots, so it reads fifteen bits; that
// is the widest slice of the low bits any probed table reads at this corpus,
// and the arena-indexed table's slot, the seqlock table's bucket and the
// trie's first three levels all fall inside it, so a corpus uniform over these
// bins is uniform over each of those. A bin expects three keys, which is what
// a bucket of that table holds, so the family is sparse by construction and
// its fullest bin is a few times its share for every hasher;
// BenchmarkHashDistribution says how to read it.
const hashBuckets = 1 << 15

// hashSegmentShift is where the directory kinds start reading their segment
// index: the bits just above the thirty-second, the low end of the half the
// shard is chosen from. The shard's multiply-shift reads the top of that half,
// so the two overlap only once a shard's directory has sixty-seven million
// segments, which no store this suite builds comes near. It restates
// memory/internal/dir's index, which that package does not export; if the
// directory moves where it reads, the segment statistic here measures bits it
// no longer reads, and this is where to look.
const hashSegmentShift = 32

// hashSegments is how many bins the distribution cells use for the bits the
// directory kinds take their segment from. A shard of a hundred thousand keys
// over sixty-four shards holds about fifteen hundred entries, which at the
// directory's default occupancy of sixty-four a segment is thirty-two
// segments, five bits; sixty-four bins read six, one more than a shard's
// directory would at this corpus, for the reason hashGroups reads more than a
// shard's table.
const hashSegments = 64

// hashCorpusKeys is how many keys the distribution and isolation cells hash,
// before the smoke scaling. A hundred thousand over sixty-four shards puts
// about fifteen hundred in each, which is enough that a chi-squared statistic
// means something and few enough that a pass over the corpus fits in a
// benchmark iteration.
const hashCorpusKeys = 100_000

// hashFunctionKeys is how many keys the per-hash cell cycles through. A power
// of two, so the loop indexes with a mask; large enough that the branch
// predictor is not handed one key over and over, which is what hashing a
// single key in a loop measures, and small enough to stay resident.
const hashFunctionKeys = 1024

// hashGetKeys is how many keys the end-to-end cell populates, before the smoke
// scaling. It is the smaller of the two counts the ratio sweeps use, and the
// setup budget is why it is not the larger. Two of the tables the hash reaches
// the probe of copy something on every write: the arena-indexed table clones
// its whole index for each key it adds, and the copy-on-write default clones
// its shard's map, so filling either grows with the square of a shard's
// occupancy, and at the larger count the first of them cannot be filled inside
// the budget by any route the store offers, because its atomic batch applies
// the same clone per key. At this count the store still holds more than a
// private cache does, so a longer probe still pays in misses, and the per-hash
// and distribution cells, which do not depend on the store's size, carry the
// rest of the criterion.
const hashGetKeys = 10_000

// hashValueLen is the length of the value every end-to-end cell stores, on a
// string key and on an int64 alike, so that a row on an integer key lines up
// with a row on a string key in everything but the key.
const hashValueLen = 64

// hashIntBase is where the integer corpus starts. Integer keys in practice are
// a sequence from a counter that has been running for a while, so the corpus
// is dense and sequential with some high bits set rather than counting up from
// one.
const hashIntBase = 1 << 40

// hashKeyLengths returns the key lengths the per-hash and end-to-end cells
// sweep, and the lengths the padded corpus is hashed at by the distribution
// and isolation cells. They are the design's, and 250 rather than the
// 256 that internal/hash's own benchmark uses because 250 is the portable key
// limit and the length a caller who fills it will actually hash.
func hashKeyLengths() []int { return []int{8, 16, 64, 250} }

// hashCandidate is one hasher under test.
type hashCandidate struct {
	// name is what the cell name records. It is also the name the generic
	// store's descriptor reports for the same hasher, which is how an int64
	// cell checks from the inside that its store took the route it is named
	// for.
	name string
	// new builds the hasher for byte-shaped keys, freshly seeded.
	new func() ihash.Hasher
	// path names the route an int64 takes to this hasher inside the generic
	// store, and intRoute is that route: the function the store hashes an
	// int64 with once it has been given the instance new built, restated here
	// because the store does not hand its hash function out. Both are unset
	// for a hasher the generic store refuses for a K, which is the two
	// published byte hashes, because their only entry points read bytes and
	// the store never renders a K as bytes; no store hashes an int64 through
	// them, so no cell here does either.
	path     string
	intRoute func(h ihash.Hasher) func(int64) uint64
}

// hashesInts reports whether a store hashes an int64 through this candidate,
// and so whether the integer corpus and the int64 end-to-end cells run on it.
func (c hashCandidate) hashesInts() bool { return c.intRoute != nil }

// hashCandidates returns the four hashers in a fixed order.
func hashCandidates() []hashCandidate {
	return []hashCandidate{
		{
			name: "maphash",
			new:  func() ihash.Hasher { return ihash.NewMaphash() },
			path: "comparable",
			intRoute: func(h ihash.Hasher) func(int64) uint64 {
				// The generic store's own construction under a Maphash it is
				// given: the comparable entry point over that instance's
				// seed, which is also what it builds for a nil Hasher over a
				// seed of its own.
				return ihash.Comparable[int64](h.(ihash.Maphash).Seed())
			},
		},
		{
			name: "xxh3",
			new:  func() ihash.Hasher { return ihash.NewXXH3() },
		},
		{
			name: "wyhash",
			new:  func() ihash.Hasher { return ihash.NewWyHash() },
		},
		{
			name: "mix64",
			new:  func() ihash.Hasher { return ihash.NewMix64Hasher() },
			path: "uint64",
			intRoute: func(h ihash.Hasher) func(int64) uint64 {
				// The generic store's route for a builtin integer: the word,
				// converted, through the finaliser under the instance's seed.
				m := h.(ihash.Mix64Hasher)
				return func(k int64) uint64 { return m.Uint64(uint64(k)) }
			},
		},
	}
}

// hashBound is a corpus bound to one hasher instance.
//
// The binding is made once, outside the timed region, so that inside it a
// cell does one call and one index per hash whichever route the key takes.
// The call is the same for every candidate, so the comparison holds; the
// absolute number carries it, and internal/hash's own benchmark is where the
// bare cost of a hash is.
type hashBound struct {
	// n is the number of items in the corpus.
	n int
	// at returns the hash of item i.
	at func(i int) uint64
	// check reports whether the hasher agrees with itself on item i by every
	// route it offers: Bytes against String for a byte-shaped key, which is
	// the invariant the engines rely on, and a repeated call for an integer,
	// which has one route and can only be checked for determinism.
	check func(i int) bool
}

// hashRepeats reports whether a hash comes out the same when taken twice. It
// is the only check an integer route offers, and it is a function rather than
// a comparison written in place because the comparison would read as one
// expression against itself, which it is not: the second call is the point.
func hashRepeats(f func() uint64) bool {
	first := f()
	return f() == first
}

// hashBindStrings binds a string corpus to a hasher.
func hashBindStrings(h ihash.Hasher, keys []string) hashBound {
	return hashBound{
		n:     len(keys),
		at:    func(i int) uint64 { return h.String(keys[i]) },
		check: func(i int) bool { return h.String(keys[i]) == h.Bytes([]byte(keys[i])) },
	}
}

// hashBindInts binds an integer corpus to the route a store takes to a hasher.
func hashBindInts(route func(int64) uint64, vals []int64) hashBound {
	return hashBound{
		n:     len(vals),
		at:    func(i int) uint64 { return route(vals[i]) },
		check: func(i int) bool { return hashRepeats(func() uint64 { return route(vals[i]) }) },
	}
}

// hashCorpus is one key set the distribution and isolation cells hash.
//
// A hash that ignores part of its input is invisible on random keys, because
// the part it reads is random too. The corpora are shaped so that each puts
// the variation somewhere a weak hash can miss it.
type hashCorpus struct {
	// name is what the cell name records.
	name string
	// klen is the key length in bytes, or zero for the integer corpus.
	klen int
	// keys builds n keys of length klen, or is nil for the integer corpus.
	keys func(klen, n int) []string
}

// hashCorpora returns the corpora in a fixed order.
//
// The padded corpus is the harness's own key set, "k" followed by a decimal
// index and padded with a repeated byte to the length: a common prefix, a few
// bytes of variation and a long constant tail, which is what every other cell
// in this package hashes and the shape that punishes a hash reading only its
// tail. It is swept at every length the end-to-end cells read at, because the
// criterion pairs a read latency with a distribution per key length and a
// length measured on one side only would have nothing to be paired with; the
// variation sits in a shorter fraction of the key at each step, and the
// longest is what a caller who fills the portable key limit hashes. The hex
// corpus is thirty-two hexadecimal characters drawn from the fixed seed, a
// session or request identifier, in which every byte varies but only in four
// bits. The integer corpus is dense and sequential, which is the shape a table
// indexing by the low bits of an unmixed integer clusters on, and it is hashed
// only by the candidates a store hashes an int64 through; hashCorporaFor is
// what leaves it out for the others.
func hashCorpora() []hashCorpus {
	lengths := hashKeyLengths()
	out := make([]hashCorpus, 0, len(lengths)+2)
	for _, klen := range lengths {
		out = append(out, hashCorpus{name: "padded", klen: klen, keys: hashPaddedKeys})
	}
	return append(out,
		hashCorpus{name: "hex", klen: 32, keys: hashHexKeys},
		hashCorpus{name: "int64"},
	)
}

// hashPaddedKeys builds the harness's key set at a length.
func hashPaddedKeys(klen, n int) []string {
	return harness.Params{Keys: n, KeyLen: klen}.KeySet()
}

// hashHexKeys builds n hexadecimal keys of length klen from the fixed seed.
func hashHexKeys(klen, n int) []string {
	const digits = "0123456789abcdef"
	r := rand.New(rand.NewPCG(harness.Seed, uint64(n)))
	out := make([]string, n)
	buf := make([]byte, klen)
	for i := range out {
		for j := range buf {
			buf[j] = digits[r.IntN(len(digits))]
		}
		out[i] = string(buf)
	}
	return out
}

// hashInts builds the integer corpus.
func hashInts(n int) []int64 {
	out := make([]int64, n)
	for i := range out {
		out[i] = hashIntBase + int64(i)
	}
	return out
}

// hashCorporaFor returns the corpora a candidate hashes: every one for a
// hasher a store hashes an int64 through, and the string corpora alone for a
// hasher no store does. A distribution of a hash over a corpus no store hands
// it would have no latency row to be paired with, which is half a row that
// cannot be judged; TestHashEveryIntegerRowIsPaired holds the two halves
// together.
func hashCorporaFor(c hashCandidate) []hashCorpus {
	all := hashCorpora()
	if c.hashesInts() {
		return all
	}
	out := make([]hashCorpus, 0, len(all))
	for _, k := range all {
		if k.keys != nil {
			out = append(out, k)
		}
	}
	return out
}

// bind builds the corpus and binds it to a fresh instance of the candidate, an
// integer corpus by the route a store takes to that candidate. It fails the
// cell rather than inventing a route for a candidate that has none, so that
// the number a cell reports is always of a function some store runs.
func (k hashCorpus) bind(b *testing.B, c hashCandidate, n int) hashBound {
	b.Helper()
	if k.keys == nil {
		if !c.hashesInts() {
			b.Fatalf("no store hashes an int64 through %s, and the integer corpus was bound to it", c.name)
		}
		return hashBindInts(c.intRoute(c.new()), hashInts(n))
	}
	return hashBindStrings(c.new(), k.keys(k.klen, n))
}

// label renders the corpus for a cell name, including the route an integer
// takes, because that route is part of what was measured.
func (k hashCorpus) label(c hashCandidate) string {
	if k.keys == nil {
		return "corpus=int64/path=" + c.path
	}
	return "corpus=" + k.name + "/klen=" + strconv.Itoa(k.klen)
}

// hashCell is one sub-benchmark: its name and what it runs. The benchmarks
// build their cells through functions that return these so that the tests of
// name uniqueness and of the registered count enumerate exactly what the
// benchmarks run.
type hashCell struct {
	name string
	run  func(b *testing.B)
}

// hashRunCells runs a list of cells under their names.
func hashRunCells(b *testing.B, cells []hashCell) {
	b.Helper()
	for _, c := range cells {
		b.Run(c.name, c.run)
	}
}

// BenchmarkHashFunction measures the cost of one hash, per hasher, at each key
// length and, for the hashers a store hashes an int64 through, for an int64.
//
// It decides nothing on its own, and the reason is the one this whole file
// exists for: a hash that is cheap here and clusters costs more in the table
// than it saved. It is in the suite so that the campaign's tables show the
// hash's own cost beside the end-to-end number it has to be read against.
func BenchmarkHashFunction(b *testing.B) { hashRunCells(b, hashFunctionCells()) }

// hashFunctionCells builds the per-hash cells.
func hashFunctionCells() []hashCell {
	candidates, lengths := hashCandidates(), hashKeyLengths()
	out := make([]hashCell, 0, len(candidates)*(len(lengths)+1))
	for _, c := range candidates {
		for _, klen := range lengths {
			out = append(out, hashCell{
				name: "hasher=" + c.name + "/key=string/klen=" + strconv.Itoa(klen),
				run: func(b *testing.B) {
					runHashFunction(b, klen, func() hashBound {
						return hashBindStrings(c.new(), hashPaddedKeys(klen, hashFunctionKeys))
					})
				},
			})
		}
		if !c.hashesInts() {
			continue
		}
		out = append(out, hashCell{
			name: "hasher=" + c.name + "/key=int64/path=" + c.path,
			run: func(b *testing.B) {
				runHashFunction(b, 8, func() hashBound {
					return hashBindInts(c.intRoute(c.new()), hashInts(hashFunctionKeys))
				})
			},
		})
	}
	return out
}

// runHashFunction times one hash per iteration over a corpus that bind builds
// under the setup guard.
//
// The corpus is cycled with a mask, so the loop body is one index, one call
// and one exclusive-or into a local that the sink consumes afterwards. A
// sample is hashed before the loop and again after it, and the two must agree,
// which is what catches a hasher that is not deterministic or a loop that was
// optimised into not hashing.
func runHashFunction(b *testing.B, width int, bind func() hashBound) {
	b.Helper()
	var bound hashBound
	var before [4]uint64
	harness.Setup(b, func() {
		bound = bind()
		if bound.n&(bound.n-1) != 0 {
			b.Fatalf("the corpus has %d keys, which is not a power of two, so it cannot be cycled with a mask", bound.n)
		}
		before = hashSample(b, bound)
	})
	mask := bound.n - 1

	b.SetBytes(int64(width))
	b.ReportAllocs()
	var local uint64
	i := 0
	for b.Loop() {
		local ^= bound.at(i & mask)
		i++
	}
	b.StopTimer()
	sink = int(local)

	if after := hashSample(b, bound); after != before {
		b.Fatalf("the hasher gave different answers before and after the timed region: %x then %x", before, after)
	}
}

// hashSample hashes a fixed sample of a corpus and checks the hasher agrees
// with itself on each. It returns the hashes so a caller can compare two
// samples taken at different times.
func hashSample(b *testing.B, bound hashBound) [4]uint64 {
	b.Helper()
	var out [4]uint64
	for j := range out {
		i := j * (bound.n - 1) / (len(out) - 1)
		if !bound.check(i) {
			b.Fatalf("the hasher disagrees with itself on item %d, by route or by call", i)
		}
		out[j] = bound.at(i)
	}
	return out
}

// hashProbedKinds returns the engine kinds whose tables index by the hash the
// store hands them, so that the hash decides how far a read probes: the
// directory of swiss segments, whose segment, group and control byte come
// from it; the locked swiss table, whose group and control byte do; the trie,
// which takes five bits of it at every level; the cache-line table and the
// seqlock table, which take their bucket from it; and the arena-indexed
// table, whose slot and tag come from it. These are the kinds a hasher can
// be ranked on, because a hash that clusters lengthens their probes and one
// that spreads shortens them, and the end-to-end sweep runs every one.
// hashFamilyReaders says which bits of the hash each reads, in terms of the
// families the distribution cells bin.
//
// It is a list rather than a property read from the memory package because
// the package does not say how a table consumes the hash, and the test that
// places every engine kind is what holds the list to the kinds that exist.
func hashProbedKinds() []memory.EngineKind {
	return []memory.EngineKind{
		memory.EngineDirSwiss,
		memory.EngineHAMT,
		memory.EngineRMK,
		memory.EngineSwissLock,
		memory.EngineCLHT,
		memory.EngineSeqLock,
	}
}

// hashMapKinds returns the engine kinds whose tables are Go maps, or the
// standard library's sync.Map, each of which hashes the key again for itself
// with a hash of its own. On these the hash the store computes chooses the
// shard, and on the directory kind the segment, and reaches nothing else, so
// what a hasher changes on them is its own cost, which BenchmarkHashFunction
// reports, and how evenly it fills the shards, which the shard family of
// BenchmarkHashDistribution reports. Nine end-to-end columns of those two
// numbers would be the same two numbers nine times, so the sweep runs only the
// ones [hashControlKinds] keeps.
func hashMapKinds() []memory.EngineKind {
	return []memory.EngineKind{
		memory.EngineCOW,
		memory.EngineStriped,
		memory.EngineCOWSingle,
		memory.EngineDirMap,
		memory.EngineFreeze,
		memory.EngineDelta,
		memory.EngineCOWRCU,
		memory.EngineSyncMap,
		memory.EngineMutexMap,
	}
}

// hashControlKinds returns the map-table kinds the end-to-end sweep keeps:
// the two shipped defaults, so that the decision can say what the
// choice of hash does to the read a caller of the library actually gets,
// which on a table that does not consume the hash should be the hash's own
// cost and nothing more. Every kind here is one of [hashMapKinds], and the
// placement test holds that.
func hashControlKinds() []memory.EngineKind {
	return []memory.EngineKind{memory.EngineCOW, memory.EngineStriped}
}

// hashUnshardedKinds returns the swept kinds that have no partitions, so that
// the end-to-end cells on them neither pass a shard count nor name one. The
// trie is the only one: its readers take no lock and its writers serialise
// on the root, so there is nothing for a count to divide, and the memory
// package accepts a shard count for it and the table reports one. A cell that
// named sixty-four on it would carry a number the store never ran at, and a
// reader lining that cell up with a distribution binned at sixty-four would
// be lining up two things the trie never did.
//
// It is a list rather than a property read from the memory package for the
// reason hashProbedKinds is one: the package does not publish a byte store's
// shard count, so the fact is stated here, where the trie's own documentation
// of it can be checked against, and the placement test holds the list to
// kinds the sweep runs.
func hashUnshardedKinds() []memory.EngineKind {
	return []memory.EngineKind{memory.EngineHAMT}
}

// hashSharded reports whether the end-to-end cells on a kind pass the shard
// count to the store and carry it in their name.
func hashSharded(kind memory.EngineKind) bool {
	return !slices.Contains(hashUnshardedKinds(), kind)
}

// hashGetKinds returns the engine kinds the end-to-end sweep runs, the probed
// kinds and the controls, in the memory package's order so that the columns
// fall in the order every other table uses.
func hashGetKinds() []memory.EngineKind {
	in := map[memory.EngineKind]bool{}
	for _, kind := range hashProbedKinds() {
		in[kind] = true
	}
	for _, kind := range hashControlKinds() {
		in[kind] = true
	}
	out := make([]memory.EngineKind, 0, len(in))
	for _, kind := range memory.EngineKinds() {
		if in[kind] {
			out = append(out, kind)
		}
	}
	return out
}

// hashEngine is one engine the end-to-end cell builds, as the memory package
// names it and as the engines package names it.
type hashEngine struct {
	kind    memory.EngineKind
	factory engines.Factory
}

// hashEngines returns the engines the end-to-end sweep runs, each paired with
// its registration in the engines package.
//
// A kind the lookup misses is left out here and reported by the placement
// test, so that the sweep never measures a store under a name no other table
// uses. The evicting kind takes a hasher too and is in no list, because
// ranking it needs the bound and the policy the cache suite fixes, and
// repeating those here would be a second copy of that suite's configuration;
// the hash's effect on it is the shard choice, which is the same function
// every kind here uses.
func hashEngines() []hashEngine {
	kinds := hashGetKinds()
	out := make([]hashEngine, 0, len(kinds))
	for _, kind := range kinds {
		f, ok := hashEngineFactory(kind)
		if !ok || f.Class != engines.ClassMap {
			continue
		}
		out = append(out, hashEngine{kind: kind, factory: f})
	}
	return out
}

// hashEngineFactory finds the engines package's registration of a kind, so
// that the end-to-end cells carry the same engine names as every other table
// and a reader can put the two side by side.
//
// The engines package builds its stores from a kind and does not say which
// kind a factory came from, so the name is derived here by the convention that
// package documents: the two shipped defaults under the constructors' names
// and every other kind under its own name with the candidate prefix. The
// lookup is what keeps that honest: a kind whose derived name is not
// registered is reported absent rather than measured under a name nothing
// else uses.
func hashEngineFactory(kind memory.EngineKind) (engines.Factory, bool) {
	name := "mem-" + kind.String()
	switch kind {
	case memory.EngineDefault:
		// Resolves to one of the others; measuring it would measure that one
		// twice under two names.
		return engines.Factory{}, false
	case memory.EngineCOW:
		name = "readmostly"
	case memory.EngineStriped:
		name = "balanced"
	default:
	}
	return engines.Lookup(name)
}

// hashNewStore builds a store of one kind with one hasher at the suite's shard
// count, through whichever front end can serve the kind.
//
// The shard count is passed rather than left to the package's default so that
// the value the cell's name carries is the value the store ran at, and so that
// a read measured here is binned the same way as the distribution the
// criterion pairs it with. On a kind without partitions it is neither passed
// nor named, because the store would accept it and run at one whatever was
// passed; hashUnshardedKinds says which kind that is and why.
//
// Which front end serves the kind comes from Config.Validate, the same way the
// engines package decides it, because the memory package is the one that
// knows which tables have a snapshot. This is the second place that decision
// is made and it exists because a factory there takes an entry count and
// nothing else.
func hashNewStore(kind memory.EngineKind, h ihash.Hasher, expected int) iqkvs.ManagedStore {
	cfg := memory.Config{ExpectedEntries: expected, Engine: kind, Hasher: h}
	if hashSharded(kind) {
		cfg.Shards = hashShards
	}
	if cfg.Validate(memory.EngineCOW) == nil {
		return memory.NewReadMostly(cfg)
	}
	return memory.NewBalanced(cfg)
}

// BenchmarkHashGet measures a read through the whole store, per hasher, per
// engine, at each key length.
//
// This is the number the decision is made from. The hash is on every read,
// and its quality decides how far a read probes in a table that indexes by
// it: a hash that clusters lengthens the probe and one that spreads shortens
// it, and by how much depends on the table, which is why every table that
// consumes the hash is here rather than one representative. A Go map hashes
// the key again for itself, so on the two shipped defaults, which are here as
// controls, the hash decides the shard and its own cost is all a hasher can
// change; the other map-table kinds would show the same and are left out.
//
// The reads all hit, the trace is uniform, and there are no writes, so what a
// cell measures is the read path with the hasher varied and nothing else.
//
// The int64 cells are the same read through the only stores that take an
// int64, the two structures of memory/generic, for the hashers the generic
// store hashes an int64 through; hashIntEngines says what a hasher can change
// on them, and the cells on the byte engines above say nothing about an int64
// because no byte engine takes one.
func BenchmarkHashGet(b *testing.B) { hashRunCells(b, hashGetCells()) }

// hashGetCells builds the end-to-end cells: the string sweep over the byte
// engines, then the int64 sweep over the generic stores.
func hashGetCells() []hashCell {
	candidates, kinds, lengths := hashCandidates(), hashEngines(), hashKeyLengths()
	out := make([]hashCell, 0, len(candidates)*len(kinds)*len(lengths))
	for _, c := range candidates {
		for _, e := range kinds {
			for _, klen := range lengths {
				p := harness.Params{
					Engine: e.factory.Name, Keys: scaleKeys(hashGetKeys), KeyLen: klen,
					ValueLen: hashValueLen, Dist: harness.Uniform, HitRate: 100,
				}
				out = append(out, hashCell{
					name: "hasher=" + c.name + "/" + hashGetLabel(p, hashSharded(e.kind)),
					run:  func(b *testing.B) { runHashGet(b, c, e, p) },
				})
			}
		}
	}
	return append(out, hashIntGetCells()...)
}

// hashGetLabel renders a read-only cell's parameters in the harness's style,
// with the shard count the store is built at after them when the store is
// built at one.
//
// The harness renders a cell through Params.Name, which records a ratio and a
// write type because every cell it was written for has both. These cells have
// neither, and a ratio label that means "writes only" on a cell that writes
// nothing would be a name that lies, so the parameters that apply are rendered
// here in the same key=value form. The shard count is not a harness parameter
// at all, and it is in the name because the distribution cells name it and a
// number a reader has to line up across two families has to be in both. It is
// left out on a kind without partitions for the same reason the ratio is: a
// name carries what the cell ran at, and such a store ran at no shard count.
func hashGetLabel(p harness.Params, sharded bool) string {
	label := "engine=" + p.Engine +
		"/keys=" + strconv.Itoa(p.Keys) +
		"/klen=" + strconv.Itoa(p.KeyLen) +
		"/val=" + strconv.Itoa(p.ValueLen) +
		"/dist=" + string(p.Dist)
	if sharded {
		label += "/shards=" + strconv.Itoa(hashShards)
	}
	return label
}

// runHashGet runs one end-to-end read cell.
//
// The store is built, populated and read back under the setup guard, and the
// trace is generated there too. A sample of keys is read back before and after
// the timed region, and every read inside it must hit, so that a cell reading
// a store that lost its keys or a hasher whose String and Bytes disagree fails
// here rather than reporting a fast miss.
func runHashGet(b *testing.B, c hashCandidate, e hashEngine, p harness.Params) {
	b.Helper()
	skipIfTooLargeToPopulate(b, e.factory, p.Keys)

	// The other cells reach the store through the engines package, which
	// holds a background context, and a cancellable context would put a mutex
	// on every read's context check. This is the same context they use.
	ctx := context.Background()
	var s iqkvs.ManagedStore
	var keys []string
	var value []byte
	var trace harness.Trace
	harness.Setup(b, func() {
		s = hashNewStore(e.kind, c.new(), p.Keys)
		b.Cleanup(func() { _ = s.Close() })
		keys = p.KeySet()
		value = p.Value()
		for _, k := range keys {
			if err := s.Set(ctx, k, value); err != nil {
				b.Fatal(err)
			}
		}
		trace = harness.NewTrace(p.Dist, p.Keys, 1<<16)
		hashVerifyStore(b, ctx, s, keys, value)
	})

	local, missed, i := 0, 0, 0
	b.ReportAllocs()
	for b.Loop() {
		v, ok, err := s.Get(ctx, keys[trace.At(i)])
		if err != nil {
			b.Fatal(err)
		}
		{

			takeBranch := ok
			if takeBranch {
				local += len(v)
			}
			if !takeBranch {
				missed++
			}
		}
		i++
	}
	b.StopTimer()
	sink = local

	if missed > 0 {
		b.Fatalf("%d of %d reads missed a key that was written; this cell measures hits", missed, i)
	}
	hashVerifyStore(b, ctx, s, keys, value)
}

// hashVerifyStore reads a sample of keys back and checks each was found with
// a value of the right length.
func hashVerifyStore(b *testing.B, ctx context.Context, s iqkvs.Store, keys []string, value []byte) {
	b.Helper()
	for i := 0; i < len(keys); i += max(len(keys)/16, 1) {
		v, ok, err := s.Get(ctx, keys[i])
		if err != nil {
			b.Fatal(err)
		}
		if err := harness.Verify(value, v, ok); err != nil {
			b.Fatalf("key %d: %v", i, err)
		}
	}
}

// hashIntStore is what the int64 end-to-end cells drive: the generic store's
// own calls; the description that says which route its keys took, so that a
// cell can check from the inside that its store hashes by the candidate the
// cell is named for; and the walk, which the test that ties the cells' route
// to the store's reads shards off.
type hashIntStore interface {
	generic.Store[int64, []byte]
	Descriptor() generic.Descriptor
	All() iter.Seq2[int64, []byte]
}

// hashIntEngine is one structure of the generic store the int64 end-to-end
// cells build: the name its rows carry, the engine kind the structure is the
// generic form of, which is what its constructor validates a configuration
// for, and the constructor over an int64 key.
type hashIntEngine struct {
	name string
	kind memory.EngineKind
	new  func(cfg generic.Config[[]byte]) hashIntStore
}

// hashIntEngines returns the stores the int64 end-to-end sweep runs, which
// are the two structures of memory/generic, because they are the only stores
// that take an int64 key: every byte engine takes a string.
//
// Both are map tables. A Go map hashes the key again for itself, so on them
// the hash the store computes chooses the shard and reaches nothing else,
// exactly as on the two controls of the string sweep, and what a hasher
// changes on an int64 is its own cost and how evenly it fills the shards. That
// is a fact about the stores and not a cut this sweep makes: no table that
// indexes by the store's hash holds a K, so those two things are all any
// store lets a hasher change on an integer key, and the int64 half of the
// criterion is ranked on them.
//
// The names are the statistics suite's for the same stores, under its prefix,
// so that a row here lines up with the same store's row there; no sweep in
// the engines package names a generic store.
func hashIntEngines() []hashIntEngine {
	return []hashIntEngine{
		{
			name: statsGenericPrefix + "readmostly",
			kind: memory.EngineCOW,
			new:  func(cfg generic.Config[[]byte]) hashIntStore { return generic.NewReadMostly[int64, []byte](cfg) },
		},
		{
			name: statsGenericPrefix + "balanced",
			kind: memory.EngineStriped,
			new:  func(cfg generic.Config[[]byte]) hashIntStore { return generic.NewBalanced[int64, []byte](cfg) },
		},
	}
}

// hashIntConfig is the configuration an int64 store is built with: the size,
// the suite's shard count, for the reason hashNewStore passes it, and the
// hasher, and nothing else, so that the only thing varying between two rows
// on one store is the hasher.
func hashIntConfig(h ihash.Hasher, expected int) generic.Config[[]byte] {
	return generic.Config[[]byte]{Memory: memory.Config{ExpectedEntries: expected, Shards: hashShards, Hasher: h}}
}

// hashIntGetCells builds the int64 end-to-end cells: every hasher a store
// hashes an int64 through, on every store that takes one, at the key count
// the string sweep runs at so that the rows line up.
func hashIntGetCells() []hashCell {
	candidates, stores := hashCandidates(), hashIntEngines()
	out := make([]hashCell, 0, len(candidates)*len(stores))
	n := scaleKeys(hashGetKeys)
	for _, c := range candidates {
		if !c.hashesInts() {
			continue
		}
		for _, e := range stores {
			out = append(out, hashCell{
				name: "hasher=" + c.name + "/" + hashIntGetLabel(e, n, c),
				run:  func(b *testing.B) { runHashIntGet(b, c, e, n) },
			})
		}
	}
	return out
}

// hashIntGetLabel renders an int64 cell's parameters as hashGetLabel renders
// a string cell's, with the key's type and its route to the hasher where the
// string cell has the key's length, which is how the per-hash cells name the
// same thing, and the shard count last because both generic structures are
// partitioned and were built at it.
func hashIntGetLabel(e hashIntEngine, n int, c hashCandidate) string {
	return "engine=" + e.name +
		"/keys=" + strconv.Itoa(n) +
		"/key=int64/path=" + c.path +
		"/val=" + strconv.Itoa(hashValueLen) +
		"/dist=" + string(harness.Uniform) +
		"/shards=" + strconv.Itoa(hashShards)
}

// runHashIntGet runs one int64 end-to-end read cell.
//
// It is runHashGet over a store that takes an int64: built, populated and read
// back under the setup guard, every read inside the timed region a hit, and a
// sample read back again afterwards. One check is this cell's own. The store's
// descriptor must name the hasher the cell is named for, because the generic
// store honours a hasher by its type, and a cell that had quietly been given
// the default route would be a row for the wrong hasher.
func runHashIntGet(b *testing.B, c hashCandidate, e hashIntEngine, n int) {
	b.Helper()
	var s hashIntStore
	var keys []int64
	var value []byte
	var trace harness.Trace
	harness.Setup(b, func() {
		s = e.new(hashIntConfig(c.new(), n))
		b.Cleanup(func() { _ = s.Close() })
		if got := s.Descriptor().Hasher; got != c.name {
			b.Fatalf("the store hashes its keys by %q and the cell is named for %q", got, c.name)
		}
		keys = hashInts(n)
		value = harness.Params{ValueLen: hashValueLen}.Value()
		for _, k := range keys {
			if err := s.Set(k, value); err != nil {
				b.Fatal(err)
			}
		}
		trace = harness.NewTrace(harness.Uniform, n, 1<<16)
		hashVerifyIntStore(b, s, keys, value)
	})

	local, missed, i := 0, 0, 0
	b.ReportAllocs()
	for b.Loop() {
		{
			v, ok := s.Get(keys[trace.At(i)])
			takeBranch := ok
			if takeBranch {
				local += len(v)
			}
			if !takeBranch {
				missed++
			}
		}
		i++
	}
	b.StopTimer()
	sink = local

	if missed > 0 {
		b.Fatalf("%d of %d reads missed a key that was written; this cell measures hits", missed, i)
	}
	hashVerifyIntStore(b, s, keys, value)
}

// hashVerifyIntStore is hashVerifyStore for a store that takes an int64.
func hashVerifyIntStore(b *testing.B, s generic.Store[int64, []byte], keys []int64, value []byte) {
	b.Helper()
	for i := 0; i < len(keys); i += max(len(keys)/16, 1) {
		v, ok := s.Get(keys[i])
		if err := harness.Verify(value, v, ok); err != nil {
			b.Fatalf("key %d: %v", i, err)
		}
	}
}

// hashBins is one way the engines consume a hash: which bits they read and
// how many values those bits are folded to.
type hashBins struct {
	// name is the metric prefix.
	name string
	// bins is the number of values.
	bins int
	// index folds a hash to a bin, exactly as the consumer does.
	index func(h uint64) int
	// expect is the share of keys a uniform hash would put in a bin. It is a
	// function because one consumer is not uniform by design.
	expect func(bin int) float64
}

// hashBinFamilies returns the consumers of a hash, each binning the bits it
// reads, folded as it folds them.
//
// Six, one per fold. The shard is chosen from the top thirty-two bits by
// hash.Shard, on every sharded kind. The directory kinds take their segment
// from the bits just above the thirty-second, the low end of the half the
// shard's multiply-shift reads the top of. The swiss tables, the directory's
// segments and the locked kind's shards alike, take their group from the bits
// above the control byte and the control byte from the bits below it. The
// cache-line table takes its tag from hash.Fingerprint, which never yields
// zero and so gives one value twice the share of the others. And the flat
// tables take their bucket from the low bits: the cache-line table over the
// whole store, the arena-indexed and seqlock tables per shard, the latter from
// bit one up because bit zero is its claim mark, and the trie five at a time
// from the bottom, one level each. At this corpus the cache-line table reads
// the widest slice of those and the others fall inside it, so one family
// binned at its width is the joint of all of them, and a corpus uniform over
// the joint is uniform over every slice of it. A hash can be uniform in one
// of these families and not in another, and the store would see the second,
// so all six are reported; hashFamilyReaders says which kinds read which.
//
// One thing a probed table reads is not binned. The arena-indexed table's tag
// is the top thirty-two bits whole, compared and never indexed, so there is
// nothing to bin; what matters is that it varies within a shard, which is
// that the bits below the shard's vary, and the segment family reads the
// bottom six of those.
func hashBinFamilies() []hashBins {
	uniform := func(bins int) func(int) float64 {
		share := 1 / float64(bins)
		return func(int) float64 { return share }
	}
	return []hashBins{
		{
			name:   "shard",
			bins:   hashShards,
			index:  func(h uint64) int { return ihash.Shard(h, hashShards) },
			expect: uniform(hashShards),
		},
		{
			name:   "segment",
			bins:   hashSegments,
			index:  func(h uint64) int { return int((h >> hashSegmentShift) & (hashSegments - 1)) },
			expect: uniform(hashSegments),
		},
		{
			name:   "group",
			bins:   hashGroups,
			index:  func(h uint64) int { return int((h >> hashCtrlBits) & (hashGroups - 1)) },
			expect: uniform(hashGroups),
		},
		{
			name:   "ctrl",
			bins:   1 << hashCtrlBits,
			index:  func(h uint64) int { return int(h & (1<<hashCtrlBits - 1)) },
			expect: uniform(1 << hashCtrlBits),
		},
		{
			name:   "bucket",
			bins:   hashBuckets,
			index:  func(h uint64) int { return int(h & (hashBuckets - 1)) },
			expect: uniform(hashBuckets),
		},
		{
			name:  "tag",
			bins:  256,
			index: func(h uint64) int { return int(ihash.Fingerprint(h)) },
			expect: func(bin int) float64 {
				switch bin {
				case 0:
					return 0
				case 1:
					return 2.0 / 256
				default:
					return 1.0 / 256
				}
			},
		},
	}
}

// hashFamilyReaders returns, for every probed kind, the families of
// hashBinFamilies whose bits its table reads on a probe, so that the claim
// that every probed kind has a distribution row is a list a test checks
// rather than a sentence. The cache-line table and the trie read no shard:
// the first indexes one bucket array over the whole store and partitions only
// its sweep, and the second has one partition. The controls are not here,
// because a Go map hashes the key again for itself and the shard is all of
// the store's hash they read.
//
// It is a list for the reason hashProbedKinds is one: the memory package does
// not say which bits of the hash a table reads, so this file states it from
// the tables' own documentation and a test holds the statement to the
// families that exist.
func hashFamilyReaders() map[memory.EngineKind][]string {
	return map[memory.EngineKind][]string{
		memory.EngineDirSwiss:  {"shard", "segment", "group", "ctrl"},
		memory.EngineHAMT:      {"bucket"},
		memory.EngineRMK:       {"shard", "bucket"},
		memory.EngineSwissLock: {"shard", "group", "ctrl"},
		memory.EngineCLHT:      {"bucket", "tag"},
		memory.EngineSeqLock:   {"shard", "bucket"},
	}
}

// BenchmarkHashDistribution measures how evenly each hasher spreads each
// corpus over the bits each consumer reads.
//
// It reports and does not assert, because the criterion is "acceptable" and
// what is acceptable is for the decision to say with the numbers in
// front of it. Three metrics per consumer: chi2/df, the chi-squared statistic
// over its degrees of freedom, which is one for a hash indistinguishable from
// uniform; sigma, how many standard deviations the statistic sits from that,
// so that a reader need not know the degrees of freedom to judge it, and a
// magnitude above three is worth explaining; and max/exp, the fullest bin
// against its expected share, which for the shard family is how much more
// than its share the worst shard of a store holds. The first two hold their
// meaning however sparse a family is, because the statistic's expectation and
// spread depend on the bin count and not on the share; the third does not, and
// in the bucket family, where a bin expects three keys, the fullest bin is a
// few times its share for a hash that is perfectly uniform, so that number is
// read across hashers in one family and never against one.
//
// The timed loop hashes the whole corpus, so ns/op is one pass over it and the
// statistics are computed from the last pass.
func BenchmarkHashDistribution(b *testing.B) { hashRunCells(b, hashDistributionCells()) }

// hashDistributionCells builds the distribution cells.
func hashDistributionCells() []hashCell {
	candidates := hashCandidates()
	out := make([]hashCell, 0, len(candidates)*len(hashCorpora()))
	n := scaleKeys(hashCorpusKeys)
	for _, c := range candidates {
		for _, k := range hashCorporaFor(c) {
			out = append(out, hashCell{
				name: "hasher=" + c.name + "/" + k.label(c) +
					"/keys=" + strconv.Itoa(n) + "/shards=" + strconv.Itoa(hashShards),
				run: func(b *testing.B) { runHashDistribution(b, c, k, n) },
			})
		}
	}
	return out
}

// runHashDistribution runs one distribution cell.
func runHashDistribution(b *testing.B, c hashCandidate, k hashCorpus, n int) {
	b.Helper()
	var bound hashBound
	var hashes []uint64
	var before [4]uint64
	harness.Setup(b, func() {
		bound = k.bind(b, c, n)
		hashes = make([]uint64, n)
		before = hashSample(b, bound)
	})

	b.ReportAllocs()
	for b.Loop() {
		for i := range hashes {
			hashes[i] = bound.at(i)
		}
	}
	b.StopTimer()

	var local uint64
	for _, h := range hashes {
		local ^= h
	}
	sink = int(local)
	if after := hashSample(b, bound); after != before {
		b.Fatalf("the hasher gave different answers before and after the timed region: %x then %x", before, after)
	}
	for j, h := range before {
		if got := hashes[j*(n-1)/(len(before)-1)]; got != h {
			b.Fatalf("the last pass recorded %x for a sampled key that hashes to %x", got, h)
		}
	}

	for _, f := range hashBinFamilies() {
		chi2df, sigma, worst := hashChiSquared(b, hashes, f)
		b.ReportMetric(chi2df, f.name+".chi2/df")
		b.ReportMetric(sigma, f.name+".sigma")
		b.ReportMetric(worst, f.name+".max/exp")
	}
}

// hashChiSquared bins the hashes one way and returns the chi-squared statistic
// over its degrees of freedom, that statistic's distance from its expectation
// in standard deviations, and the fullest bin against its expected occupancy.
//
// A bin with no expected share is skipped and must be empty; the tag family
// has one, and a key landing in it would mean the fingerprint function
// changed underneath this cell.
func hashChiSquared(b *testing.B, hashes []uint64, f hashBins) (chi2df, sigma, worst float64) {
	b.Helper()
	counts := make([]int, f.bins)
	for _, h := range hashes {
		counts[f.index(h)]++
	}
	n := float64(len(hashes))
	chi2, df := 0.0, -1
	for i, c := range counts {
		e := f.expect(i) * n
		if e == 0 {
			if c != 0 {
				b.Fatalf("%s bin %d expects no keys and received %d", f.name, i, c)
			}
			continue
		}
		d := float64(c) - e
		chi2 += d * d / e
		worst = max(worst, float64(c)/e)
		df++
	}
	if df < 1 {
		b.Fatalf("%s has %d degrees of freedom, which is no test at all", f.name, df)
	}
	return chi2 / float64(df), (chi2 - float64(df)) / math.Sqrt(2*float64(df)), worst
}

func BenchmarkHashSeedIsolation(b *testing.B) { hashRunCells(b, hashSeedIsolationCells()) }

// hashSeedIsolationCells builds the seed isolation cells.
func hashSeedIsolationCells() []hashCell {
	candidates := hashCandidates()
	out := make([]hashCell, 0, len(candidates)*len(hashCorpora()))
	n := scaleKeys(hashCorpusKeys)
	for _, c := range candidates {
		for _, k := range hashCorporaFor(c) {
			out = append(out, hashCell{
				name: "hasher=" + c.name + "/" + k.label(c) +
					"/keys=" + strconv.Itoa(n) + "/shards=" + strconv.Itoa(hashShards),
				run: func(b *testing.B) { runHashSeedIsolation(b, c, k, n) },
			})
		}
	}
	return out
}

// runHashSeedIsolation runs one seed isolation cell.
//
// Two bindings of the same corpus to the same candidate are two instances
// built the way two stores are built, each drawing its own seed. The timed
// loop computes both instances' shard for every key, so ns/op is two passes
// over the corpus, and the statistics come from the last pass.
func runHashSeedIsolation(b *testing.B, c hashCandidate, k hashCorpus, n int) {
	b.Helper()
	var first, second hashBound
	var shardA, shardB []int
	var before [2][4]uint64
	harness.Setup(b, func() {
		first, second = k.bind(b, c, n), k.bind(b, c, n)
		shardA, shardB = make([]int, n), make([]int, n)
		before = [2][4]uint64{hashSample(b, first), hashSample(b, second)}
	})

	b.ReportAllocs()
	for b.Loop() {
		for i := range n {
			shardA[i] = ihash.Shard(first.at(i), hashShards)
			shardB[i] = ihash.Shard(second.at(i), hashShards)
		}
	}
	b.StopTimer()

	if after := [2][4]uint64{hashSample(b, first), hashSample(b, second)}; after != before {
		b.Fatalf("a hasher gave different answers before and after the timed region: %x then %x", before, after)
	}

	agree := 0
	flood := 0
	var landed [hashShards]int
	for i := range n {
		if shardA[i] == shardB[i] {
			agree++
		}
		if shardA[i] == 0 {
			flood++
			landed[shardB[i]]++
		}
	}
	sink = agree + flood
	if flood == 0 {
		b.Fatalf("the first instance put no key of %d in shard 0, so there is no flood set to follow", n)
	}
	worst := 0
	for _, l := range landed {
		worst = max(worst, l)
	}
	carried := float64(worst) / float64(flood)

	b.ReportMetric(float64(agree)/float64(n), "agree/key")
	b.ReportMetric(carried, "carried/key")
	b.ReportMetric(1/float64(hashShards), "expect/key")
	if carried > 0.5 {
		b.Errorf("%.0f%% of the %d keys one instance put in shard 0 landed in one shard of another instance; the seed is not isolating stores",
			100*carried, flood)
	}
}

// hashCellPaths returns the full name of every cell this suite runs, as go
// test prints it, benchmark function first. The tests of name uniqueness and
// of the registered count both walk it, so that the two hold the same list.
func hashCellPaths() []string {
	lists := []struct {
		bench string
		cells []hashCell
	}{
		{"BenchmarkHashFunction", hashFunctionCells()},
		{"BenchmarkHashGet", hashGetCells()},
		{"BenchmarkHashDistribution", hashDistributionCells()},
		{"BenchmarkHashSeedIsolation", hashSeedIsolationCells()},
	}
	var out []string
	for _, l := range lists {
		for _, c := range l.cells {
			out = append(out, l.bench+"/"+c.name)
		}
	}
	return out
}

// TestHashCellNamesAreUnique fails if two cells of this suite would produce
// the same name, or if a benchmark of the suite would run none.
//
// The cells here are named by this file rather than by Params.Name, so the
// uniqueness test in cells_test.go does not cover them, and two cells with
// one name is a result nobody can attribute.
func TestHashCellNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	families := map[string]int{}
	for _, path := range hashCellPaths() {
		if seen[path] {
			t.Errorf("two cells share the name %q", path)
		}
		seen[path] = true
		bench, _, _ := strings.Cut(path, "/")
		families[bench]++
	}
	for _, bench := range []string{"BenchmarkHashFunction", "BenchmarkHashGet", "BenchmarkHashDistribution", "BenchmarkHashSeedIsolation"} {
		if families[bench] == 0 {
			t.Errorf("%s has no cells", bench)
		}
	}
}

// TestHashSuiteCountsItsCells holds the hash suite's registration to what the
// benchmarks run: the registered count must be the number of this file's cell
// paths the suite's match would time.
//
// The registry cannot count cells, because they are built here in a test
// package it cannot import, so it states the number and this is the test that
// keeps the statement true. A cell added here without the registration moving
// fails this test before any suite runs, which is the whole point of the
// projection: the cost of a suite is known before it is paid.
func TestHashSuiteCountsItsCells(t *testing.T) {
	s, ok := suites.Lookup("hash")
	if !ok {
		t.Fatal("no suite is registered as hash")
	}
	p, err := suites.Project(s)
	if err != nil {
		t.Fatal(err)
	}
	got := 0
	for _, path := range hashCellPaths() {
		if s.Selects(path) {
			got++
		}
	}
	if got == 0 {
		t.Fatalf("suite %s selects none of this file's cells", s.Name)
	}
	if got != p.Cells {
		t.Errorf("suite %s is registered with %d cells and runs %d", s.Name, p.Cells, got)
	}
}

// TestHashDistributionCoversEveryGetKeyLength fails if the end-to-end sweep
// reads at a key length the distribution and isolation cells do not hash the
// same corpus at.
//
// The criterion pairs a read latency with a distribution per key length, and
// a length with a latency and no distribution beside it is half a row that
// cannot be judged. The end-to-end cells read the padded corpus, so the
// padded corpus is what has to be hashed at each of their lengths.
func TestHashDistributionCoversEveryGetKeyLength(t *testing.T) {
	at := map[int]bool{}
	for _, k := range hashCorpora() {
		if k.name == "padded" {
			at[k.klen] = true
		}
	}
	for _, klen := range hashKeyLengths() {
		if !at[klen] {
			t.Errorf("the end-to-end cells read %d-byte keys and no distribution cell hashes the padded corpus at that length", klen)
		}
	}
}

// TestHashEveryIntegerRowIsPaired holds the integer half of the criterion
// together: a hasher has an int64 row in every family of this suite or in
// none. A latency row with no distribution beside it is half a row that
// cannot be judged, and a distribution of a hash over a corpus no store hands
// it, which is what the integer corpus through a byte hash was, is the other
// half with nothing to pair with. It is checked over the cell names rather
// than over the lists that build them, because the names are what a reader
// pairs.
func TestHashEveryIntegerRowIsPaired(t *testing.T) {
	families := []string{"BenchmarkHashFunction", "BenchmarkHashGet", "BenchmarkHashDistribution", "BenchmarkHashSeedIsolation"}
	rows := map[string]map[string]bool{}
	for _, path := range hashCellPaths() {
		if !strings.Contains(path, "/key=int64/") && !strings.Contains(path, "/corpus=int64/") {
			continue
		}
		bench, rest, _ := strings.Cut(path, "/")
		hasher, _, _ := strings.Cut(rest, "/")
		if rows[bench] == nil {
			rows[bench] = map[string]bool{}
		}
		rows[bench][hasher] = true
	}
	for _, bench := range families {
		if len(rows[bench]) == 0 {
			t.Errorf("%s has no int64 row, and the criterion is measured on int64", bench)
		}
	}
	for _, a := range families {
		for _, b := range families {
			for hasher := range rows[a] {
				if !rows[b][hasher] {
					t.Errorf("%s has an int64 row for %s and %s has none", a, hasher, b)
				}
			}
		}
	}
}

// TestHashIntegerRoutesAreTheGenericStores holds the integer half of the suite
// to the stores that run it. For every candidate, each generic store must
// accept the hasher exactly when this file says a store hashes an int64
// through it, refusing the others as an invalid argument that names the
// field; and for every candidate it accepts, a store over an int64 built with
// one instance must report that hasher in its descriptor and put every key in
// the shard the cells' restated route predicts, so that the per-hash and
// distribution numbers on int64 are of the function the store runs and not of
// a function this file believes it runs. The two stores must also describe
// themselves differently, or the sweep would be two columns of one structure.
//
// The shard is read off the walk. The store does not publish which shard a
// key is in, and its walk is documented as proceeding shard by shard, so the
// shards the route predicts for the keys in the order the walk yields them
// must never go backwards; a route with a different seed or a different
// function predicts shards in no order at all. If the walk ever stops
// proceeding shard by shard, this is where to look.
func TestHashIntegerRoutesAreTheGenericStores(t *testing.T) {
	const n = 4096
	for _, c := range hashCandidates() {
		described := map[string]bool{}
		for _, e := range hashIntEngines() {
			h := c.new()
			err := hashIntConfig(h, n).Validate(e.kind)
			switch {
			case err == nil && !c.hashesInts():
				t.Errorf("%s accepts %s for an int64 key and no int64 cell runs it", e.name, c.name)
				continue
			case err != nil && c.hashesInts():
				t.Errorf("%s refuses %s, which the int64 cells run: %v", e.name, c.name, err)
				continue
			case err != nil:
				if !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), "Hasher") {
					t.Errorf("%s refuses %s other than as an invalid argument naming the field: %v", e.name, c.name, err)
				}
				continue
			}

			s := e.new(hashIntConfig(h, n))
			d := s.Descriptor()
			if d.Hasher != c.name {
				t.Errorf("%s built with %s reports hashing by %q", e.name, c.name, d.Hasher)
			}
			described[d.Engine] = true
			keys := hashInts(n)
			for _, k := range keys {
				if err := s.Set(k, nil); err != nil {
					t.Fatal(err)
				}
			}
			route := c.intRoute(h)
			last, seen, ordered := -1, 0, true
			for k := range s.All() {
				shard := ihash.Shard(route(k), hashShards)
				if shard < last {
					t.Errorf("%s under %s walked a key of shard %d after one of shard %d, so the store does not hash an int64 by the route the cells restate",
						e.name, c.name, shard, last)
					ordered = false
					break
				}
				last = shard
				seen++
			}
			if ordered && seen != n {
				t.Errorf("%s under %s walked %d of %d keys", e.name, c.name, seen, n)
			}
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		}
		if c.hashesInts() && len(described) != len(hashIntEngines()) {
			t.Errorf("the %d int64 stores describe themselves as %d structures under %s", len(hashIntEngines()), len(described), c.name)
		}
	}
}

// TestHashEveryEngineKindIsPlaced fails if an engine kind whose hasher a
// caller can choose is neither in the end-to-end sweep nor left out of it for
// a stated reason.
//
// The sweep runs the kinds whose tables index by the hash and two controls
// from the kinds whose tables do not, and the rest are omitted on the grounds
// hashMapKinds gives. That is only a defensible cut while every kind is in
// exactly one of the two lists, so this is what makes an unplaced kind loud:
// every kind other than the default must be probed, a map table or evicting,
// never two of those, every control must be a map table, and every kind the
// sweep runs must be registered by the engines package as a map-class engine
// under the name the sweep derives for it.
func TestHashEveryEngineKindIsPlaced(t *testing.T) {
	placed := map[memory.EngineKind][]string{}
	for _, kind := range hashProbedKinds() {
		placed[kind] = append(placed[kind], "probed")
	}
	isMap := map[memory.EngineKind]bool{}
	for _, kind := range hashMapKinds() {
		placed[kind] = append(placed[kind], "map")
		isMap[kind] = true
	}
	known := map[memory.EngineKind]bool{}
	for _, kind := range memory.EngineKinds() {
		known[kind] = true
		if kind == memory.EngineDefault {
			continue
		}
		f, ok := hashEngineFactory(kind)
		if !ok {
			t.Errorf("engine kind %s is registered by nothing the end-to-end hash cells can find", kind)
			continue
		}
		switch where := placed[kind]; {
		case f.Class == engines.ClassEvicting && len(where) > 0:
			t.Errorf("engine kind %s evicts and is placed as %v; the evicting kind is ranked by the cache suite", kind, where)
		case f.Class == engines.ClassEvicting:
		case len(where) == 0:
			t.Errorf("engine kind %s is in class %q and is neither a probed table nor a map table, so the sweep neither runs it nor says why not", kind, f.Class)
		case len(where) > 1:
			t.Errorf("engine kind %s is placed as %v, and a kind is one or the other", kind, where)
		}
	}
	for kind := range placed {
		if !known[kind] {
			t.Errorf("engine kind %s is placed and the memory package does not list it", kind)
		}
	}
	for _, kind := range hashControlKinds() {
		if !isMap[kind] {
			t.Errorf("engine kind %s is a control and not a map table; a control is a map table the sweep keeps", kind)
		}
	}
	swept := map[memory.EngineKind]bool{}
	for _, kind := range hashGetKinds() {
		swept[kind] = true
	}
	for _, kind := range hashUnshardedKinds() {
		if !swept[kind] {
			t.Errorf("engine kind %s is listed as having no partitions and the sweep does not run it, so the list says nothing about any cell", kind)
		}
	}
	ran := map[memory.EngineKind]bool{}
	for _, e := range hashEngines() {
		ran[e.kind] = true
	}
	for _, kind := range hashGetKinds() {
		if !ran[kind] {
			t.Errorf("engine kind %s is in the sweep and no map-class engine is registered under the name derived for it", kind)
		}
	}
	if len(ran) == 0 {
		t.Fatal("no engine kind is measured")
	}
}

// TestHashEveryProbedKindHasADistributionFamily holds hashFamilyReaders to the
// probed kinds and to the families the distribution cells bin.
//
// Every probed kind must read at least one family beyond the shard, because
// the shard is what the controls read too and a kind whose only row was the
// shard's would be ranked on nothing the controls are not; every family a
// kind is said to read must exist, or the statement points at a row that is
// not in the table; and every family beyond the shard must be read by some
// probed kind, because a row nothing reads is a number that decides nothing.
// A kind the end-to-end cells name no shard count on must not be said to read
// the shard family, because a store with one partition has no shard to choose;
// the converse is not held, because a kind can run at a shard count its probe
// never reads, as the cache-line table does, and that count is still what its
// store ran at.
func TestHashEveryProbedKindHasADistributionFamily(t *testing.T) {
	families := map[string]bool{}
	for _, f := range hashBinFamilies() {
		families[f.name] = true
	}
	readers := hashFamilyReaders()
	read := map[string]bool{}
	for _, kind := range hashProbedKinds() {
		fams, ok := readers[kind]
		if !ok {
			t.Errorf("engine kind %s is probed and hashFamilyReaders does not say which bits of the hash it reads", kind)
			continue
		}
		beyondShard := false
		readsShard := false
		for _, name := range fams {
			if !families[name] {
				t.Errorf("engine kind %s is said to read the %q family, which the distribution cells do not bin", kind, name)
			}
			read[name] = true
			switch name {
			case "shard":
				readsShard = true
			default:
				beyondShard = true
			}
		}
		if !beyondShard {
			t.Errorf("engine kind %s reads nothing of the hash beyond the shard, which is all a control reads", kind)
		}
		if readsShard && !hashSharded(kind) {
			t.Errorf("engine kind %s is said to read the shard family and is listed as having no partitions", kind)
		}
	}
	for kind := range readers {
		if !slices.Contains(hashProbedKinds(), kind) {
			t.Errorf("engine kind %s is in hashFamilyReaders and is not probed", kind)
		}
	}
	for name := range families {
		if name != "shard" && !read[name] {
			t.Errorf("the %s family is binned and no probed kind reads it", name)
		}
	}
}
