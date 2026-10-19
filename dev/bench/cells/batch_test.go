package cells

// This file holds the cells for three criteria that share a shape: what
// a caller pays for asking for more than one thing at a time, and what the
// store charges on every call whether or not anything was asked for. They are
// the batched read of criterion 13 (B-MEM-10), write coalescing in the
// managed writer of criterion 33 (B-MEM-07), and the context check of
// criterion 4 (B-MEM-09).
//
// Every package-level identifier here begins with "batch", which is this
// file's group key, so that the files adding to this package cannot collide.
// It is not a claim that every cell here reads a batch; the context cells in
// particular read one key at a time, and the cells that isolate the check
// read no key at all.
//
// The three store families build their stores through the public constructors
// rather than through [engines.Factory], because each varies something a
// factory fixes: the shard count and the batched read on one, the writer's
// queue and its merge on another, and the context check on the third. The
// fourth family builds no store, because what it times is the runtime's own
// read of a context and not anything a store does. They run the two
// shipped front ends and not the fourteen candidate kinds, because each thing
// measured here lives in the front end and not in the table: the phased read is
// memory/getmany.go over any table, the merge happens in the queue before a
// write reaches any table, and the check is the first thing every operation
// does. What the two front ends differ in is what a probe and an application
// cost, a read of a shard nobody locks against one under a read lock and a
// clone of a shard against a write in place, which are the two ends of what a
// table can do to each number here. The names are the names the sweeps use
// for the same two stores, and TestBatchEnginesAreTheShippedFrontEnds holds
// them to the engines package.
//
// The cell names are built on [harness.ExpiryParams], whose prefix is a store's
// shape without a ratio: the engine, the key count, the key and value lengths
// and the shard count when a cell sets one. Nothing else of that type is set,
// so nothing else of it appears in a name. It is borrowed rather than copied
// because the harness has no neutral store-shape type and this file owns no
// harness file to add one in.
//
// The batched read runs at two store sizes and names the shard count of each.
// The small store is the count the ratio sweeps and the other component suites
// run, at the shard count a caller who configures nothing gets today, restated
// here because the package does not export it. The large store is ten times
// that at a shard count raised far past proportion, and the shard count is
// raised for one reason: a copy-on-write write clones the shard it lands in,
// so what one write of a population copies is the shard's size, and what the
// whole population copies grows with the square of the key count over the
// shard count. Raising the shard count with the key count is what keeps the
// copy behind each write from growing with the store. That is the shape of
// the cost and not a measurement of it: nothing here times the default count
// at the large size, and no comment here says what it would take. The memory
// package's own measurement of this decision raises its shard count for the
// same reason. What the raised count does to the comparison is nothing
// within a cell, where both arms read one store, and it is a second axis
// beside the key count across cells, which the names carry and the
// registration says. What the large store is not is the size the record's
// criterion names, and TestBatchPopulationFitsTheSetupBudget is what holds the
// population at the registered counts to the guard, rather than at the
// hundredth of them the smoke pass runs.
//
// Every store is populated the way a caller writes, one key at a time, which
// is the one of the store's ways in that the population test times. The state
// that leaves is the state the reads are measured against. The store's other
// ways in are not timed here, and the registration names each and says what
// it does: the non-atomic batch is that write in a loop inside the table, the
// managed writer's drain is that write behind a queue, the atomic batch
// compares every key of a batch against every earlier one and then clones each
// shard the batch touches once per batch, and the image load applies a whole
// image as one atomic batch.
//
// No doc comment here states a measured comparative number, and none of the
// cells asserts one. Each says what its arms are and what would distinguish
// them, and reports enough beside its time that a reader can see it did the
// work its name claims: how many keys a call read and how many it found, how
// many writes a burst made and how many reached the store, and how many reads
// a context refused.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	"github.com/iqhive/iqkvs/memory"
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
//
// It is ten times the small store, and the largest count the population test
// holds to the setup budget at [batchLargeShards]; no larger count is tried,
// and no comment here says what one would take. What it means against a
// cache is set by the payload: a sixteen byte key and a sixty-four byte value
// per entry at this count is eight megabytes before any index or slot is
// added, which by the cache sizes the reference machine's record in
// dev/bench/machines gives is past a core's second-level cache and inside the
// third-level cache its core complex shares. A probe here therefore misses the
// private caches and not the shared one, and the batch's overlap of those
// misses is what the large rows can show; what a probe that goes to memory
// costs, which is the regime the batch result shape's criterion names at ten million
// entries, is two orders past the count the population test holds to the
// guard and is a gap the registration records rather than a row this file
// fakes.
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
