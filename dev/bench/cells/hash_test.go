package cells

// This file is suite B-MEM-01, the measurement criterion 3 rests on:
// which hash function the engines use. The candidates live in internal/hash
// behind hash.Hasher and a caller picks one with memory.Config.Hasher, so a
// bake-off is a configuration change and nothing here reaches into a table.
//
// Four benchmarks, because the criterion in the hash encoding has two halves that must
// be read off separately: the lowest end-to-end latency, and an acceptable
// distribution. BenchmarkHashFunction is the cost of the hash alone, which
// internal/hash already measures and which decides nothing on its own; it is
// here so the campaign's tables carry it beside the number that does.
// BenchmarkHashGet is the end-to-end read: on string keys through the byte
// engines whose tables index by the hash, which is where a cheap hash that
// clusters pays for its clustering in probe length, with the two shipped
// defaults beside them as controls; and on int64 keys through the two
// structures of memory/generic, which are the only stores that take one.
// BenchmarkHashDistribution is the distribution, reported as statistics rather
// than asserted, over the bits each consumer of a hash reads.
// BenchmarkHashSeedIsolation is the property that makes hash flooding an
// attack on one store rather than on the library.
//
// The candidates are the four hashers internal/hash builds, and on an int64
// they are two of them. The generic store hashes a K only through an entry
// point that takes a K, which hash/maphash's comparable hashing has for any K
// and the splitmix64 finaliser has for a builtin integer, and it refuses the
// two published byte hashes by type, because their only entry points read
// bytes and it never renders a K as bytes; the byte stores take a string and
// nothing else. So an int64 reaches iqhash and wyhash through no store, and the
// integer corpus is hashed by the two hashers a store hashes it through, each
// by the function that store runs, restated here because the store does not
// hand its hash function out and held to the store by
// TestHashIntegerRoutesAreTheGenericStores. Integer-to-byte encoding is
// excluded because no store takes that route and those hash costs would have
// no store-latency row to pair with. register_hash.go explains what the
// eight-byte string rows cover. The design's fifth
// candidate, a copied-source runtime memhash behind a build tag, is not built,
// and register_hash.go records it as not built rather than leaving its absence
// to be inferred. The criterion is per architecture, and no cell reads the
// architecture: the runner's manifest records the one a run was on, and
// register_hash.go says what the record needs from each.
//
// The hashers are built through the constructors a store uses when
// Config.Hasher is nil, so every cell draws its own seed the way a store does.
// The seed is deliberately not fixed, and this is the one place the harness's
// rule that seeds are fixed does not hold: maphash's seed cannot be chosen at
// all, and fixing the other three would measure one seed's distribution and
// report it as the hasher's. Each sample the suite takes of a cell, harness.Count
// of them, is therefore a fresh seed, and the median across them is what a
// store gets. Everything else, the traces and the corpora, is seeded from
// harness.Seed as every other cell is.
//
// Every cell prepares under harness.Setup, so a setup that outruns the budget
// fails the cell by name and the cost of each setup is reported beside the
// cell's own numbers.

import (
	"context"
	"errors"
	"iter"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/generic"
)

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
			name: "iqhash",
			new:  func() ihash.Hasher { return ihash.NewIQHash() },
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

// BenchmarkHashSeedIsolation measures whether two hashers built the same way
// agree on where a key goes.
//
// A per-instance seed is what makes hash flooding an attack on one store
// rather than on the library: a key set that all lands in one shard of one
// store should spread evenly over the shards of another. Two metrics.
// agree/key is the fraction of the corpus that both instances put in the same
// shard, which for independent seeds is about one over the shard count.
// carried/key is the sharper one: take the keys the first instance puts in
// one shard, which is exactly the set an attacker who had probed that store
// would use, and report the largest fraction of them the second instance puts
// in any one of its shards. Portable flooding is one; isolation is again
// about one over the shard count. expect/key carries that baseline beside
// both so a table reads without arithmetic.
//
// It runs over every corpus the distribution cells hash, and not one, because
// a hasher applies its seed differently at different lengths: iqhash has
// separate paths for keys of up to 16 bytes, where the key words it reads are
// chosen by the length, for keys of up to 128 bytes and for longer ones, each
// reading a different selection of the key words its seed expands into, and a
// seed reaching some of them and not another is exactly what one corpus would
// miss.
//
// It asserts the gross failure only. More than half of one instance's flood
// set landing in one shard of the other is not a distribution to be judged
// but a seed that is not reaching the shard choice, and a cell that reported
// it as a number would be a table entry that reads as a curiosity.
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
