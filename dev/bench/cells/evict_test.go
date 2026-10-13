package cells

// This file holds the cells that decide criterion 10, the eviction
// policy, which the design measures as B-EV-01 and the eviction policy cites.
// Every package-level identifier here begins with "evict", which is this
// file's group key.
//
// The decision has two halves and they are measured apart, because one of
// them is not a time. The first half is the hit ratio each policy, with and
// without an admission filter in front of it, reaches on the six traces the
// design names at four cache sizes; BenchmarkEvictHitRatio is that
// sweep, and its headline metric is hit%. That number is taken over exactly
// one pass of the trace, the first after the warm-up, on one goroutine, and
// on a fixed trace with a fixed seed the accesses of that pass and the state
// they meet are the same on every run, so the ratio is too, on any machine
// and under any load; what the bench time decides is how many passes the
// loop goes on to make after the one the ratio is taken over, and those
// reach the row through the passes it reports and the wall it checks and not
// through the ratio. That is what makes this half worth measuring on a
// shared machine at all. The second half is what a policy costs the store:
// what its bookkeeping adds to a read, what an eviction adds to a write and
// how long the write tail is, and what the whole store does under the mix a
// cache actually sees.
// BenchmarkEvictReadPath, BenchmarkEvictWritePath and BenchmarkEvictMixed are
// those, and they are times, so they wait for the runner's load gate like
// every other time here.
//
// The criterion the eviction policy applies is the highest geometric mean of
// hit-rate-adjusted throughput with a throughput cost of at most a tenth
// against an unbounded store, and the two halves are shaped to be combined
// into it. Every cell of both halves carries the column, the policy and the
// filter, in its name, so a hit ratio and a cost can be joined on it. The
// read-path rows give the cost of a read that hits, the write-path rows the
// cost of a write at the bound, which evicts or is turned away, and the mixed
// rows the store's throughput at a working point with its own hit ratio
// beside it; the two unbounded controls are rows of the same families, so
// the tenth is read off the same table.
// How the halves are weighed into one number is the record's to say, and
// this file does not say it.
//
// What the read-path rows exist to make visible is the read-side write
// traffic. The design wants the read path free of shared writes, and
// a policy that records a read by taking a lock or by touching a line other
// readers touch pays for it not on one processor but on sixteen. So the
// read-path family runs every column on one processor and on
// [evictProcessors], on a store whose every read hits, with no writes at all
// in the timed region: whatever separates a column's two rows from the
// unbounded control's two rows is what that column's read path writes to
// shared memory, made visible on its own rather than left inside a
// throughput number that also contains misses and evictions. It is inferred
// from the scaling and not counted, because nothing in the store counts it;
// the registration says so.
//
// A cell measures the state its setup leaves, so each setup here says what
// it leaves and why that is the policy's and not the setup's. A parallel cell
// gives each goroutine a stream of its own from the distribution, drawn by
// [harness.EvictNewStreams], rather than one trace walked from sixteen
// places: sixteen goroutines a stride apart along one sequence re-read,
// within a stride of it, what the leading one inserted, and a bounded store
// scores that as hits no policy earned. The mixed cell populates its
// bounded columns through those streams alone, never through the footprint
// in index order, because index is Zipf rank and a policy that never replaces
// an entry, handed the footprint in rank order, starts holding exactly the
// hottest keys and scores as the oracle; the write-path cell's pool holds
// more fresh keys than its loop can insert, and the cell asserts it, because
// a pool the loop laps hands the store keys it has held, and its bounded
// stores delete keys they have never held and are populated with keys the
// loop never deletes, because a delete that found a key the policy kept would
// make room for the insert after it, and the cell asserts over the whole of
// its loop that none did. The fourth round's cell deleted the loop's own key
// of a footprint before on every store, and past its first footprint of
// turnovers the check found its deletes finding, on a policy that keeps a
// sample of what it is given, the keys that policy had kept; the claim held
// for the first footprint and a one-pass run could not see past it.
// A parallel cell's latency ring is built in its setup, because a ring
// allocated inside RunParallel is allocated inside the timed region on every
// run of the ramp and counted in the allocation column.
//
// Everything below is built and smoked whether or not the campaign runs it.
// The registrations select by their matches the rows the campaign's total
// budget can afford, which when these arrived was one of the four sizes for
// the hit family and the campaign's processor count alone for the read-path
// family; the registration says which and why, and the rest is run by hand
// with go test -bench on the family's name.
//
// Which shape the traces have, and how each is held to its name, is in the
// harness beside them; a cell checks its trace before it warms a store on it.
// The hit cells run the bounded table on one shard, because the bound is
// divided across the shards and a cache of a hundred entries over sixty-four
// shards is a cache of one or two entries per policy, which ranks the
// division and not the policy. On one shard the bound is exact and the
// ranking is the policy's own. The cost cells run the store's default shard
// count, because that is where its parallelism lives and what a caller gets,
// and every cost row names it, [evictCostShards], because the bound is
// divided across the shards and a filter is sized from the shard's share of
// it, so a row taken at one count is not a row taken at another and the
// default is the placeholder the shard sweeps will replace.
//
// Every store here is built with a hasher seeded from the harness's seed, so
// that a policy's identifiers, which are the keys' hashes, are the same on
// every run, and every bounded store is built with that seed as its eviction
// seed and names it, so that the victims the sampling policies draw and the
// rows the admission sketch hashes under are the same on every run too. A
// hit cell runs on one goroutine and its ratio is therefore one number; a
// parallel cell's ratio repeats only as far as its goroutines' interleaving
// does, and the mixed cell says so where it reports one.
//
// The hasher is the cells' and not the store's default, and it has to be. The
// store hashes with a maphash the runtime seeds afresh for every store and
// nothing can fix, and the hash is what puts a key in a shard and what a
// policy knows an entry by, so under the default two stores built alike do
// not behave alike whatever the eviction seed says; the seeded hash from the
// library's own internal package stands in for it on every store, control and
// column alike, so that the difference between two rows is never the hash.
// The one number a name prints is what both the hasher and the eviction seed
// take.
//
// That a configuration reproduces is asserted inside every bounded cell that
// draws on the seed and not assumed. A hit cell builds its store twice,
// replays the whole warm-up pass on each and fails unless the two came to one
// fingerprint; the write cell does the same over its population and the
// mixed cell over the whole of its warm-up, all of which run on one goroutine
// and so have one right answer. The fingerprint is three things: the counts
// of what the replay did, the fold of every access's outcome in the order it
// happened, by [evictFold], and the store's resident set at the end, taken
// through the key scan, which records nothing with the policy and so can be
// taken of the store the cell keeps without promoting every entry it holds.
// The resident set is the part with teeth. A population of fresh keys is
// stored write for write whichever victim made room, so on the write
// population the counts and the outcomes are the same under any seed and any
// hasher, and which keys survive is the only thing the seed and the hasher
// decide there: TestEvictProbesSeeTheSeed and TestEvictProbesSeeTheHasher
// fail on that replay with the resident set left out of the fingerprint, and
// neither fails anywhere with the fold left out. The fold is kept for what it
// makes the agreement mean and not for what the tests rest on: two stores
// that agree on it answered every access of the replay alike and in order,
// where the counts and the resident set alone would pass two stores that hit
// and missed at different points and ended in one state. A probe proves
// nothing unless it reached the state the seed decides: a replay too short to fill the store
// is decided by which keys were asked for and would agree under any seed and
// any hasher, so every probe also fails unless its replay evicted or
// rejected and, where a filter stands in front of the policy, refused; and
// the tests hold every probe to seeing the seed where the memory package
// says it reaches and nothing where it says it does not. The read-path cell
// builds its store once, because nothing it does draws on the seed: its
// bound has headroom over every key and every read hits.
//
// A trace's throwaway keys come from a pool of [harness.EvictRotations]
// passes, and a hit cell's loop checks before every access that it has not
// reached [harness.EvictHitWall], where the pool comes round, for the reason
// the write cell checks its pool: a throwaway key seen a second time is one
// the filter has counted, and a ratio taken across that point is of two
// patterns under one name.

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory"
)

// evictKeyLen and evictValueLen are the headline key and value lengths, the
// ones the ratio sweeps run, so that a row here is the same shape as a row
// there wherever the value length is not the axis.
const (
	evictKeyLen   = 16
	evictValueLen = 64
)

// evictHitShards is the shard count the hit cells run, and it is one for the
// reason the file comment gives: the bound is divided across the shards, and
// on one shard it is exact.
const evictHitShards = 1

// evictCostShards is the shard count the cost cells run, and it is the count
// a caller who configures nothing gets today, restated here because the
// memory package resolves a count of nought to it inside an unexported step
// and reports it nowhere. Every cost row names it rather than leaving the
// count to the default, because the bound is divided across the shards and
// the admission filter in front of each shard's policy is sized from that
// shard's share, so a row taken at this count cannot be read as a row taken
// at the value the shard sweeps of criteria 5 and 24 will put in its
// place. TestEvictCostShardsAreTheStoresDefault holds it to the default
// through the one thing the count decides that a test can see, the resident
// set a bounded store keeps.
const evictCostShards = 64

// evictSeed is the eviction seed every bounded store here is built with, and
// it is the harness's seed so that one number, printed in every bounded
// cell's name, reproduces the trace, the hasher and the policy's draws
// together.
const evictSeed = harness.Seed

// evictCostKeys is the footprint the cost cells run, which is the headline
// key count of the ratio sweeps. The read-path cells populate it in one write
// per key, which on the striped tables these cells run is a locked insert per
// key; TestEvictCostSetupsFitTheSetupBudget times that population at full
// size against the setup budget, and the guard reports what it cost beside
// each row. It is scaled under -short as the sweeps' key counts are.
const evictCostKeys = 100_000

// evictReadHeadroom is how many times the footprint the read-path cell's
// bound is, so that every key it populates stays resident and every read
// hits. It is the headroom the engines package gives the evicting candidate
// in the ratio sweeps, for the reason given there: the bound is divided
// across the shards and the busiest shard of a random key set holds
// appreciably more than the mean. The cell checks that every read hit rather
// than trusting the arithmetic.
const evictReadHeadroom = 3

// evictWriteSizePct is the write-path cell's bound as a percentage of its
// footprint. Half, so that a store populated with the footprint is full when
// the timed writes begin and a key inserted a footprint ago is one the
// policy has long discarded, which makes the deletion half of a turnover a
// deletion of nothing on the bounded store and of one entry on the
// unbounded control.
const evictWriteSizePct = 50

// evictMixedSizePct is the mixed cell's bound as a percentage of its
// footprint. A tenth is the working point the bounded table's own hit-ratio
// comparison runs and the middle of the sizes the hit sweep runs.
const evictMixedSizePct = 10

// evictProcessors is how many processors the parallel cells run on, which is
// the campaign's cap and not a number of this file's own; the name carries
// it so a row says what it ran on.
const evictProcessors = harness.MaxProcs

// evictLatencySample is the write-tail sample: one write in this many is
// timed. A timed write pays two clock reads beside the write and the other
// seven pay the write alone, so the clock is in the loop on one write in
// eight and the tail is taken over a sample of the writes rather than all of
// them; the row says how many samples it kept.
//
// Every goroutine of the mixed cell times a sample of its own writes into a
// ring of its own and the row's tail is those rings pooled once the loop is
// over, so that no goroutine is the one that carries the clock and the tail
// is the family's rather than one goroutine's. The alternative, one goroutine
// timing on behalf of the rest, divides the samples the floor is counted from
// by the goroutine count, and the samples are what the floor was short of:
// [evictOpsForTailFloor] counts what the floor asks of a run either way.
const evictLatencySample = 8

// evictLatencyRing is how many timed writes the tail is taken over. The ring
// keeps the most recent, so a run longer than this reports the tail of its
// last sixteen thousand samples and says how many it kept.
const evictLatencyRing = 1 << 14

// evictLatencyMinSamples is the fewest timed writes a tail is reported over,
// and the count the run whose figures stand has to reach. A percentile over n
// samples is the sample at that fraction of the sorted n, so over a hundred
// samples the ninety-ninth is the largest of them, which is a maximum under a
// percentile's name; a thousand puts ten samples above it.
//
// What too few costs a row depends on how its family counts iterations,
// because that is what decides how many times the framework executes the
// cell, and the two families here count differently. The write-path cell
// counts with b.Loop, which ramps inside the one call the framework makes, so
// its only run is the run whose figures stand and a measurement run that
// timed fewer fails there and then. The mixed cell counts with b.N and is
// executed again for each larger count, the first time at a single iteration
// whose one access times a write if it misses and nothing if it hits, so that
// run is under this floor whichever it did; it reports the count it kept on
// every run, prints percentiles only over this floor, and fails on the run
// that ends the ramp alone, which [evictReportTail] says how it tells apart
// and [evictFiguresStand] decides. A smoke run under -short or a fixed count,
// whose loop covers nothing by design, is exempt in both families, as it is
// from the hit cell's pass.
const evictLatencyMinSamples = 1000

// evictMixedMissEvery is the most reads a mixed cell may take for one of them
// to miss: one read in this many has to miss, and so write, or the row is not
// the working point the family is named for.
//
// It is an assumption the cell holds itself to and not a figure anybody
// measured, as [harness.EvictHitCeiling] is for the hit family. A bounded
// mixed row keeps [evictMixedSizePct] of its footprint and reads that
// footprint through a Zipf trace, whose tail is asked for often enough that a
// store answering all but a few reads from a bound that size would be holding
// more than the bound; the share is set well under what a policy that ranked
// perfectly could reach, so that what it catches is a store that stopped
// evicting or a trace that stopped asking, and not a good policy. Two things
// rest on it: a row that missed more seldom says so beside its counts, by
// [evictCheckMissed], which names this and leaves the row standing because
// the share is a working point and not a fault; and [evictOpsForTailFloor]
// counts the operations the write tail's floor asks of a run from it, which
// is the check that does fail a row.
const evictMixedMissEvery = 10

// evictMixedCeiling is the most one operation of a mixed cell is taken to
// cost in wall time across [evictProcessors] goroutines, and it is what the
// registered loop is held against: a loop of [harness.BenchTime] makes the
// operations [evictOpsForTailFloor] asks for if no operation costs more than
// this.
//
// It is an assumption the family's constants are held to and not a figure
// anybody measured, as [harness.EvictHitCeiling] is for the hit family. An
// operation is a read of a sharded store and, on the reads that miss, a write
// that goes through the policy and its filter and evicts, with every
// goroutine contending for the shards, and the ceiling is set above what
// those come to on a machine the load gate admits. It is a ceiling and not a
// bound: no
// row fails for passing it, because the thing that goes wrong when an
// operation costs more is that the run makes too few of them for the write
// tail's floor, which the row already fails on and names.
const evictMixedCeiling = time.Microsecond

// evictHotKeys is how many of the most popular keys a parallel cell samples
// after its loop to prove the store still answers: at least one of them has
// to be resident, and every one that is has to carry a value of the right
// length. It is a sample rather than one key because a bounded store may be
// between evicting the hottest key and being asked for it again.
const evictHotKeys = 16

// evictFingerprint is what a replay of some of a cell's accesses came to: the
// counts two stores built from one configuration and given one sequence on
// one goroutine have to agree on, the fold over every access's outcome that
// makes the agreement hit for hit and refusal for refusal rather than total
// for total, and the set of keys the replay left resident.
type evictFingerprint struct {
	hits, inserted, overwritten, refused, rejected, evicted uint64
	entries                                                 int64
	// outcomes is [evictFold] over every access of the replay in the order
	// it happened, so that the counts above agreeing is not enough: the two
	// stores have to have answered each access alike.
	outcomes uint64
	// residents is [evictStore.residents] at the end of the replay, so that
	// the outcomes agreeing is not enough either: a population of fresh keys
	// is stored write for write whichever victim made room, and the two
	// stores have to have kept the same keys.
	residents uint64
}

// evictOutcome is what one access came to: whether the read hit, whether a
// write followed it, and how the store answered the write. A probe folds
// every access's outcome into its fingerprint by [evictFold], because two
// stores whose totals match can still have answered different accesses
// differently: two sketches hashed under different seeds can admit different
// keys and refuse the same number, and a probe that compared totals alone
// would call them the same store.
type evictOutcome struct {
	found, wrote bool
	write        evictWriteOutcome
}

// code renders the outcome as a small integer for the fold: the read's
// answer in the lowest bit, whether a write followed in the next, and the
// write's answer above them.
func (o evictOutcome) code() uint64 {
	c := uint64(o.write) << 2
	if o.wrote {
		c |= 2
	}
	if o.found {
		c |= 1
	}
	return c
}

// evictOutcomeMix is the multiplier [evictFold] spreads each outcome across
// the word with. It is the constant the splitmix generators use to spread
// consecutive integers, and any odd constant with its bits spread would do.
const evictOutcomeMix = 0x9E3779B97F4A7C15

// evictFold folds one access's outcome into a running fingerprint of the
// accesses before it. Mixing the outcome in before the multiply makes the
// result depend on the order as well as on the outcomes, which is what lets
// it tell apart two replays that answered the same accesses at different
// points.
func evictFold(h uint64, o evictOutcome) uint64 { return (h ^ o.code()) * evictOutcomeMix }

// reachedBound reports whether the accesses the fingerprint covers reached
// the state the seed decides: the store filled and its policy evicted or
// rejected, and where a filter stands in front of the policy the filter
// refused. A replay that got no further than filling the store is decided by
// which keys it asked for and nothing else, would agree under any seed and
// any hasher, and proves nothing about either, so a setup that compares two
// stores over such a replay fails on this rather than passing on it.
func (f evictFingerprint) reachedBound(filtered bool) error {
	if f.evicted == 0 && f.rejected == 0 {
		return errors.New("the replay never filled the store, so nothing the seed decides was reached")
	}
	if filtered && f.refused == 0 {
		return errors.New("the replay filled the store and the filter never refused a write, so nothing the sketch decides was reached")
	}
	return nil
}

// evictTurnover names what one iteration of the write-path cell does: it
// inserts a key the store has never held and deletes one. On the unbounded
// control the delete is of the key inserted a footprint of turnovers before,
// so the insert grows the store and the delete shrinks it and it stays at one
// size. On a bounded store the insert is answered by the policy, which evicts
// to make room or, on the policy that never discards an entry, turns the
// write away, and the delete is of a key of the pool's head, which no bounded
// store has ever held, so it finds nothing and makes no room for the insert
// after it; the population is the pool's tail, keys the loop never deletes,
// for the reason [harness.EvictWritePool] gives, and the cell asserts after
// its loop that no delete of a bounded store's found an entry, over every
// turnover the loop made. Both kinds of row make one insert and one delete
// per iteration and neither grows, which is what makes the two comparable.
const evictTurnover = "turnover"

// evictStore is a store of the memory package with the counters and the key
// scan resolved once, so that a cell's loop pays an interface call and not a
// feature lookup.
type evictStore struct {
	store iqkvs.ManagedStore
	stats iqkvs.Statser
	scan  iqkvs.Scanner
	ctx   context.Context
}

// evictNewStore builds the store a cell names: the bounded table at the
// column's policy and filter under the cell's seed, or one of the unbounded
// controls, at the statistics mode the cell asks for, with its hasher seeded
// from the harness's seed.
func evictNewStore(p harness.EvictParams, stats memory.StatsMode) (*evictStore, error) {
	return evictNewStoreHashed(p, stats, harness.Seed)
}

// evictNewStoreHashed is [evictNewStore] with the hasher's seed as a
// parameter, so that a test can show that a probe's fingerprint moves with
// the hasher; every cell hashes under the harness's seed.
//
// The bounded table is built through the constructor a caller uses for a
// cache, which resolves to the same table under either front end. The
// controls are resolved through the harness's engine table so that their
// names are the names the sweeps use. Every store takes the seeded hasher in
// place of the maphash it would build for itself, for the reason the file
// comment gives, and the seed reaches the bounded table alone because the
// memory package refuses it beside a store that builds nothing for it to
// seed. A configuration the package refuses is returned as an error rather
// than a panic so that a test can ask about a configuration without a
// benchmark to fail.
func evictNewStoreHashed(p harness.EvictParams, stats memory.StatsMode, hashSeed uint64) (*evictStore, error) {
	cfg := memory.Config{
		ExpectedEntries: p.Keys,
		Shards:          p.Shards,
		Hasher:          ihash.NewWyHashSeeded(hashSeed),
		Stats:           stats,
	}
	var store iqkvs.ManagedStore
	switch p.Engine {
	case harness.EvictBoundedEngine:
		cfg.MaxEntries = int64(p.Bound)
		cfg.Eviction = p.Policy
		cfg.Admission = p.Filter
		cfg.EvictionSeed = p.Seed
		if err := cfg.Validate(memory.EngineStriped); err != nil {
			return nil, err
		}
		store = memory.NewBalancedCache(cfg)
	default:
		if p.Seed != 0 {
			return nil, errors.New("the control " + p.Engine + " has no policy to seed and the cell names a seed")
		}
		e, err := harness.ExpiryEngineOf(p.Engine)
		if err != nil {
			return nil, err
		}
		cfg.Engine = e.Kind
		front := memory.EngineStriped
		if e.ReadMostly {
			front = memory.EngineCOW
		}
		if err := cfg.Validate(front); err != nil {
			return nil, err
		}
		switch {
		case e.ReadMostly:
			store = memory.NewReadMostly(cfg)
		default:
			store = memory.NewBalanced(cfg)
		}
	}
	features := iqkvs.FeaturesOf(store)
	st, ok := features.Statser()
	if !ok {
		_ = store.Close()
		return nil, errors.New("the store reports no statistics")
	}
	scan, ok := features.Scanner()
	if !ok {
		_ = store.Close()
		return nil, errors.New("the store offers no key scan")
	}
	return &evictStore{store: store, stats: st, scan: scan, ctx: context.Background()}, nil
}

// residents returns a fingerprint of the set of keys the store holds, the
// same whatever order the keys come in, taken through the store's key scan.
// The scan walks each shard under its read lock and records nothing with the
// policy, in the table's own words, so it can be taken of the store a cell
// keeps without changing the state its loop starts from; a read of each key
// would be recorded as a hit and promote it. The keys are hashed here and
// not by the store's hasher, so that two stores holding one set fingerprint
// alike under different hashers.
func (s *evictStore) residents() uint64 {
	var h uint64
	for key, err := range s.scan.Keys(s.ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			panic(err)
		}
		h += evictKeyMix(key)
	}
	return h
}

// entries returns how many keys the store holds, counted through the key
// scan. It is what a cell holds a bounded store's bound to, for the reason
// [evictBoundHeld] gives, and it is taken through the same scan
// [evictStore.residents] is taken through and so under the same terms: each
// shard under its read lock, with nothing recorded against the policy.
func (s *evictStore) entries() int {
	n := 0
	for _, err := range s.scan.Keys(s.ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			panic(err)
		}
		n++
	}
	return n
}

// evictKeyMix hashes a key for [evictStore.residents], by the multiply and
// exclusive-or over the bytes that FNV-1a uses, with its offset and prime.
func evictKeyMix(key string) uint64 {
	h := uint64(14695981039346656037)
	for i := range len(key) {
		h ^= uint64(key[i])
		h *= 1099511628211
	}
	return h
}

// get reads a key, panicking on an error because no store here returns one.
func (s *evictStore) get(key string) ([]byte, bool) {
	v, found, err := s.store.Get(s.ctx, key)
	if err != nil {
		panic(err)
	}
	return v, found
}

// close releases the store. It is safe on a nil store, because a cell defers
// it before its setup has built one and a setup that fails runs the defer.
func (s *evictStore) close() {
	if s != nil {
		_ = s.store.Close()
	}
}

// evictWriteOutcome is what a write to a bounded store can come to.
type evictWriteOutcome uint8

// The outcomes: stored, turned away by the admission filter, or turned away
// by a policy that will not make room.
const (
	evictStored evictWriteOutcome = iota
	evictRefused
	evictRejected
)

// set writes a key and classifies the outcome. A refusal is an outcome and
// not an error, because a filtered store refusing a key it judges not worth
// a resident is the filter working, and a reject policy turning a write away
// is that policy working; anything else is a failure of the cell.
func (s *evictStore) set(key string, value []byte) evictWriteOutcome {
	err := s.store.Set(s.ctx, key, value)
	switch {
	case err == nil:
		return evictStored
	case errors.Is(err, memory.ErrNotAdmitted):
		return evictRefused
	case errors.Is(err, iqkvs.ErrCapacity):
		return evictRejected
	default:
		panic(err)
	}
}

// evictValueRings returns one ring of distinct values per value length the
// traces write, indexed as [harness.EvictTrace.ValueClass] indexes them, so
// that consecutive writes to a key differ for the reason [harness.Params.Values]
// gives.
func evictValueRings() [][][]byte {
	lens := harness.EvictValueLens()
	out := make([][][]byte, len(lens))
	for i, n := range lens {
		out[i] = harness.Params{ValueLen: n}.Values()
	}
	return out
}

// evictHitParams returns the parameters of one hit cell, and is the one place
// they are written so that the enumeration a test counts and the cell a run
// executes cannot differ.
func evictHitParams(trace string, size int, c harness.EvictColumn, access string) harness.EvictParams {
	return harness.EvictParams{
		Engine: harness.EvictBoundedEngine, Policy: c.Policy, Filter: c.Filter, Seed: evictSeed,
		Trace: trace, Keys: harness.EvictHitKeys, KeyLen: evictKeyLen, ValueLen: evictValueLen,
		SizePct: size, Bound: harness.EvictBoundFor(harness.EvictHitKeys, size),
		Shards: evictHitShards, Access: access,
	}
}

// evictHitCells returns every hit cell, in the order the benchmark runs them:
// trace, then size, then column, then access shape, so that the rows a
// decision compares, every column at one trace and one size, sit together.
func evictHitCells() []harness.EvictParams {
	var out []harness.EvictParams
	for _, trace := range harness.EvictTraceNames() {
		for _, size := range harness.EvictSizes() {
			for _, c := range harness.EvictColumns() {
				for _, access := range c.Accesses() {
					out = append(out, evictHitParams(trace, size, c, access))
				}
			}
		}
	}
	return out
}

// evictHitPaths returns the full name of every hit cell, as go test prints
// it.
func evictHitPaths() []string {
	cells := evictHitCells()
	out := make([]string, 0, len(cells))
	for _, p := range cells {
		out = append(out, "BenchmarkEvictHitRatio/"+p.Name())
	}
	return out
}

// BenchmarkEvictHitRatio measures the hit ratio of every column on every
// trace at every cache size (B-EV-01).
//
// A cell warms its store with one whole pass of the trace before the timer
// starts, so that the timed region measures the steady state and not the
// cold start, and then runs the trace on, one access per iteration, from
// where the warm-up left it. What it reports is the hit ratio over the first
// whole pass after the warm-up and nothing later, so that the ratio is the
// pattern's and not a fragment's and does not move with how far the loop
// got: the loop runs on past that pass for as long as the bench time asks,
// the row reports how many passes it covered in all, and a measurement run
// that covered less than one pass has no ratio to report and fails instead.
// The store counts its reads exactly for this family, so that the cell's own
// count of what came back can be checked against the store's after the
// loop; the counting is a word written per read and the cell's time is not
// what this family measures.
//
// The store is empty when the warm-up begins and is populated by nothing but
// the trace, so its resident set is the one its policy built from the
// pattern and no order the cell chose reaches the policy.
func BenchmarkEvictHitRatio(b *testing.B) {
	for _, p := range evictHitCells() {
		b.Run(p.Name(), func(b *testing.B) { evictRunHitCell(b, p) })
	}
}

// evictHitWorker drives one hit cell: the store, the trace, the keys and the
// values, and the counts of what happened.
type evictHitWorker struct {
	p       harness.EvictParams
	store   *evictStore
	trace   *harness.EvictTrace
	keys    []string
	values  [][][]byte
	rewrite bool

	reads, hits           uint64
	costRead, costHit     uint64
	inserted, overwritten uint64
	refused, rejected     uint64
	writes                int
	last                  int
	local                 int
	before                iqkvs.Stats
	next                  int
	// outcomes is the fold over every access a replay made since the last
	// reset, as the fingerprint carries it; the timed loop leaves it alone.
	outcomes uint64
	// passEnd is the first access after the pass the ratio is taken over,
	// which is the first whole pass after the warm-up, and pass is what the
	// counts came to when the loop reached it; taken reports whether it did.
	passEnd int
	pass    evictHitCounts
	taken   bool
	// wall is the access the timed loop must not reach on a trace with a
	// throwaway pool, [harness.EvictHitWall], and is negative on a trace
	// without one, which no access index equals.
	wall int
}

// evictHitCounts is what a hit cell's accesses came to over a region: the
// reads and the hits, plain and weighted by what a hit saved, the writes by
// outcome, and what the store evicted. It is what the row reports, taken at
// the end of the pass the ratio is over rather than at the end of the loop,
// so that every number in the row is that pass's.
type evictHitCounts struct {
	reads, hits           uint64
	costRead, costHit     uint64
	inserted, overwritten uint64
	refused, rejected     uint64
	evicted               uint64
}

// evictHitSetup builds the cell's store and warms it with one pass of the
// trace. It takes a testing.TB so that a test can build what a cell builds
// and ask about it.
//
// It builds the store twice. The first is a probe: it replays the whole
// warm-up pass and is closed, and the store the cell keeps replays the same
// pass and has to come to the same counts, hit for hit and refusal for
// refusal, and hold the same keys, before the loop begins. Two stores built
// from one configuration
// on one goroutine agree at every step when the seed reaches the policy and
// the filter and the hasher is the same, which is the memory package's own
// statement of what its seed decides, so a cell whose two stores disagree is
// a cell whose ratio would be a draw, and it fails here rather than printing
// one. The probe is the whole pass rather than an opening of it because a
// replay that stops short of filling the store is decided by key identity
// alone and agrees under any seed, and the setup fails unless the pass got
// past the bound, by [evictFingerprint.reachedBound], so that a size or a
// trace on which it did not would fail loudly rather than pass a probe that
// proves nothing. TestEvictProbesSeeTheSeed and TestEvictProbesSeeTheHasher
// hold the probe to having teeth.
func evictHitSetup(tb testing.TB, p harness.EvictParams) *evictHitWorker {
	tb.Helper()
	trace, err := harness.EvictNewTrace(p.Trace, p.Keys, p.Bound)
	if err != nil {
		tb.Fatal(err)
	}
	if err := trace.Check(); err != nil {
		tb.Fatal(err)
	}
	keys := harness.EvictKeys(trace.Distinct(), p.KeyLen)
	values := evictValueRings()
	probe := evictNewHitWorker(tb, p, trace, keys, values)
	probe.replay(0, trace.Len())
	want := probe.fingerprint()
	probe.close()
	if err := want.reachedBound(p.Filter != ""); err != nil {
		tb.Fatalf("the warm-up pass of the %s trace against a bound of %d came to %+v: %v; the probe cannot see the seed and the cell proves nothing",
			p.Trace, p.Bound, want, err)
	}
	w := evictNewHitWorker(tb, p, trace, keys, values)
	w.replay(0, trace.Len())
	if got := w.fingerprint(); got != want {
		tb.Fatalf("two stores built from the cell's configuration disagree over the warm-up pass of the %s trace, %+v and then %+v; "+
			"the seed or the hasher does not reach the store, and a ratio it printed would be a draw", p.Trace, want, got)
	}
	w.next = trace.Len()
	w.passEnd = 2 * trace.Len()
	w.verify(tb)
	w.reset()
	return w
}

// evictNewHitWorker builds a worker over a fresh store of the cell's
// configuration, with the trace, the keys and the values it shares with its
// probe.
func evictNewHitWorker(tb testing.TB, p harness.EvictParams, trace *harness.EvictTrace, keys []string, values [][][]byte) *evictHitWorker {
	tb.Helper()
	return evictNewHitWorkerHashed(tb, p, trace, keys, values, harness.Seed)
}

// evictNewHitWorkerHashed is [evictNewHitWorker] with the hasher's seed as a
// parameter, for the reason [evictNewStoreHashed] takes one.
func evictNewHitWorkerHashed(tb testing.TB, p harness.EvictParams, trace *harness.EvictTrace, keys []string, values [][][]byte, hashSeed uint64) *evictHitWorker {
	tb.Helper()
	store, err := evictNewStoreHashed(p, memory.StatsExact, hashSeed)
	if err != nil {
		tb.Fatal(err)
	}
	w := &evictHitWorker{
		p: p, store: store, trace: trace, keys: keys, values: values,
		rewrite: p.Access == harness.EvictAccessRewrite,
		last:    -1,
		wall:    -1,
	}
	if trace.Rotates() {
		w.wall = harness.EvictHitWall
	}
	w.before = store.stats.Stats()
	return w
}

// replay performs the accesses from lo up to hi of the trace and folds what
// each came to into the fingerprint. The fold is here and not in step so
// that the timed loop, which calls step directly, does no work of the cell's
// own beside the access.
func (w *evictHitWorker) replay(lo, hi int) {
	for i := lo; i < hi; i++ {
		w.outcomes = evictFold(w.outcomes, w.step(i))
	}
}

// fingerprint returns what the worker's accesses since its last reset came
// to, as the counts two stores built alike have to agree on.
func (w *evictHitWorker) fingerprint() evictFingerprint {
	st := w.store.stats.Stats()
	return evictFingerprint{
		hits: w.hits, inserted: w.inserted, overwritten: w.overwritten,
		refused: w.refused, rejected: w.rejected,
		entries: st.Entries, evicted: st.Evicted - w.before.Evicted,
		outcomes: w.outcomes, residents: w.store.residents(),
	}
}

// counts returns what the worker's accesses since its last reset came to, as
// the row reports them.
func (w *evictHitWorker) counts() evictHitCounts {
	return evictHitCounts{
		reads: w.reads, hits: w.hits, costRead: w.costRead, costHit: w.costHit,
		inserted: w.inserted, overwritten: w.overwritten, refused: w.refused, rejected: w.rejected,
		evicted: w.store.stats.Stats().Evicted - w.before.Evicted,
	}
}

// step performs access i of the trace: a read, and then a write of the key
// on a miss, or on every access under the rewrite shape. It returns what the
// access came to, which a replay folds into the fingerprint and the timed
// loop discards.
func (w *evictHitWorker) step(i int) evictOutcome {
	k := w.trace.At(i)
	v, found := w.store.get(w.keys[k])
	cost := uint64(w.trace.Cost(k))
	w.reads++
	w.costRead += cost
	if found {
		w.hits++
		w.costHit += cost
		w.local += len(v)
	}
	o := evictOutcome{found: found}
	if !found || w.rewrite {
		o.wrote, o.write = true, w.write(k, found)
	}
	return o
}

// write stores key k with the next value of its length's ring, counts the
// outcome and returns it. A key that was resident is an overwrite, which
// changes no entry count; a key that was not is an insertion, which is what
// the bound's arithmetic in [evictHitWorker.verify] counts.
func (w *evictHitWorker) write(k int, resident bool) evictWriteOutcome {
	ring := w.values[w.trace.ValueClass(k)]
	outcome := w.store.set(w.keys[k], ring[w.writes%len(ring)])
	switch outcome {
	case evictStored:
		switch {
		case resident:
			w.overwritten++
		default:
			w.inserted++
		}
		w.last = k
	case evictRefused:
		w.refused++
	case evictRejected:
		w.rejected++
	}
	w.writes++
	return outcome
}

// close releases the worker's store, and is safe on a nil worker for the
// reason [evictStore.close] is.
func (w *evictHitWorker) close() {
	if w != nil {
		w.store.close()
	}
}

// reset zeroes the counts and takes the statistics the timed region is
// measured against, so that the warm-up is not part of what is reported.
func (w *evictHitWorker) reset() {
	w.reads, w.hits, w.costRead, w.costHit = 0, 0, 0, 0
	w.inserted, w.overwritten, w.refused, w.rejected = 0, 0, 0, 0
	w.pass, w.taken = evictHitCounts{}, false
	w.outcomes = 0
	w.before = w.store.stats.Stats()
}

// verify checks the store against what the cell did since the last reset.
//
// Three things are held. The last key the cell stored is still there with a
// value of its length, which is the sampled result the design asks
// for and, on a single goroutine, a key nothing else could have displaced.
// The store holds no more entries than its bound. And the store's own count
// of reads and hits over the region agrees with the cell's, and what the
// cell inserted less what the store grew by is what the store says it
// evicted, so a cell whose hit ratio came from reads that did not happen, or
// a store that lost an entry it did not count, fails here rather than
// printing a ratio.
func (w *evictHitWorker) verify(tb testing.TB) {
	tb.Helper()
	st := w.store.stats.Stats()
	if w.last >= 0 {
		v, found := w.store.get(w.keys[w.last])
		want := harness.EvictValueLens()[w.trace.ValueClass(w.last)]
		if err := harness.Verify(make([]byte, want), v, found); err != nil {
			tb.Fatalf("the last key the cell stored, %d: %v", w.last, err)
		}
	}
	if st.Entries > int64(w.p.Bound) {
		tb.Fatalf("the store holds %d entries against a bound of %d", st.Entries, w.p.Bound)
	}
	if gets, hits := st.Gets-w.before.Gets, st.Hits-w.before.Hits; gets != w.reads || hits != w.hits {
		tb.Fatalf("the cell counted %d reads of which %d hit and the store counted %d and %d", w.reads, w.hits, gets, hits)
	}
	evicted := st.Evicted - w.before.Evicted
	grew := st.Entries - w.before.Entries
	if int64(w.inserted)-grew != int64(evicted) {
		tb.Fatalf("the cell inserted %d entries, the store grew by %d and reports %d evictions; the bound's arithmetic does not add up",
			w.inserted, grew, evicted)
	}
}

// report records what the timed region did: the passes it covered and the
// share of the throwaway pool it used, over the whole region, and every
// ratio over the first whole pass alone, which is one number on every run
// that reached the end of it and is absent from a run that did not. A
// measurement run that did not reach it fails, naming the ceiling the loop's
// length was held against, because a loop of the registered length covers a
// pass unless an access cost more than [harness.EvictHitCeiling].
func (w *evictHitWorker) report(b *testing.B) {
	b.Helper()
	if w.reads == 0 {
		return
	}
	reads := float64(w.reads)
	passes := reads / float64(w.trace.Len())
	b.ReportMetric(passes, "passes")
	if w.wall > 0 {
		// What fraction of the throwaway pool's passes after the warm-up the
		// loop used, so that the margin the wall leaves is visible in the row.
		b.ReportMetric(reads/float64(w.wall-w.trace.Len()), "poolused")
	}
	if !w.taken {
		if evictMeasurementRun() {
			b.Errorf("the timed region covered %.3f of a pass of the %s trace, and the hit ratio is the ratio over the first whole pass; "+
				"a loop of %v covers a pass only if an access costs no more than %v, so run the family at the registered loop on a machine the gate admits; "+
				"a smoke run passes -short or a fixed count and is exempt", passes, w.p.Trace, harness.EvictHitBenchTime, harness.EvictHitCeiling)
		}
		return
	}
	c := w.pass
	n := float64(c.reads)
	b.ReportMetric(100*float64(c.hits)/n, "hit%")
	if w.p.Trace == harness.EvictTraceCostWeighted {
		b.ReportMetric(100*float64(c.costHit)/float64(c.costRead), "costhit%")
	}
	b.ReportMetric(float64(c.inserted)/n, "insert/op")
	b.ReportMetric(float64(c.refused)/n, "refused/op")
	b.ReportMetric(float64(c.rejected)/n, "rejected/op")
	b.ReportMetric(float64(c.evicted)/n, "evict/op")
}

// evictFixedCount reports whether this run's loops were given an iteration
// count rather than a time, which is what -benchtime=1x does. Such a run
// proves a cell runs and times its setup, and its loop covers nothing a ratio
// could be taken over, so the check that a measurement covered a whole pass
// does not apply to it any more than it applies to a -short run.
func evictFixedCount() bool {
	f := flag.Lookup("test.benchtime")
	return f != nil && strings.HasSuffix(f.Value.String(), "x")
}

// evictMeasurementRun reports whether this run's loops are meant to cover
// what a row's ratio or tail is taken over: a run that is neither a -short
// smoke pass nor one at a fixed count. The checks that a loop covered a whole
// pass or timed enough writes for a percentile apply to such a run and to no
// other.
func evictMeasurementRun() bool { return !testing.Short() && !evictFixedCount() }

// evictRunHitCell runs one hit cell.
//
// Two compares sit in the timed loop, on the same footing as the write
// cell's one. The first, that the next access is short of the wall, is the
// assertion the throwaway pools' sizing rests on: a loop that reached the
// wall fails here, naming the floor the pool was sized on, rather than
// reading the warm-up's throwaway keys a second time. The second, that the
// next access is not the first after the pass the ratio is over, takes the
// counts once at that point, so that the row's ratios are the pass's however
// far the loop then runs.
func evictRunHitCell(b *testing.B, p harness.EvictParams) {
	var w *evictHitWorker
	harness.Setup(b, func() { w = evictHitSetup(b, p) })
	defer w.close()

	i := w.next
	b.ReportAllocs()
	for b.Loop() {
		if i == w.wall {
			b.Fatalf("the loop reached access %d, where the %s trace's throwaway pool of %d passes comes round and the next throwaway key is one the store has seen; "+
				"the pool holds a loop of %v at %v an access, so run the family at the registered loop or lower the floor",
				i, p.Trace, harness.EvictRotations, harness.EvictHitBenchTime, harness.EvictHitFloor)
		}
		if i == w.passEnd {
			w.pass, w.taken = w.counts(), true
		}
		w.step(i)
		i++
	}
	b.StopTimer()
	sink = w.local
	w.report(b)
	w.verify(b)
}

// evictCostStore is one store the cost cells run: a bounded column, or an
// unbounded control.
type evictCostStore struct {
	engine string
	column harness.EvictColumn
}

// evictCostStores returns every store the cost families run: the two
// controls first, so that they head a table, and then every column.
func evictCostStores() []evictCostStore {
	columns := harness.EvictColumns()
	controls := harness.EvictControlEngines()
	out := make([]evictCostStore, 0, len(controls)+len(columns))
	for _, e := range controls {
		out = append(out, evictCostStore{engine: e})
	}
	for _, c := range columns {
		out = append(out, evictCostStore{engine: harness.EvictBoundedEngine, column: c})
	}
	return out
}

// evictWriteStores returns every store the write-path family runs: the two
// controls and every column without a filter, in the order [evictCostStores]
// lists them. No filtered column is among them, for the reason
// BenchmarkEvictWritePath gives.
func evictWriteStores() []evictCostStore {
	var out []evictCostStore
	for _, s := range evictCostStores() {
		if s.column.Filter == "" {
			out = append(out, s)
		}
	}
	return out
}

// evictLastFilteredStore returns the last column with a filter the cost
// families run, for the tests that time or build a store with a filter beside
// every shard's policy, and fails the test if the memory package accepts no
// filter, because a test that quietly timed an unfiltered store under a
// filtered one's name would be the coverage claim the third check refuted.
func evictLastFilteredStore(tb testing.TB) evictCostStore {
	tb.Helper()
	for _, s := range slices.Backward(evictCostStores()) {
		if s.column.Filter != "" {
			return s
		}
	}
	tb.Fatal("no column has a filter")
	return evictCostStore{}
}

// evictParallelisms returns the processor counts the read-path family runs
// at: one, and the campaign's cap.
func evictParallelisms() []int { return []int{1, evictProcessors} }

// evictCostParams returns the parameters every cost cell shares: the store,
// the headline key and value lengths, the footprint, the shard count, and on
// a bounded store the seed. The bound is the family's to set, because each
// family bounds the store differently.
func evictCostParams(s evictCostStore) harness.EvictParams {
	p := harness.EvictParams{
		Engine: s.engine, Policy: s.column.Policy, Filter: s.column.Filter,
		Trace: harness.EvictTraceZipf, Keys: scaleKeys(evictCostKeys),
		KeyLen: evictKeyLen, ValueLen: evictValueLen, Shards: evictCostShards,
	}
	if s.engine == harness.EvictBoundedEngine {
		p.Seed = evictSeed
	}
	return p
}

// evictReadPathParams returns the parameters of one read-path cell.
func evictReadPathParams(s evictCostStore, parallel int) harness.EvictParams {
	p := evictCostParams(s)
	p.Parallel = parallel
	if s.engine == harness.EvictBoundedEngine {
		p.Bound = evictReadHeadroom * p.Keys
	}
	return p
}

// evictWritePathParams returns the parameters of one write-path cell.
func evictWritePathParams(s evictCostStore) harness.EvictParams {
	p := evictCostParams(s)
	p.Trace = ""
	p.Write = evictTurnover
	if s.engine == harness.EvictBoundedEngine {
		p.SizePct = evictWriteSizePct
		p.Bound = harness.EvictBoundFor(p.Keys, evictWriteSizePct)
	}
	return p
}

// evictMixedParams returns the parameters of one mixed cell.
func evictMixedParams(s evictCostStore) harness.EvictParams {
	p := evictCostParams(s)
	p.Parallel = evictProcessors
	p.Access = harness.EvictAccessReadThrough
	if s.engine == harness.EvictBoundedEngine {
		p.SizePct = evictMixedSizePct
		p.Bound = harness.EvictBoundFor(p.Keys, evictMixedSizePct)
	}
	return p
}

// The benchmark functions of the cost families, as their paths begin.
const (
	evictReadPathFamily  = "BenchmarkEvictReadPath"
	evictWritePathFamily = "BenchmarkEvictWritePath"
	evictMixedFamily     = "BenchmarkEvictMixed"
)

// evictCostCell is one cell of a cost family: the family it belongs to and
// its parameters.
type evictCostCell struct {
	family string
	params harness.EvictParams
}

// path returns the cell's full name, as go test prints it before the
// processor suffix.
func (c evictCostCell) path() string { return c.family + "/" + c.params.Name() }

// evictCostCells returns every cost cell, in the order the families run
// them.
func evictCostCells() []evictCostCell {
	stores := evictCostStores()
	out := make([]evictCostCell, 0, len(stores)*(len(evictParallelisms())+2))
	for _, s := range stores {
		for _, parallel := range evictParallelisms() {
			out = append(out, evictCostCell{evictReadPathFamily, evictReadPathParams(s, parallel)})
		}
	}
	for _, s := range evictWriteStores() {
		out = append(out, evictCostCell{evictWritePathFamily, evictWritePathParams(s)})
	}
	for _, s := range stores {
		out = append(out, evictCostCell{evictMixedFamily, evictMixedParams(s)})
	}
	return out
}

// evictCostPaths returns the full name of every cost cell.
func evictCostPaths() []string {
	cells := evictCostCells()
	out := make([]string, 0, len(cells))
	for _, c := range cells {
		out = append(out, c.path())
	}
	return out
}

// evictPin holds the goroutines of a cell to the processor count in its name,
// for the reason the statistics cell gives. Under the runner at its default a
// row at [evictProcessors] is already at what was passed as -cpu, so this
// changes nothing, and a one-processor row is lowered to one; under a bare go
// test on a larger machine it is what stops the cell running more goroutines
// than its name says; and under a run given more with -procs it lowers every
// row to the count in its name. The suffix go test puts on the name says the
// -cpu count whichever it is. It returns what the runtime was pinned to, which
// the cell checks against the name once the loop is over.
func evictPin(b *testing.B, parallel int) int {
	b.Helper()
	prev := runtime.GOMAXPROCS(parallel)
	b.Cleanup(func() { runtime.GOMAXPROCS(prev) })
	return runtime.GOMAXPROCS(0)
}

// evictSkipUnlessProcessors ends a parallel cell on a machine with fewer
// processors than its name, rather than time-sharing the same goroutines
// over fewer cores and calling the result a measurement at that count.
func evictSkipUnlessProcessors(b *testing.B, parallel int) {
	b.Helper()
	if n := runtime.NumCPU(); n < parallel {
		b.Skipf("the cell needs %d processors and this machine has %d", parallel, n)
	}
}

// evictCheckProcessors asserts, from inside a parallel cell, that the store
// ran under the processor count its name carries and that the loop ran that
// many goroutines.
func evictCheckProcessors(b *testing.B, named, built, started int) {
	b.Helper()
	if built != named {
		b.Fatalf("the cell is named for %d processors and the runtime was pinned to %d", named, built)
	}
	if started != named {
		b.Fatalf("the cell is named for %d processors and the loop ran %d goroutines", named, started)
	}
}

// evictVerifyHot samples the most popular keys after a parallel cell's loop:
// at least one of the first [evictHotKeys] has to be resident, and every one
// that is has to carry a value of the cell's length. On the controls every
// one is resident; on a bounded store the sample is what proves the cache
// still answers for its working set.
func evictVerifyHot(tb testing.TB, s *evictStore, keys []string, valueLen int) {
	tb.Helper()
	found := 0
	for _, k := range keys[:min(evictHotKeys, len(keys))] {
		v, ok := s.get(k)
		if !ok {
			continue
		}
		if err := harness.Verify(make([]byte, valueLen), v, ok); err != nil {
			tb.Fatalf("key %q: %v", k, err)
		}
		found++
	}
	if found == 0 {
		tb.Fatalf("none of the %d most popular keys is resident, so the store is not answering for its working set", evictHotKeys)
	}
}

// evictPopulate writes every key once, cycling through the value ring so that
// no two keys of one ring position share a value, and returns what the writes
// came to. It writes them in index order, so a caller populating a store that
// ranks its entries has to say why the order reaches nothing.
func evictPopulate(s *evictStore, keys []string, values [][]byte) evictFingerprint {
	var f evictFingerprint
	for i, k := range keys {
		o := evictOutcome{wrote: true, write: s.set(k, values[i%len(values)])}
		switch o.write {
		case evictStored:
			f.inserted++
		case evictRefused:
			f.refused++
		case evictRejected:
			f.rejected++
		}
		f.outcomes = evictFold(f.outcomes, o)
	}
	st := s.stats.Stats()
	f.entries, f.evicted, f.residents = st.Entries, st.Evicted, s.residents()
	return f
}

// evictParallelCell is what the goroutines of a parallel cost cell share: the
// store, one stream per goroutine, and the keys and values every stream's
// indices resolve to.
type evictParallelCell struct {
	store   *evictStore
	streams []*harness.EvictTrace
	keys    []string
	values  [][]byte
	// start is the position in its own stream each goroutine begins at,
	// which is where the setup's warm-up left every stream.
	start int
	// lats is one write-tail ring per goroutine slot of the mixed cell, built
	// here rather than inside RunParallel because a ring allocated there is
	// allocated inside the timed region on every run of the ramp and counted
	// in the row's allocation column. It is nil on a read-path cell, which
	// makes no write, and on an unbounded control, whose reads all hit and
	// whose row reports no tail.
	lats []*harness.ExpiryLatencies
}

// ring returns the ring goroutine g times its sample of writes into, and nil
// when the cell times none. A goroutine past the rings the cell built gets
// nil rather than a neighbour's ring, because a loop started with more
// goroutines than the cell is named for is a cell [evictCheckProcessors]
// fails by name, and a tail pooled from a ring two goroutines shared would be
// the wrong tail reported under the right name.
func (c *evictParallelCell) ring(g int) *harness.ExpiryLatencies {
	if g < 0 || g >= len(c.lats) {
		return nil
	}
	return c.lats[g]
}

// evictSamples reads every sample a ring holds back, sorted.
//
// The harness exposes a ring through its percentiles alone, and a percentile
// at the middle of each sample's own share of the distribution is that sample
// exactly, so asking for as many percentiles as the ring holds hands the
// sorted samples back; TestEvictSamplesAreRecoveredExactly holds the
// arithmetic. It is how this file pools the per-goroutine rings of a parallel
// cell without a second ring type.
//
// The sweep family in this package holds the same arithmetic under a name of
// its own, and the two are one function written twice. Both files are in one
// package, so nothing but the writing stops either calling the other, and the
// reason the copy was made, that a family reaching into another family's
// helpers stops compiling when that family is rewritten, is a reason about
// packages and not about two files of one. What the tree wants is a reader of
// a ring, or a merge of two, on the harness that owns the ring type; until it
// has one this is a known gap with a test on each side rather than a design.
func evictSamples(l *harness.ExpiryLatencies) []int64 {
	n := l.Kept()
	if n == 0 {
		return nil
	}
	ps := make([]float64, n)
	for i := range ps {
		ps[i] = 100 * (float64(i) + 0.5) / float64(n)
	}
	return l.Percentiles(ps...)
}

// tail returns the cell's rings pooled into one, which is what a row's write
// tail is taken over: a percentile is then over every goroutine's sampled
// write and not over whichever goroutine held slot nought. It is called after
// the timer is stopped, so the sorting it does is not what the row measured.
func (c *evictParallelCell) tail() *harness.ExpiryLatencies {
	kept := 0
	for _, r := range c.lats {
		kept += r.Kept()
	}
	pool := harness.ExpiryLatencyRing(max(kept, 1))
	for _, r := range c.lats {
		for _, ns := range evictSamples(r) {
			pool.Add(ns)
		}
	}
	return pool
}

// evictLatencyRings builds one write-tail ring per goroutine slot, in the
// setup, for the reason [evictParallelCell.lats] gives.
func evictLatencyRings(n int) []*harness.ExpiryLatencies {
	out := make([]*harness.ExpiryLatencies, n)
	for i := range out {
		out[i] = harness.ExpiryLatencyRing(evictLatencyRing)
	}
	return out
}

// close releases the cell's store, and is safe on a nil cell for the reason
// [evictStore.close] is.
func (c *evictParallelCell) close() {
	if c != nil {
		c.store.close()
	}
}

// stream returns the stream goroutine g walks. It wraps rather than panics
// on a goroutine past the count, so that a loop started with more goroutines
// than the cell is named for reaches [evictCheckProcessors], which fails the
// cell naming both counts, rather than dying in a goroutine that cannot.
func (c *evictParallelCell) stream(g int) *harness.EvictTrace {
	return c.streams[g%len(c.streams)]
}

// evictStreams builds and checks one stream per goroutine of a parallel
// cell.
func evictStreams(tb testing.TB, p harness.EvictParams) []*harness.EvictTrace {
	tb.Helper()
	streams, err := harness.EvictNewStreams(p.Trace, p.Keys, p.Bound, max(p.Parallel, 1))
	if err != nil {
		tb.Fatal(err)
	}
	for _, t := range streams {
		if err := t.Check(); err != nil {
			tb.Fatal(err)
		}
	}
	return streams
}

// BenchmarkEvictReadPath measures what each column's bookkeeping adds to a
// read that hits, on one processor and on [evictProcessors], with no write in
// the timed region (B-EV-01).
//
// The store holds every key the streams can ask for, at a bound with headroom
// on the bounded columns, so every read hits and the only work in the loop
// is the read and whatever the policy does to record it. The cell checks that
// every read did hit, because a row on which some reads missed would be
// measuring the miss path under the read path's name. The two rows of one
// column read against the two rows of the unbounded controls are the
// read-side write traffic, as the file comment says.
func BenchmarkEvictReadPath(b *testing.B) {
	for _, s := range evictCostStores() {
		for _, parallel := range evictParallelisms() {
			p := evictReadPathParams(s, parallel)
			b.Run(p.Name(), func(b *testing.B) { evictRunReadPath(b, p) })
		}
	}
}

// evictReadSetup builds the read-path cell: a store holding every key, and a
// stream per goroutine.
//
// The keys are written in index order, and the order reaches no policy's
// ranking: the bound has headroom over every key, so nothing is ever chosen
// for eviction, and what a read costs is what recording it costs, which is
// the same for a key inserted first and one inserted last. The cell holds the
// store to that by checking that no read missed.
func evictReadSetup(tb testing.TB, p harness.EvictParams) *evictParallelCell {
	tb.Helper()
	streams := evictStreams(tb, p)
	s, err := evictNewStore(p, memory.StatsOff)
	if err != nil {
		tb.Fatal(err)
	}
	c := &evictParallelCell{
		store: s, streams: streams,
		keys:   harness.EvictKeys(streams[0].Distinct(), p.KeyLen),
		values: harness.Params{ValueLen: p.ValueLen}.Values(),
	}
	evictPopulate(s, c.keys, c.values)
	evictVerifyHot(tb, s, c.keys, p.ValueLen)
	return c
}

// evictRunReadPath runs one read-path cell.
//
// Each goroutine owns its own counters and its own stream, so that no shared
// counter and no shared sequence is measured by accident; the counts are
// summed once each goroutine finishes.
func evictRunReadPath(b *testing.B, p harness.EvictParams) {
	evictSkipUnlessProcessors(b, p.Parallel)
	var (
		c     *evictParallelCell
		built int
	)
	harness.Setup(b, func() {
		built = evictPin(b, p.Parallel)
		c = evictReadSetup(b, p)
	})
	defer c.close()

	var (
		mu    sync.Mutex
		slot  int
		reads uint64
		hits  uint64
		total int
	)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		mu.Lock()
		mine := slot
		slot++
		mu.Unlock()
		stream := c.stream(mine)
		var r, h uint64
		local := 0
		i := c.start
		for pb.Next() {
			if v, found := c.store.get(c.keys[stream.At(i)]); found {
				h++
				local += len(v)
			}
			r++
			i++
		}
		mu.Lock()
		reads += r
		hits += h
		total += local
		mu.Unlock()
	})
	b.StopTimer()
	sink = total

	evictCheckProcessors(b, p.Parallel, built, slot)
	if reads > 0 {
		b.ReportMetric(100*float64(hits)/float64(reads), "hit%")
	}
	if hits != reads {
		b.Errorf("%d of %d reads missed, and a read-path row on which reads miss is measuring the miss path under the read path's name", reads-hits, reads)
	}
	evictVerifyHot(b, c.store, c.keys, p.ValueLen)
}

// BenchmarkEvictWritePath measures what a write at the bound costs on each
// policy without a filter, and the write tail, on one goroutine, against the
// unbounded controls (B-EV-01).
//
// Every iteration is one turnover, which [evictTurnover] describes: the
// bounded store is full from the first iteration and holds nothing the loop
// deletes, so every insert is answered by the policy, which evicts through it
// or, on the policy that never discards an entry, rejects it, and every
// delete is of a key of the pool's head, which no bounded store has ever
// held, so it finds nothing and makes no room. That is a claim about every
// turnover of the loop and not about its first, and the cell holds itself to
// it over the whole loop from the store's own counters: what a bounded store
// stored less what it grew by is what it evicted, with nothing left over for
// a delete to have found, or the row fails; a control's every delete found
// the entry inserted a footprint before, or the row fails. The tail is the
// insert's alone, sampled one in [evictLatencySample], because the insert is
// where the policy is.
//
// The head is walked round rather than on, because the loop is longer than a
// footprint and a delete that walked on would reach the loop's own inserts.
// The fourth round's cell deleted the key inserted a footprint before on
// every store, and on a bounded store that is a key the store has never held
// for the first footprint of turnovers and the loop's own key after it, and
// a policy that keeps a sample of what it is given keeps some of them that
// long, so the check found the deletes making room and the inserts after
// them stored into it rather than answered by the policy; a one-pass run
// proved the first turnover and nothing later.
// TestEvictWriteLoopMakesNoRoom drives every store past that point.
//
// No filtered column is run. A filter is asked about a write that would
// displace a resident, and weighs the candidate against the shard's last
// victim by how often each has been seen, a tie going to the incumbent. A
// fresh key has been seen once, and the filter refuses it while the
// doorkeeper in front of its sketch, a bloom filter of two bits a key sized
// from the shard's share of the bound, has room; every fresh key sets two of
// its bits, and once most are set a fresh key's two are found set already,
// it is counted in the sketch as a key seen before, and from then on which
// fresh keys are admitted is decided by the sketch's collisions, in a
// proportion that moves as the sketch fills and is halved. A row of fresh
// inserts on a filtered store is therefore neither the cost of an eviction
// nor the cost of a refusal but a mix of the two whose proportion depends on
// how far the loop got, which no element of the name says; the third round
// of these cells built such rows and the check found them printing exactly
// that. A filtered store's writes are measured by the mixed family, whose
// misses are keys with a history, and the registration says what that leaves
// unmeasured.
//
// A fresh key is fresh only while the pool has not come round: a key the
// loop inserted a lap ago is one the store has held, which one policy's
// ghost queue remembers and admits differently, and the row's mix would then
// depend on how many laps the machine fitted in. The pool is sized by
// [harness.EvictWritePool] to outlast the loop the suite registers, the cell
// fails the moment a turnover would reuse a key, and the row reports what
// fraction of the pool the loop used so that the margin is visible.
func BenchmarkEvictWritePath(b *testing.B) {
	for _, s := range evictWriteStores() {
		p := evictWritePathParams(s)
		b.Run(p.Name(), func(b *testing.B) { evictRunWritePath(b, p) })
	}
}

// evictWriteWorker drives one write-path cell.
type evictWriteWorker struct {
	p      harness.EvictParams
	store  *evictStore
	keys   []string
	values [][]byte
	lat    *harness.ExpiryLatencies
	// end is the first index of the pool the loop must not insert: the end of
	// the fresh keys, where a bounded store's population begins.
	end int
	// del is the index of the next key the loop deletes and delWrap is where
	// the cursor comes round to nought. On a control the cursor walks the pool
	// from its head a footprint behind the inserts, so every delete finds the
	// entry inserted a footprint before, and delWrap is past the pool, which
	// the loop never reaches; on a bounded store it walks the head alone,
	// which no bounded store has ever held, and comes round at the footprint,
	// so that a loop longer than a footprint never reaches its own inserts.
	del, delWrap int

	stored, refused, rejected uint64
	last                      int
	before                    iqkvs.Stats
}

// evictWritePopulation returns the footprint of the pool a store is populated
// with: the head on a control and the tail on a bounded store, for the reason
// [harness.EvictWritePool] gives.
func evictWritePopulation(keys []string, p harness.EvictParams) []string {
	if p.Bound > 0 {
		return keys[len(keys)-p.Keys:]
	}
	return keys[:p.Keys]
}

// evictWriteSetup builds the store full to its bound with a footprint of the
// pool, so that the timed turnovers walk into keys the store has never held.
//
// Which footprint depends on the store, as [evictWritePopulation] resolves
// it: a control takes the head of the pool, which the loop deletes first, so
// that every delete of its finds the entry inserted a footprint before and
// its size never changes; a bounded store takes the tail, which the loop never
// inserts and never deletes, so that whatever its policy kept from the
// population stays out of the loop's reach, and its deletes walk the head
// round, which it has never held, so that every insert is answered by the
// policy rather than stored into room a delete made, however long the loop.
// TestEvictWriteSetupHoldsNoKeyTheLoopDeletes holds every store to it. The
// footprint is written in index order and the order carries nothing: no trace
// ranks these keys, every one is written exactly once, and what the policy
// holds after the population, the last bound's worth of them, the first, or a
// sample, is what that policy does to any sequence of fresh keys and is not a
// key the loop reaches.
//
// A bounded store is populated twice, the first time as a probe that is then
// closed, and the two populations have to come to the same counts of stores,
// rejections and evictions and leave the same keys resident, for the reason
// [evictHitSetup] gives: the population is where this cell's policy draws its
// victims, and the row's tail is theirs. Every fresh key is stored whichever
// victim made room, so it is the resident set and nothing else that the probe
// sees the seed in here. A footprint written into a bound of half of it fills
// the store by construction, and the setup checks that the population
// evicted or rejected, by [evictFingerprint.reachedBound], rather than
// trusting the arithmetic. A control is populated once, because it has no
// seed to check and a second population of the footprint would be work
// spent on nothing.
func evictWriteSetup(tb testing.TB, p harness.EvictParams) *evictWriteWorker {
	tb.Helper()
	keys := harness.EvictKeys(harness.EvictWritePool(p.Keys), p.KeyLen)
	values := harness.Params{ValueLen: p.ValueLen}.Values()
	population := evictWritePopulation(keys, p)
	var want evictFingerprint
	if p.Bound > 0 {
		probe, err := evictNewStore(p, memory.StatsOff)
		if err != nil {
			tb.Fatal(err)
		}
		want = evictPopulate(probe, population, values)
		probe.close()
	}
	store, err := evictNewStore(p, memory.StatsOff)
	if err != nil {
		tb.Fatal(err)
	}
	got := evictPopulate(store, population, values)
	if p.Bound > 0 {
		if got != want {
			tb.Fatalf("two stores built from the cell's configuration disagree over a population of %d keys, %+v and then %+v; "+
				"the seed or the hasher does not reach the store, and the row's tail would be a draw", p.Keys, want, got)
		}
		if err := want.reachedBound(p.Filter != ""); err != nil {
			tb.Fatalf("a population of %d keys against a bound of %d came to %+v: %v; the probe cannot see the seed and the row's tail would be a draw",
				p.Keys, p.Bound, want, err)
		}
	}
	w := &evictWriteWorker{
		p: p, store: store, keys: keys, values: values,
		lat:     harness.ExpiryLatencyRing(evictLatencyRing),
		end:     p.Keys + harness.EvictWriteFresh(),
		delWrap: len(keys),
		last:    -1,
	}
	if p.Bound > 0 {
		w.delWrap = p.Keys
	}
	w.before = store.stats.Stats()
	if w.before.Entries != int64(p.Keys) && p.Bound == 0 {
		tb.Fatalf("the unbounded store holds %d entries after %d inserts", w.before.Entries, p.Keys)
	}
	return w
}

// close releases the worker's store, and is safe on a nil worker for the
// reason [evictStore.close] is.
func (w *evictWriteWorker) close() {
	if w != nil {
		w.store.close()
	}
}

// fresh returns how many keys of the pool the loop can insert before it
// would reach one a store has held.
func (w *evictWriteWorker) fresh() int { return w.end - w.p.Keys }

// turn performs turnover i: an insert of the key at i in the pool, timed on
// the sample, and a delete of the key the cursor is at, which on a control is
// the key inserted a footprint ago and on a bounded store a key of the head.
// The caller has checked that i is inside the pool.
func (w *evictWriteWorker) turn(i int) {
	key := w.keys[i]
	value := w.values[i%len(w.values)]
	var outcome evictWriteOutcome
	switch i % evictLatencySample {
	case 0:
		start := time.Now()
		outcome = w.store.set(key, value)
		w.lat.Add(time.Since(start).Nanoseconds())
	default:
		outcome = w.store.set(key, value)
	}
	switch outcome {
	case evictStored:
		w.stored++
		w.last = i
	case evictRefused:
		w.refused++
	case evictRejected:
		w.rejected++
	}
	if err := w.store.store.Delete(w.store.ctx, w.keys[w.del]); err != nil {
		panic(err)
	}
	w.del++
	if w.del == w.delWrap {
		w.del = 0
	}
}

// evictWriteTally is what a run of turnovers came to, from the cell's counts
// and the store's: the writes by outcome, what the store evicted and grew by
// over the run, and how many deletes found an entry, which is the one number
// nothing counts directly and the arithmetic below recovers.
type evictWriteTally struct {
	turns                     int
	stored, refused, rejected uint64
	evicted                   uint64
	grew, deleted, entries    int64
}

// tally takes the store's statistics against those the setup left and works
// out what the turnovers did. What a store stored is what it grew by, plus
// what its policy evicted to make room, plus what its deletes removed; the
// first two the store counts and the third is the remainder.
func (w *evictWriteWorker) tally(turns int) evictWriteTally {
	after := w.store.stats.Stats()
	t := evictWriteTally{
		turns: turns, stored: w.stored, refused: w.refused, rejected: w.rejected,
		evicted: after.Evicted - w.before.Evicted,
		grew:    after.Entries - w.before.Entries,
		entries: after.Entries,
	}
	t.deleted = int64(t.stored) - t.grew - int64(t.evicted)
	return t
}

// verify holds the store to what [evictTurnover] claims of every turnover of
// the run, and returns the tally it held it to.
//
// The bounded store holds no more than its bound, and no delete of its found
// an entry, because every one was of a key it has never held; the unbounded
// control holds exactly the footprint, and every delete of its found the
// entry inserted a footprint before. At the registered footprint a bounded
// store is full from the first turnover, so every insert was answered by the
// policy and the store grew by nothing; a smoke run's footprint is a
// hundredth, a shard's share of which need not fill that shard's share of
// the bound, so that check is of the full footprint alone. The last key
// stored is there with a value of its length. The checks are here rather
// than in report so that a test can drive a run longer than a footprint and
// hold it to the same claim.
func (w *evictWriteWorker) verify(tb testing.TB, turns int) evictWriteTally {
	tb.Helper()
	t := w.tally(turns)
	switch {
	case w.p.Bound > 0 && t.entries > int64(w.p.Bound):
		tb.Fatalf("the store holds %d entries against a bound of %d", t.entries, w.p.Bound)
	case w.p.Bound == 0 && t.entries != int64(w.p.Keys):
		tb.Fatalf("the unbounded store holds %d entries after %d turnovers of a footprint of %d", t.entries, turns, w.p.Keys)
	case t.deleted < 0:
		tb.Fatalf("the store stored %d, grew by %d and evicted %d, which is more than was stored", t.stored, t.grew, t.evicted)
	case w.p.Bound > 0 && t.deleted != 0:
		tb.Fatalf("%d of %d deletes found an entry on a bounded store whose deletes are of keys it has never held; "+
			"the insert after each was stored into the room the delete made and not answered by the policy", t.deleted, turns)
	case w.p.Bound == 0 && t.deleted != int64(turns):
		tb.Fatalf("%d of %d deletes found an entry on the unbounded control, and every one is of a key inserted a footprint before", t.deleted, turns)
	}
	if w.p.Bound > 0 && !testing.Short() && t.grew != 0 {
		tb.Fatalf("the store grew by %d over %d turnovers, evicting %d and rejecting %d; at the registered footprint it is full from the first turnover "+
			"and every insert is answered by the policy, so the rest were stored into room", t.grew, turns, t.evicted, t.rejected)
	}
	if w.last >= 0 {
		v, found := w.store.get(w.keys[w.last])
		if err := harness.Verify(make([]byte, w.p.ValueLen), v, found); err != nil {
			tb.Fatalf("the last key the cell stored: %v", err)
		}
	}
	return t
}

// report records what the turnovers did and holds the store to it by
// [evictWriteWorker.verify].
//
// The deletes that found an entry are reported beside the assertion, so that
// the row says what it measured: nought on a bounded store and one per
// turnover on a control, or the row has failed. A measurement run whose tail
// is over fewer than [evictLatencyMinSamples] timed writes fails, for the
// reason given there.
func (w *evictWriteWorker) report(b *testing.B, turns int) {
	b.Helper()
	if turns == 0 {
		return
	}
	n := float64(turns)
	t := w.verify(b, turns)
	b.ReportMetric(float64(t.stored)/n, "stored/op")
	b.ReportMetric(float64(t.refused)/n, "refused/op")
	b.ReportMetric(float64(t.rejected)/n, "rejected/op")
	b.ReportMetric(float64(t.evicted)/n, "evict/op")
	b.ReportMetric(float64(t.deleted)/n, "deletehit/op")
	b.ReportMetric(n/float64(w.fresh()), "poolused")
	ps := w.lat.Percentiles(50, 99)
	b.ReportMetric(float64(ps[0]), "p50-ns")
	b.ReportMetric(float64(ps[1]), "p99-ns")
	b.ReportMetric(float64(w.lat.Kept()), "lat-samples")
	if kept := w.lat.Kept(); kept < evictLatencyMinSamples && evictMeasurementRun() {
		b.Errorf("the tail is over %d timed writes and a percentile is one over at least %d; "+
			"one turnover in %d is timed, so run the family at the registered loop of %v on a machine the gate admits; "+
			"a smoke run passes -short or a fixed count and is exempt", kept, evictLatencyMinSamples, evictLatencySample, harness.EvictWriteBenchTime)
	}
}

// evictRunWritePath runs one write-path cell.
//
// Two compares sit in the timed loop beside two store operations. The check
// that the next key is inside the pool is the assertion the pool's sizing
// rests on: a loop that outran the pool fails here, naming the pool and the
// loop it was sized for, rather than reusing a key. The other is the delete
// cursor coming round, inside [evictWriteWorker.turn], which is what keeps a
// bounded store's deletes inside the head for a loop of any length.
func evictRunWritePath(b *testing.B, p harness.EvictParams) {
	var w *evictWriteWorker
	harness.Setup(b, func() { w = evictWriteSetup(b, p) })
	defer w.close()

	i := p.Keys
	b.ReportAllocs()
	for b.Loop() {
		if i == w.end {
			b.Fatalf("the loop made %d turnovers and exhausted the %d fresh keys the pool holds for a loop of %v; "+
				"the next key is one a store has held, so run the family at the registered loop or widen the pool",
				i-p.Keys, w.fresh(), harness.EvictWriteBenchTime)
		}
		w.turn(i)
		i++
	}
	b.StopTimer()
	w.report(b, i-p.Keys)
}

// BenchmarkEvictMixed measures each store under the mix a cache sees, on
// [evictProcessors]: a read of a popular key, and on a miss a write of it
// (B-EV-01).
//
// The bounded columns run at a tenth of the footprint, so their reads miss,
// their writes evict and their filters refuse, and the row reports how much
// of each beside its time; the controls hold every key and their reads all
// hit, which is what a store that never evicts costs on the same streams.
// This is the throughput half of the criterion at one working point, with
// the store's own hit ratio beside it, and the write tail is sampled on one
// of the goroutines because the goroutines are symmetric and a ring shared
// between them would be a write on the path the cell is timing. The controls
// hold every key the streams ask for, so their rows make no write and report
// no tail; a bounded row says how many timed writes its tail was taken over,
// reports the percentiles only over [evictLatencyMinSamples] of them, and
// fails when the run that ends its ramp has fewer, for the reason
// [evictReportTail] gives.
//
// The hit ratio on this row is the sixteen goroutines' and repeats only as
// far as their interleaving does: the seed fixes what the policy draws, and
// the order the goroutines reach the store is the machine's. The hit family
// is where a ratio is one number.
func BenchmarkEvictMixed(b *testing.B) {
	for _, s := range evictCostStores() {
		p := evictMixedParams(s)
		b.Run(p.Name(), func(b *testing.B) { evictRunMixed(b, p) })
	}
}

// evictMixedSetup builds the mixed cell's store and the stream each goroutine
// walks, and warms the store with one pass's worth of accesses taken from the
// streams in turn.
//
// The controls are populated with the whole footprint, in index order, so
// that every read of theirs hits; the order reaches nothing, because a
// control ranks no entry and discards none. The bounded columns are
// populated through the streams alone. Index is Zipf rank, and a policy that
// never replaces an entry, handed the footprint in that order, would start
// holding exactly the hottest keys and score as the oracle, while every
// other policy would start from the coldest bound's worth of the footprint
// and spend the loop's opening recovering; populated by their own misses on
// the interleaved streams, each holds what its policy chose from the pattern
// and nothing the cell chose. The warm-up takes the streams in turn, one
// access from each, because that is the shape the loop's interleaving has,
// and every goroutine then starts its stream where the warm-up left it.
//
// The warm-up runs on one goroutine and so has one right answer, and a
// bounded store is held to it the way the hit cell's is: a probe store
// replays the whole warm-up and is closed, and the store the cell keeps has
// to come to the same counts over the same accesses, access by access, and
// hold the same keys. It is the whole warm-up
// and not an opening of it because the bound is a tenth of a footprint that
// an opening does not fill: over a replay that never fills the store nothing
// evicts and nothing is refused, the counts are decided by which keys were
// asked for, and two stores agree under any seed and any hasher, so the
// setup fails as well unless the warm-up got past the bound, by
// [evictFingerprint.reachedBound]. The loop's ratio is still the goroutines'
// interleaving's; what the probe proves is that the store the loop starts
// from is the configuration's and not a draw. TestEvictProbesSeeTheSeed and
// TestEvictProbesSeeTheHasher hold the probe to having teeth.
func evictMixedSetup(tb testing.TB, p harness.EvictParams) *evictParallelCell {
	tb.Helper()
	streams := evictStreams(tb, p)
	s, err := evictNewStore(p, memory.StatsOff)
	if err != nil {
		tb.Fatal(err)
	}
	c := &evictParallelCell{
		store: s, streams: streams,
		keys:   harness.EvictKeys(streams[0].Distinct(), p.KeyLen),
		values: harness.Params{ValueLen: p.ValueLen}.Values(),
	}
	switch p.Bound {
	case 0:
		evictPopulate(s, c.keys, c.values)
		c.warm(s, 0, harness.EvictTraceLen)
	default:
		probe, err := evictNewStore(p, memory.StatsOff)
		if err != nil {
			tb.Fatal(err)
		}
		want := c.warm(probe, 0, harness.EvictTraceLen)
		probe.close()
		if err := want.reachedBound(p.Filter != ""); err != nil {
			tb.Fatalf("the warm-up of %d accesses against a bound of %d came to %+v: %v; the probe cannot see the seed and the cell proves nothing",
				harness.EvictTraceLen, p.Bound, want, err)
		}
		if got := c.warm(s, 0, harness.EvictTraceLen); got != want {
			tb.Fatalf("two stores built from the cell's configuration disagree over the warm-up of %d accesses, %+v and then %+v; "+
				"the seed or the hasher does not reach the store", harness.EvictTraceLen, want, got)
		}
	}
	if p.Bound > 0 {
		c.lats = evictLatencyRings(max(p.Parallel, 1))
	}
	c.start = harness.EvictTraceLen / len(streams)
	evictVerifyHot(tb, s, c.keys, p.ValueLen)
	return c
}

// warm replays the accesses from lo up to hi of the warm-up on a store, the
// streams in turn and each access read through, and returns what they came
// to.
func (c *evictParallelCell) warm(s *evictStore, lo, hi int) evictFingerprint {
	var f evictFingerprint
	n := len(c.streams)
	for i := lo; i < hi; i++ {
		k := c.streams[i%n].At(i / n)
		var o evictOutcome
		switch _, o.found = s.get(c.keys[k]); {
		case o.found:
			f.hits++
		default:
			o.wrote, o.write = true, s.set(c.keys[k], c.values[i%len(c.values)])
			switch o.write {
			case evictStored:
				f.inserted++
			case evictRefused:
				f.refused++
			case evictRejected:
				f.rejected++
			}
		}
		f.outcomes = evictFold(f.outcomes, o)
	}
	st := s.stats.Stats()
	f.entries, f.evicted, f.residents = st.Entries, st.Evicted, s.residents()
	return f
}

// evictRunMixed runs one mixed cell.
func evictRunMixed(b *testing.B, p harness.EvictParams) {
	evictSkipUnlessProcessors(b, p.Parallel)
	var (
		c      *evictParallelCell
		before iqkvs.Stats
		built  int
	)
	harness.Setup(b, func() {
		built = evictPin(b, p.Parallel)
		c = evictMixedSetup(b, p)
		before = c.store.stats.Stats()
	})
	defer c.close()

	var (
		mu                        sync.Mutex
		slot                      int
		reads, hits               uint64
		stored, refused, rejected uint64
		total                     int
	)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		mu.Lock()
		mine := slot
		slot++
		mu.Unlock()
		stream := c.stream(mine)
		var r, h, st, rf, rj uint64
		// Each goroutine times a sample of its own writes into the ring the
		// setup built it; the ring is the setup's, so nothing is allocated
		// here, and it is this goroutine's alone, so nothing is shared.
		ring := c.ring(mine)
		local := 0
		w := 0
		i := c.start
		for pb.Next() {
			k := stream.At(i)
			v, found := c.store.get(c.keys[k])
			r++
			switch {
			case found:
				h++
				local += len(v)
			default:
				var outcome evictWriteOutcome
				switch {
				case ring != nil && w%evictLatencySample == 0:
					start := time.Now()
					outcome = c.store.set(c.keys[k], c.values[w%len(c.values)])
					ring.Add(time.Since(start).Nanoseconds())
				default:
					outcome = c.store.set(c.keys[k], c.values[w%len(c.values)])
				}
				switch outcome {
				case evictStored:
					st++
				case evictRefused:
					rf++
				case evictRejected:
					rj++
				}
				w++
			}
			i++
		}
		mu.Lock()
		reads += r
		hits += h
		stored += st
		refused += rf
		rejected += rj
		total += local
		mu.Unlock()
	})
	b.StopTimer()
	sink = total

	// Whether a check of what the loop covered may fail this row is settled
	// once, here: the mix's miss share and the write tail's floor are both
	// checks of what the loop covered, the opening runs of the ramp cover
	// neither, and reading the loop from the registration on every run rather
	// than on a failing one is what makes a renamed suite a failure of every
	// mixed row rather than of none.
	stands := evictFiguresStand(b.Elapsed(), evictCostLoop(b), evictMeasurementRun())
	evictCheckProcessors(b, p.Parallel, built, slot)
	after := c.store.stats.Stats()
	if reads > 0 {
		n := float64(reads)
		writes := stored + refused + rejected
		b.ReportMetric(100*float64(hits)/n, "hit%")
		b.ReportMetric(float64(writes)/n, "writes/op")
		b.ReportMetric(float64(stored)/n, "stored/op")
		b.ReportMetric(float64(refused)/n, "refused/op")
		b.ReportMetric(float64(rejected)/n, "rejected/op")
		b.ReportMetric(float64(after.Evicted-before.Evicted)/n, "evict/op")
		evictCheckMissed(b, p, reads, writes, stands)
	}
	evictReportTail(b, p, c.tail(), stands)
	if p.Bound > 0 {
		if err := evictBoundHeld(c.store, after, p.Bound); err != nil {
			b.Fatal(err)
		}
	}
	evictVerifyHot(b, c.store, c.keys, p.ValueLen)
}

// evictCostLoop returns the loop the cost suite is registered at, which is
// what the framework's iteration ramp aims at and so what says which run of
// that ramp is the run whose figures stand. It is read from the registration
// rather than written here, so that the loop a cell holds itself to and the
// loop the campaign runs it at cannot be changed apart.
func evictCostLoop(tb testing.TB) time.Duration {
	tb.Helper()
	s, ok := suites.Lookup(evictCostSuite)
	if !ok {
		tb.Fatalf("no suite is registered as %q, and the mixed family's rows are that suite's", evictCostSuite)
		return 0
	}
	return s.BenchTime
}

// evictFiguresStand reports whether this run of a cell that counts its
// iterations with b.N is the run the framework keeps the figures of, which is
// the only run a check of what the loop covered may fail.
//
// It is the placement the first campaign's rows turned on. Such a cell is
// executed again for each larger count, the first time at a single iteration,
// where the whole loop is one access of one goroutine: that access times a
// write if it misses, because a goroutine's first write is one the sampling
// takes, so such a run holds one sample or none and is under the floor
// either way; the framework keeps the figures of the run that has lasted
// the registered loop and discards the rest. The cell cannot ask which run it
// is on, but it can read its own timed duration once its timer is stopped,
// and a run that has lasted the loop is the run the ramp ends on. Holding
// every run to what the loop covered failed each bounded mixed row inside the
// framework's first run of it, and a benchmark that fails prints no row, so
// the first campaign's file carries no mixed figure for any bounded column
// and the mixed rows it does carry are the unbounded controls'. A smoke run
// under -short or a fixed count covers nothing by design and stands for
// nothing, whatever it lasted, which is why the caller passes what
// [evictMeasurementRun] said rather than this reading it: the reading is then
// a function of its arguments alone and
// TestEvictFiguresStandOnlyOnTheRunThatEndsTheRamp can hold the placement
// apart from a benchmark that has to be run to see it.
func evictFiguresStand(elapsed, loop time.Duration, measurement bool) bool {
	return measurement && elapsed >= loop
}

// evictOpsForTailFloor returns the fewest operations a mixed cell has to make
// for its pooled write tail to reach [evictLatencyMinSamples], where one read
// in missEvery misses and so writes, and one write in [evictLatencySample] is
// timed.
//
// It counts operations and nothing else, so what an operation costs, how far
// a ramp gets and which column is under it do not enter. That is what makes
// it the one place the floor, the sampling density and the mix's miss share
// meet: TestEvictMixedLoopReachesTheTailFloor holds the registered loop to it
// at the family's stated ceiling, and the failure a row prints names it, so a
// constant that moves is caught by a test rather than by a campaign whose
// bounded rows all print nothing.
func evictOpsForTailFloor(missEvery int) int {
	return evictLatencyMinSamples * evictLatencySample * missEvery
}

// evictMissShareHolds reports whether a row's reads missed as often as
// [evictMixedMissEvery] assumes, which is one read in missEvery or more
// often. A row that took no read holds, because a share of nothing says
// nothing.
//
// It is a function of its counts alone so that
// TestEvictMissShareHoldsAtTheWorkingPointAndNotBelowIt can hold the
// inequality to pointing the way the constant's own words say, which running
// the family is otherwise the only way to see and which no run of it has ever
// crossed.
func evictMissShareHolds(reads, writes uint64, missEvery int) bool {
	return writes*uint64(missEvery) >= reads
}

// evictCheckMissed says, in a bounded mixed row, that the row's reads missed
// more seldom than [evictMixedMissEvery] assumes, and leaves the row standing.
//
// It says it rather than failing on it, and the reason is what crossing it
// would mean. The share is the family's working point and not a property the
// store is obliged to have: a store holding more than its bound is failed by
// [evictBoundHeld], a loop too short for the write tail is failed by
// [evictReportTail], and what is left over, an admission filter that answers
// more of the trace than the share assumes, is a result this table exists to
// find rather than a fault in the apparatus. A benchmark that fails prints no
// row, which is how the first campaign lost every bounded row of this family,
// and a check that is the thinnest margin in the family is the last place to
// put that outcome back. The counts are in the row already, as writes/op,
// which is the miss share exactly; this names the condition beside them and
// says which of the two the tail's own failure would have been.
func evictCheckMissed(b *testing.B, p harness.EvictParams, reads, writes uint64, stands bool) {
	b.Helper()
	if p.Bound == 0 || !stands || evictMissShareHolds(reads, writes, evictMixedMissEvery) {
		return
	}
	b.Logf("the mix took %d reads and made %d writes, so fewer than one read in %d missed and this row sits off the working point the family is "+
		"named for: a store bounded at %d per cent of its footprint reading that footprint through a Zipf trace answers that many only if it is "+
		"filtering better than the share assumes, which is a result, or reading a pattern this family does not describe; the row stands and its "+
		"figures are printed, and the write tail is sampled from the misses, so a row that misses this seldom is the row to read a short tail on",
		reads, writes, evictMixedMissEvery, p.SizePct)
}

// evictReportTail reports a mixed row's write tail and holds it to
// [evictLatencyMinSamples] on the run whose figures stand.
//
// A bounded row reports how many timed writes its tail was taken over
// whatever that count is, and reports the percentiles only over the floor,
// because a percentile over fewer samples than the floor is a maximum under
// a percentile's name and a row that printed one would be read as though it
// were not. Whether too few fails the cell depends on which run of the ramp
// this is, which is [evictFiguresStand]'s to decide. The tail is the cell's
// rings pooled, so it is the tail of every goroutine's sample and not of one
// goroutine's. The controls report no tail here at all, because they hold
// every key their streams ask for and their loops make no write.
func evictReportTail(b *testing.B, p harness.EvictParams, lat *harness.ExpiryLatencies, stands bool) {
	b.Helper()
	if p.Bound == 0 {
		return
	}
	kept := lat.Kept()
	b.ReportMetric(float64(kept), "lat-samples")
	if kept >= evictLatencyMinSamples {
		ps := lat.Percentiles(50, 99)
		b.ReportMetric(float64(ps[0]), "p50-ns")
		b.ReportMetric(float64(ps[1]), "p99-ns")
	}
	if err := evictTailShort(kept, b.Elapsed(), evictCostLoop(b), stands); err != nil {
		b.Error(err)
	}
}

// evictTailShort returns why a mixed row's pooled tail fails, or nil when it
// does not.
//
// It is a value rather than a call on the benchmark, for the reason
// [evictBoundHeld] is one: an assertion that can only be reached by running
// the family is an assertion nobody has seen fire, and this is the assertion
// that failed every bounded row of the first campaign. Here it is a function
// of the count, the run's own duration, the registered loop and whether this
// run is the one whose figures stand, and
// TestEvictTailFailsOnlyOnTheRunThatEndsTheRampAndOnlyBelowTheFloor holds all
// four.
func evictTailShort(kept int, elapsed, loop time.Duration, stands bool) error {
	if !stands || kept >= evictLatencyMinSamples {
		return nil
	}
	return fmt.Errorf("the run's loop lasted %v, which ends a ramp towards the %v this family is registered at, and its pooled tail is over %d timed "+
		"writes where a percentile is one over at least %d; one write in %d is timed and one read in %d is taken to miss, so the floor is "+
		"reached in %d operations and this run made too few: either an operation cost more than the %v this family allows one, or the reads "+
		"missed more seldom than the family assumes and the row above says which; a smoke run passes -short or a fixed count and is exempt",
		elapsed, loop, kept, evictLatencyMinSamples, evictLatencySample, evictMixedMissEvery,
		evictOpsForTailFloor(evictMixedMissEvery), evictMixedCeiling)
}

// evictBoundHeld reports whether a bounded store came out of a cell's loop
// holding its bound, taking what it holds from its key scan and then holding
// the count it reports to that.
//
// The scan and not the reported count, because the store keeps its bound
// against the count it reports, in that field's own words, so a cell that
// compares the two asks the store's arithmetic about itself: what such a
// check cannot see is a table holding entries the count does not know about,
// which is the way a bound is lost. The scan walks the shards and yields what
// is in them whatever the statistics mode the store was built with, and it
// records nothing with the policy, so it can be taken of the store the cell
// keeps. The reported count is then held to the scan, so that the figures the
// row prints from the same statistics stand beside a count that was checked
// rather than assumed. Nothing in this family sets a deadline, so every entry
// the store holds is one the scan reaches and one the count includes.
func evictBoundHeld(s *evictStore, st iqkvs.Stats, bound int) error {
	held := s.entries()
	if held > bound {
		return fmt.Errorf("the store's key scan walks %d entries against a bound of %d", held, bound)
	}
	if st.Entries != int64(held) {
		return fmt.Errorf("the store reports %d entries and its key scan walks %d, so the count the row's figures are taken from is not the table they stand for",
			st.Entries, held)
	}
	return nil
}

// TestEvictCellNamesAreUnique fails if two eviction cells would produce one
// name, for the reason TestCellNamesAreUnique gives.
func TestEvictCellNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	paths := append(evictHitPaths(), evictCostPaths()...)
	for _, path := range paths {
		if seen[path] {
			t.Errorf("two cells share the name %q", path)
		}
		seen[path] = true
	}
	if len(seen) == 0 {
		t.Fatal("no cell names were generated")
	}
}

// The suites this file's cells are registered under, by name, and which cost
// cells each owns: the write family is the write suite's, the read-path rows
// on the campaign's cap and every mixed row are the cost suite's, and the
// read-path rows on one processor are the read suite's, which is registered
// and which a campaign does not run. Those rows belonged to no suite for two
// rounds, which is a measurement nothing projected, nothing budgeted and
// nothing could say had gone missing.
const (
	evictHitSuite   = "evicthit"
	evictCostSuite  = "evictcost"
	evictReadSuite  = "evictread"
	evictWriteSuite = "evictwrite"
)

// evictSuiteOf returns the name of the suite a cost cell is registered under.
// Every cost cell has one now, on both parallelisms, which is what makes the
// count each registration states a count of every cell this file builds.
// Whether a campaign runs a given suite is the registration's to say.
func evictSuiteOf(c evictCostCell) string {
	switch {
	case c.family == evictWritePathFamily:
		return evictWriteSuite
	case c.family == evictReadPathFamily && c.params.Parallel != evictProcessors:
		return evictReadSuite
	default:
		return evictCostSuite
	}
}

// TestEvictSuitesStateTheCellsTheyRun holds the three registrations to the
// cells this file builds.
//
// What a suite runs is a selection the registration makes by its match, for
// the reason the registration gives, so a suite is not held to the whole of
// its family; it is held to a selection with a shape. The hit suite selects
// every trace, every column and every access shape at exactly one size, and
// nothing of the cost families. Every cost cell has exactly one owner, which
// [evictSuiteOf] names, and no suite selects a cell it does not own: the cost
// suite owns the read-path rows on the campaign's cap and the mixed rows, the
// read suite the read-path rows on one processor, and the write suite the
// write rows. Each family has a row for every store it runs, which for the
// write family is every store without a filter, and each suite is registered
// with the count it selects, so that the projection the runner admits it on
// is the count go test would time. Whether a campaign runs a suite is not
// this test's question and TestEverySuiteOutsideTheCampaignSaysWhyItIsOut is
// where it is asked.
func TestEvictSuitesStateTheCellsTheyRun(t *testing.T) {
	lookup := func(name string) (suites.Suite, int) {
		t.Helper()
		s, ok := suites.Lookup(name)
		if !ok {
			t.Fatalf("no suite is registered as %q", name)
		}
		p, err := suites.Project(s)
		if err != nil {
			t.Fatal(err)
		}
		return s, p.Cells
	}
	registered := map[string]int{}
	all := map[string]suites.Suite{}
	for _, name := range []string{evictHitSuite, evictCostSuite, evictReadSuite, evictWriteSuite} {
		all[name], registered[name] = lookup(name)
	}

	perSize := 0
	for _, c := range harness.EvictColumns() {
		perSize += len(c.Accesses())
	}
	perSize *= len(harness.EvictTraceNames())
	sizes := map[int]int{}
	selected := map[string]int{}
	for _, p := range evictHitCells() {
		path := "BenchmarkEvictHitRatio/" + p.Name()
		for name, s := range all {
			if name != evictHitSuite && s.Selects(path) {
				t.Errorf("suite %s selects %s, which belongs to the hit suite", name, path)
			}
		}
		if all[evictHitSuite].Selects(path) {
			selected[evictHitSuite]++
			sizes[p.SizePct]++
		}
	}
	if len(sizes) != 1 {
		t.Errorf("suite evicthit selects rows at %d sizes, and the campaign runs one whole size", len(sizes))
	}
	for size, n := range sizes {
		if n != perSize {
			t.Errorf("suite evicthit selects %d of the %d rows at %d%%", n, perSize, size)
		}
		t.Logf("suite evicthit runs the %d%% size, %d cells; the whole family is %d", size, n, len(evictHitCells()))
	}

	byFamily := map[string]map[string]bool{}
	for _, c := range evictCostCells() {
		path := c.path()
		owner := evictSuiteOf(c)
		for name, s := range all {
			switch got := s.Selects(path); {
			case got && name != owner:
				t.Errorf("suite %s selects %s, which belongs to %q", name, path, owner)
			case !got && name == owner:
				t.Errorf("suite %s leaves out %s", name, path)
			}
		}
		selected[owner]++
		if byFamily[c.family] == nil {
			byFamily[c.family] = map[string]bool{}
		}
		byFamily[c.family][c.params.Engine+"/"+c.params.Policy+"/"+c.params.Filter] = true
	}
	stores := map[string][]evictCostStore{
		evictReadPathFamily:  evictCostStores(),
		evictWritePathFamily: evictWriteStores(),
		evictMixedFamily:     evictCostStores(),
	}
	for family, want := range stores {
		if got := len(byFamily[family]); got != len(want) {
			t.Errorf("the campaign selects %d stores of %s and every one of the %d the family runs should have a row", got, family, len(want))
		}
	}
	for name, n := range registered {
		if selected[name] != n {
			t.Errorf("suite %s is registered with %d cells and selects %d", name, n, selected[name])
		}
	}
}

// TestEvictColumnsCoverEveryPolicyAndFilter fails the day the memory package
// accepts a policy or a filter the sweep does not run, or the sweep runs a
// pair the package refuses: every policy is a column, every pair the package
// accepts is a column, and no other pair is.
func TestEvictColumnsCoverEveryPolicyAndFilter(t *testing.T) {
	columns := map[harness.EvictColumn]bool{}
	for _, c := range harness.EvictColumns() {
		if columns[c] {
			t.Errorf("the column %s/%s is listed twice", c.PolicyLabel(), c.FilterLabel())
		}
		columns[c] = true
	}
	for _, policy := range memory.EvictionPolicies() {
		if !columns[harness.EvictColumn{Policy: policy}] {
			t.Errorf("the policy %s has no column without a filter", policy)
		}
		for _, filter := range memory.AdmissionFilters() {
			cfg := memory.Config{MaxEntries: 1, Eviction: policy, Admission: filter}
			accepted := cfg.Validate(memory.EngineStriped) == nil
			if listed := columns[harness.EvictColumn{Policy: policy, Filter: filter}]; listed != accepted {
				t.Errorf("the memory package accepts %s behind %s: %v; the sweep lists the pair: %v", policy, filter, accepted, listed)
			}
		}
	}
	for c := range columns {
		if c.Filter != "" && len(c.Accesses()) != 2 {
			t.Errorf("the column %s/%s has a filter and runs %d access shapes; a filter is priced under both", c.PolicyLabel(), c.FilterLabel(), len(c.Accesses()))
		}
		if c.Filter == "" && len(c.Accesses()) != 1 {
			t.Errorf("the column %s/%s has no filter and runs %d access shapes; without a filter the shapes are one measurement", c.PolicyLabel(), c.FilterLabel(), len(c.Accesses()))
		}
	}
}

// TestEvictEnginesAreNamedAsTheTablesNameThem checks that every engine name
// a cell here carries is a name the engines package registers, so that a row
// from these cells lines up with the same engine's row everywhere else.
func TestEvictEnginesAreNamedAsTheTablesNameThem(t *testing.T) {
	names := map[string]bool{}
	for _, f := range engines.All() {
		names[f.Name] = true
	}
	for _, s := range evictCostStores() {
		if !names[s.engine] {
			t.Errorf("the cells name the engine %q and the engines package registers no such engine", s.engine)
		}
	}
	if !names[harness.EvictBoundedEngine] {
		t.Errorf("the bounded engine is named %q here and the engines package registers no such engine", harness.EvictBoundedEngine)
	}
}

// TestEvictEveryBoundedCellNamesTheSeed holds every cell to the seed rule:
// a bounded cell carries the harness's seed and a control carries none,
// because the memory package refuses a seed beside a store with nothing to
// seed and a bounded store without one draws afresh on every run.
func TestEvictEveryBoundedCellNamesTheSeed(t *testing.T) {
	check := func(family string, p harness.EvictParams) {
		t.Helper()
		bounded := p.Engine == harness.EvictBoundedEngine
		switch {
		case bounded && p.Seed != harness.Seed:
			t.Errorf("%s/%s is bounded and its seed is %#x, not the harness's", family, p.Name(), p.Seed)
		case !bounded && p.Seed != 0:
			t.Errorf("%s/%s is a control and names a seed", family, p.Name())
		}
		if _, err := p.Depth("seed"); err != nil {
			t.Errorf("%s/%s: %v", family, p.Name(), err)
		}
	}
	for _, p := range evictHitCells() {
		check("BenchmarkEvictHitRatio", p)
	}
	for _, c := range evictCostCells() {
		check(c.family, c.params)
	}
}

// TestEvictKeysAreTheHarnessKeys holds this file's key builder to [harness.MakeKey]
// at the lengths the cells use and at a length a key overruns, index by
// index, because a pool of keys that differed from the harness's would be a
// key space of this file's own under the harness's name.
func TestEvictKeysAreTheHarnessKeys(t *testing.T) {
	const n = 12_000
	for _, keyLen := range []int{evictKeyLen, 4, 1, 0} {
		keys := harness.EvictKeys(n, keyLen)
		if len(keys) != n {
			t.Fatalf("at length %d the builder returned %d keys for %d", keyLen, len(keys), n)
		}
		for i, k := range keys {
			if want := harness.MakeKey(i, keyLen); k != want {
				t.Fatalf("at length %d key %d is %q and the harness renders %q", keyLen, i, k, want)
			}
		}
	}
}

// TestEvictStreamsAreDrawnApart holds the streams a parallel cell walks to
// what makes them streams: each passes the check its trace's name demands,
// stream nought is the trace a cell on one goroutine walks, no two streams
// are the same sequence, every stream's keys fit inside the count the first
// reports, and the loop trace has one stream and no more.
func TestEvictStreamsAreDrawnApart(t *testing.T) {
	const streams = 4
	size := harness.EvictSizes()[len(harness.EvictSizes())/2]
	bound := harness.EvictBoundFor(harness.EvictHitKeys, size)
	for _, name := range harness.EvictTraceNames() {
		if name == harness.EvictTraceLoop {
			if _, err := harness.EvictNewStreams(name, harness.EvictHitKeys, bound, 2); err == nil {
				t.Errorf("the %s trace draws nothing and should refuse a second stream", name)
			}
			continue
		}
		got, err := harness.EvictNewStreams(name, harness.EvictHitKeys, bound, streams)
		if err != nil {
			t.Fatal(err)
		}
		alone, err := harness.EvictNewTrace(name, harness.EvictHitKeys, bound)
		if err != nil {
			t.Fatal(err)
		}
		distinct := got[0].Distinct()
		for s, tr := range got {
			if err := tr.Check(); err != nil {
				t.Errorf("%s stream %d: %v", name, s, err)
			}
			if i, n := tr.Stream(); i != s || n != streams {
				t.Errorf("%s stream %d reports itself as %d of %d", name, s, i, n)
			}
			if tr.Distinct() != distinct {
				t.Errorf("%s stream %d can produce %d keys and stream nought %d; a cell builds keys for one stream", name, s, tr.Distinct(), distinct)
			}
			for i := range streams * harness.EvictTraceLen {
				if k := tr.At(i); k < 0 || k >= distinct {
					t.Fatalf("%s stream %d produces key %d at %d, outside %d keys", name, s, k, i, distinct)
				}
			}
		}
		same := 0
		for i := range harness.EvictTraceLen {
			if got[0].At(i) != alone.At(i) {
				t.Fatalf("%s stream nought differs from the trace built alone at %d", name, i)
			}
			if got[0].At(i) == got[1].At(i) {
				same++
			}
		}
		// Two independent draws from a head-heavy distribution agree often,
		// because both draw the hottest keys often; they cannot agree on
		// most of a pass unless they are one sequence.
		if same*2 > harness.EvictTraceLen {
			t.Errorf("%s streams nought and one agree at %d of %d positions, so they are not drawn apart", name, same, harness.EvictTraceLen)
		}
	}
}

// TestEvictTracesProduceWhatTheyClaim builds every trace at every size the
// sweep runs, at the hit cells' footprint and at the cost cells', and holds
// each to its own check, which is the measurement of the trace the harness
// describes. It logs what each pass touches, so that a reader of the test's
// output sees the shape and not only that the shape passed.
func TestEvictTracesProduceWhatTheyClaim(t *testing.T) {
	for _, name := range harness.EvictTraceNames() {
		for _, size := range harness.EvictSizes() {
			bound := harness.EvictBoundFor(harness.EvictHitKeys, size)
			trace, err := harness.EvictNewTrace(name, harness.EvictHitKeys, bound)
			if err != nil {
				t.Fatal(err)
			}
			if err := trace.Check(); err != nil {
				t.Errorf("%s at %d%%: %v", name, size, err)
				continue
			}
			distinct := map[int]bool{}
			first := 0
			for i := range trace.Len() {
				k := trace.At(i)
				distinct[k] = true
				if k == 0 {
					first++
				}
			}
			t.Logf("%-13s size=%2d%% bound=%5d: a pass touches %6d of %6d keys, key nought %.4f of its accesses",
				name, size, bound, len(distinct), trace.Distinct(), float64(first)/float64(trace.Len()))
		}
	}
	trace, err := harness.EvictNewTrace(harness.EvictTraceZipf, evictCostKeys, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := trace.Check(); err != nil {
		t.Errorf("zipf at the cost cells' footprint: %v", err)
	}
}

// TestEvictRewriteChangesNothingWithoutAFilter holds the policies to the
// claim [harness.EvictColumn.Accesses] rests on: on a column without a
// filter, the rewrite shape reaches exactly the hit ratio the read-through
// shape reaches, because a write of a resident key leaves the policy's
// ordering alone.
//
// It holds every policy to it, the two that sample included, because the
// seed every bounded cell sets fixes their draws: the read-through shape is
// run twice first and a policy whose two runs disagree fails here, because a
// seed that does not reach the policy is the memory package's defect and
// not a reason to skip the comparison.
func TestEvictRewriteChangesNothingWithoutAFilter(t *testing.T) {
	hits := func(p harness.EvictParams) uint64 {
		w := evictHitSetup(t, p)
		defer w.store.close()
		for i := range w.trace.Len() {
			w.step(w.next + i)
		}
		w.verify(t)
		return w.hits
	}
	for _, c := range harness.EvictColumns() {
		if c.Filter != "" {
			continue
		}
		size := harness.EvictSizes()[len(harness.EvictSizes())/2]
		read := evictHitParams(harness.EvictTraceZipf, size, c, harness.EvictAccessReadThrough)
		first, second := hits(read), hits(read)
		if first != second {
			t.Errorf("%s reached %d hits and then %d on one trace under one seed; the seed does not reach it", c.Policy, first, second)
			continue
		}
		rewrite := evictHitParams(harness.EvictTraceZipf, size, c, harness.EvictAccessRewrite)
		if got := hits(rewrite); got != first {
			t.Errorf("%s reaches %d hits under read-through and %d under rewrite; a write of a resident key is meant to leave the policy alone", c.Policy, first, got)
		}
	}
}

// TestEvictSeedReachesTheFilter holds the filtered columns to the same
// repeatability on the shape that gives the filter the most to do: two runs
// of one rewrite cell under one seed refuse the same number of writes, which
// is false the moment the sketch's rows are hashed under a seed of the
// store's own.
func TestEvictSeedReachesTheFilter(t *testing.T) {
	size := harness.EvictSizes()[0]
	for _, c := range harness.EvictColumns() {
		if c.Filter == "" {
			continue
		}
		p := evictHitParams(harness.EvictTraceOneHit, size, c, harness.EvictAccessRewrite)
		var refused [2]uint64
		var hits [2]uint64
		for run := range refused {
			w := evictHitSetup(t, p)
			for i := range w.trace.Len() {
				w.step(w.next + i)
			}
			w.verify(t)
			refused[run], hits[run] = w.refused, w.hits
			w.store.close()
		}
		if refused[0] != refused[1] || hits[0] != hits[1] {
			t.Errorf("%s/%s refused %d writes and hit %d, then %d and %d, on one trace under one seed; the seed does not reach the filter",
				c.PolicyLabel(), c.FilterLabel(), refused[0], hits[0], refused[1], hits[1])
		}
	}
}

// TestEvictMixedSetupHandsNoPolicyTheRankOrder holds the mixed cell's setup
// to what the file comment says of it: a bounded store's resident set is the
// one its policy built and not the footprint's rank order. It builds the
// cell for the policy that never replaces an entry, whose resident set is
// exactly the first bound's worth of keys it was handed, and checks that
// set is not the hottest bound's worth of the footprint: some of the hottest
// keys are absent and some colder keys are present, which is what a set
// drawn by a stream's misses looks like and what a population in rank order
// could never leave.
func TestEvictMixedSetupHandsNoPolicyTheRankOrder(t *testing.T) {
	// The policy that never replaces an entry is found by the package's own
	// rule rather than by name: it is the one the package refuses every
	// filter beside, because a filter weighs a candidate against a victim
	// and that policy never names one.
	var reject evictCostStore
	found := false
	for _, s := range evictCostStores() {
		if s.engine != harness.EvictBoundedEngine || s.column.Filter != "" {
			continue
		}
		cfg := memory.Config{MaxEntries: 1, Eviction: s.column.Policy, Admission: memory.AdmissionFilters()[0]}
		if cfg.Validate(memory.EngineStriped) != nil {
			reject, found = s, true
			break
		}
	}
	if !found {
		t.Fatal("no policy is refused a filter, so none never replaces an entry")
	}
	p := evictMixedParams(reject)
	c := evictMixedSetup(t, p)
	defer c.close()
	hottest, colder := 0, 0
	for k := range p.Bound {
		if _, found := c.store.get(c.keys[k]); found {
			hottest++
		}
	}
	for k := p.Bound; k < len(c.keys); k++ {
		if _, found := c.store.get(c.keys[k]); found {
			colder++
		}
	}
	t.Logf("the reject column holds %d of the %d hottest keys and %d colder ones after the mixed setup", hottest, p.Bound, colder)
	if hottest == p.Bound || colder == 0 {
		t.Errorf("the reject column holds %d of the %d hottest keys and %d colder ones, which is the oracle's set and not one a stream's misses built", hottest, p.Bound, colder)
	}
}

// evictBoundCheckKeys is the footprint TestEvictBoundCheckSeesTheTable
// populates. It is its own and not the family's because what the test holds
// is the check and not a measurement: the store has only to be filled past
// the bound a tenth of the footprint gives it, and a test that runs beside
// every other builds and fills it in the time a test may take.
const evictBoundCheckKeys = 20_000

// TestEvictBoundCheckSeesTheTable holds [evictBoundHeld] to being a check
// that can fail, on every bounded column the mixed family runs and at the
// statistics mode the family builds a store with.
//
// The bound is the one thing a mixed row asserts about the store it timed, so
// the question is whether that assertion can fail at all. The cells build
// with the read-side accounting off, and a check that read a figure the mode
// turned off would pass whatever the store held; the memory package counts
// the write-side figures whatever the mode is set to, which is why the count
// beside the check is a count, and the population here holds the package to
// that by failing unless the store's own counters saw it reach the bound. The
// three arms are held apart, because each is a way the check could be hollow
// and any one of them passing alone would leave the row asserting nothing: a
// store filled past its bound is passed, a bound below what the scan walks is
// refused, and a count of no entries beside a scan that walks some is refused
// as well, which is what the check would be handed the day the statistics
// stop counting what the cell reads.
func TestEvictBoundCheckSeesTheTable(t *testing.T) {
	for _, c := range evictCostStores() {
		if c.engine != harness.EvictBoundedEngine {
			continue
		}
		p := evictMixedParams(c)
		p.Keys = evictBoundCheckKeys
		p.Bound = harness.EvictBoundFor(p.Keys, evictMixedSizePct)
		t.Run(c.column.PolicyLabel()+"/"+c.column.FilterLabel(), func(t *testing.T) {
			s, err := evictNewStore(p, memory.StatsOff)
			if err != nil {
				t.Fatal(err)
			}
			defer s.close()
			keys := harness.EvictKeys(p.Keys, p.KeyLen)
			f := evictPopulate(s, keys, harness.Params{ValueLen: p.ValueLen}.Values())
			if err := f.reachedBound(p.Filter != ""); err != nil {
				t.Fatalf("a population of %d keys into a store bounded at %d came to %+v: %v; the counters the check stands beside are not counting",
					p.Keys, p.Bound, f, err)
			}
			held := s.entries()
			st := s.stats.Stats()
			t.Logf("the store's scan walks %d entries against a bound of %d and it reports %d", held, p.Bound, st.Entries)
			if held == 0 {
				t.Fatal("the store's key scan walks nothing at all after a population past its bound")
			}
			if err := evictBoundHeld(s, st, p.Bound); err != nil {
				t.Errorf("the check refused a store that came out of a population holding %d entries against a bound of %d: %v", held, p.Bound, err)
			}
			if err := evictBoundHeld(s, st, held-1); err == nil {
				t.Errorf("the check passed a store whose scan walks %d entries against a bound of %d", held, held-1)
			}
			if err := evictBoundHeld(s, iqkvs.Stats{}, p.Bound); err == nil {
				t.Errorf("the check passed a store reporting no entries at all beside a scan that walks %d", held)
			}
		})
	}
}

// evictSamplingPolicies returns the policies that choose a victim by drawing
// a number, which are the policies the seed reaches. The memory package's
// documentation of its eviction seed names them and says every other policy
// chooses the same victims whatever the seed holds, and it exposes no way to
// ask, so the names are written here and TestEvictSamplingPoliciesAreThePackages
// fails the day the package stops accepting one.
func evictSamplingPolicies() []string { return []string{"approxlru", "sampledlfu"} }

// TestEvictSamplingPoliciesAreThePackages fails the day the memory package
// stops accepting a policy this file lists as one that draws on the seed, so
// that the list cannot outlive the names it was written from.
func TestEvictSamplingPoliciesAreThePackages(t *testing.T) {
	for _, name := range evictSamplingPolicies() {
		if !slices.Contains(memory.EvictionPolicies(), name) {
			t.Errorf("the memory package accepts no policy called %q, which this file lists as one that draws on the seed", name)
		}
	}
}

// evictSeedShows is what a second seed has to do to a replay's fingerprint on
// a column: change it, leave it alone, or either.
type evictSeedShows uint8

// The three answers. The seed reaches a policy that samples through every
// victim it draws, so a replay that evicted shows it in the keys left
// resident; it reaches a filter only through the hashes the sketch's rows
// are laid out under, because the doorkeeper in front of the sketch hashes
// under nothing, so it shows only where a collision in the sketch decided a
// write, which a replay may or may not have had; and it reaches nothing
// else.
const (
	evictSeedMustShow evictSeedShows = iota
	evictSeedMustNotShow
	evictSeedMayShow
)

// evictProbeReplay is one of the replays a bounded cell's probe compares two
// stores over, as a function of the cell's column and the hasher's seed. The
// three cells that draw on the seed each have one: the hit cell's warm-up
// pass, the mixed cell's warm-up and the write cell's population.
type evictProbeReplay struct {
	name string
	// columns are the bounded columns the cell this replay belongs to runs,
	// which for the write cell is the columns without a filter.
	columns []harness.EvictColumn
	// sketchCollides says whether the replay hands a filter's sketch enough
	// keys for a collision to decide a write, which is what decides whether
	// a second seed has to show on a column whose only draw is the filter's.
	sketchCollides bool
	// sampleDraws says whether the replay's stores hold more entries in a
	// shard than a sampling policy draws for a victim, which is what makes
	// the victim a draw the seed decides rather than the worst entry
	// outright: the memory package's sampled LFU takes the coldest of the
	// whole shard when the shard holds no more than it would draw, and says
	// so, and it does not export how many it draws. The mixed replay's
	// smoke-run footprint divides a bound of a hundred across the store's
	// sixty-four shards, one or two entries each, so it states this as false
	// under -short and true at the registered footprint, where a shard's
	// share of the bound is in the hundreds; the other replays give every
	// shard more than a handful at either footprint.
	sampleDraws bool
	params      func(c harness.EvictColumn) harness.EvictParams
	replay      func(t *testing.T, p harness.EvictParams, hashSeed uint64) evictFingerprint
}

// expect returns what a second seed has to do to this replay's fingerprint on
// a column, from the memory package's statement of what the seed reaches and
// from whether the replay gives a sampling policy a draw to make and the
// filter's sketch anything to collide on.
func (r evictProbeReplay) expect(c harness.EvictColumn) evictSeedShows {
	switch {
	case slices.Contains(evictSamplingPolicies(), c.Policy) && r.sampleDraws:
		return evictSeedMustShow
	case slices.Contains(evictSamplingPolicies(), c.Policy):
		return evictSeedMayShow
	case c.Filter == "":
		return evictSeedMustNotShow
	case r.sketchCollides:
		return evictSeedMustShow
	default:
		return evictSeedMayShow
	}
}

// evictProbeReplays returns the replays every probe in this file compares
// over, each building its trace or streams once and sharing them across the
// columns and seeds it is asked about, and each naming the columns the cell
// it belongs to runs.
//
// The hit cell's replay is taken at the smallest size, where the bound bites
// hardest, and at the largest, where a pass fills the store latest and the
// probe has the least to see. Its one shard's sketch is sized to the bound
// and sees the whole pass, which touches more keys than the sketch has
// counters, so its collisions decide writes and a second seed has to show on
// every filtered column. The mixed cell's replay runs the store's default
// shards, each of whose filters sees only that shard's share of the keys the
// warm-up touches, so a collision in its sketch may never decide a write;
// there a filter's seed shows only if one did, and the test logs whether it
// did rather than demanding it, and under -short, where a shard's share of
// the bound is one or two entries and a sampling policy has no draw to make,
// the same is true of the sampling policies' seed, for the reason
// [evictProbeReplay.sampleDraws] gives. The write cell's population runs no
// filtered column, for the reason BenchmarkEvictWritePath gives, so on it
// the seed has to show on the sampling policies and on nothing else, and it
// is taken over the keys the cell populates a bounded store with, the tail
// of its pool.
func evictProbeReplays(t *testing.T) []evictProbeReplay {
	t.Helper()
	var out []evictProbeReplay
	sizes := harness.EvictSizes()
	for _, size := range []int{sizes[0], sizes[len(sizes)-1]} {
		var trace *harness.EvictTrace
		var keys []string
		values := evictValueRings()
		out = append(out, evictProbeReplay{
			name:           fmt.Sprintf("the hit warm-up at %d%%", size),
			columns:        evictBoundedColumns(),
			sketchCollides: true,
			sampleDraws:    true,
			params: func(c harness.EvictColumn) harness.EvictParams {
				return evictHitParams(harness.EvictTraceZipf, size, c, harness.EvictAccessReadThrough)
			},
			replay: func(t *testing.T, p harness.EvictParams, hashSeed uint64) evictFingerprint {
				t.Helper()
				if trace == nil {
					var err error
					if trace, err = harness.EvictNewTrace(p.Trace, p.Keys, p.Bound); err != nil {
						t.Fatal(err)
					}
					keys = harness.EvictKeys(trace.Distinct(), p.KeyLen)
				}
				w := evictNewHitWorkerHashed(t, p, trace, keys, values, hashSeed)
				defer w.close()
				w.replay(0, trace.Len())
				return w.fingerprint()
			},
		})
	}
	var cell *evictParallelCell
	out = append(out, evictProbeReplay{
		name:        "the mixed warm-up",
		columns:     evictBoundedColumns(),
		sampleDraws: !testing.Short(),
		params: func(c harness.EvictColumn) harness.EvictParams {
			return evictMixedParams(evictCostStore{engine: harness.EvictBoundedEngine, column: c})
		},
		replay: func(t *testing.T, p harness.EvictParams, hashSeed uint64) evictFingerprint {
			t.Helper()
			if cell == nil {
				streams := evictStreams(t, p)
				cell = &evictParallelCell{
					streams: streams,
					keys:    harness.EvictKeys(streams[0].Distinct(), p.KeyLen),
					values:  harness.Params{ValueLen: p.ValueLen}.Values(),
				}
			}
			store, err := evictNewStoreHashed(p, memory.StatsOff, hashSeed)
			if err != nil {
				t.Fatal(err)
			}
			defer store.close()
			return cell.warm(store, 0, harness.EvictTraceLen)
		},
	})
	var keys []string
	out = append(out, evictProbeReplay{
		name:        "the write population",
		columns:     evictWriteColumns(),
		sampleDraws: true,
		params: func(c harness.EvictColumn) harness.EvictParams {
			return evictWritePathParams(evictCostStore{engine: harness.EvictBoundedEngine, column: c})
		},
		replay: func(t *testing.T, p harness.EvictParams, hashSeed uint64) evictFingerprint {
			t.Helper()
			if keys == nil {
				keys = evictWritePopulation(harness.EvictKeys(harness.EvictWritePool(p.Keys), p.KeyLen), p)
			}
			store, err := evictNewStoreHashed(p, memory.StatsOff, hashSeed)
			if err != nil {
				t.Fatal(err)
			}
			defer store.close()
			return evictPopulate(store, keys, harness.Params{ValueLen: p.ValueLen}.Values())
		},
	})
	return out
}

// evictBoundedColumns returns every column, which is every bounded store the
// cost families run, in the order the families run them.
func evictBoundedColumns() []harness.EvictColumn {
	var out []harness.EvictColumn
	for _, s := range evictCostStores() {
		if s.engine == harness.EvictBoundedEngine {
			out = append(out, s.column)
		}
	}
	return out
}

// evictWriteColumns returns every column the write family runs, which is
// every bounded store of [evictWriteStores], in the order it runs them.
func evictWriteColumns() []harness.EvictColumn {
	var out []harness.EvictColumn
	for _, s := range evictWriteStores() {
		if s.engine == harness.EvictBoundedEngine {
			out = append(out, s.column)
		}
	}
	return out
}

// TestEvictProbesSeeTheSeed holds every probe in this file to having teeth on
// the seed. A fingerprint that no change to the configuration could alter
// would pass every cell and prove nothing, so over every column of every
// replay a probe compares two stores on, the fingerprint under a second seed
// is held against the one under the harness's by what
// [evictProbeReplay.expect] says the seed reaches there: different on a
// column whose policy samples, where the shard holds more than it draws, and
// on a filtered column where the sketch collides; the same on a column
// nothing in which draws, because on such a column the fingerprint is a
// function of the trace and the hasher alone and a difference would be
// something other than the seed deciding what the store does; and logged
// where a filter's seed may or may not have decided a write, or a sampling
// policy's shard holds no more than it draws. Every replay has to have got past the bound as well, because one
// that had not would fingerprint alike under every seed. What gives the
// fingerprint its teeth here is the resident set: on the write population a
// sampling policy stores every fresh key under either seed while keeping
// different ones, so the counts and the fold are the same under both and
// only the set differs, and with the set left out of the fingerprint this
// test fails there and TestEvictProbesSeeTheHasher fails on every column of
// that replay. With the fold left out neither test fails anywhere, so the
// fold is not what either rests on; the file comment says what it is for.
func TestEvictProbesSeeTheSeed(t *testing.T) {
	for _, r := range evictProbeReplays(t) {
		for _, c := range r.columns {
			p := r.params(c)
			under := r.replay(t, p, harness.Seed)
			if err := under.reachedBound(c.Filter != ""); err != nil {
				t.Errorf("%s, %s/%s: %v", r.name, c.PolicyLabel(), c.FilterLabel(), err)
			}
			p.Seed = evictSeed + 1
			other := r.replay(t, p, harness.Seed)
			differs := under != other
			switch r.expect(c) {
			case evictSeedMustShow:
				if !differs {
					t.Errorf("%s, %s/%s: the seed decides what this column does and its fingerprint is the same under a second seed, %+v, so the probe cannot see whether the seed reaches the store",
						r.name, c.PolicyLabel(), c.FilterLabel(), under)
				}
			case evictSeedMustNotShow:
				if differs {
					t.Errorf("%s, %s/%s: nothing in this column draws on the seed and its fingerprint changes with it, %+v and then %+v; something other than the seed and the hasher decides what the store does",
						r.name, c.PolicyLabel(), c.FilterLabel(), under, other)
				}
			case evictSeedMayShow:
				// A draw the replay may not have given the seed: a filter's
				// sketch that may not have collided, or a sampling policy's
				// shard that holds no more than it draws. Whether the seed
				// showed is logged below and nothing is demanded of it.
			}
			t.Logf("%-25s %-10s/%-7s: a second seed changes the fingerprint: %v", r.name, c.PolicyLabel(), c.FilterLabel(), differs)
		}
	}
}

// TestEvictProbesSeeTheHasher holds every probe to having teeth on the
// hasher, which is what the probe is for on a column the seed reaches
// nothing in, or reaches nothing that a replay exercises: the hash is what
// puts a key in a shard and what a policy knows an entry by, and the store's
// default hasher is seeded afresh for every store, so a probe that could not
// tell two hashers apart could not tell a cell that took the default from
// one that did not. Over every column of the replays that run the store's
// default shards, the fingerprint under a second hasher seed has to differ,
// because the shard a key lands in moves and with it which keys each shard's
// policy keeps. On the hit cells' one shard nothing moves a key, and a
// policy that ranks its entries by order of arrival, or by a sample drawn by
// position, behaves the same under any labelling of them, so there the
// difference is demanded of the filtered columns alone, whose sketch is laid
// out by the identifiers, and logged for the rest.
func TestEvictProbesSeeTheHasher(t *testing.T) {
	for _, r := range evictProbeReplays(t) {
		for _, c := range r.columns {
			p := r.params(c)
			under := r.replay(t, p, harness.Seed)
			other := r.replay(t, p, harness.Seed+1)
			differs := under != other
			must := p.Shards != evictHitShards || c.Filter != ""
			if must && !differs {
				t.Errorf("%s, %s/%s: the fingerprint is the same under a second hasher, %+v, so the probe could not tell a store hashing under the runtime's own seed from one hashing under the harness's",
					r.name, c.PolicyLabel(), c.FilterLabel(), under)
			}
			t.Logf("%-25s %-10s/%-7s: a second hasher changes the fingerprint: %v", r.name, c.PolicyLabel(), c.FilterLabel(), differs)
		}
	}
}

// TestEvictHitLoopCoversAPass holds the hit suite's loop to the pass its ratio
// is taken over by the arithmetic the harness states rather than by anything
// measured: a loop of [harness.EvictHitBenchTime] covers [harness.EvictTraceLen]
// accesses if none costs more than [harness.EvictHitCeiling], and a cell fails
// a measurement run that found otherwise rather than printing a fragment's
// ratio.
func TestEvictHitLoopCoversAPass(t *testing.T) {
	covered := int(harness.EvictHitBenchTime / harness.EvictHitCeiling)
	if covered < harness.EvictTraceLen {
		t.Errorf("a loop of %v at %v an access covers %d accesses and a pass is %d", harness.EvictHitBenchTime, harness.EvictHitCeiling, covered, harness.EvictTraceLen)
	}
	t.Logf("a loop of %v at %v an access covers %.2f passes", harness.EvictHitBenchTime, harness.EvictHitCeiling, float64(covered)/float64(harness.EvictTraceLen))
}

// TestEvictMixedLoopReachesTheTailFloor holds the mixed family's registered
// loop, its write-tail floor, its sampling density and the miss share it
// assumes together, which nothing held before: a loop of [harness.BenchTime]
// at [evictMixedCeiling] an operation makes at least the operations
// [evictOpsForTailFloor] asks for at [evictMixedMissEvery].
//
// It is the assertion that fails when one of those constants moves, or when a
// machine slower than the ceiling is planned for, rather than a campaign
// failing every bounded row of the family and printing no figure for any of
// them. The first campaign had no such assertion and that is how it found out.
func TestEvictMixedLoopReachesTheTailFloor(t *testing.T) {
	made := int(harness.BenchTime / evictMixedCeiling)
	need := evictOpsForTailFloor(evictMixedMissEvery)
	if made < need {
		t.Errorf("a loop of %v at %v an operation makes %d operations, and a tail of %d samples taken one write in %d from one read in %d that misses asks for %d",
			harness.BenchTime, evictMixedCeiling, made, evictLatencyMinSamples, evictLatencySample, evictMixedMissEvery, need)
	}
	t.Logf("a loop of %v at %v an operation makes %.2f times the operations the write tail's floor asks for",
		harness.BenchTime, evictMixedCeiling, float64(made)/float64(need))
}

// TestEvictFiguresStandOnlyOnTheRunThatEndsTheRamp holds the placement the
// mixed family's checks rest on, which the first campaign's rows turned on and
// which running the family is otherwise the only way to see.
//
// A run of the ramp that has not lasted the registered loop is a run the
// framework will repeat at a larger count and whose figures it discards, and
// nothing the loop failed to cover may fail such a run; a run that has lasted
// it is the run whose figures stand. Moving either check back to every run,
// which is the defect this round corrected, means saying the opening runs
// stand, and this is what says so.
func TestEvictFiguresStandOnlyOnTheRunThatEndsTheRamp(t *testing.T) {
	loop := harness.BenchTime
	for _, c := range []struct {
		name        string
		elapsed     time.Duration
		measurement bool
		want        bool
	}{
		{"the ramp's first run, at one iteration", 0, true, false},
		{"a run of the ramp short of the loop", loop - time.Nanosecond, true, false},
		{"the run that reaches the loop", loop, true, true},
		{"a run that overshoots the loop", 2 * loop, true, true},
		{"a smoke run that reaches the loop", loop, false, false},
	} {
		if got := evictFiguresStand(c.elapsed, loop, c.measurement); got != c.want {
			t.Errorf("%s: a run of %v against a loop of %v stands %v and should stand %v", c.name, c.elapsed, loop, got, c.want)
		}
	}
}

// TestEvictMissShareHoldsAtTheWorkingPointAndNotBelowIt holds the inequality
// [evictMissShareHolds] is to the working point [evictMixedMissEvery] states
// in words, which no run of the family has ever crossed.
//
// An inequality of this shape is wrong by one in either direction without
// anything noticing, and the row it decides is the one the family is named
// for: a row exactly at the share would be called off the working point, or a
// row at half of it would be called on it, and the note the row prints would
// then say the opposite of what the constant says.
func TestEvictMissShareHoldsAtTheWorkingPointAndNotBelowIt(t *testing.T) {
	const every = evictMixedMissEvery
	for _, c := range []struct {
		name          string
		reads, writes uint64
		want          bool
	}{
		{"a row that took no read", 0, 0, true},
		{"a row that missed every read", 100, 100, true},
		{"a row exactly at one read in the share", every * 10, 10, true},
		{"a row one read past the share", every*10 + 1, 10, false},
		{"a row that missed half as often as the share", every * 20, 10, false},
		{"a row that missed nothing at all", 100, 0, false},
	} {
		if got := evictMissShareHolds(c.reads, c.writes, every); got != c.want {
			t.Errorf("%s: %d reads and %d writes against one read in %d holds %v and should hold %v",
				c.name, c.reads, c.writes, every, got, c.want)
		}
	}
}

// TestEvictTailFailsOnlyOnTheRunThatEndsTheRampAndOnlyBelowTheFloor holds
// [evictTailShort] to firing where it should and nowhere else.
//
// It is the assertion that failed every bounded row of the first campaign,
// and running the family was until now the only way to see it fire at all.
// Both of its conditions carry a row: a run that has not ended the ramp has
// covered nothing by design and must not fail whatever it timed, and a run
// that ended the ramp with a tail under the floor must fail rather than print
// a maximum under a percentile's name. The failure has to name the floor as
// well, because the person reading it has one line of a run and not this file.
func TestEvictTailFailsOnlyOnTheRunThatEndsTheRampAndOnlyBelowTheFloor(t *testing.T) {
	loop := harness.BenchTime
	for _, c := range []struct {
		name   string
		kept   int
		stands bool
		fails  bool
	}{
		{"the ramp's first run, which timed nothing", 0, false, false},
		{"a run of the ramp that timed one sample", 1, false, false},
		{"a run of the ramp that reached the floor", evictLatencyMinSamples, false, false},
		{"the run that ends the ramp at the floor", evictLatencyMinSamples, true, false},
		{"the run that ends the ramp one sample short", evictLatencyMinSamples - 1, true, true},
		{"the run that ends the ramp having timed nothing", 0, true, true},
	} {
		err := evictTailShort(c.kept, loop, loop, c.stands)
		switch {
		case (err != nil) != c.fails:
			t.Errorf("%s: a tail of %d samples on a run that stands %v gave %v", c.name, c.kept, c.stands, err)
		case err != nil && !strings.Contains(err.Error(), strconv.Itoa(evictLatencyMinSamples)):
			t.Errorf("%s: the failure does not name the floor it is about: %v", c.name, err)
		}
	}
}

// evictSuiteSetups says how many times one execution of a cell of each of
// this file's suites runs that cell's setup, which is what the registration
// of that suite has to charge for.
//
// It is [harness.RampRuns] for a family that fans out with the framework's
// parallel loop, because such a cell counts its iterations with b.N and the
// framework calls it again for every larger count with the whole setup inside
// it, and one for a family whose cell counts with b.Loop, which ramps inside
// the one call the framework makes. This stands in the file the loops are in,
// which is the nearest a test can stand to what it is about: a family that
// changed how it counts is changed a few hundred lines from here, and
// [TestEvictSuitesDeclareTheSetupsTheirCellsRun] then fails until the
// registration is changed with it.
func evictSuiteSetups() map[string]int {
	return map[string]int{
		evictHitSuite:   1,
		evictCostSuite:  harness.RampRuns,
		evictReadSuite:  harness.RampRuns,
		evictWriteSuite: 1,
	}
}

// TestEvictSuitesDeclareTheSetupsTheirCellsRun holds each of this file's four
// registrations to how the cells it selects count their iterations.
//
// This is the arithmetic the campaign's total rests on and for one round
// nothing compared it with anything. The cost family fans out with the
// framework's parallel loop, so the ramp ran its setup again for every larger
// count; the registration said nothing about that, so the projection charged
// it one setup an execution, the suite was admitted at a fraction of what it
// runs in, and every budget test stayed green. A registration is believed, so
// a declaration nothing holds to the cells is a number the owner's ceiling
// rests on and nobody checks.
func TestEvictSuitesDeclareTheSetupsTheirCellsRun(t *testing.T) {
	for name, setups := range evictSuiteSetups() {
		s, ok := suites.Lookup(name)
		if !ok {
			t.Fatalf("no suite is registered as %q, and this file's cells are that suite's", name)
		}
		shaped := 0
		for _, sh := range s.Shapes {
			shaped += sh.Cells
			if got := max(sh.Setups, 1); got != setups {
				t.Errorf("suite %s shapes %d cells at %d setup(s) an execution and a cell of it runs %d", name, sh.Cells, got, setups)
			}
		}
		if shaped < s.Cells && setups != 1 {
			t.Errorf("suite %s shapes %d of the %d cells it runs and the rest are charged one setup an execution, where a cell of it runs %d",
				name, shaped, s.Cells, setups)
		}
	}
}

// TestEvictSamplesAreRecoveredExactly holds the reading of a ring through its
// percentiles to the samples that went in, because it is arithmetic that
// looks right and can be wrong by one at either end: a rank taken at the edge
// of a sample's share rather than at its middle repeats the first sample or
// drops the last, and the pooled tail a row prints would then be a tail of
// the wrong samples under the right name.
func TestEvictSamplesAreRecoveredExactly(t *testing.T) {
	for _, n := range []int{1, 2, 3, 7, 64, evictLatencyMinSamples + 1} {
		ring := harness.ExpiryLatencyRing(n)
		want := make([]int64, n)
		for i := range want {
			// Descending, so that a reader that returned the ring's order
			// rather than the sorted order fails here.
			want[i] = int64(n - i)
			ring.Add(want[i])
		}
		slices.Sort(want)
		if got := evictSamples(ring); !slices.Equal(got, want) {
			t.Errorf("a ring of %d samples read back as %v and holds %v", n, got, want)
		}
	}
	if got := evictSamples(harness.ExpiryLatencyRing(4)); got != nil {
		t.Errorf("an empty ring read back as %v", got)
	}
}

// TestEvictPooledTailIsEveryGoroutinesSamples holds the mixed cell's pooling
// to what a row's tail claims to be over.
//
// The tail is the one figure of the row that says how many writes it was
// taken over, the floor is checked against that count, and the count is the
// rings of every goroutine together; a pool that dropped a ring, or read one
// twice, would move both the count and the percentiles while the row still
// printed. The first campaign's bounded mixed rows printed nothing at all
// because the samples of fifteen goroutines in sixteen were never in the tail
// to begin with, so what the pool covers is the defect's own ground.
func TestEvictPooledTailIsEveryGoroutinesSamples(t *testing.T) {
	const goroutines, each = 4, 50
	c := &evictParallelCell{lats: evictLatencyRings(goroutines)}
	want := make([]int64, 0, goroutines*each)
	for g := range goroutines {
		for i := range each {
			ns := int64(1 + g*each + i)
			c.ring(g).Add(ns)
			want = append(want, ns)
		}
	}
	slices.Sort(want)
	pooled := c.tail()
	if pooled.Kept() != len(want) {
		t.Fatalf("the pooled tail kept %d samples of the %d the goroutines timed", pooled.Kept(), len(want))
	}
	if got := evictSamples(pooled); !slices.Equal(got, want) {
		t.Errorf("the pooled tail holds %v and the goroutines timed %v", got, want)
	}
	if empty := (&evictParallelCell{}).tail(); empty.Kept() != 0 {
		t.Errorf("a cell that timed nothing pooled %d samples", empty.Kept())
	}
}

// TestEvictHitProbesReachTheBoundOnEveryTrace holds the hit probe to the
// state it has to reach on every trace at the largest size, where a pass
// fills the store latest: the warm-up pass of every column under the
// read-through shape, which reaches a filter with the fewest writes, has to
// have evicted or rejected and, behind a filter, refused. The setup asserts
// the same of every cell it builds; this is the assertion over the shape of
// every trace at once, so that a trace whose pass stopped short of the bound
// fails here rather than in one cell of a campaign.
func TestEvictHitProbesReachTheBoundOnEveryTrace(t *testing.T) {
	sizes := harness.EvictSizes()
	size := sizes[len(sizes)-1]
	values := evictValueRings()
	for _, name := range harness.EvictTraceNames() {
		var trace *harness.EvictTrace
		var keys []string
		for _, c := range harness.EvictColumns() {
			p := evictHitParams(name, size, c, harness.EvictAccessReadThrough)
			if trace == nil {
				var err error
				if trace, err = harness.EvictNewTrace(p.Trace, p.Keys, p.Bound); err != nil {
					t.Fatal(err)
				}
				keys = harness.EvictKeys(trace.Distinct(), p.KeyLen)
			}
			w := evictNewHitWorker(t, p, trace, keys, values)
			w.replay(0, trace.Len())
			f := w.fingerprint()
			w.close()
			if err := f.reachedBound(c.Filter != ""); err != nil {
				t.Errorf("%s at %d%%, %s/%s: %v", name, size, c.PolicyLabel(), c.FilterLabel(), err)
			}
		}
	}
}

// TestEvictHitPoolOutlastsTheLoop holds the throwaway pools to the loop they
// are sized for by the benchmark framework's own overshoot rule, independently
// of the harness's loop budget, as TestEvictWritePoolOutlastsTheLoop holds the
// write pool: the framework plans a fifth more accesses than its target needs,
// so the passes after the warm-up have to cover at least that many at the
// floor.
func TestEvictHitPoolOutlastsTheLoop(t *testing.T) {
	planned := int(harness.EvictHitBenchTime * 6 / 5 / harness.EvictHitFloor)
	timed := (harness.EvictRotations - 1) * harness.EvictTraceLen
	if timed < planned {
		t.Errorf("the pools cover %d accesses after the warm-up and a loop of %v at %v an access plans %d", timed, harness.EvictHitBenchTime, harness.EvictHitFloor, planned)
	}
	t.Logf("the pools cover %d passes after the warm-up, %.1f times what the framework plans for the registered loop at the floor", harness.EvictRotations-1, float64(timed)/float64(planned))
}

// TestEvictWritePoolOutlastsTheLoop holds the write pool to the loop it is
// sized for by the benchmark framework's own overshoot rule, independently of
// the harness's loop budget: the framework plans a fifth more iterations than
// its target needs, so the pool's fresh part has to cover at least that many
// turnovers at the floor, and it has to leave the footprint's worth of keys
// the population takes.
func TestEvictWritePoolOutlastsTheLoop(t *testing.T) {
	const footprint = evictCostKeys
	pool := harness.EvictWritePool(footprint)
	fresh := harness.EvictWriteFresh()
	if pool != 2*footprint+fresh {
		t.Errorf("the pool holds %d keys and should hold a footprint, %d fresh keys and a footprint, %d", pool, fresh, 2*footprint+fresh)
	}
	planned := int(harness.EvictWriteBenchTime * 6 / 5 / harness.EvictWriteFloor)
	if fresh < planned {
		t.Errorf("the pool holds %d fresh keys and a loop of %v at %v a turnover plans %d", fresh, harness.EvictWriteBenchTime, harness.EvictWriteFloor, planned)
	}
	t.Logf("the pool holds %d fresh keys between two footprints of %d, %.1f times what the framework plans for the registered loop at the floor", fresh, footprint, float64(fresh)/float64(planned))
}

// TestEvictWriteSetupHoldsNoKeyTheLoopDeletes holds the write setup of every
// store the family runs to what [harness.EvictWritePool] says of it: after
// the setup a bounded store holds keys of the pool's tail alone, which the
// loop never deletes, its delete cursor walks the head and comes round at the
// footprint, and a control holds the whole head, which the loop deletes
// first, with a cursor that never comes round. It is the assertion the
// family's shape rests on. A policy that keeps the first keys it was given
// rather than the last, or a sample of them, keeps them through any number of
// fresh inserts, and had the population been keys the loop deletes, the
// loop's deletes would have found them and made room, and its inserts would
// have been stored into that room rather than answered by the policy; the
// third round populated every store with the head, and its rows on such
// policies printed a mix that moved with the loop's length.
// TestEvictWriteLoopMakesNoRoom is the same assertion made by running the
// loop rather than by inspecting what the setup left.
func TestEvictWriteSetupHoldsNoKeyTheLoopDeletes(t *testing.T) {
	for _, s := range evictWriteStores() {
		p := evictWritePathParams(s)
		w := evictWriteSetup(t, p)
		population := map[string]bool{}
		for _, k := range evictWritePopulation(w.keys, p) {
			population[k] = true
		}
		held := 0
		for key, err := range w.store.scan.Keys(w.store.ctx, iqkvs.ScanOptions{Unbounded: true}) {
			if err != nil {
				t.Fatal(err)
			}
			if !population[key] {
				t.Errorf("%s holds %q after its setup, which is not a key of its population and is one the loop reaches", p.Name(), key)
			}
			held++
		}
		switch {
		case p.Bound == 0 && held != p.Keys:
			t.Errorf("%s holds %d keys after its setup and a control holds its whole population of %d", p.Name(), held, p.Keys)
		case p.Bound > 0 && (held == 0 || held > p.Bound):
			t.Errorf("%s holds %d keys after its setup against a bound of %d", p.Name(), held, p.Bound)
		case p.Bound > 0 && w.delWrap != p.Keys:
			t.Errorf("%s deletes come round at %d and a bounded store's walk the head of %d keys", p.Name(), w.delWrap, p.Keys)
		case p.Bound == 0 && w.delWrap <= w.end:
			t.Errorf("%s deletes come round at %d, inside the %d keys the loop can reach, and a control's never come round", p.Name(), w.delWrap, w.end)
		}
		t.Logf("%-60s holds %6d keys of its population of %d after the setup", p.Name(), held, p.Keys)
		w.close()
	}
}

// TestEvictWriteLoopMakesNoRoom drives the write cell of every store the
// family runs for two footprints and a half of turnovers, which is past the
// first footprint, where the fourth round's cell stopped holding its claim,
// and round the head twice, and holds each to the claim by
// [evictWriteWorker.verify] over the whole run: on a bounded store no delete
// found an entry and, at the registered footprint, every insert was answered
// by the policy, and on a control every delete found the entry inserted a
// footprint before. The cell asserts the same over its own loop on every run;
// this is the assertion over a run longer than a footprint, which a one-pass
// smoke run cannot make and which the fourth round's check had to make by
// hand.
func TestEvictWriteLoopMakesNoRoom(t *testing.T) {
	for _, s := range evictWriteStores() {
		p := evictWritePathParams(s)
		w := evictWriteSetup(t, p)
		turns := 2*p.Keys + p.Keys/2
		if turns > w.fresh() {
			t.Fatalf("%s: the run makes %d turnovers and the pool holds %d fresh keys", p.Name(), turns, w.fresh())
		}
		for i := p.Keys; i < p.Keys+turns; i++ {
			w.turn(i)
		}
		tally := w.verify(t, turns)
		t.Logf("%-60s over %d turnovers stored %d, evicted %d, rejected %d, grew by %d; %d deletes found an entry",
			p.Name(), turns, tally.stored, tally.evicted, tally.rejected, tally.grew, tally.deleted)
		w.close()
	}
}

// TestEvictCostShardsAreTheStoresDefault holds [evictCostShards] to the count
// a caller who configures nothing gets, which the memory package resolves
// inside an unexported step and reports nowhere a test can read. The bound
// is divided across the shards and the hash puts a key in one, so two
// bounded stores fed one population keep one resident set only if their
// shard counts agree: the write population on a store built at the default
// has to come to the fingerprint it comes to at [evictCostShards], and to a
// different one at twice that, so that the agreement is the count's and not
// one any two counts would reach.
func TestEvictCostShardsAreTheStoresDefault(t *testing.T) {
	column := evictWriteColumns()[0]
	p := evictWritePathParams(evictCostStore{engine: harness.EvictBoundedEngine, column: column})
	keys := evictWritePopulation(harness.EvictKeys(harness.EvictWritePool(p.Keys), p.KeyLen), p)
	values := harness.Params{ValueLen: p.ValueLen}.Values()
	populate := func(shards int) evictFingerprint {
		t.Helper()
		q := p
		q.Shards = shards
		store, err := evictNewStore(q, memory.StatsOff)
		if err != nil {
			t.Fatal(err)
		}
		defer store.close()
		return evictPopulate(store, keys, values)
	}
	named, defaulted, other := populate(evictCostShards), populate(0), populate(2*evictCostShards)
	if err := named.reachedBound(false); err != nil {
		t.Fatalf("the population never reached the bound, so the shard count decided nothing: %v", err)
	}
	if named == other {
		t.Fatalf("the population fingerprints alike at %d shards and at %d, %+v, so the fingerprint cannot see the shard count", evictCostShards, 2*evictCostShards, named)
	}
	if named != defaulted {
		t.Errorf("the population fingerprints %+v at %d shards and %+v at the store's default; the default has moved and the cost cells name the wrong count",
			named, evictCostShards, defaulted)
	}
}

// TestEvictHitCellsHoldTheirBound builds one hit cell per column at the
// smallest size, where the bound bites hardest, and runs its verification:
// the store holds no more than its bound, its counters agree with the cell's,
// and the last key stored is there.
func TestEvictHitCellsHoldTheirBound(t *testing.T) {
	size := harness.EvictSizes()[0]
	for _, c := range harness.EvictColumns() {
		for _, access := range c.Accesses() {
			p := evictHitParams(harness.EvictTraceOneHit, size, c, access)
			w := evictHitSetup(t, p)
			for i := range w.trace.Len() / 4 {
				w.step(w.next + i)
			}
			w.verify(t)
			if w.reads == 0 {
				t.Errorf("%s: the cell read nothing", p.Name())
			}
			w.store.close()
		}
	}
}

// TestEvictCostSetupsFitTheSetupBudget times one setup of each shape the
// cost families build, at the registered footprint and on the campaign's
// processor count where the family runs in parallel, against the guard's
// budget, because a smoke pass scales the footprint by a hundredth and cannot
// see what the guard sees. The store timed at each shape is chosen for what
// its setup does and not for anything measured: the mixed and read-path
// setups on a filtered column, whose store builds a filter beside every
// shard's policy and which the mixed setup warms twice; the mixed setup on
// each control, whose population is the whole footprint rather than the
// bound's share of it, so that the shape with the largest population is
// timed as well as the shape with the most work per key; the write setup on
// the first control, which builds the pool and populates the footprint once,
// and on every bounded store the write family runs, each of which populates
// twice and answers half of each population through its own policy; and the
// hit setup of the trace with the largest pool on a filtered column under the
// rewrite shape, which that column runs and which reaches the filter on every
// access, because the pool is keys the setup builds and the hit family is not
// scaled under -short.
func TestEvictCostSetupsFitTheSetupBudget(t *testing.T) {
	if cellsRaceDetector || testing.CoverMode() != "" {
		t.Skip("the setup budget is a statement about the plain build the campaign runs; the race detector and a coverage build instrument every operation the population makes, and the guard in harness.Setup holds the budget at run time")
	}
	stores := evictCostStores()
	unscale := func(p harness.EvictParams, sizePct int) harness.EvictParams {
		p.Keys = evictCostKeys
		if p.Bound != 0 {
			switch {
			case sizePct != 0:
				p.Bound = harness.EvictBoundFor(p.Keys, sizePct)
			default:
				p.Bound = evictReadHeadroom * p.Keys
			}
		}
		return p
	}
	timeSetup := func(name string, keys int, build func() func()) {
		t.Helper()
		start := time.Now()
		release := build()
		took := time.Since(start)
		release()
		t.Logf("the %s cell's setup at %d keys took %v", name, keys, took.Round(time.Millisecond))
		if took > harness.SetupBudget {
			t.Errorf("the %s cell's setup at %d keys took %v, over the %v budget", name, keys, took, harness.SetupBudget)
		}
	}
	filtered, first := evictLastFilteredStore(t), stores[0]
	timeSetup("mixed "+filtered.column.PolicyLabel()+"/"+filtered.column.FilterLabel(), evictCostKeys, func() func() {
		c := evictMixedSetup(t, unscale(evictMixedParams(filtered), evictMixedSizePct))
		return c.close
	})
	for _, s := range stores {
		if s.engine == harness.EvictBoundedEngine {
			continue
		}
		timeSetup("mixed "+s.engine, evictCostKeys, func() func() {
			c := evictMixedSetup(t, unscale(evictMixedParams(s), evictMixedSizePct))
			return c.close
		})
	}
	timeSetup("read-path "+filtered.column.PolicyLabel()+"/"+filtered.column.FilterLabel(), evictCostKeys, func() func() {
		c := evictReadSetup(t, unscale(evictReadPathParams(filtered, evictProcessors), 0))
		return c.close
	})
	timeSetup("write-path "+first.engine, evictCostKeys, func() func() {
		w := evictWriteSetup(t, unscale(evictWritePathParams(first), evictWriteSizePct))
		return w.close
	})
	for _, s := range evictWriteStores() {
		if s.engine != harness.EvictBoundedEngine {
			continue
		}
		timeSetup("write-path "+s.column.PolicyLabel()+"/"+s.column.FilterLabel(), evictCostKeys, func() func() {
			w := evictWriteSetup(t, unscale(evictWritePathParams(s), evictWriteSizePct))
			return w.close
		})
	}
	timeSetup("one-hit trace hit "+filtered.column.PolicyLabel()+"/"+filtered.column.FilterLabel(), harness.EvictHitKeys, func() func() {
		w := evictHitSetup(t, evictHitParams(harness.EvictTraceOneHit, harness.EvictSizes()[0], filtered.column, harness.EvictAccessRewrite))
		return w.close
	})
}
