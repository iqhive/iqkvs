package cells

// The Balanced benchmarks cover the following workloads: the shard count
// sweep that is B-BAL-09 (criterion 24); the contention, write tail,
// TTL churn and tombstone cells that the balanced engine selection's criterion gives extra weight
// to (criterion 25); the growth cell that stands where the resize sweep
// of criterion 12a will go once the strategy can be selected; and the
// ordered scan pair that is B-BAL-10 (criterion 15). Every package-level
// benchmark helper uses the balsweep prefix.
//
// The engines are the Balanced candidates: every table the memory package
// serves through its balanced front end and not through its read-mostly one,
// which is every kind without a snapshot, built through memory.NewBalanced at
// the configuration each cell names. They are built through the constructor
// rather than through [engines.Factory] because a factory builds one fixed
// configuration and these cells exist to vary it: the shard count, the hasher
// that decides which shard a key lands in, the expiry that reclaims churned
// keys, the size the store was built for, and the order its scans keep. The
// kinds the read-mostly front end serves are ranked on the Balanced ratios by
// the bal suite and swept on their own criteria elsewhere; their write
// tail at ten reads per write is not here, and register_balsweep.go says so.
// The two raw baselines from outside the library take no configuration, so
// they have no row in any sweep here either.
//
// The ordered scan pair is the one exception to the engine list: the arena
// engine is the only table that honours the ordered scan option, the memory
// package serves it through the read-mostly front end when nothing says
// otherwise, and B-BAL-10 asks for the Balanced side, so the pair builds it
// through the balanced front end and every one of its cell names says so.
// The design's alternative for that side, a maintained ordered index
// on a Balanced table, is not built, so the pair is not the measurement the
// design names and register_balsweep.go records the gap.
//
// Every parallel cell here reports a tail as well as the mean the framework
// reports, because the mean is the wrong number for this side of the library:
// the decision's criterion is tail latency under contention, and a design that is
// excellent on average and stalls one unlucky writer is exactly what a p99.9
// is for. The tails are taken from the operations at the densities
// [balsweepWriteSampleEvery] and [balsweepReadSampleEvery] set, the writes'
// and the reads', into a [balsweepTail] per goroutine slot that the setup
// builds and the goroutine takes by its slot, so that the timed region
// allocates none of them, and pooled once the loop is over at the one stride
// [balsweepPool] gives its reason for. The third check
// of this suite found them built inside the loop body on every run of the
// ramp, ahead of the code meant to take the setup's: each run then carried
// their allocation as a fixed cost, the allocation column reported them and
// not the store, and a row whose first run cost more than its loop's goal
// ended its ramp at one iteration and reported a percentile over one sample.
// A tail is now reported only over [balsweepTailMinSamples] or more, the run
// that ends the ramp fails the cell when it has fewer, and
// [balsweepReportTail] says how a cell tells that run from the ones the ramp
// repeats. The first campaign found six rows of the fresh-key family failing
// that check on the sync.Map candidate, every one of them on its write tail,
// under a write density that asked more operations of the write tail than the
// read density asked of the read tail; the constants' comment says what the
// densities now stand on, and
// [TestBalsweepTailsReachTheirFloorInsideTheLoop] holds them, the ratio, the
// floor and the loop each suite registers to one another, so that a change to
// any of the five fails here rather than in a campaign.
//
// A cell measures the state its setup leaves and the work its loop does, and
// its name has to say both. Three rules follow, and each was learned from a
// check of this suite. A parameter that does not reach what the cell measures
// is not a parameter: one candidate's table accepts the shard count and the
// expected size and does nothing with either, and another honours the count
// for its expiry sweeper alone up to a bound of its own, above which it sizes
// its accounting stripes from the count, so every cell that varies either
// field asks the engines package first, through the three flags and the
// bound [engines.Factory] declares, runs such an engine once under a label
// that says what the field reached and, on the second, again at each count
// above the bound under a name that says what the count decided;
// [balsweepIgnored], [balsweepSweeperOnly] and [balsweepStripes] are those
// labels.
// A write class that grows or shrinks the store cannot be measured on a store
// of a fixed size, so the insert, delete and TTL churn rows draw every write
// from a pool of fresh keys the row names, sized by [balsweepPoolFor] to
// outlast the loop their suite registers so that no write inside the timed
// region is anything but the class the row is named for, and the store's
// size is the populated keys plus what the pool put in or took out. And
// sixteen goroutines do not walk one trace a stride apart, because each would
// then replay its neighbour's keys a few hundred operations later, which is a
// cross-core write-then-read no distribution offers; [balsweepStreams] draws
// each goroutine a sequence of its own.
//
// The contention family is what this suite most exists for, and it is three
// rows per candidate along one axis, from no locality to all of it. A key set
// in which every key lands in one shard is what a customer whose keys share a
// prefix looks like to a store whose shard choice reads the bits their hash
// shares, and a design that is excellent on a uniform key set and collapses
// there is the failure the suite is built to catch. It is produced by a hasher
// that pins the shard and changes nothing else about the hash, so that what
// the cell varies is the shard and only the shard; it exists only on a
// candidate whose reads and writes meet the shard the configured hasher
// chooses, for the reason [balsweepShardsReach] gives. A Zipf key set is the
// middle of the axis, the shape of production traffic with a few keys hot and
// most cold, and it is the row the design's mixes over the three
// distributions ask for at this ratio. A single hot key is the end: every
// reader and every writer on one key, which is where a read that retries
// against a writer can livelock.
//
// The tombstone cell measures what its churn left in the table by isolating
// each store's memory from the run's and reading the churned store against a
// control built on the same hasher, and [balsweepMeasureResidue] says how,
// and what the cell's own references to the keys have to do with it: the
// first draft read heap growth across the loop from forced collections and
// reported the collector's own housekeeping in place of the residue, and the
// second isolated the stores and charged the control alone for the populated
// keys, because the cell held them through one store's readings and not the
// other's.
//
// Every cell prepares under harness.Setup, so a setup that outruns the budget
// fails the cell by name and the cost of each setup is reported beside the
// cell's own numbers. The parallel cells run on [harness.MaxProcs]
// processors, pinned the way the statistics cell pins them and for the same
// reason, with a goroutine started on each, and each checks from the inside
// that it ran on that many and that the goroutines that worked were as many
// as its name says. The TTL churn row is the one whose goroutines are fewer
// than its processors, and [balsweepTTLWorkers] says why: the store's sweeper
// and its coarse clock are tickers on goroutines of the store's own, a ticker
// is served only when a processor runs the scheduler, and a machine whose
// every processor is running a goroutine of the row's runs it only when the
// runtime preempts one, so the row leaves those two the processor its last
// goroutine would have taken and names the count it ran. Every parallel row
// and the tombstone row name the size their store was built for beside the
// shard count, because the delete row's store is built for the populated
// keys and its pool where its siblings' are built for the keys alone, and
// the third check found that difference in no name.

import (
	"context"
	"math/bits"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory"
)

// balsweepProcessors is how many processors the parallel cells run on: the
// campaign's cap, for the reason the statistics cell gives, and the number
// every cell name here carries.
const balsweepProcessors = harness.MaxProcs

// balsweepKeys is the key count the sweeps and tails run at, before the smoke
// scaling. It is the smaller of the two counts the ratio cells sweep, so that
// every engine here has a row at it in the bal suite, and it is what lets a
// parallel cell's setup, which the iteration ramp repeats, populate the store
// inside the setup budget on every engine.
const balsweepKeys = 10_000

// balsweepShards is the shard count every cell that does not sweep it runs
// at, and the count the one-shard cell pins to one of. It is the value a
// caller who configures nothing gets today, restated here because the memory
// package does not export it; every store the suite builds is built at a
// count its cell names, so that when criterion 24 moves the default a
// row taken at sixty-four can be told from one taken at the new value.
const balsweepShards = 64

// balsweepRatio is the read-to-write ratio of every mixed cell here. It is
// the ratio the balanced engine selection computes its score over.
const balsweepRatio = 10

// The key and value lengths of the headline shape.
const (
	balsweepKeyLen   = 16
	balsweepValueLen = 64
)

// balsweepReadSampleEvery and balsweepWriteSampleEvery are how often a read
// and a write of any cell of the suite are timed to begin with: one read in
// the first and one write in the second, per goroutine, until a run long
// enough to fill a tail thins it the way [balsweepTail] says.
//
// The cells that mix the two kinds at [balsweepRatio] read both densities,
// and the three whose every operation is of one kind read the one that names
// their kind: the growth cell's writer and the ordered write cell take the
// write density and the growth cell's readers take the read one. Which cell
// is which is [balsweepTailShapes], and the reasoning below is held over
// every shape it lists, not over the mixed ones alone; on a cell of one kind
// the period is a single operation, so the density decides how much of a run
// one sample stands for and nothing else.
//
// A period of the ratio is one write and [balsweepRatio] reads, and a tail
// reaches [balsweepTailMinSamples] only once a run has made the operations
// its density asks of it, so between them the two densities decide which tail
// a run runs short on first. One write of every period is timed and one read
// of every period is, so neither tail asks a run for more operations than the
// other and a run that can report one of them can report both. Sampling a
// kind of operation more sparsely than its period supplies it is what the
// first campaign's fresh-key rows failed on: their write tail, the term the
// decision's criterion weights, stood on a quarter of the one write a period makes
// while their read tail stood on a sixteenth of the ten, so the runs that
// ended those ramps reported a read tail and fell short on the write tail,
// and timing every write alone would have left the read tail the scarcer of
// the two at that ratio. [TestBalsweepTailsReachTheirFloorInsideTheLoop]
// holds both densities, the ratio, the floor and every registered loop to one
// another through the cells that read them, and each tail reports the samples
// it was taken over and how many operations one of them stands for.
const (
	balsweepReadSampleEvery  = balsweepRatio
	balsweepWriteSampleEvery = 1
)

// balsweepStreamLen is the length of each goroutine's own stream of key
// indices, before it repeats. It is shorter than the harness's single trace
// because there are sixteen of them, built in every setup the ramp repeats,
// and a stream that repeats gives a goroutine back a key it read itself a
// stream's length ago, which meets no other core's cache.
const balsweepStreamLen = 1 << 14

// The suites the benchmark families are registered under, one name each, so
// that a cell can look its suite up and learn the loop it runs at, which is
// what the pool of a fresh-key row is sized to and what the tail of every row
// is asserted against; the count test holds each name to a registration.
const (
	balsweepShardSuite  = "balshards"
	balsweepTailSuite   = "baltail"
	balsweepFreshSuite  = "balfresh"
	balsweepTTLSuite    = "balttl"
	balsweepResizeSuite = "balresize"
	balsweepScanSuite   = "balscan"
)

// balsweepTailOpCeiling is the most one operation of a cell here is taken to
// cost the goroutine that makes it, and it is what the operations a
// registered loop reaches are computed from: goroutines times loop divided by
// this is what a cell of a shape has to draw both its tails from.
//
// It is the counterpart of [balsweepFreshFloor] and an assumption in the same
// way. Nobody measured it and nothing in this package anchors it to a run: it
// was chosen against the heaviest thing these cells ask of a candidate, which
// is a period of the ratio made by one of sixteen goroutines that contend
// with the rest on every read and write a key none of them holds on every
// write, and chosen high enough that a registered loop has room over a
// machine slower than the one these suites were checked on. Nothing rests on
// it but the arithmetic [balsweepTailShape.reach] does.
//
// What holds it and what cannot. [TestBalsweepTailsReachTheirFloorInsideTheLoop]
// holds every registered loop to it over the shapes that read it, which is
// arithmetic among constants and not a measurement, so it fails on a loop
// shortened, a density made sparser, a longer ratio or a raised floor and it
// cannot fail on this ceiling itself proving optimistic; that ceiling and the
// loop it binds were also set together, so the slack between them says
// nothing about a candidate. [TestBalsweepFloorAndCeilingBracketTheSameCost]
// holds it to the floor, which is the only other figure here about what an
// operation costs. What a ceiling set too low costs is caught by the row and
// not before it: a run that ends a ramp with a tail under
// [balsweepTailMinSamples] fails the cell by name, which is what the first
// campaign's fresh-key rows did, and register_balsweep.go records the ceiling
// among the assumptions those rows rest on.
const balsweepTailOpCeiling = 10 * time.Microsecond

// balsweepFreshFloor is the least one operation of a fresh-key row is taken
// to cost in wall time across the sixteen goroutines, and it is what
// [balsweepPoolFor] sizes the pool against: a fresh key for every write the
// loop could make if every operation cost this and no more.
//
// It is an assumption the pool is sized on and not a figure anybody measured,
// and nothing rests on it but the pool's size: whether the pool outlasted the
// loop is asserted by the row itself, over the framework's iteration count
// before the loop and over the loop's own counts after it, as
// [balsweepCheckPoolOutlasted] says, so a machine that beats the floor fails
// the row by name, and the failure names the floor and the pool because the
// pool is what a lower floor enlarges. Ten reads and an insert or a delete
// through the store's front end, on sixteen goroutines that never wait on
// one another, is the least a period of the ratio does, and the floor is set
// below what those cost together spread across the goroutines, so that the
// pool has margin over the fastest candidate; whether the margin is enough
// on a machine faster than this one is what the row's check decides.
// register_balsweep.go records the floor and [balsweepTailOpCeiling] as the
// two assumptions of these rows the campaign has not measured, the floor
// sizing the pool and the ceiling sizing the loop, and
// [TestBalsweepFloorAndCeilingBracketTheSameCost] holds the pair to the one
// cost they are the two ends of.
const balsweepFreshFloor = 3 * time.Nanosecond

// balsweepFreshChunk is how many keys of the pool one goroutine claims at a
// time. The pool is shared, because the framework hands the goroutines their
// iterations in grains and a goroutine that runs ahead of the others takes
// more of them, so a pool cut into sixteen fixed shares would need each share
// to hold the whole loop. One atomic add per chunk is the claim, made outside
// every sample, and the keys a goroutine's last chunk leaves unused are what
// the pool is padded by.
const balsweepFreshChunk = 64

// balsweepFreshPoolRound is the multiple the pool's size is rounded up to,
// so that a row's name carries a round number rather than the arithmetic's
// remainder.
const balsweepFreshPoolRound = 10_000

// balsweepRingShift is the width, as a power of two, of the key index space
// each goroutine of the churn row owns above the populated keys, the spare
// range and the fresh pool: goroutine g's ring begins at g plus one shifted
// left by this, so that no ring reaches into another's or into the pool, and
// the largest index any cell renders still fits the headline key length,
// which TestBalsweepRenderedKeysAreMakeKeys holds.
const balsweepRingShift = 24

// balsweepChurnRing is how many distinct keys one goroutine of the churn row
// cycles through, and balsweepChurnWindow how many of them it keeps live. An
// insert is of the next ring key, which is absent because the goroutine
// deleted it a ring's length of inserts ago or never held it, and a delete
// is of the oldest live key, so every write changes the set of keys and the
// store stays the populated keys plus a window per goroutine. A ring many
// times the window is what makes the churn a churn on a table that keeps a
// marker where a key was: the slot an insert takes was freed long ago and
// not by the write before.
const (
	balsweepChurnRing   = 4096
	balsweepChurnWindow = 64
)

// balsweepTombstoneRing is how many distinct keys the tombstone cell cycles
// through, and balsweepTombstoneWindow how many of them are live at once. The
// ring is many times the window so that an insert is almost always of a key
// whose last occupant left a marker behind long ago rather than one the table
// just freed, which is the sequence that fills a table with markers.
const (
	balsweepTombstoneRing   = 1 << 16
	balsweepTombstoneWindow = 1024
)

// balsweepGrowthKeys is how many keys one cycle of the growth cell inserts
// into a fresh store, and balsweepGrowthUndersize the factor by which the
// undersized row's store is built too small for them, so that the growth
// happens inside the timed loop rather than before it.
const (
	balsweepGrowthKeys      = 16_384
	balsweepGrowthUndersize = 16
)

// balsweepTTL is the deadline the TTL churn row writes on every fresh key,
// balsweepSweepInterval how often the store's sweeper passes while it runs,
// and balsweepClockResolution how coarsely the store reads the clock, which
// is the memory package's default restated so that the arithmetic below can
// name it. All three are short against the loop the row's suite registers,
// so that keys written early in the loop have expired and been reclaimed
// before it ends, which is the churn: a deadline that outlived the loop would
// measure the filing of a deadline and nothing else. The row checks from the
// inside that something was reclaimed once the loop has run for the window
// [balsweepReclaimWindow] computes from these.
const (
	balsweepTTL             = time.Millisecond
	balsweepSweepInterval   = time.Millisecond
	balsweepClockResolution = time.Millisecond
)

// balsweepTickSlack is how late the TTL churn row allows each of the store's
// two tickers, the sweeper's and the coarse clock's, to fire past its period
// on a processor left free for them.
//
// A ticker is not exact even with a processor to itself: the runtime rounds
// a wait shorter than a millisecond up to one, and the platform's timer adds
// a slack of its own, so a tick lands somewhat late and the pass or the clock
// reading it drives lands with it. The window the row waits before it
// requires reclamation grants each ticker this much beyond its period, and a
// machine whose timers are later than that fails the row by name rather than
// reporting a store that did not churn. It is what the row grants, and not a
// figure anybody measured.
const balsweepTickSlack = 2 * time.Millisecond

// balsweepTTLWorkers is how many goroutines the TTL churn row runs: one fewer
// than the processors, so that one processor is left to the store's sweeper
// and its coarse clock.
//
// Both are goroutines of the store's own, each waiting on a ticker, and a
// ticker is served only when a processor runs the runtime's scheduler. On a
// machine whose every processor is running a goroutine that never blocks,
// that happens when the runtime forcibly preempts one, at an interval of the
// runtime's own and not the row's: the sweeper then passes at the runtime's
// rate and not at the interval the row names, the clock does not advance
// between preemptions, and whether the loop reclaimed anything is a fact
// about the scheduler and not about the store, which is what the third check
// of this suite found. With a processor free, the runtime wakes for the
// tickers as they fire. The row names the count it ran under the harness's
// parallel field, and the check it makes on reclamation is a check on the
// store.
const balsweepTTLWorkers = balsweepProcessors - 1

// balsweepMinShards and balsweepMaxShards bound the shard sweep: the powers of
// two the design names, inclusive.
const (
	balsweepMinShards = 8
	balsweepMaxShards = 1024
)

// balsweepTraceLen is the length of the precomputed trace of every cell here
// that runs on one goroutine.
const balsweepTraceLen = 1 << 16

// balsweepRatioCheckOps is how many operations a parallel cell must have made
// before the ratio it delivered is checked against its name. Below it a short
// ramp step has not made a whole period on every goroutine, which is not what
// the check exists to catch.
const balsweepRatioCheckOps = 1000 * (balsweepRatio + 1)

// balsweepTTLChurn is the write type of the TTL churn row: every write puts
// a deadline on a fresh key, so the store is forever filing deadlines and
// reclaiming the keys they fall due on. It is a write type of the suite's own
// because the harness's refresh type rewrites a key that is there, and this
// one never does.
const balsweepTTLChurn harness.WriteType = "ttlchurn"

// balsweepHotKey is the distribution of the hot key cell: every operation on
// one key.
const balsweepHotKey harness.Distribution = "hotkey"

// balsweepOneShard is the label a cell carries when its hasher pins every key
// to one shard.
const balsweepOneShard = "oneshard"

// balsweepIgnored is the label a row carries in place of a shard count or an
// expected size when the engine's table accepts the field and does nothing
// with it, which the engines package declares through its factory. Such an
// engine is run once under this label where the others are swept, because a
// sweep over a field the table drops is one state under several names and a
// table reads the spread between them as the field's effect; and its every
// other row carries the label where the others carry the count, because the
// count never reached that store and a name is a statement of what did.
const balsweepIgnored = "ignored"

// balsweepSweeperOnly is the label a row carries in place of a shard count
// when the engine's table honours the count for one thing, how finely its
// expiry sweeper partitions its reclamation, and for nothing the row
// measures, which [engines.Factory.ShardsPartitionOnlyTheSweeper] declares
// of counts up to [engines.Factory.ShardsReachTheWritesAbove]. Such an
// engine runs once at or below that bound in the shard sweep under this
// label, for the reason [balsweepIgnored] gives, and every row of it that
// sets no deadline at such a count carries the label; the TTL churn row
// names the count, because the sweeper that count partitions is at work
// inside that row's loop, though at the default count alone, so the
// partition is not swept; and a row above the bound names the count and
// what it decided, under [balsweepStripes].
const balsweepSweeperOnly = "sweeper"

// balsweepStripes is the key under which a row names what the shard count
// decided on an engine whose table hands the count to its sweeper at every
// count and to its accounting stripes above a bound: the stripe count, which
// above the bound is the shard count, so that a reader of the sweep on that
// engine reads the rows above the bound as a sweep over the stripes a write
// counts into and the row at the bound as the state every count up to it
// builds. The stripes are the one thing a write of that table meets that the
// count decides: the table also keeps at least as many buckets as shards, and
// at the suite's key count the buckets a store built for the keys holds
// outnumber the sweep's largest count, so the bucket a write locks is sized
// by the keys and not by the count at every row here. The fourth check of
// this suite found that engine run once, at the default count, on the
// strength of a flag that is right up to the bound and wrong above it, with
// the counts above the bound, at which the table builds a stripe per shard,
// never run.
const balsweepStripes = "stripes"

// balsweepOrderedFront is the front end the ordered scan pair builds through,
// carried in its names because the arena engine's every other row is through
// the other one.
const balsweepOrderedFront = "balanced"

// balsweepShardCounts returns the shard counts the sweep runs, ascending: the
// powers of two from [balsweepMinShards] to [balsweepMaxShards].
//
// The design writes the sweep twice, as powers of two and as the
// processor count times a factor, and at the campaign's processor cap every
// count of the second list is a count of the first, so the sweep is one list
// and a cell whose count is the cap times a factor names the factor as well;
// TestBalsweepShardSweepCoversBothParameterisations holds both readings to
// this one list.
func balsweepShardCounts() []int {
	var out []int
	for n := balsweepMinShards; n <= balsweepMaxShards; n *= 2 {
		out = append(out, n)
	}
	return out
}

// balsweepProcFactors returns the factors the design multiplies the
// processor count by.
func balsweepProcFactors() []int { return []int{1, 4, 8, 16, 32} }

// balsweepFactorOf returns the factor a shard count is of the processor cap
// when it is one the design names, and zero otherwise.
func balsweepFactorOf(shards int) int {
	if shards%balsweepProcessors != 0 {
		return 0
	}
	if f := shards / balsweepProcessors; slices.Contains(balsweepProcFactors(), f) {
		return f
	}
	return 0
}

// balsweepEngine is one Balanced candidate: the name its rows carry, which is
// the name every other sweep gives the same table, and the kind that builds
// it.
type balsweepEngine struct {
	name string
	kind memory.EngineKind
}

// balsweepEngines returns the Balanced candidates in the memory package's
// order: every kind the balanced front end serves and the read-mostly one
// cannot, which is asked of the memory package through the same validation
// the engines package uses to choose a front end, so that a kind added there
// is swept here without anybody editing the suite.
//
// The default kind is left out because it is one of the named kinds under
// another name, and the bounded kind because it cannot be built without the
// policy and the bound the cache suite fixes.
func balsweepEngines() []balsweepEngine {
	var out []balsweepEngine
	for _, kind := range memory.EngineKinds() {
		if kind == memory.EngineDefault || kind == memory.EngineBounded {
			continue
		}
		if (memory.Config{Engine: kind}).Validate(memory.EngineCOW) == nil {
			continue
		}
		out = append(out, balsweepEngine{name: statsEngineName(kind), kind: kind})
	}
	return out
}

// balsweepFactory returns the engines package's factory for a candidate,
// which is where the facts a cell asks before it varies a field are declared.
// A candidate the package does not register is a bug the engine list test
// catches first, and this panics naming it rather than answering with a zero
// factory whose every flag reads as false.
func balsweepFactory(e balsweepEngine) engines.Factory {
	f, ok := engines.Lookup(e.name)
	if !ok {
		panic("balsweep: " + e.name + " is a candidate the engines package does not register")
	}
	return f
}

// balsweepIgnoresShards reports whether the candidate's table accepts the
// shard count and does nothing with it.
func balsweepIgnoresShards(e balsweepEngine) bool { return balsweepFactory(e).IgnoresShards }

// balsweepIgnoresExpected reports whether the candidate's table accepts the
// expected size and does nothing with it.
func balsweepIgnoresExpected(e balsweepEngine) bool {
	return balsweepFactory(e).IgnoresExpectedEntries
}

// balsweepSweeperOnlyShards reports whether the candidate's table honours the
// shard count for its expiry sweeper alone, up to the bound
// [balsweepShardsReachWritesAbove] returns.
func balsweepSweeperOnlyShards(e balsweepEngine) bool {
	return balsweepFactory(e).ShardsPartitionOnlyTheSweeper
}

// balsweepShardsReachWritesAbove returns the shard count above which the
// count reaches the writes of a candidate whose table otherwise hands it to
// its sweeper alone, and zero on every other candidate.
func balsweepShardsReachWritesAbove(e balsweepEngine) int {
	return balsweepFactory(e).ShardsReachTheWritesAbove
}

// balsweepStripesSized reports whether a shard count sized the accounting
// stripes of a candidate's table: the candidate hands the count to its
// sweeper alone up to a bound, and the count is above it.
func balsweepStripesSized(e balsweepEngine, shards int) bool {
	return balsweepSweeperOnlyShards(e) && shards > balsweepShardsReachWritesAbove(e)
}

// balsweepShardsReach reports whether a shard count reaches what a cell that
// sets no deadline measures on a candidate: its reads and its writes. It is
// false of the table that drops the count and, at counts up to its bound, of
// the table that hands it to its sweeper alone, and every cell that varies
// the count or pins a shard asks it, because a row on either table that
// named a count the table dropped would be naming a parameter the row's
// operations never met. The three flags are asked together, as the
// ReadMostly side's shard sweep asks them, because the question is whether
// the axis reaches the table and any of the three is a way it does not; the
// bound is asked with the third, because above it the third no longer holds.
//
// The sync.Map table is the one that drops the count: it computes the hash it
// is handed and never consults it, because sync.Map hashes the key again with
// a seed of its own that nothing outside it can read or set, so no hasher a
// caller supplies decides where a key lands and the adversarial case cannot
// be constructed on it from outside. The cache-line table is the one whose
// count partitions its sweeper alone up to its bound: its lock is in the
// bucket and it indexes one bucket array over the whole store, so a hasher
// that pins the bits a shard is chosen from pins nothing its reads or writes
// meet, and its one-shard row would be its uniform row under a second name.
// Above the bound the count sizes that table's accounting stripes, which
// every write locks its bucket through and counts into, so a count there is
// a count the writes met, though still not one a pinned hasher pins: the
// stripe is the low bits of the hash and the pinning clears the top ones.
// The first check of this suite found the first swept over the count, the
// second found the second swept over every count, each one state under
// several names, and the fourth found the second run once where its counts
// above the bound are each a state of their own.
func balsweepShardsReach(e balsweepEngine, shards int) bool {
	f := balsweepFactory(e)
	return !f.IgnoresShards && !f.IgnoresExpectedEntries && (!f.ShardsPartitionOnlyTheSweeper || balsweepStripesSized(e, shards))
}

// balsweepShardLabel renders the shard count a row of a candidate names: the
// count, [balsweepIgnored] on an engine whose table drops it, or
// [balsweepSweeperOnly] on an engine whose table hands it to its sweeper
// alone at that count when the row sets no deadline for that sweeper to
// reclaim.
func balsweepShardLabel(e balsweepEngine, shards int, sweeps bool) string {
	switch {
	case balsweepIgnoresShards(e):
		return balsweepIgnored
	case balsweepSweeperOnlyShards(e) && !sweeps && !balsweepStripesSized(e, shards):
		return balsweepSweeperOnly
	}
	return strconv.Itoa(shards)
}

// balsweepShardSegment renders the part of a row's name that says what the
// shard count was and what became of it: the label [balsweepShardLabel]
// gives and, on an engine whose table sized its accounting stripes from the
// count, the stripe count under [balsweepStripes], so that every name of
// the suite that carries a shard count carries the same statement of it.
func balsweepShardSegment(e balsweepEngine, shards int, sweeps bool) string {
	s := "/shards=" + balsweepShardLabel(e, shards, sweeps)
	if balsweepStripesSized(e, shards) {
		s += "/" + balsweepStripes + "=" + strconv.Itoa(shards)
	}
	return s
}

// balsweepShardsFor returns the shard count a cell hands the store for a
// candidate: the count, or zero, which is the store's default, on an engine
// whose table drops it, so that the configuration carries nothing the row's
// name does not say. The table whose count partitions its sweeper is handed
// the count, because the count does reach that table.
func balsweepShardsFor(e balsweepEngine, shards int) int {
	if balsweepIgnoresShards(e) {
		return 0
	}
	return shards
}

// balsweepExpectLabel renders the size a row's store was built for: the size,
// in the notation the harness renders a key count in, or [balsweepIgnored] on
// an engine whose table accepts the size and does nothing with it, for the
// reason the label gives. Every row the suite builds through a parallel or a
// tombstone name carries it, because two rows that differ in nothing but the
// size their store was built for differed in nothing in their names before
// the third check of this suite.
func balsweepExpectLabel(e balsweepEngine, expected int) string {
	if balsweepIgnoresExpected(e) {
		return balsweepIgnored
	}
	return balsweepCompact(expected)
}

// balsweepExpectedFor returns the size a cell hands the store to be built
// for: the size, or zero, which is the store's default, on an engine whose
// table drops it, for the reason [balsweepShardsFor] gives of the count.
func balsweepExpectedFor(e balsweepEngine, expected int) int {
	if balsweepIgnoresExpected(e) {
		return 0
	}
	return expected
}

// balsweepShardReachingEngines returns the candidates the shard count
// reaches at the suite's default count, which are the candidates the
// one-shard cell pins a shard on and the candidates the shard sweep sweeps
// over its whole list: every candidate [balsweepShardsReach] admits at
// [balsweepShards]. The candidate the count reaches above a bound alone is
// not among them, because the default count is not above its bound, and the
// sweep runs it over the counts that are through [balsweepShardCountsFor].
func balsweepShardReachingEngines() []balsweepEngine {
	all := balsweepEngines()
	out := make([]balsweepEngine, 0, len(all))
	for _, e := range all {
		if balsweepShardsReach(e, balsweepShards) {
			out = append(out, e)
		}
	}
	return out
}

// balsweepConfig is what a cell sets on the store it builds, and nothing
// else, so that the only thing varying between two rows of one engine is what
// the rows are named for.
type balsweepConfig struct {
	engine     balsweepEngine
	expected   int
	shards     int
	hasher     memory.Hasher
	expiration memory.ExpirationConfig
	ordered    bool
}

// balsweepBuild builds the store a cell measures through the balanced front
// end, or says why the memory package refuses the configuration. It is the
// one place a store is built here, so that every row is built the same way.
func balsweepBuild(c balsweepConfig) (*memory.Balanced, error) {
	cfg := memory.Config{
		ExpectedEntries: c.expected,
		Shards:          c.shards,
		Engine:          c.engine.kind,
		Hasher:          c.hasher,
		Expiration:      c.expiration,
		OrderedScan:     c.ordered,
	}
	if err := cfg.Validate(memory.EngineStriped); err != nil {
		return nil, err
	}
	return memory.NewBalanced(cfg), nil
}

// balsweepClose releases a cell's store once the cell is over.
func balsweepClose(tb testing.TB, s *memory.Balanced) {
	tb.Helper()
	if err := s.Close(); err != nil {
		tb.Error(err)
	}
}

// balsweepPopulate writes every key with the value, one write at a time,
// which is how a caller's writes reach a store and therefore the state every
// cell here measures, as the layout cells say of their own population. No
// candidate copies a shard on a write, so a population made this way costs
// the keys and not their square, and the setup guard holds it to the budget
// on the largest population here, which is the delete row's pool. The
// statistics cells populate through the atomic batch for the reasons their
// file gives, and those reasons are about the copy-on-write engines, none of
// which is a candidate here. It returns the first refusal rather than failing
// the cell itself, so that a test can drive it without a benchmark to fail.
func balsweepPopulate(s *memory.Balanced, keys []string, value []byte) error {
	ctx := context.Background()
	for _, k := range keys {
		if err := s.Set(ctx, k, value); err != nil {
			return err
		}
	}
	return nil
}

// balsweepOneShardHasher is a hasher that puts every key in one shard and
// changes nothing else about the hash.
//
// The store chooses a shard from the top thirty-two bits of the hash by
// multiply-shift, so clearing the top few bits, as many as the shard count
// needs, puts every key in shard zero; the swiss tables' group and control
// byte, the flat tables' bucket, the fingerprint and the directory's segment
// all read bits below those and are untouched. What the one-shard cell varies
// is therefore the shard and only the shard, which is the point: a customer
// whose keys share a prefix under a weak hash, or an attacker who has probed
// the store, lands every key in one shard with the rest of the hash as good
// as ever. TestBalsweepOneShardHasherPinsTheShardAlone holds both halves.
type balsweepOneShardHasher struct {
	inner memory.Hasher
	mask  uint64
}

// balsweepPinToOneShard wraps a hasher so that every key lands in shard zero
// of a store with the given shard count.
func balsweepPinToOneShard(inner memory.Hasher, shards int) balsweepOneShardHasher {
	// Clearing c bits leaves the top thirty-two bits below two to the power
	// of thirty-two minus c, and the shard count is at most two to the power
	// of c, so their product is below two to the thirty-two and the shard is
	// zero for any count, power of two or not.
	c := bits.Len(uint(max(shards, 1) - 1))
	return balsweepOneShardHasher{inner: inner, mask: ^uint64(0) >> c}
}

func (h balsweepOneShardHasher) String(s string) uint64 { return h.inner.String(s) & h.mask }

func (h balsweepOneShardHasher) Bytes(b []byte) uint64 { return h.inner.Bytes(b) & h.mask }

// balsweepCheckOneShard fails the cell if any key of any set is not in shard
// zero under the hasher, so that a row named for one shard is a row every key
// of which met that shard.
func balsweepCheckOneShard(b *testing.B, h memory.Hasher, shards int, sets ...[]string) {
	b.Helper()
	for _, keys := range sets {
		for _, k := range keys {
			if got := ihash.Shard(h.String(k), shards); got != 0 {
				b.Fatalf("key %q lands in shard %d of %d under the hasher that is meant to pin every key to one", k, got, shards)
			}
		}
	}
}
