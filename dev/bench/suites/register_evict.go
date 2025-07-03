package suites

import (
	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/memory"
	"strconv"
	"strings"
	"time"
)

// This file registers the four suites that measure criterion 10, the
// eviction policy, which the design measures as B-EV-01 and the eviction policy
// cites. Three of them list that identifier, because the record's criterion,
// the highest geometric mean of hit-rate-adjusted throughput with a
// throughput cost of at most a tenth against an unbounded store, is computed
// from cells in each of them: the hit ratio from one and the throughput from
// the other two. The fourth, the read-path suite, lists none and is out of
// the campaign, for the reason given below. The cache suite in the registry
// lists the identifier too, for the table's own throughput at the leading
// policy, and names these as where the hit-ratio traces and the policy's cost
// are measured.
//
// The columns are the cross product of every eviction policy the memory
// package accepts with every admission filter it accepts beside that policy,
// plus each policy with no filter, and the pairs are asked of the package
// rather than written here, so a policy or a filter added there is swept
// here without anybody editing this file. The counts below read the same
// lists the cells read, through the harness, and
// TestEvictSuitesStateTheCellsTheyRun in the cells package holds each
// registration to the cells its match selects.
//
// What the cells build and what the campaign runs are not the same set, and
// the match is where they part. The cells package builds the whole sweep:
// every column on every trace at every one of the four cache sizes, under
// both access shapes where a column has a filter, and every column of the
// cost families on one processor and on the campaign's cap. The campaign's
// total budget had little left when these suites arrived, and the whole
// sweep projects to more than that, so each registration selects by its
// match the rows the campaign can afford and
// states that count: the hit family at [evictCampaignSizePct] alone, and the
// read-path family on the campaign's cap alone. The other three sizes are
// built, smoked by the same pass as everything else, and run by hand with go
// test -bench on the family's name at the bench time registered here;
// widening what the campaign runs is a change to the match and the count
// beside it and to nothing in the cells. The size selected is the working
// point the mixed cost cell runs at, so the hit ratio and the throughput the
// criterion multiplies are at one size in the campaign.
//
// The read-path rows on one processor are the fourth suite, and it is on
// demand. They were in no suite at all for two rounds, built and smoked and
// left to a reader to run from memory with go test -bench, which is a
// measurement nobody is accountable for: nothing projected it, nothing held
// it to a budget and nothing said where it had gone. Registering it says so,
// and marking it on demand says why a campaign does not pay for it. What it
// measures is what a column's bookkeeping costs in instructions rather than
// in coherence, which is the difference between a column's two parallelisms,
// and no selection criterion is computed from it; the rows the criterion and
// the experiment records read are the cap's, and the campaign runs those.
//
// Two of the suites register a shorter loop than the budget's bench time,
// which the registry allows, for two different reasons. The hit suite's
// cells are not times: a cell's ratio is taken over the first whole pass of
// the trace after the warm-up and over nothing later, so what is fixed is
// the trace, the seed, the store the warm-up leaves and the pass the ratio
// covers, and what moves with the bench time is only how many further passes
// the loop makes, which the cell reports as a count beside the ratio; a
// measurement run that covered less than one pass has no ratio and fails,
// naming the ceiling the harness takes an access to cost, which is what the
// loop's length is held to the pass by. On a fixed trace with a fixed seed
// the ratio is therefore the same on every machine and under any load that
// lets the loop cover the pass. Every bounded cell sets the memory
// package's eviction seed to the harness's seed and carries it in its name,
// so the victims the sampling policies draw and the rows the admission
// sketch hashes under are the same on every run, and this is the one suite
// in the campaign whose headline number the load gate does not protect and
// does not need to; its three runs of a cell, which the budget fixes and the
// registry refuses to vary, print one ratio three times, and a cell the seed
// did not reach fails inside its own setup before it prints one. The write
// suite's cells are times, and its loop is shorter because of what its cells
// insert: a write that reaches the policy is a write of a key the store has
// never held, so a cell needs a fresh key for every turnover its loop can
// make, and the pool is keys the setup builds, one for every turnover the
// loop could make at the harness's floor, so its size grows with the loop's
// length; at [harness.EvictWriteBenchTime] it is a quarter of what a loop of
// the budget's bench time would need, and
// TestEvictCostSetupsFitTheSetupBudget in the cells package times the setup
// that builds it, at full size, against the setup budget. The harness sizes
// the pool from that bench time and this file registers the same constant,
// so the two cannot be changed apart, and every write cell fails the moment
// its loop would reuse a key. The cost suite's cells are times at the
// budget's bench time and wait for the gate like every other.
//
// Both cost families count their iterations with b.N, because each spreads a
// row across the campaign's processor count through the framework's parallel
// loop, so the framework executes such a cell again for every larger count on
// its way to the loop registered here and keeps the figures of the run that
// reached it. Two things follow from that, and the second went unsaid for a
// round.
//
// The first is where a mixed row's assertion about its write tail lands: on
// that run and on no earlier one. A bounded row reports how many timed writes
// its tail was taken over, prints the percentiles only over the floor the
// cells file names, and fails when the run that ends its ramp holds fewer
// than that. The first campaign held every run of the ramp to the floor
// instead, so every bounded row failed inside the framework's first run of
// it, at one iteration, where the whole loop is one access of one goroutine.
// That access times a write if it misses, because a goroutine's first write
// is one the sampling takes, so such a run holds one sample or none and is
// under the floor either way. A benchmark that fails prints no row at all, so
// that campaign's file carries a mixed row for each unbounded control and
// none for any column, and the ratios on the rows it does carry are the
// controls', which hold every key their streams ask for.
//
// The second is what such an execution costs, which is what these two suites
// now state in their shapes and what neither stated before. The framework
// calls the cell again for every larger count and the setup runs again inside
// it, so an execution is [harness.RampRuns] setups and a loop rather than one
// setup and a loop. The cost suite was admitted for a round on the guarded
// default while its rows ran the whole ramp, the campaign was inside the
// owner's ceiling on a declaration that was wrong, and correcting it is what
// sent the read-path family out of the campaign. What holds each of those
// setups is the guard, which fails one over [harness.SetupBudget] and reports
// what it cost in the row, so an execution stays inside the cell budget and
// the charge can be read back against the run;
// TestEvictSuitesDeclareTheSetupsTheirCellsRun in the cells package holds
// each of these four registrations to how its own cells count.
//
// What the suites' setups leave, because a cell measures that. A parallel
// cell gives each goroutine a stream of its own drawn from the distribution,
// not one trace walked from sixteen places, so the mixed row's hit ratio is
// the distribution's and not the locality of sixteen readers a stride apart.
// The mixed cell populates its bounded columns through those streams alone,
// because the footprint's index order is Zipf rank and a policy that never
// replaces an entry, handed the keys in that order, is handed the static
// oracle's set. The write cell's footprint carries no rank and is written in
// index order, and it says so; on a bounded store it is the tail of the
// pool, which the loop never inserts and never deletes, and the loop's
// deletes on a bounded store walk the head round, which no bounded store has
// ever held, so that whatever the policy kept from the population is out of
// the loop's reach and no delete of the loop's makes room for the insert
// after it however long the loop runs, while a control's is the head, which
// the loop deletes first, so that it stays at one size. The cell holds every
// store to that over the whole of its loop from the store's own counters, a
// bounded store's deletes having found nothing and a control's every one
// having found the entry inserted a footprint before, and fails rather than
// print a row on which they did not; the fourth round's cell deleted the
// loop's own key of a footprint before and, past its first footprint of
// turnovers, the check found a sampling policy's deletes finding the keys it
// had kept. Every bounded cell that draws on the seed,
// which is every hit cell, every write cell and every mixed cell, builds its
// store twice and fails unless the two came to one fingerprint over what its
// setup does to the store, the hit cell's warm-up pass, the write cell's
// population and the mixed cell's warm-up: the counts, the fold of every
// access's outcome in the order it happened, and the keys left resident at
// the end. The resident set is the part that shows the seed and the hasher
// where the counts do not, because a population of fresh keys is stored
// write for write whichever victim made room and what the seed decides
// there is which keys survive, and the fold is what makes the agreement one
// over every access in order rather than over the totals and the end state;
// the cells' file says which part its tests rest on. The cell
// fails as well unless that replay filled the store and evicted, and refused
// where a filter is in front, because a replay that stopped short of the
// bound is decided by which keys it asked for and agrees under any seed. So
// a seed that stopped reaching the policy, or a hasher that stopped being
// the same, fails the cell rather than printing a draw, and the cells'
// tests hold every probe to seeing a second seed on every column the memory
// package says the seed reaches, where the replay gives it a decision to
// reach, and a second hasher wherever the hash decides a shard or a sketch's
// layout. The read-path cells build their store
// once, because nothing they do draws on the seed: the bound has headroom
// over every key and every read hits, and the cell checks that none missed.
// The hasher is the seeded one from the library's internal package standing
// in, on every store alike, for the maphash the store builds by default,
// which the runtime seeds and nothing can fix. And the hit family's throwaway keys
// come from pools the harness sizes to outlast the loop registered here at a
// stated floor, as the write pool is sized, with a wall the cell checks
// before every access.
//
// One thing the record states and the library does not do, recorded here so
// that the record can decide which moves. the eviction policy's constraints say
// recency is recorded by sampling one read in a power of two into a lossy
// striped ring that a maintenance goroutine consumes, so that the read path
// stays write-free. The shipped bounded table records every read: its Get
// hands every found entry's identifier to the policy, and the package's own
// documentation says the policy's sampling rate is one in one and why. The
// ring is drained on the write path, under the policy's lock, by the insert
// every so many insertions and by every eviction, and no goroutine consumes
// it. Only the admission filter, which is off unless named, hears of a sample
// of the reads. These suites measure what ships: the read-path family's rows
// on sixteen processors against the unbounded controls are what recording
// every read costs the read path, and the write-path family's tail includes
// the drain. A record that keeps the constraint has an implementation to
// change; a record that keeps the implementation has a constraint to
// rewrite; and neither is a decision this file makes.
//
// A second thing the record lists and the library does not build, recorded
// here for the same reason. the eviction policy's candidates and the design's
// criterion 10 both name W-TinyLFU, a policy in its own right: a small
// window queue that every new entry enters, in front of a main cache that an
// entry leaves the window for only when the sketch rates it above the main
// cache's victim, and they list it apart from the sampled admission beside
// it. The tree has no windowed policy. What it has is the sketch and the
// doorkeeper as an admission filter that stands in front of any of the
// policies here and hears of reads through a sample, which is the sampled
// admission candidate and is the filter every filtered column runs; the
// columns are asked of the memory package, so the day a windowed policy is
// added there it is swept here under all three suites without anybody
// editing this file, and TestEvictColumnsCoverEveryPolicyAndFilter in the
// cells package fails if it is added and not swept. Until then no row
// measures it, and whether the candidate is built or struck from the record
// is the record's decision and not this file's.
//
// What the suites do not measure. The read-side write traffic is inferred,
// not counted: nothing in the store counts what a read writes to shared
// memory, so the read-path family runs every column with every read a hit
// and no write in the loop, and the difference between a column's row and
// the unbounded controls' rows at the same processor count is the traffic;
// the one-processor rows that separate the instruction cost from the
// coherence cost are the read suite's, which a campaign does not run.
// What the campaign takes out of the cost suite's honest ramp is the hit
// suite's allowance and what the ceiling had spare, and not a row. The
// cost-weighted trace weighs hits by value length, and no policy in the tree
// receives a cost other than one for an entry, so its row ranks what an
// entry-count bound is worth on a byte-weighted question and no cost-aware
// policy is ranked because none exists. The public cache traces the
// design names where licence permits are not here, which is open
// question six of the design. The write-path
// family runs no filtered column, so what a write the filter refuses costs
// on its own is not measured: a fresh key at a full filtered store is
// refused while the shard's doorkeeper has room and admitted or refused by
// the sketch's collisions once it has none, in a proportion that moves as
// the sketch fills, so a row of fresh inserts through a filter is a mix
// whose proportion depends on how far the loop got, and the cells' file says
// so at the family; a filtered store's write cost and tail are the mixed
// family's, taken over the writes the mix makes, refusals and evictions
// together, beside how many of each the row made. The mixed family runs one
// working point, a tenth of the footprint under read-through, not the sweep
// the hit family runs, because of what the projection charges and what the
// row would say: [harness.Projected] charges every cell its suite's bench
// time and the setup allowance, count times, so a mixed row is charged at
// [harness.BenchTime] where a hit row is charged at
// [harness.EvictHitBenchTime], and the throughput of the table does not
// change shape with the trace the way the hit ratio does. And the hit ratio
// of the shipped store at its shard count is not measured: the hit family
// runs one shard so that the bound is exact and the ranking is the policy's,
// while a caller's cache divides the same bound across its shards, each with
// a policy of its own over its share, and what a small bound loses to that
// division is the table's and not the policy's. The cost families run the
// store's default count and name it in every row, because the bound is
// divided across the shards and each shard's admission filter is sized from
// its share, so a cost row is a row at the count it names and the default
// is the placeholder the shard sweeps will replace; a cost row at any other
// count is not measured.
//
// One more thing that is not measured apart, recorded against the
// design's own heading. Section 22 heads this decision "Eviction
// policies (bounded mode, both engines)", and every store these suites build
// is built through the balanced cache constructor, [memory.NewBalancedCache].
// The read-mostly cache constructor resolves to the same table today, in the
// constructor's own words, because there is one evicting table in the tree,
// so a row per policy is a row per table and the second engine of the
// heading has no row of its own to build; the day a second evicting table
// stands behind the read-mostly constructor, its columns are a second set
// these suites do not yet build, and the counts registered here are the
// counts of one table.

// evictCampaignSizePct is the one cache size, as a percentage of the
// footprint, at which the campaign runs the hit family, for the reason the
// file comment gives. It is the size the mixed cost cell runs at.
const evictCampaignSizePct = 10

// The cells each suite runs per store, which is how the two cost families
// divide between the cost suite and the read suite: the cost suite runs the
// read-path cell on the campaign's cap and the mixed cell, the read suite
// runs the read-path cell on one processor, and the write suite runs one
// write-path cell per store its family runs.
const (
	evictCostReadCells   = 1
	evictSingleReadCells = 1
	evictMixedCells      = 1
	evictWritePathCells  = 1
)

// evictSingleProcessor is the processor count of the read-path rows the read
// suite runs. A parallel family names its processor count in every row, and
// this is the count of the rows that carry a column's cost without the
// coherence sixteen goroutines add to it.
const evictSingleProcessor = 1

// evictHitSetupAllowance is what the projection charges one setup of a hit
// cell, in place of [harness.SetupAllowance].
//
// The ordinary allowance is drawn for a cell that populates the larger of the
// two footprints these families build, which is what the cost families
// populate on sixty-four shards with a stream for every processor. A hit cell
// populates [harness.EvictHitKeys] on one shard, warms it with one pass of
// the trace and builds the throwaway pool that pass rotates through, and it
// loops for [harness.EvictHitBenchTime] rather than the budget's bench time.
// A campaign is admitted on the sum of its suites' projections, so an
// allowance drawn for a larger preparation, charged to the hundreds of cells
// this suite runs, is ceiling the campaign cannot lend to a suite that needs
// it, and the cost suite's declared ramp is what needs it. It is an allowance
// and not a bound: what bounds a hit setup is the guard, which holds it to
// what [harness.SetupsBudget] allows a cell running one and reports what it
// cost in the row, and TestEvictCostSetupsFitTheSetupBudget in the cells
// package times the shape with the largest pool at full size.
const evictHitSetupAllowance = 100 * time.Millisecond

// evictWriteSetupAllowance is what the projection charges one setup of a
// write-path cell, in place of [harness.SetupAllowance].
//
// A bounded write cell populates the footprint twice, once to fill the store
// to its bound and once into the pool of fresh keys its loop turns over, and
// answers half of each population through its own policy; the ordinary
// allowance is drawn for a cell that populates once. The suite is small
// enough that the difference is seconds rather than minutes, which is why it
// went unstated while the cost suite's ramp did, and stating it is what keeps
// the projection a thing the run can be read back against. It is an allowance
// and not a bound, on the same terms as the hit family's.
const evictWriteSetupAllowance = 250 * time.Millisecond

// evictHitCells is how many cells the hit suite runs: every trace at the
// campaign's size, times every column under each access shape the column
// runs.
func evictHitCells() int {
	columns := 0
	for _, c := range harness.EvictColumns() {
		columns += len(c.Accesses())
	}
	return len(harness.EvictTraceNames()) * columns
}

// evictCostStores is how many stores the cost families run per cell: every
// column, and the unbounded controls.
func evictCostStores() int { return len(harness.EvictColumns()) + len(harness.EvictControlEngines()) }

// evictWriteStores is how many stores the write family runs per cell: every
// column without a filter, and the unbounded controls. The filtered columns
// are left out for the reason the file comment gives where it says what is
// not measured.
func evictWriteStores() int {
	n := len(harness.EvictControlEngines())
	for _, c := range harness.EvictColumns() {
		if c.Filter == "" {
			n++
		}
	}
	return n
}

// evictElementMatch returns the part of a -bench pattern that selects a
// family's rows by one element of their name: the family, then a wildcard at
// every depth above the element's, then the element anchored. The depth is
// asked of the name a cell of that shape prints rather than written as a
// number, so a field added to the name ahead of the element moves the
// pattern with it, and a shape whose name lacks the element panics at
// registration rather than selecting nothing for the life of the suite.
func evictElementMatch(family string, shape harness.EvictParams, element, value string) string {
	depth, err := shape.Depth(element)
	if err != nil {
		panic("suites: " + err.Error())
	}
	return "^" + family + "$/" + strings.Repeat(".*/", depth-1) + "^" + element + "=" + value + "$"
}

// evictHitMatch returns the match that selects the hit family's rows at the
// campaign's size.
func evictHitMatch() string {
	shape := harness.EvictParams{
		Engine: harness.EvictBoundedEngine, Seed: harness.Seed, Trace: harness.EvictTraceZipf,
		Keys: 1, KeyLen: 1, ValueLen: 1, SizePct: evictCampaignSizePct, Bound: 1, Shards: 1,
		Access: harness.EvictAccessReadThrough,
	}
	return evictElementMatch("BenchmarkEvictHitRatio", shape, "size", strconv.Itoa(evictCampaignSizePct)+"pct")
}

// The families selected whole, written as go test -bench matches on the
// family's own name. The read-path family is not one of them, because two
// suites divide it by processor count and [evictReadMatch] is how each says
// which rows it means.
const (
	evictMixedMatch     = "^BenchmarkEvictMixed$"
	evictWritePathMatch = "^BenchmarkEvictWritePath$"
)

// evictReadMatch returns the match that selects the read-path family's rows
// at one processor count, which is what divides the cost suite's read rows
// from the read suite's. The shape carries a shard count because every cost
// row names one, and the element the match anchors on sits below it.
func evictReadMatch(parallel int) string {
	shape := harness.EvictParams{
		Engine: harness.EvictBoundedEngine, Seed: harness.Seed, Trace: harness.EvictTraceZipf,
		Keys: 1, KeyLen: 1, ValueLen: 1, Bound: 1, Shards: 1, Parallel: parallel,
	}
	return evictElementMatch("BenchmarkEvictReadPath", shape, "p", strconv.Itoa(parallel))
}

func registerEvict() {
	register(Suite{
		Name: "evicthit",
		Description: "hit ratio of every eviction policy with and without an admission filter on the six traces, at a cache of " +
			strconv.Itoa(evictCampaignSizePct) + " per cent of a " + strconv.Itoa(harness.EvictHitKeys) +
			" key footprint on one shard, under one seed named in every row; the other three sizes are built and run by hand",
		Package:   cellsPkg,
		Match:     evictHitMatch(),
		BenchTime: harness.EvictHitBenchTime,
		Count:     harness.Count,
		Cells:     evictHitCells(),
		// These cells count their iterations with b.Loop, which ramps inside
		// the one call the framework makes, so one execution runs one setup;
		// what the shape states is the allowance that setup is charged, for
		// the reason [evictHitSetupAllowance] gives.
		Shapes: []Shape{{Cells: evictHitCells(), Setup: evictHitSetupAllowance}},
		Criteria: []int{
			10,
		},
		// The hit-ratio half of the eviction policy's criterion is computed from these
		// cells, and B-EV-01 is the identifier the design gives the
		// measurement. The throughput half is the evictcost and evictwrite
		// suites'.
		Provides: []string{"B-EV-01"},
	})
	register(Suite{
		Name: "evictcost",
		Description: "what each eviction policy and filter costs the store against two unbounded controls: a read that hits on " +
			strconv.Itoa(harness.MaxProcs) + " processors, and the read-through mix at a tenth of the footprint on " +
			strconv.Itoa(harness.MaxProcs) + ", each goroutine on a stream of its own, at the shard count every row names; the one-processor read rows are the evictread suite's",
		Package:   cellsPkg,
		Match:     evictReadMatch(harness.MaxProcs) + "|" + evictMixedMatch,
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     evictCostStores() * (evictCostReadCells + evictMixedCells),
		// These cells fan out across the campaign's processor count with the
		// framework's parallel loop, so they count their iterations with b.N
		// and the framework calls each of them again for every larger count
		// with its setup inside. An execution is therefore the ramp's setups
		// and a loop, which is what this states and what the projection
		// charges; the guard holds each of those setups to what a ramped cell
		// may take, so the execution stays inside the cell budget.
		Shapes: []Shape{{Cells: evictCostStores() * (evictCostReadCells + evictMixedCells), Setups: harness.RampRuns}},
		Criteria: []int{
			10,
		},
		// The throughput half of the eviction policy's criterion, and the tenth it allows
		// against an unbounded store, are computed from these cells and the
		// write suite's, whose controls are the unbounded rows of the same
		// families. The hit-ratio half is the evicthit suite's.
		Provides: []string{"B-EV-01"},
	})
	register(Suite{
		Name: "evictread",
		Description: "what a read that hits costs on each eviction policy and filter against two unbounded controls, on one processor, " +
			"with no write in the timed region, at the shard count every row names; read against the same column's row on " +
			strconv.Itoa(harness.MaxProcs) + " processors in the evictcost suite, this is what the cost owes to coherence rather than to instructions",
		Package:   cellsPkg,
		Match:     evictReadMatch(evictSingleProcessor),
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     evictCostStores() * evictSingleReadCells,
		// The same ramp the rest of the family runs, for the same reason:
		// these cells fan out with the framework's parallel loop, on one
		// processor here, and count their iterations with b.N.
		Shapes:   []Shape{{Cells: evictCostStores() * evictSingleReadCells, Setups: harness.RampRuns}},
		OnDemand: true,
		// None, and neither a criterion, which is what lets this suite be
		// on demand at all. the eviction policy's criterion is computed from the hit
		// ratio and from throughput against an unbounded store, and both are
		// read from rows the campaign runs: the hit suite's, and the cost and
		// write suites' rows at the shard count and the processor count they
		// name. These rows carry the same columns on one processor, which is
		// not a cost anything is ranked on but the decomposition of one: a
		// column's cap row against its own one-processor row is what its
		// bookkeeping costs in coherence rather than in instructions. That is
		// evidence a reader consults when a cost surprises them, which is a
		// run somebody asks for rather than one every campaign pays for, and
		// no experiment record reads a raw file of it.
	})
	register(Suite{
		Name: "evictwrite",
		Description: "what a write at the bound costs on each eviction policy without a filter against two unbounded controls, with its tail, " +
			"on one goroutine over a pool of fresh keys the loop cannot exhaust, at the shard count every row names, every insert answered by the policy " +
			"and no delete making room, which the cell asserts over its whole loop; no filtered column, whose writes the evictcost suite measures in its mix, " +
			"and a loop shorter than the budget's so that the pool the setup builds grows with it and no further",
		Package:   cellsPkg,
		Match:     evictWritePathMatch,
		BenchTime: harness.EvictWriteBenchTime,
		Count:     harness.Count,
		Cells:     evictWriteStores() * evictWritePathCells,
		// These cells count their iterations with b.Loop, so one execution
		// runs one setup; what the shape states is what that setup is
		// charged, for the reason [evictWriteSetupAllowance] gives.
		Shapes: []Shape{{Cells: evictWriteStores() * evictWritePathCells, Setup: evictWriteSetupAllowance}},
		Criteria: []int{
			10,
		},
		// The write cost and the write tail of the eviction policy's criterion are
		// computed from these cells, against the unbounded controls in the
		// same family. The read cost and the mix are the evictcost suite's
		// and the hit-ratio half is the evicthit suite's.
		Provides: []string{"B-EV-01"},
	})
}

// This file registers the suites that decide the two criteria about
// time: the clock a read consults (criterion 2) and how an expired entry
// is reclaimed (criterion 14). Both are cited by the engine-naming and expiry rules as B-MEM-02 and
// B-MEM-03, and each is listed by exactly one suite here, because the record's
// selection criterion for each is computed from that suite's cells and from
// nothing else.
//
// The counts are written out as the sweeps the cells package performs, and
// TestExpirySuitesStateTheirCellCounts there holds each to the cells the
// suite's match selects.
//
// What the projection charges. Each execution of a cell is charged the bench
// time and the setup allowance, and the allowance is an allowance: it is not
// what a cell's setup costs and the projection does not know what that is. A
// suite whose setups outrun the allowance is therefore not caught by the
// projection test but by the guard at run time, cell by cell, and that is by
// design, because the projection has to admit a suite before anything runs.
// It is also why the setups of these cells are timed at the registered
// keyspace before a suite is registered at it: the smoke pass scales the
// keyspace by a hundredth and passed a draft of these suites whose every cell
// then failed its own guard at full size.

// The sweep sizes of the expiry cells, each the length of a list in the cells
// package.
const (
	// expiryClockResolutions is how many clocks the clock cell sweeps: a
	// precise read per operation and the coarse clock at its default tick.
	// The two coarser ticks the sweep once carried measured the same atomic
	// load under other names, because the resolution changes what the ticker
	// writes and how a deadline is rounded and neither reaches a read; the
	// cells say so, and they are gone.
	expiryClockResolutions = 2
	// expiryClockShares is how many shares of the keys carry a deadline:
	// none, a tenth and all.
	expiryClockShares = 3
	// expiryClockUnusedCells is the one cell per engine at no keys whose
	// store has never held a deadline and whose reads consult no clock,
	// which names no resolution because none would reach the read.
	expiryClockUnusedCells = 1
	// expirySweeperEngines is the two shipped front ends the refresh cell
	// runs, one per way a shard gives an entry back.
	expirySweeperEngines = 2
	// expiryRefusalGatedCells is the refusal cell's rows on which nothing is
	// ever due and the clock is after the epoch, so a look closes the gate
	// and the refusals behind it are spared theirs: one per clock, because
	// the clock decides how long the gate holds and the cell's clock runs
	// with the wall clock so that a tick of it passes, on the shard walk
	// alone, because the strategy is consulted only by the look.
	expiryRefusalGatedCells = 2
	// expiryRefusalArmsPerStrategy is how many rows each strategy that is
	// distinct on a refusal runs: the ungated refusal, on a clock before the
	// epoch, where every refusal looks and the look is the strategy's
	// answer; and the refusal that reclaims, where every write reclaims one
	// entry through the strategy.
	expiryRefusalArmsPerStrategy = 2
)

// What one execution of a refresh cell spends waiting, written as the cell
// computes it, because an execution of such a cell spends this on the wall
// clock and no loop measures any of it.
//
// The cell writes the sample that is left to expire, waits the deadline out,
// and then watches the store give the sample's space back for as long as the
// slowest strategy needs to cover every shard: the passes that strategy needs
// at the pass interval, and half an interval for the phase the sample's
// deadline falls at. These are the constants the cells package names
// expirySweeperTTL and expirySweepInterval, and the passes expirySweeperWindow
// derives from the keyspace, the shard count and the budget;
// TestExpirySweeperCellFitsTheCellBudget there holds their sum plus the setup
// budget and a margin to the cell budget. They are restated here rather than
// read from there because the cells are a test package the registry cannot
// import.
//
// Nothing made a change to one without the other show up until
// TestTheSweeperRegistrationRestatesTheCellsOwnWait was written, which is in
// the cells package because that is the side of the comparison the registry
// cannot reach. It computes the wait from the keyspace, the shard count and
// the budget the cells hold, and fails when it is not the wait charged here.
// The passes in particular are a literal here and derived there, so the two
// disagreed as soon as either moved and the projection went stale with nothing
// to show it.
const (
	expirySweeperDeadline = time.Second
	expirySweeperInterval = 400 * time.Millisecond
	expirySweeperPasses   = 2
)

// expirySweeperWait is the deadline and the watch past it that one execution
// of one refresh cell spends waiting.
func expirySweeperWait() time.Duration {
	return expirySweeperDeadline + expirySweeperPasses*expirySweeperInterval + expirySweeperInterval/2
}

// expiryStoreEngines is how many engines of the map class are stores of the
// memory package, which is every engine with an expiry to measure. It is read
// from the engines package through the same resolution the cells use, so a
// candidate registered there is counted here without anybody editing this
// file, and the two bare structures in the class are left out as the cells
// leave them out.
func expiryStoreEngines() int {
	n := 0
	for _, f := range engines.OfClass(engines.ClassMap) {
		if _, err := harness.ExpiryEngineOf(f.Name); err == nil {
			n++
		}
	}
	return n
}

// expiryStrategies is how many reclamation strategies the refresh cells run:
// every strategy the memory package has, and the shard walk that is their
// control.
func expiryStrategies() int { return len(harness.ExpirySweepers()) }

// expiryRefusalStrategies is how many strategies the refusal cell runs, which
// is every strategy that differs from the others on a refusal and the shard
// walk. The harness asks the store which those are, and a store that cannot
// answer is a registration that cannot be right, so it fails here as a suite
// that fails its check does.
func expiryRefusalStrategies() int {
	strategies, err := harness.ExpiryRefusalSweepers()
	if err != nil {
		panic("suites: " + err.Error())
	}
	return len(strategies)
}

func registerExpiry() {
	register(Suite{
		Name: "clock",
		Description: "read cost of the clock, every store engine, none, a tenth and all keys with a deadline, " +
			"precise and at the default tick, with a store that never held a deadline as the floor",
		Package:   cellsPkg,
		Match:     "^BenchmarkExpiryClock$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     (expiryClockResolutions*expiryClockShares + expiryClockUnusedCells) * expiryStoreEngines(),
		Criteria: []int{
			2,
		},
		// the engine-naming and expiry rules's clock criterion is read nanoseconds per operation with
		// none, a tenth and all of the entries carrying a deadline, and those
		// are these cells. The design pins B-MEM-02 to that measurement
		// and to nothing else, so this suite lists it alone.
		//
		// The row at no keys is one "unused" cell per engine and one cell per
		// clock. In the unused cell the store has never held a deadline, so
		// its reads consult no clock and a resolution there would name
		// nothing the read does; a store built with expiry switched off takes
		// the same read path and is not a separate cell for the same reason.
		// In the cells that name a clock at no keys the store has held one
		// deadline and let it go before timing, because a store that has ever
		// held one consults its clock on every read from then on, and that is
		// what makes the clock one the read pays for.
		//
		// Not measured: of the engine-naming and expiry rules's four clock candidates, the coarse tick
		// (a) and the precise read (b) are the two clocks swept. Candidate
		// (c), branching on the entry's own deadline first so that a
		// persistent entry never reads a clock, is not what the shipped store
		// does and has no knob. What the store does, in memory/memory.go's
		// lookup, is branch first on whether it has ever held a deadline:
		// while it has not, it passes the table a zero instant and reads no
		// clock, and from the first deadline on it reads its clock on every
		// read before the table is asked, and the table compares the entry's
		// deadline against that instant only if the entry carries one. The
		// clock has been read by then, so a persistent entry in a store that
		// has ever held a deadline pays the read that (c) would spare it,
		// and the rows at a tenth and at all of the keys, on which (c) would
		// pay a tenth and the store pays the same, are where that shows.
		// Candidate (d), starting the ticker on the first deadline, is what
		// the shipped store does under every resolution and has no knob to
		// switch off: the "unused" cell is the store before that write and
		// the rest are the store after it, so its cost is read from those
		// rows against each other and not from a cell of its own.
		// Coarse ticks other than the default are not swept: the coarse clock
		// is one atomic load on a read whatever its tick, so a second tick is
		// the first row under another name. The bare structures in the map
		// class, sync.Map and the map under a mutex, have no expiry and are
		// not run; the cells say so under -v. The store's own documentation
		// says a negative resolution selects the precise clock where the
		// design and the record write it as zero, and the cells pass
		// what the store honours and name it "precise". Every store engine
		// runs, mem-cowsingle included, because these cells populate in
		// atomic batches, which clone that table once per batch rather than
		// once per key. The keyspace is the smaller of the two the ratio
		// sweeps use, because at the larger one the population outran the
		// setup budget on nearly every engine and the smoke pass could not
		// see it.
		Provides: []string{"B-MEM-02"},
	})
	register(Suite{
		Name: "sweeper",
		Description: "reclamation under ten thousand keys at a one second deadline with continuous refresh, " +
			"every strategy and the shard walk, and what a bounded store pays on the write it refuses, " +
			"gated, ungated and reclaiming",
		Package:   cellsPkg,
		Match:     "^BenchmarkExpiry(Sweeper|Refusal)$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells: expirySweeperEngines*expiryStrategies() +
			expiryRefusalGatedCells + expiryRefusalArmsPerStrategy*expiryRefusalStrategies(),
		// The refresh cells wait and the refusal cells do not, so only the
		// refresh cells carry the wait. Charging it to all of them would
		// refuse this suite for a cost half its cells do not have, and
		// charging it to none is what put the first campaign past what this
		// suite was admitted on.
		Shapes: []Shape{{
			Cells: expirySweeperEngines * expiryStrategies(),
			Wait:  expirySweeperWait(),
		}},
		Criteria: []int{
			14,
		},
		// the engine-naming and expiry rules's sweeper criterion is a million keys at a one second
		// deadline under continuous refresh, judged on write tail latency,
		// reclamation lag, processor time and resident memory. The refresh
		// cells report all four: the tail from a sample of the writes, the lag
		// from an observer watching the physical entry count give back a
		// sample of keys left to expire, and processor and memory from the
		// runtime's own accounting. The refusal cells are the second place a
		// strategy is paid for, on a bounded store's write path, in three
		// groups of rows: the gated refusal, on which a look has found nothing
		// due and the clock decides how long the refusals behind it are spared
		// theirs, one tick of wall time on the coarse clock and until the
		// earliest deadline on the precise one, so the cell's clock runs with
		// the wall clock and the coarse row reports the ticks its loop
		// spanned; the ungated refusal, on a clock before the epoch, which the
		// plan records as costing the store its gate, where every refusal
		// looks and the look is the strategy's answer; and the refusal that
		// reclaims, where every write finds the store full and reclaims the
		// one entry it needs through the strategy. Each group runs the axes
		// that reach its code and holds the others still, and the cells say
		// which are which.
		//
		// Ten thousand keys and not a million, because one execution of one
		// cell has the cell budget, the deadline is one second of it, and the
		// watch for the sample's reclamation has to hold the strategy that
		// examines a budget of entries per shard per pass: two passes at ten
		// thousand keys over sixty-four shards, and over a hundred at a
		// million. The cells derive the watch from the keyspace, the shard
		// count, the interval and the budget, all of which the name carries,
		// and a test holds the sum to the cell budget. What is lost is the
		// per-entry memory and the lag of the strategies at scale; what is
		// kept is every difference the decision turns on, at a size where a
		// lag is a number. The refresh cells are bound by the wall clock and
		// not by the loop: each refresh execution runs from the sample's
		// write to its deadline and then for up to the window past it. The
		// projection used to charge every execution the loop and the setup
		// allowance and nothing at all for the wait, which is why the first
		// campaign ran this suite past what it was admitted on. The shape
		// above charges the wait, and charges the worst case of it, so a run
		// whose watches close as soon as the space comes back comes in under
		// its projection rather than over.
		//
		// The shard walk's lag is fixed in phase rather than drawn. The walk
		// runs on a ticker that starts at the store's first deadline, and the
		// cells write the sample that is left to expire first, so the
		// deadline falls the time to live after the ticker started; the
		// interval divides the time to live with half an interval over, so
		// the deadline falls halfway between two passes, and the cell reports
		// that phase beside the lag. A strategy that wakes for the deadlines
		// it holds is not bound by the phase and its lag is its own.
		//
		// Not measured: of the engine-naming and expiry rules's six sweeper candidates, the incremental
		// walk (a), the timing wheel (b) and the heap (c) are three of the
		// four strategies the memory package names, and they run here against
		// the shard walk the tables have always done. The fourth, "lazy", is
		// half of candidate (d), which the record writes as lazy on access
		// plus opportunistic on write. The package's lazy is the on-access
		// half alone: it files nothing, starts nothing, and an expired entry's
		// slot is given back only when the same key is written again, when a
		// bound's refusal walks the shard for it, or when Sweep is called by
		// hand. The opportunistic half, a write giving back expired entries
		// beside the one it is aimed at, is not implemented and has no knob,
		// so the "lazy" row measures the on-access half and not (d) as the
		// record states it; a decision that rests on (d) needs the other half
		// first. Batched per-shard cleanup cloning once per batch (e), the
		// candidate the record provisionally assigns to the copy-on-write
		// engine, and the hybrid wheel with an opportunistic sweep (f) have no
		// knob in the memory package and are measured nowhere; a decision
		// that rests on either needs the knob first. The refresh cells run
		// the two shipped
		// engines and not the fourteen candidates, because a strategy lives in
		// the front end and the two front ends are the two ways a shard gives
		// an entry back. The write tail the refresh cells report is the tail
		// of one goroutine that nothing contends with for a shard: what a
		// writer pays while a pass holds its shard's lock, which is what a
		// bounded store's tail usually asks about, is not measured here. The
		// refusal cells run the balanced engine alone, where the plan's own
		// measurement was taken, and do not run lazy reclamation, because a
		// strategy that reclaims nothing of its own accord is told nothing
		// and a refusal walks the shard for it exactly as it does with no
		// strategy: the harness asks the store which strategies those are.
		// The refusal that reclaims runs on the precise clock and at a budget
		// of one, so that every write is the refusal the arm is named for;
		// what a bounded store under churn pays at its default budget, where
		// most writes are admitted into the room a previous refusal made, is
		// the admitted write the ratio suites price plus this number spread
		// over the budget, and is not a cell. The stale-event correctness the
		// criterion also names is fuzzed and not benchmarked, and is not
		// here.
		Provides: []string{"B-MEM-03"},
	})
}

// This file registers the suite for criterion 11, the statistics mode.
//
// The cell sweeps four columns over every byte engine the ratio sweeps rank
// as a map less the two raw baselines, and over the two stores of
// memory/generic: the three modes a caller can select through
// memory.Config.Stats, off, sampled and exact, with the sampled mode run at
// both ends of the range criterion 11 names, one read in a hundred and
// twenty-eight and one in two hundred and fifty-six, which are the two shifts
// memory.StatsSampleShifts returns and the two values
// memory.Config.StatsSampleShift accepts. Each end is a column of its own
// whose name carries the factor, because the range is decided between them
// and a suite that ran the package default alone would have been deciding it
// from one end; the cell reads the range from the package rather than
// restating it, so a third point added there is swept here without anybody
// editing the cell, and this registration reads the same list for its count.
//
// The generic stores are in scope on the same terms as the byte engines
// because they take the same field and build the same counters for the same
// column, and a default chosen for a column has to hold on every read path
// that honours the field; theirs is one map lookup that hands the value back
// without copying it, on which counting is a larger fraction of the whole
// than on a byte read. Their rows are generic-readmostly and generic-balanced,
// names of the cells' own because no other sweep runs the generic stores, and
// they are read against each other and never against a byte row: a generic
// read reaches the store through one adapter call the byte reads do not make,
// and the two front ends differ in far more than that. The evicting engine is
// not swept, because its read path is the same store code as the engine it
// wraps and it cannot be built without the policy and the bound the engines
// package fixes for the cache suite. The single-map engine is swept, because
// the cell runs at the smaller of the two key counts the ratio sweeps run,
// which is the one that engine has a row at everywhere.
//
// What the columns are, as wired. Off reads one field of the store and
// touches no counter. Sampled draws one word from the runtime's per-thread
// generator on every read and tests its low bits; one read in the column's
// factor is counted, on a stripe chosen from the draw's remaining bits, and
// the rest touch no shared memory at all, so what the two sampled columns
// differ in is how often the increment is paid and how many reads the figures
// take to settle, and which of those the record should weigh is the question
// the pair exists to answer. Exact draws the same word on every read and adds
// one to a counter on the stripe it selects, where a stripe is a cache line of
// its own and there are as many as the runtime's processor count at
// construction rounded up to a power of two. What the exact column is not is a
// per-processor counter: the stripe is chosen by the draw and not by the
// processor, so under the cell's sixteen readers every stripe's line is
// written from many cores and moves between them, and what striping removes
// is the single line every reader would otherwise share rather than the write
// itself. Both counting modes are built in memory/internal/memstats, and the
// same package serves both front ends. An earlier registration here said the
// exact column was a shared unpadded atomic and the sampled column did not
// exist, and a later one said the sampled column ran at one factor; each was
// true of the tree it described and is not true of this one.
//
//
// The cell runs on [harness.MaxProcs] processors, which is the campaign's cap
// and not a number of this suite's own: the design asked for thirty-two
// and the owner bounds every benchmark at sixteen. The runner at its default
// passes that count as -cpu and sets GOMAXPROCS to it, the cell sets
// GOMAXPROCS to the same count whatever it was started with, and the cell name
// carries it, so the name's path says what the cell ran on whatever the cap is
// on the day. The pin is the first thing the cell's setup does and the store
// is built after it, because the counters take their stripe count from the
// runtime's processor count at construction, and a store built before the pin
// on a larger machine would be laid out for the machine's readers rather than
// the cell's; the count in the name is what the store was built under and what
// the loop ran, and the cell asserts both from the inside. On a run made
// without the runner, go test stamps its own suffix on the name from the
// process's processor count at start, so such a row can end in a larger number
// than the count in its path: the count in the path is the cell's and the
// suffix is go test's. Under the runner at its default the two agree; under a
// run given more with iqkvs-bench run -procs the suffix, and the gomaxprocs
// parameter the summary takes from it, name the run's count while the cell
// still runs on this one. On a machine with fewer processors than the cap the
// cell skips, which under a measurement run prints nothing; a raw file with no
// rows from this suite means the machine was too small, not that the suite ran
// and found nothing. The projection counts the skipped cells, which is
// conservative.
//
// The cell runs at ten thousand keys rather than the headline hundred
// thousand, because no path through the store's public surface populates a
// copy-on-write engine with a hundred thousand keys in a time the setup guard
// allows, and this cell's setup is repeated by the iteration ramp: writing one
// key at a time clones a shard per key, and writing a batch compares each key
// with every earlier key in the batch. The cell's file comment gives the
// arithmetic. What the smaller count does to the decision is to overstate the
// cost of counting, because the read it is counted on is cheaper when its key
// is nearer the processor; a mode that is within the noise here is within it
// at the headline count too, and one that is not here may yet be there, so
// the default this suite settles errs on the side of the read path.
//
// Every cell here runs under RunParallel, so the iteration ramp repeats its
// setup on every step, up to the number the harness budget allows for. That
// is why the cell runs at the smaller key count, populates the byte stores in
// batches and builds its spare keys only when it will miss: the setup is what
// the ramp multiplies, and nothing was cut from the sweep to fit the budget
// because the setup was made small instead. The generic stores have no batch
// and are populated one write at a time, which on the read-mostly store
// clones the shard each write lands in and is the largest setup in the sweep;
// it is inside the guard at this key count, and the guard reports what every
// setup cost beside its row.

// The sweep sizes of the statistics cell, each the length of a list in the
// cells package, which TestStatsSuitesStateTheCellsTheyRun there holds this
// file to: the three modes a caller can select, the hit rates each column
// runs at, and the generic stores the cell sweeps beside the byte engines.
// The sampled mode's two ends are not a constant here, because the cell reads
// them from the memory package and so does [statsColumns].
const (
	statsModes = 3
	// statsHitRates is the two hit rates each column runs at, and the second
	// of them is a cut this round found and did not make. What the record's
	// criterion ranks is what a read pays to be counted, and a read that
	// misses is counted by the same code on a shorter path, so the ranking is
	// the present-key rate's; the absent-key rate is what shows the sampled
	// mode's claimed hit ratio against the true one, which is accuracy rather
	// than throughput, and the accuracy half of the criterion is a soak this
	// suite does not run in any case. Taking that rate off the campaign is a
	// narrower match below and half the count beside it, and it is not made
	// because TestStatsSuitesStateTheCellsTheyRun in the cells package
	// requires this suite's match to select every cell the family builds, so
	// the cut is a change on both sides and the second side is not this file.
	statsHitRates = 2
	// statsGenericStores is the two stores of memory/generic, read-mostly and
	// balanced, which no factory in the engines package builds and which the
	// statistics cell builds itself.
	statsGenericStores = 2
	// statsRawBaselines is how many of the map-class engines are the raw
	// baselines, the standard library's map and its concurrent map, which take
	// no configuration and so have no statistics mode and no unsafe build to
	// vary. The statistics and unsafe build cells sweep every other engine of
	// the class.
	statsRawBaselines = 2
)

// statsEngines is how many byte engines the statistics and unsafe build cells
// sweep per configuration: every engine the ratio sweeps rank as a map, less
// the raw baselines. It is read from the engines package for the reason
// [mapEngines] is, so that an engine registered there is counted here without
// anybody editing this file.
func statsEngines() int { return mapEngines() - statsRawBaselines }

// statsColumns is how many columns the statistics cell runs per store and hit
// rate: the modes, with the sampled mode counted once per shift the memory
// package accepts rather than once, because the cell runs it at every one of
// them. The shifts are read from the package for the reason [statsEngines]
// reads the engines from theirs.
func statsColumns() int { return statsModes - 1 + len(memory.StatsSampleShifts()) }

// statsSetup is what the projection charges one setup of this suite's cells.
//
// Every cell here counts its iterations with b.N, so the framework calls it
// again for every larger count of the ramp and runs the preparation with it,
// and what the projection charges is that many setups rather than one. The
// figure is under [harness.SetupAllowance] because the allowance is what one
// preparation of an ordinary cell is charged once and these are charged the
// ramp's: the preparation builds a store at the smaller of the two keyspaces
// and populates the byte stores in batches, which is the whole reason the cell
// runs at that keyspace. It is a statement about the cells rather than a bound
// on them, and the runner checks it against what the guard reported over this
// suite's own rows.
const statsSetup = 60 * time.Millisecond

func registerStats() {
	register(Suite{
		Name: "stats",
		Description: "read throughput on " + strconv.Itoa(harness.MaxProcs) +
			" processors per statistics mode, the sampled mode at both ends of its range, per memory engine and per generic store, with the hit ratio the store claims beside the one the cell saw",
		Package:   cellsPkg,
		Match:     "^BenchmarkStatsModes$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     statsColumns() * statsHitRates * (statsEngines() + statsGenericStores),
		// The shape the last round left undeclared. These cells run under
		// RunParallel and so count their iterations with b.N, which means the
		// framework calls each of them again for every larger count of the
		// ramp and runs the preparation with it, so what an execution costs is
		// [harness.RampRuns] setups and a loop. The registration said so and
		// declared nothing, because the campaign was against the owner's
		// ceiling and the shape would have put it over; the owner's answer was
		// to make room, so the shape is declared here and the room came from
		// the suites this file's own registration could give it up from. What
		// this suite would give up if it had to is beside [statsHitRates].
		Shapes: []Shape{{
			Cells:  statsColumns() * statsHitRates * (statsEngines() + statsGenericStores),
			Setups: harness.RampRuns,
			Setup:  statsSetup,
		}},
		Criteria: []int{
			11,
		},
		// The throughput half of the statistics mode's criterion is computed from these
		// cells, and B-MEM-04 is the identifier the design gives that
		// measurement. The accuracy half is a soak this suite does not run;
		// the file comment says where it belongs and that it has not run.
		Provides: []string{"B-MEM-04"},
	})
}
