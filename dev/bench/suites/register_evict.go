package suites

import (
	"strconv"
	"strings"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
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
