package suites

import (
	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"strconv"
	"time"
)

// This file registers the Balanced side's sweeps and tails: the shard count
// sweep that is B-BAL-09 (criterion 24), the contention and tail cells
// the balanced engine selection's criterion gives extra weight to (criterion 25), the growth
// cell that stands where the resize sweep of criterion 12a will go, and
// the ordered scan pair that stands where B-BAL-10 is specified (decision
// point 42). Every package-level identifier here begins with "balsweep", the
// group key of the cells these suites run, and
// TestBalsweepSuitesStateTheirCellCounts in the cells package holds each
// registration to the cells its match selects.
//
// The engines are the Balanced candidates: every map-class engine that is a
// store of the memory package and that the package serves through its
// balanced front end, which is every kind without a snapshot. The count is
// read from the engines package through the same questions the cells ask, so
// that a candidate registered there is counted here without anybody editing
// this file. The kinds the read-mostly front end serves are ranked on the
// Balanced ratios by the bal suite and swept on their own criteria by
// the rm suites; their write tail at ten reads per write, their behaviour
// under a pinned shard, a Zipf key set or a hot key and their growth under
// load are not measured by these suites, and a record that needs them needs
// cells that run the same shapes over that front end. The two raw baselines
// from outside the library take no configuration and have no row here
// either, so the decision's comparison against sync.Map is the bal suite's and not
// these.
//
// What reaches which table is asked of the engines package and not assumed,
// through the three flags [engines.Factory] declares. One candidate, the
// sync.Map table, accepts the shard count and the expected size and does
// nothing with either, which [engines.Factory.IgnoresShards] and
// [engines.Factory.IgnoresExpectedEntries] declare; the first check of these
// suites found it swept over both, eight rows of one state under eight names
// in the shard sweep and two under two in the growth cell. Another, the
// cache-line table, honours the shard count for its expiry sweeper alone up
// to a bound, which [engines.Factory.ShardsPartitionOnlyTheSweeper] and
// [engines.Factory.ShardsReachTheWritesAbove] declare together: the table
// sizes its accounting stripes as the larger of the count and a floor of its
// own, and every write locks its bucket through the stripe its hash selects
// and counts into that stripe, so the counts up to the floor build one table
// and each count above it a table of its own. The second check found it
// swept over eight counts, every row the same table, and the fourth found it
// run once, at the default, on the strength of a flag that is right up to
// the floor and wrong above it. The first engine has one row in the shard
// sweep and one in the growth cell, each named for what became of the
// field; the second has one row at the default count, named as the
// sweeper's, and a row at each count of the sweep above the floor, named
// with the count and the stripe count it sized; every other row of either
// that sets no deadline is at the default count and names the shard count
// as dropped or as the sweeper's rather than as a number; and the TTL churn
// row of the second names the count, because the sweeper that count
// partitions is at work inside that row's loop, and that row is at the
// default count alone, so what the count decides for the sweeper, the one
// thing it reaches on that table at every count, is swept by no row here:
// a reader of B-BAL-09 on that candidate has the count's effect on its
// accounting stripes above the floor and nothing on its sweeper's
// partition. Neither has a row in the
// one-shard cell, because the adversarial case cannot be constructed on
// either from outside at any count: a hasher that pins the bits a shard is
// chosen from clears the top bits of the hash, the stripe is chosen from the
// low ones, so the pinning pins nothing that either table's reads or writes
// meet, and the in-cell check, which holds the hasher, cannot hold the
// table. The counts below read the same flags and the bound, so a candidate
// that gains or loses a property moves here without anybody editing this
// file.
//
// Every parallel cell runs on [harness.MaxProcs] processors, pinned the way
// the statistics cell pins them, names the goroutines it runs, and gives
// each goroutine a stream, a writer and two latency rings of its own, all
// built in the setup and taken by slot so that the timed region allocates
// nothing per goroutine, which the third check found it did; the growth cell
// runs one writer and the rest of the cap as readers, and the TTL churn row
// runs one goroutine fewer than the cap, for the reason its paragraph below
// gives. Every parallel row and the tombstone row name the size their store
// was built for beside the shard count, as the growth cell always has,
// because the delete row's store is built for the populated keys and its
// pool where its siblings' are built for the keys alone, and the third check
// found that difference in no name. The design writes the shard
// sweep as powers of two and
// again as the processor count times a factor of one, four, eight, sixteen or
// thirty-two, and at the cap every count of the second list is a count of
// the first, so the sweep is one list of eight and the five counts that are
// the cap times a factor carry the factor in their names; a reader on a
// machine with a different count reads the sweep by the factor, and the
// cells package holds both readings to the one list.
//
// Criterion 12a compares resize strategies. The four strategies exist
// behind a type in memory/internal/swisslock, and no field of the memory
// package's configuration reaches them: the package builds that table at the
// zero strategy, and the development module cannot import an internal package
// of the memory package to build it otherwise. The growth cell therefore
// cannot select a strategy and supplies no benchmark ID for that comparison.
// What it measures is what a resize costs the operations that meet it
// under the growth each engine ships with, on a store built for the keys it
// receives and on one built for a sixteenth of them; the first row is the
// fourth strategy, sizing once from an expected capacity, on every engine
// that can be presized, and when the memory package exposes the strategy the
// cell gains the axis and these rows are its first two points. Until then the
// sweep of 12a is not built, and the record should say so rather than cite
// this suite.
//
// What the three tail suites measure, and what they do not. The tails are
// from a sample of the operations, one write and one read of every period of
// the ratio on every goroutine, pooled across the goroutines, and each row
// reports how many samples its percentiles were taken over, how many
// operations one of those samples stands for, and the percentiles themselves
// only over a floor of samples the cells file names, failing when the run
// that ends its ramp has fewer: the third check found a row whose first run
// cost more than its loop's goal end its ramp at one iteration and report a
// percentile over one sample, with nothing to refuse it. The first campaign
// found six rows of the fresh-key family failing that floor on the sync.Map
// candidate, each of them on its write tail, which a density of one write in
// four left under the floor while the read tail stood above it. The cells
// file's constants now carry the reasoning for each density, and its test
// holds both densities, the ratio, the floor and the loop each suite here
// registers to one another through the cells that read them, so that a run
// which ends a ramp inside its loop reaches the floor on both tails or the
// package fails before a campaign starts; the loop below is longer than the
// first campaign's for that reason. Timing an operation puts a pair of clock
// reads around it, which one write and one read of every period of every row
// here carry. A run longer than a tail's buffer no longer narrows that tail
// to the operations the buffer ends on, which is what the first campaign's
// tombstone, growth and ordered rows reported and what a row's sample count
// did not say: a tail now drops every second sample it holds and doubles the
// operations one sample stands for, and reports that number beside the count,
// so a percentile covers the whole of a run however long the run is and the
// row says how coarsely. Goroutines fill their buffers at their own pace, so
// the tails of one row can end a run at different numbers; the pool takes
// every tail at the coarsest of them, which costs the finer tails half of
// what they hold and is what leaves a goroutine weighted in the percentiles
// by the work it did rather than by which side of a buffer's filling it
// ended on, and leaves the number the row reports true of every sample its
// percentiles were taken over. Rows recorded before this round carry no such
// number and no tool refuses to set one of those beside one of these, which
// is a gap in the record and not in the apparatus. The write classes are
// split by what they do to the store's size. The overwrite and the churn
// leave the store the size it was populated at, the churn through a ring and
// a window per goroutine that its row names, so that every insert is of a
// key the store does not hold and every delete of one it does; the churn
// runs in the tail suite at the campaign's loop, and the overwrite is the
// shard sweep's row at the default count on every candidate, which is the
// uniform overwrite at that count with the same tail beside the mean, so
// the shard suite lists the range below as the tail suites do. The tail
// suite ran that row a second time under a second name through its fourth
// round, and the fifth cut the copy to pay for the sweep's rows above the
// stripe floor. The insert, the delete and the
// TTL churn each put a key in or take one out on every write, so each write
// consumes a key of a finite supply and none can be repeated, and no store
// of a fixed size can carry them for a loop: the second draft turned a
// private range over inside the timed region, so that the store did two
// writes for every ten reads while the name said one, and the private
// ranges, populated up front, made the store larger than the key count its
// name stated. Those three now draw every write from a pool of fresh keys
// that no goroutine ever turns, sized to outlast the loop and named in the
// row, and their store is the populated keys plus what the pool put in or
// took out, which the row reports. The insert and the delete are a suite of
// their own at a loop of [balsweepFreshBenchTime], because a pool for the
// campaign's loop would be more keys than the delete row's setup can build
// and populate inside its budget. Their cells file says how the pool is
// sized and checked, from the framework's iteration count before the loop,
// on every claim inside it and over the loop's own counts after it.
//
// What the fresh-key rows rest on that the campaign has not measured. Two
// figures size these rows and nobody measured either: a floor on what one
// operation costs in wall time across the goroutines, which sizes the pool,
// and a ceiling on what one operation costs the goroutine that makes it,
// which is what sizes the loop. The cells file names both and holds the pair
// to the one cost they are the two ends of, and that is the whole of what any
// test can say about them.
//
// The floor is set below what a period of the ratio costs through the front
// end on goroutines that never wait on one another, and the reads, ten in
// eleven, are of a hot set that fits a cache on a table whose read is plain
// loads, so a faster machine than the one these suites were checked on could
// beat it. Nothing but the pool's size rests on it. Whether the pool
// outlasted the loop is asserted by the row from its counts, before the loop
// from the framework's iteration count and after it from the writes it made
// and the keys it reserved, and a machine that beats the floor fails the
// insert, the delete and the TTL churn rows by name, the failure naming the
// floor and the pool. The remedy is to lower the floor, which enlarges the
// pool by the same factor, and to re-time the delete row's setup, which
// populates the whole pool and is the setup the loop is sized against.
//
// The ceiling is the assumption the fourth round added, and it is what the
// loop below has to be long enough at for both tails to reach their floor of
// samples. A machine slower than the one these suites were checked on can
// cost more for an operation than the ceiling allows, and the rows that fail
// then are the rows the first campaign failed, under the same name and with
// the same message. The cells package holds every registered loop to the
// ceiling, but that check is arithmetic among constants and the ceiling and
// this loop were set in one change, so the room between the two is a property
// of the pair and says nothing about any candidate; no test there can fail
// because the ceiling is optimistic, and the row's own check on a run is the
// only thing that catches it. The remedy is to lengthen the loop, which is
// the one lever these rows have left now that a write of every period is
// timed and the density cannot be raised further. How far the loop can go is
// bounded by the delete row's setup, which the cells package times on every
// candidate against the guard and logs, so what is left of that bound is read
// from a run of those tests and not from this paragraph.
//
// A record reading a pass of these suites reads the floor and the ceiling as
// assumptions the suites held to, and a failure of these rows as one of the
// two falling rather than as the store.
// The TTL churn row is a suite of its own again, at a loop of
// [balsweepTTLBenchTime]. It writes a deadline on every fresh key, short
// against its loop, under a sweeper passing at a named interval, on the
// store's default reclamation strategy, and it runs one goroutine fewer than
// the cap so that the sweeper and the store's coarse clock, which are two
// tickers on goroutines of the store's own, have a processor to fire on:
// with a goroutine of the row's on every processor a ticker fires only when
// the runtime preempts one, at the runtime's interval rather than the row's,
// and whether the loop reclaimed anything is then the scheduler's doing and
// not the store's, which is what the third check found and what the row's
// store-alone test failed on now and then. The row checks from the inside
// that reclamation happened once its loop has run for a window the cells
// file computes from the deadline, the clock's resolution, the sweep
// interval and an allowance for each ticker's lateness, and its loop is
// registered at more than twice that window, so that the check arms on the
// run that ends the ramp and the churn runs for most of the loop; what the
// strategies of criterion 14 do to that tail is the sweeper suite's
// question and not this row's. The tombstone row is one
// goroutine, because what it measures is the table and not the lock, and it
// reports the residue the churn left as the churned store's live heap less
// that of a control holding the same live entries and nothing else, each
// isolated by closing and dropping the store under forced collections, the
// control built on the churned store's own hasher so that the seed is not in
// the difference, and the cell's references to the populated keys held alike
// through both stores' readings so that neither store is charged for what
// the cell holds too, with the store's own index bytes against the control's
// and its marker count beside it, which only some engines count. The first
// draft reported heap growth across the loop, which is the collector's
// housekeeping and not the store's; the second isolated the stores and
// charged the control alone for the populated keys, because the cell held
// the keys through one store's readings and not the other's, and the cells
// package now holds the reading to a test that fails on both.
//
// What the tail suites compute of the design's list, and what they
// do not. The design numbers the Balanced measurements B-BAL-01 to 08
// as one range over a list it does not number, and its table pins only the
// fifth to the resize strategy; no reading of the list in order puts the
// resize fifth, so the remaining numbers cannot be attributed to the list's
// items by position, and the registry's rule for such a range applies: the
// suites the criterion is computed from list it whole, less the pinned
// identifier. Of the list's items, these cells compute the same-shard
// contention, the single hot key, the write tail by write type with the TTL
// churn, the overwrite of it read from the shard sweep's row at the default
// count, the tombstone saturation and the allocations. Of the mixes the list
// opens with, ten to one and one to one over uniform, Zipf and a single hot
// key at one, eight, sixteen and thirty-two goroutines and at two and eight
// goroutines per processor, the ten-to-one row over each of the three
// distributions at sixteen goroutines on sixteen processors is here, the
// Zipf row having been added in the second round in place of rows the
// sync.Map fixes freed, and the rest is not: the uniform mixes at both ratios
// on one goroutine are the bal suite's, the uniform mix at the cap is the
// parallel suite's, and the one-to-one mixes over Zipf and a hot key, every
// mix at eight goroutines, and every oversubscribed mix, which is the
// thirty-two-goroutine mix and the two and eight goroutines per processor,
// run nowhere in the campaign. The design's counts are goroutines and
// the campaign's cap is on processors, so thirty-two goroutines on sixteen
// processors is inside the cap and is the twofold oversubscription; it runs
// nowhere for want of a cell that oversubscribes, not because the cap
// forbids it, and the second round's note here said otherwise. The criterion
// itself is the geometric mean over the ten-to-one cells with the extra
// weight on terms these cells compute, so the mixes that run nowhere are
// outside it, and the range is listed whole under the registry's rule for a
// range the design never numbers item by item rather than narrowed
// by numbers the design does not attach. A record that weights the
// terms these cells compute cites these suites; one that needs the mixes
// this campaign does not run has nothing to cite, and should say so.
//
// What these suites compute of the criterion's other half, and what they do
// not. the balanced engine selection's criterion has two halves: the weighted mean the paragraph
// above says how these suites compute, and a standing the result must reach,
// on par with the strongest maintained competitor on these same terms and
// ahead of sync.Map by the multiple the decision names. The sync.Map standing is
// the bal suite's, as the second paragraph of this file says, because the
// bare sync.Map from outside the library takes no configuration and has no
// row here. The competitor standing is nobody's yet: no maintained
// competitor from outside the library is registered in the engines package,
// because the competitor adapters arrive with the campaigns checkpoint, so
// no suite of this file and no suite elsewhere runs one in these shapes.
// Until an adapter is registered and these families run it under the same
// names, the parity half of the criterion cannot be computed from these
// suites or from any other, and a record computing the criterion has to say
// that it computed the mean and the sync.Map standing and not the parity.
//
// What the ordered pair is, and what it is not. The design's
// alternative for the Balanced side of criterion 15 is a maintained
// secondary ordered index on a Balanced table, and B-BAL-10 is its
// measurement; no such index is built, so B-BAL-10 as specified cannot be
// computed. What runs is the one table that honours the ordered scan option,
// the arena kind, through the balanced front end, which is the only ordered
// option a caller of that side can get today, and every one of its names
// says which front end so that a row here is never read as a row there. It
// takes the three measures the ReadMostly side takes, in the same shapes and
// at the same scan limit: the write tail on an overwrite and on a churn, each
// held to the write class the store filed it under; the bytes an entry costs
// from the runtime with the store's claims beside it; and the first keys at
// or above a random start, through the store's bounded scan with the order
// on and through a full walk the caller sorts with it off, which is the only
// route to an ordered range a store without the order offers. The suite
// lists the identifier because a record deciding what the Balanced side's
// default should be has these cells and no others to compute it from, and
// such a record must say that what it measured is the arena table through
// this front end and not the index the design names.

// balsweepFreshBenchTime is the loop the insert and delete rows run for, and
// the loop their pool is sized to outlast; the cells read it back from this
// registration so that the two cannot be changed apart.
//
// It is bounded from both sides and sits between them. From below, a run that
// ends its ramp inside the loop has to make the operations both of its tails
// need before either can report a percentile, which is what the cells file's
// ceiling on what an operation costs turns into a loop and what its test
// holds this number to; the first campaign registered a shorter loop, and its
// fresh-key rows on the sync.Map candidate are the rows that ended a ramp
// without the samples their write tail needed. From above, the pool grows
// with the loop and the setup that builds and populates it is repeated by the
// iteration ramp, so a pool for the campaign's loop would be more keys than
// the delete row's setup, which populates the whole pool, can populate inside
// its budget; at this loop the pool is a few hundred thousand keys, which the
// setup guard holds to the budget on every candidate, and the shapes below
// charge those setups what the population of that pool costs rather than the
// allowance an ordinary cell is charged. Each row reports how many samples
// its tails were taken over and how many operations one sample stands for.
const balsweepFreshBenchTime = 7 * time.Millisecond

// balsweepTTLBenchTime is the loop the TTL churn row runs for, and the loop
// its pool is sized to outlast. It is longer than the insert and delete
// rows' because the row requires reclamation within a window the cells file
// computes from the deadline, the clock's resolution, the sweep interval and
// an allowance for each of the store's two tickers, and the loop has to
// cover that window with room for the churn to run after it; at this loop
// the window is under half of it, which the cells package holds. It can be
// longer than theirs because this row's setup renders its pool and populates
// none of it, and the loop the two share is sized against the delete row's
// setup, which populates the whole pool. The pool is still a fraction of the
// campaign's loop's for the reason the shorter loop gives.
const balsweepTTLBenchTime = 20 * time.Millisecond

// balsweepFreshDeleteSetup is what the projection charges one setup of one
// delete row of the fresh-key suite.
//
// That setup renders the pool and then populates every key of it, because the
// row deletes keys that have to be there to delete, where its insert sibling
// renders the same pool and populates the keys alone. The population is what
// carries it past the allowance an ordinary cell is charged, so the suite
// states this instead; it is inside what the guard allows one setup, and the
// guard reports what each setup actually cost beside the row's metrics.
const balsweepFreshDeleteSetup = 250 * time.Millisecond

// balsweepParallelSetup is what the projection charges one setup of a cell of
// this file that fans out with the framework's parallel loop.
//
// Such a cell counts its iterations with b.N, so the framework calls it again
// for every larger count of the ramp and runs its preparation with it, and
// what the projection charges is that many setups rather than one. The figure
// is smaller than [harness.SetupAllowance] because the allowance is what one
// preparation of an ordinary cell is charged once, and these are charged for
// every run of the ramp: the preparation is a store built at this file's key
// count, which is a tenth of the count the ratio sweeps populate, and charging
// the whole allowance six times would refuse these suites a cost their cells
// do not have. It is a statement about the cells and the runner checks it,
// comparing what the guard reported over the suite's rows with what the
// registration charged, so a preparation that grows past this says so in the
// suite's own results.
const balsweepParallelSetup = 40 * time.Millisecond

// The sweep sizes of the balsweep families, each the length of a list in the
// cells package: the shard counts the sweep runs, which are the doublings
// from the smallest to the largest; the skewed distributions the contention
// family runs every candidate under, which are Zipf and the single hot key;
// the write classes the tail cell runs, which is the churn alone since the
// fifth round, the overwrite being the shard sweep's row at the default
// count; the write classes the fresh-key cell runs, which are the insert and
// the delete; the two sizes the growth cell builds a store for; and the
// write classes the ordered pair times, its footprint and scan measures, and
// its two settings. The TTL churn family is one row per candidate and needs
// no size here.
const (
	balsweepMinShardCount       = 8
	balsweepMaxShardCount       = 1024
	balsweepShardCounts         = 8
	balsweepSkewedDists         = 2
	balsweepWriteTypes          = 1
	balsweepFreshWrites         = 2
	balsweepGrowthSizings       = 2
	balsweepOrderedWrites       = 2
	balsweepOrderedOtherMeasure = 2
	balsweepOrderedOptions      = 2
)

// balsweepCandidates returns the Balanced candidates as the engines package
// registers them: every map-class engine that is a store of the memory
// package and offers no snapshot, which is every kind the package serves
// through its balanced front end.
func balsweepCandidates() []engines.Factory {
	var out []engines.Factory
	for _, f := range engines.OfClass(engines.ClassMap) {
		if f.Snapshots {
			continue
		}
		if _, err := harness.ExpiryEngineOf(f.Name); err != nil {
			continue
		}
		out = append(out, f)
	}
	return out
}

// balsweepEngines is how many Balanced candidates the sweeps run per
// configuration.
func balsweepEngines() int { return len(balsweepCandidates()) }

// balsweepShardUnreachedEngines is how many candidates the shard count does
// not reach at the default count for what a cell without a deadline
// measures: those whose table drops it and those whose table hands it to
// their sweeper alone up to a bound the default is at or below, asked
// through all three flags the way the cells ask. Each has one row in the
// shard sweep at the default, no row in the one-shard cell, and the count
// named as dropped or as the sweeper's everywhere it sets no deadline at the
// default; the second kind has the further sweep rows
// [balsweepStripeSweepRows] counts.
func balsweepShardUnreachedEngines() int {
	n := 0
	for _, f := range balsweepCandidates() {
		if f.IgnoresShards || f.IgnoresExpectedEntries || f.ShardsPartitionOnlyTheSweeper {
			n++
		}
	}
	return n
}

// balsweepShardCountsAbove is how many counts of the shard sweep are above a
// bound: the doublings from the smallest count to the largest, which is the
// list the cells package sweeps, held to the size above by the count test.
func balsweepShardCountsAbove(bound int) int {
	n := 0
	for c := balsweepMinShardCount; c <= balsweepMaxShardCount; c *= 2 {
		if c > bound {
			n++
		}
	}
	return n
}

// balsweepStripeSweepRows is how many rows the shard sweep runs above the
// default on the candidates whose table hands the count to its sweeper alone
// up to a bound and sizes its accounting stripes from it above: one at each
// count of the sweep above that candidate's bound, each named with the
// count and the stripes it sized.
func balsweepStripeSweepRows() int {
	n := 0
	for _, f := range balsweepCandidates() {
		if f.ShardsPartitionOnlyTheSweeper {
			n += balsweepShardCountsAbove(f.ShardsReachTheWritesAbove)
		}
	}
	return n
}

// balsweepExpectedIgnoringEngines is how many candidates' tables accept the
// expected size and drop it, each of which has one row in the growth cell.
func balsweepExpectedIgnoringEngines() int {
	n := 0
	for _, f := range balsweepCandidates() {
		if f.IgnoresExpectedEntries {
			n++
		}
	}
	return n
}

func registerBalsweep() {
	register(Suite{
		Name: "balshards",
		Description: "the shard count on the Balanced side: every candidate the count reaches at each power of two from " +
			"eight to a thousand and twenty-four, the multiples of " + strconv.Itoa(harness.MaxProcs) + " processors labelled " +
			"with their factor, at ten reads per write on " + strconv.Itoa(harness.MaxProcs) + " processors, with the write tail; " +
			"a candidate whose table drops the count runs once, named so, and one whose table hands it to its sweeper alone " +
			"up to a bound runs once at the default, named so, and at each count above the bound, named with the stripes " +
			"the count sized; the row at the default count is the overwrite of the write tail by class",
		Package:   cellsPkg,
		Match:     "^BenchmarkBalsweepShards$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		// Every count over the candidates the count reaches at the default,
		// one row at the default for each candidate it does not reach there,
		// and a row at each count above its bound for the candidate the count
		// reaches above a bound alone.
		Cells: (balsweepEngines()-balsweepShardUnreachedEngines())*balsweepShardCounts + balsweepShardUnreachedEngines() +
			balsweepStripeSweepRows(),
		// Every cell here fans out with the framework's parallel loop and so
		// counts its iterations with b.N, which means the framework calls each
		// of them again for every larger count of the ramp and runs the
		// preparation with it. The suite said nothing about that for two
		// rounds and was charged one setup where its executions run the ramp's,
		// which is the same omission the fresh-key and TTL suites of this file
		// owned above; [balsweepParallelSetup] is what one of those setups is
		// charged and why it is not the ordinary allowance.
		Shapes: []Shape{{
			Cells: (balsweepEngines()-balsweepShardUnreachedEngines())*balsweepShardCounts + balsweepShardUnreachedEngines() +
				balsweepStripeSweepRows(),
			Setups: harness.RampRuns,
			Setup:  balsweepParallelSetup,
		}},
		Criteria: []int{
			24,
		},
		// The design pins B-BAL-09 to the shard count sweep, and this is
		// that sweep: the balanced engine selection calibrates the count from it, so the count is
		// computed from these cells and nothing else. The two parameterisations
		// are one list at the cap, as the file comment says. The range is
		// listed as well, for the reason the tail suite gives, because the row
		// at the default count on every candidate is the overwrite of the write
		// tail by write type, which is one of the terms the balanced engine selection's criterion
		// gives extra weight to, and since the fifth round no other suite runs
		// it.
		Provides: []string{
			"B-BAL-01", "B-BAL-02", "B-BAL-03", "B-BAL-04",
			"B-BAL-06", "B-BAL-07", "B-BAL-08", "B-BAL-09",
		},
	})
	register(Suite{
		Name: "baltail",
		Description: "the Balanced side's tails: every key in one shard, a Zipf key set and every operation on one key, " +
			"the write p99 and p99.9 of a churn through a window, and tombstone saturation, per candidate; " +
			"the overwrite's tail is the shard suite's row at the default count",
		Package:   cellsPkg,
		Match:     "^BenchmarkBalsweep(Contention|WriteTail|Tombstones)$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		// The one-shard row for every candidate whose reads and writes meet
		// the shard the configured hasher chooses at the default count, which
		// leaves out those the count does not reach there; the Zipf and hot
		// key rows for every candidate; the tail cell at its one write class
		// over every candidate; and the tombstone cell over every candidate.
		Cells: (balsweepEngines() - balsweepShardUnreachedEngines()) +
			balsweepSkewedDists*balsweepEngines() +
			balsweepWriteTypes*balsweepEngines() + balsweepEngines(),
		// The contention rows and the write-tail rows fan out with the
		// framework's parallel loop and count their iterations with b.N, so an
		// execution of one of them runs the ramp's setups; the tombstone rows
		// count theirs with b.Loop and run one, which is what the cells the
		// shape does not name are charged. The suite carried neither statement
		// until this round and both halves were charged the single setup the
		// default model charges.
		Shapes: []Shape{{
			Cells: (balsweepEngines() - balsweepShardUnreachedEngines()) +
				balsweepSkewedDists*balsweepEngines() +
				balsweepWriteTypes*balsweepEngines(),
			Setups: harness.RampRuns,
			Setup:  balsweepParallelSetup,
		}},
		Criteria: []int{
			25,
		},
		// the balanced engine selection computes the Balanced score as the geometric mean over the
		// 10:1 cells with extra weight on same-shard contention, a single hot
		// key, write tail latency by write type and TTL churn. The mean is
		// computed from the bal suite and the weighted terms from these cells,
		// the fresh-key suite's, the TTL churn suite's and, for the overwrite's
		// tail, the shard suite's row at the default count, so the criterion is
		// computed from all five. Resizing, shard counts and ordered scans
		// require separate workloads.
		Provides: []string{
			"B-BAL-01", "B-BAL-02", "B-BAL-03", "B-BAL-04",
			"B-BAL-06", "B-BAL-07", "B-BAL-08",
		},
	})
	register(Suite{
		Name: "balfresh",
		Description: "the Balanced side's write tails on the classes that put a key in or take one out and set no deadline: " +
			"an insert and a delete, each from a named pool of fresh keys the loop never laps, at ten reads per write on " +
			strconv.Itoa(harness.MaxProcs) + " processors, per candidate; a loop of " + balsweepFreshBenchTime.String() +
			" because the pool is sized to it, as register_balsweep.go says",
		Package:   cellsPkg,
		Match:     "^BenchmarkBalsweepFreshTail$",
		BenchTime: balsweepFreshBenchTime,
		Count:     harness.Count,
		// Each of its write classes over every candidate.
		Cells: balsweepFreshWrites * balsweepEngines(),
		// These cells count their iterations with b.N through RunParallel, so
		// the framework calls each of them again for every larger count and
		// the setup runs again with it, and the loop they register is a
		// fraction of the budget's bench time, so what an execution costs is
		// the ramp's setups and very little else. Until this round the suite
		// said nothing and was charged the one setup the default model
		// charges a cell whose loop is the bound on it, which these cells'
		// loop is not; the TTL churn row below states the same shape for the
		// same reason. The delete rows are charged more than the allowance
		// because their setup populates the whole pool as well as rendering
		// it, which the insert rows' setup does not, and no charge here may
		// exceed what the guard allows one setup.
		Shapes: []Shape{
			{Cells: balsweepEngines(), Setups: harness.RampRuns, Setup: balsweepFreshDeleteSetup},
			{Cells: balsweepEngines(), Setups: harness.RampRuns},
		},
		Criteria: []int{
			25,
		},
		// The write tail by write type is one of the four terms the balanced engine selection's
		// criterion gives extra weight to, and these cells are where the
		// insert and the delete are computed, so the criterion is computed
		// from this suite as well as the tail suite and the TTL churn suite,
		// and the range is listed whole for the reason the tail suite gives.
		Provides: []string{
			"B-BAL-01", "B-BAL-02", "B-BAL-03", "B-BAL-04",
			"B-BAL-06", "B-BAL-07", "B-BAL-08",
		},
	})
	register(Suite{
		Name: "balttl",
		Description: "the Balanced side's TTL churn: a deadline on every fresh key from a named pool the loop never laps, " +
			"under a sweeper passing at the named interval, at ten reads per write on " + strconv.Itoa(harness.MaxProcs-1) +
			" goroutines with the last of " + strconv.Itoa(harness.MaxProcs) + " processors left to the sweeper, per candidate; " +
			"a loop of " + balsweepTTLBenchTime.String() + " so that the reclamation the row requires falls inside it, " +
			"as register_balsweep.go says",
		Package:   cellsPkg,
		Match:     "^BenchmarkBalsweepTTLChurn$",
		BenchTime: balsweepTTLBenchTime,
		Count:     harness.Count,
		// One row per candidate.
		Cells: balsweepEngines(),
		// This suite registers a loop of its own and not the budget's bench
		// time, so what the projection charges an execution of it is the setup
		// allowance and very little else. The setup renders a pool of several
		// hundred thousand keys, and the framework runs it again for every
		// larger count because this cell counts its iterations with b.N
		// through RunParallel, so the allowance is charged once where the ramp
		// pays it over and over. The fresh-key suite registers a loop of its
		// own for its own reason and states the same shape above; the parallel
		// suites of this file that run the loop the budget sets carry the same
		// ramp under a loop that is the bound on an execution, and these two
		// are the ones whose loop leaves the setups with nothing beside
		// them.
		Shapes: []Shape{{
			Cells:  balsweepEngines(),
			Setups: harness.RampRuns,
		}},
		Criteria: []int{
			25,
		},
		// The TTL churn is one of the four terms the balanced engine selection's criterion gives
		// extra weight to, and this suite is where it is computed, so the
		// criterion is computed from this suite as well as the tail suite and
		// the fresh-key suite, and the range is listed whole for the reason
		// the tail suite gives.
		Provides: []string{
			"B-BAL-01", "B-BAL-02", "B-BAL-03", "B-BAL-04",
			"B-BAL-06", "B-BAL-07", "B-BAL-08",
		},
	})
	register(Suite{
		Name: "balresize",
		Description: "growth under load: a fresh store per cycle filled while " + strconv.Itoa(harness.MaxProcs-1) +
			" readers read it, built for the keys it receives and for a sixteenth of them, per candidate, once on the " +
			"candidate whose table cannot be presized; the resize strategy of criterion 12a is not selectable " +
			"and is not swept, as register_balsweep.go says",
		Package:   cellsPkg,
		Match:     "^BenchmarkBalsweepGrowth$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		// Both sizings over the candidates that can be presized, and one row
		// for each candidate whose table drops the expected size.
		Cells: balsweepGrowthSizings*(balsweepEngines()-balsweepExpectedIgnoringEngines()) + balsweepExpectedIgnoringEngines(),
		Criteria: []int{
			12,
		},
		// Only the default resize strategy is selectable through the public
		// configuration. Growth under that strategy cannot compare alternatives.
	})
	register(Suite{
		Name: "balscan",
		Description: "the ordered scan on the Balanced side, which is the arena kind through the balanced front end and " +
			"not the ordered index the design names, with the order off and on, on the write tail by class, " +
			"the bytes per entry and the bounded range scan against the caller's sort",
		Package:   cellsPkg,
		Match:     "^BenchmarkBalsweepOrdered$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     (balsweepOrderedWrites + balsweepOrderedOtherMeasure) * balsweepOrderedOptions,
		Criteria: []int{
			15,
		},
		// The design pins B-BAL-10 to the ordered scan on this side,
		// and these are the only cells a record deciding that side has; the
		// file comment says why they are not the measurement as specified,
		// and a record citing this identifier has to say so too. The
		// ReadMostly side's are the rmordered suite's, and criterion 15
		// reads the two against each other.
		Provides: []string{"B-BAL-10"},
	})
}

// This file registers the three calibration suites of the read-mostly side:
// shard sizing, the control-byte probe and ordered scan, which the
// design pins to B-RM-09, B-RM-10 and B-RM-11 and the registry file
// says are each a suite of their own. Their cells are in the cells package's
// rmsweep file, and TestRMSweepSuitesStateTheirCellCounts there holds each
// registration to the cells its families build and to no cell of another
// family.
//
// Shard sizing is the design's grid, five occupancies by seven shard
// counts, on the two directory kinds, which are the two the occupancy
// reaches; every other kind refuses the field, and a test in the cells file
// holds that from the outside. It is three families rather than one because
// the record's rule wants a write tail and a read median per configuration,
// and the write tail is two tails and not one. The overwrite family times
// each write on its own and reports the tail of an overwrite on a stable key
// set, and asserts that no directory widened while the timer ran, so the
// tail it reports is the steady state's and by construction leaves out the
// widening. The widening family is the tail that contains it: a plan of
// fresh inserts, half as many again as the store holds, that carries every
// shard across exactly one widening, timed write by write, with the store
// rebuilt outside the timer between plans so that every plan crosses the
// same widening from the same built store, and the widening count asserted
// from the store's own counter rather than assumed; the cells file says how
// the plan is sized and why it runs only where a shard holds enough for its
// count to be certain, is within one doubling of a widening, and copies no
// more through its inserts' segment clones than one execution of a cell may
// hold, which cuts the top of the occupancy list on one shard. The read
// family reports a read alone, whose mean is what the record takes as its
// median, in the way the hash encoding takes the median across the suite's samples of
// each cell's mean. All three report the store's own index bytes, which is
// the directory alone on the map-segment kind and the directory plus the
// segments' control groups on the swiss-segment kind, and the cells file
// says why the map row's figure is the directory both kinds were built with.
//
// The sweep runs at twenty thousand keys, which is what the setup budget
// affords, and at that count the occupancy is inert in part of the grid: a
// shard presized for fewer entries than one segment's worth is built with
// one segment sized for what it expects, whatever the occupancy, so every
// occupancy at or above the shard's expected count builds the same store.
// The overwrite and read families run those configurations as one row per
// kind and shard count, named for the range of occupancies it stands for,
// rather than as one state under several names, and a test in the cells file
// holds each range to the store's own index accounting. The widening family
// names every row for one occupancy and none for a range, because what the
// occupancy stops changing at those configurations is the store the shard is
// built as, and not the point at which it widens: the directory widens on
// the insert that takes a shard past its segment count times the occupancy,
// so a one-segment shard built the same way at every occupancy of a range
// still widens at each of them at a different count. The plan carries such a
// shard past the lowest occupancy of its range wherever that occupancy is
// within one doubling of the presize; at the higher occupancies of the range
// the capacity is that occupancy itself, each is at least double the lowest
// in the design's list, and the plan stops short of it at this key
// count, so the range's lowest occupancy is a widening row at the shard
// counts where it is within reach and the rest of the range has none. One
// test in the cells file holds the two families' lists to that shape, and
// another holds every configuration of the grid, run or not, to the room a
// probe of the real store has before it widens, so neither claim is
// repeated from this comment. The widening rows report, beside their tail, the
// percentile their widenings sit at when they are the plan's slowest inserts
// and the latency at that rank, which is how a reader tells which of the
// tail's percentiles can hold one. The lists are still the design's,
// and the top of the design's sweep, a million keys with every shard
// holding thousands of entries, is not run.
//
// The probe suite is the end-to-end half of B-RM-10 and there is no isolated
// half, because memory/internal/swiss has one probe form, the word-at-a-time
// one, and the vector form the design names is not built: no build
// tag selects one and the fuzz target the design names for the two
// forms' equivalence does not exist. The probe itself is unexported inside
// an internal package the development module cannot import, so a cell that
// times it alone belongs beside it in that package. What is registered is a
// read through the whole store on the two kinds whose tables probe with that
// form, at a hit and at a miss and at two key counts, beside each kind's map
// twin, which reads through the runtime's own map probe; on this toolchain
// that probe is a compiler intrinsic vectorised on amd64, which is the
// nearest thing to the other half that exists, and each row names the probe
// it ran through. When the vector form is built its cells are these under a
// build tag, in the way the unsafe suite of criterion 1 is registered,
// and a second registration with the tag lists this identifier beside this
// one. The decision the record can make today, that the vector form stays
// unbuilt and so opt-in by absence, rests on these rows.
//
// Ordered scan is two families on the arena kind, which is the one kind
// that honours the option; every other refuses it, and a test in the cells
// file holds that. The write family times each write and reports the tail,
// one row per write class: the overwrite the option leaves alone, the insert
// it adds a search and a splice to, and the delete it adds a filter to,
// because an insert and a delete take different added paths under the option
// and a ring that held both would report neither's tail; each row checks the
// store's class counters so that it is one class and not a blend, and the
// insert and delete rows keep the store at the size they name with an
// untimed companion write the cells file describes. The walk family is the
// record's scan throughput: a full ordered walk of every key as the
// reference, through the store's merge of its sorted runs with the option on
// and through a caller's full walk and sort with it off, which is what the
// design's first alternative costs; and beside it a limited ordered
// scan from a start, with the option on, named for the start's rank as a
// fraction of the store and for the limit, which is the balanced half's so
// that the two halves read against each other. The third round had no range
// row, on the argument that the front end applies a start as a filter over
// the table's whole walk rather than seeking to it and so the limit changes
// nothing; the front end's visitor does filter, and on an ascending scan it
// also stops once it holds the limit, which its own comment calls the point
// of paying on every write, so a limited scan from a start costs the walk up
// to the start's rank plus the limit and is an operation of its own. Every
// walk row enumerates keys and not values, and under the copying build the
// suite runs, since it names no build tag, the arena engine still copies
// both the key and the value of every entry a walk visits into a string of
// its own, so a row is the walk plus those two copies per entry and the
// version token the front end allocates for every entry it yields, keys or
// values alike; the keys-only enumeration spares the front end's second
// copy of the value alone, and the unsafe build, which no suite of this file
// runs, is where the copies go away and the token does not; the cells
// file's header says the same. The
// on rows also run through two views: the live table, and a snapshot of it
// taken through a consistent enumeration, which the front end serves from
// the table's snapshot; on the arena kind the table's live walk and the
// snapshot's walk hand the same merge the generations each holds, one load
// per shard taken during the walk or before it, so the snapshot row measures
// the snapshot's collection and release beside that merge. The
// design's second alternative claims ordered scans and snapshot
// iteration are free at read time, one claim per view, and the on rows are
// one per claim. The off setting has no snapshot row: with the option off
// both views are one function over the shards' generations with the
// caller's sort on top, and that row is the one that paid for the range row.
// Each walk row also samples the live heap around its population and reports
// the bytes per entry, which the second round had a family of its own for,
// with a read as its timed loop; the cells file says why a read on the option
// is the loop that could go: a lookup is not among the sites the option adds
// to the arena package, which that package counts from its own source with a
// test. Beside the heap sample is the store's own accounting, which sums its
// index and its arena and nothing for the ordered run, and a column that
// reports the run at the arena package's figure of four bytes per entry the
// index names, so that what the store holds under the option is in the table
// rather than in a sentence; a test in the cells file holds that the store's
// figure is the same with the option on and off over one population under
// one hash. The off rows exist so that
// what a store pays with the option off is measured beside the on rows rather
// than assumed; what no row can show is what the store paid before the option
// existed, and the arena package's own source-counting test is what holds
// that.
//
// Every cell runs on one goroutine, so nothing here names harness.MaxProcs.
//
// Every package-level identifier here begins with "rmsweep", the group key
// of the cells these suites run.

// The sweep sizes of the rmsweep families, which
// TestRMSweepSuitesStateTheirCellCounts in the cells package holds this file
// to at the full key count.
//
// The shard-sizing rows are the grid with its inert occupancies collapsed,
// per kind: at one shard and at sixteen every occupancy is a row of its own,
// which is five each; at sixty-four shards the three largest occupancies are
// one row, which is three rows; at a hundred and twenty-eight the four
// largest are one, which is two; and at the three largest shard counts all
// five are one, which is one row each. The widening rows are the
// configurations within one doubling of a widening whose shards hold enough
// entries for the plan's count to be certain and whose plan the cell budget
// holds, per kind: the four smallest occupancies at one shard, where the
// largest is cut by the budget, the four smallest at sixteen, the three
// smallest at sixty-four and the two smallest at a hundred and twenty-eight.
// Both counts are
// literals rather than arithmetic over the cells package because the collapse
// and the reach are facts about the memory package's presize that the cells
// file holds with tests and this package cannot see. The remaining sizes are
// the lengths of lists in the cells file: the directory kinds, the families
// that run the collapsed grid, the engines, key counts and hit rates of the
// probe family, the option's two settings, the three write classes of the
// ordered write family and the two views of the walk family. The walk
// family's rows are the whole walk with the option off through the live view
// alone, the whole walk with it on through both views, and the one range
// row, with it on; the comment above says why the off setting has one view.
const (
	rmsweepShardRows       = 5 + 5 + 3 + 2 + 1 + 1 + 1
	rmsweepWideningRows    = 4 + 4 + 3 + 2
	rmsweepDirectoryKinds  = 2
	rmsweepShardFamilies   = 2
	rmsweepProbeEngines    = 4
	rmsweepProbeKeyCounts  = 2
	rmsweepProbeHitRates   = 2
	rmsweepOrderedOptions  = 2
	rmsweepOrderedWrites   = 3
	rmsweepOrderedViews    = 2
	rmsweepOrderedOffWalks = 1
	rmsweepOrderedOnWalks  = rmsweepOrderedViews
	rmsweepOrderedRanges   = 1
)

func registerRmsweep() {
	register(Suite{
		Name: "rmshards",
		Description: "shard sizing on the two directory kinds: the design's grid of segment occupancy " +
			"by shard count with its inert occupancies collapsed, an overwrite's tail timed write by write, " +
			"an insert plan's tail that crosses exactly one widening per shard with the percentile the " +
			"widenings sit at, and a read alone per configuration, each with the store's own index bytes, " +
			"at the key count the setup budget affords",
		Package:   cellsPkg,
		Match:     "^BenchmarkRMSweepShard(Write|Widening|Read)$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		// The collapsed grid once per family, and the widening rows once,
		// over the two directory kinds.
		Cells: rmsweepDirectoryKinds * (rmsweepShardFamilies*rmsweepShardRows + rmsweepWideningRows),
		Criteria: []int{
			5,
		},
		// The record's rule is the minimiser of write p99 times directory
		// bytes with read p50 within two per cent of the best, and all three
		// are columns of these cells: the tail from the overwrite family and
		// the tail that contains the widening from the widening family, the
		// read from the read family, and the index bytes from any. The
		// design pins the sweep to this identifier and this is the
		// suite that runs it.
		Provides: []string{"B-RM-09"},
	})
	register(Suite{
		Name: "rmprobe",
		Description: "the control-byte probe end to end: a read through the store on the two kinds whose tables " +
			"probe with the swiss package's word-at-a-time form and on their map twins, at a hit and at a miss, " +
			"resident in cache and at the count the budget affords; the vector form is not built and the probe " +
			"alone belongs beside it in the swiss package, as register_rmsweep.go says",
		Package:   cellsPkg,
		Match:     "^BenchmarkRMSweepProbe$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		// Every probe engine at each key count and each hit rate.
		Cells: rmsweepProbeEngines * rmsweepProbeKeyCounts * rmsweepProbeHitRates,
		Criteria: []int{
			8,
		},
		// The record's rule is opt-in unless the vector form wins, and the
		// win is computed end to end from these rows against the same rows
		// under the vector build, which does not exist yet. Until it does the
		// record decides that the form stays unbuilt, and that decision rests
		// on what these rows record: the word-at-a-time form's read, and the
		// runtime's vectorised map probe beside it as the nearest control.
		Provides: []string{"B-RM-10"},
	})
	register(Suite{
		Name: "rmordered",
		Description: "ordered scan on the arena kind with the option off and on: the write tail per write class " +
			"with the insert and the delete as rows of their own; a full ordered walk of every key as the " +
			"reference, through the store's merge when on, through the live table and a snapshot of it, " +
			"and through a caller's full walk and sort when off; and a limited scan from a start at a " +
			"stated rank when on, which the front end filters to and stops after, with bytes per entry " +
			"sampled around the population beside the store's own figure and the ordered run it omits",
		Package:   cellsPkg,
		Match:     "^BenchmarkRMSweepOrdered(Write|Walk)$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		// The write family over the option's settings and the write classes,
		// and the walk family's whole walks per setting and its range row,
		// its route being one per setting.
		Cells: rmsweepOrderedOptions*rmsweepOrderedWrites + rmsweepOrderedOffWalks + rmsweepOrderedOnWalks + rmsweepOrderedRanges,
		Criteria: []int{
			15,
		},
		// The record's rule names write p99 and bytes per entry with the
		// option on against off, and ordered range scan throughput, and each
		// is a column of a family here: the tail from the write family, and
		// the bytes and the throughput from the walk family, the last from
		// the range row with the whole walk beside it as its reference. The
		// design pins the read-mostly half of the measurement to this
		// identifier; the balanced half is B-BAL-10, which no cell here runs,
		// because the balanced engines refuse the option.
		Provides: []string{"B-RM-11"},
	})
}
