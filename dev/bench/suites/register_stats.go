package suites

import (
	"strconv"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/memory"
)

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
// the statistics mode's criterion has two halves, and this suite computes one of them.
// The first is read throughput at high parallelism per mode per engine, which
// is the cell's time on [harness.MaxProcs] processors, and it is why the
// suite lists B-MEM-04, the identifier the design pins to exactly
// that measurement. The second is that the default be the fastest mode whose
// hit ratio is accurate to within one per cent in a soak, and a cell whose
// timed loop is a fifth of a second is not a soak and does not claim to be.
// What the cell reports is stathit%, the ratio the store's counters claim
// over the timed region, beside truehit%, the ratio the cell saw come back
// from its reads: one short sample of the estimate against the truth, useful
// for seeing a mode that counts the wrong thing and useless for the one point
// the record asks for. The cell holds a sampled store to three points of the
// truth once it has read a million times, which is the band that separates a
// store counting the wrong thing from an estimate that is an estimate, and
// holds an exact store to the truth exactly. The soak belongs to
// dev/bench/cmd/iqkvs-soak, which is the tool the Makefile's soak target
// runs and which registers no workload yet; until a statistics workload
// exists there and has run, the accuracy half of the criterion is not
// measured anywhere and this suite ranks the modes on their cost alone.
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
