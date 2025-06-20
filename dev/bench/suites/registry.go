package suites

import (
	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// This file registers the suites. A suite names the benchmarks it runs and the
// package they live in, so that `iqkvs-bench run -suite rm` and the decision
// record that cites it are describing the same measurements.
//
// Which cells a suite runs is decided here and nowhere else, because the runner
// passes the Match expression and nothing else to `go test`. The cells select
// their engines by class, so the split is visible in the benchmark names: every
// suite below except "cache" runs the engines that keep what they are given,
// and "cache" runs the one that may discard an entry nobody deleted. They are
// separate because ranking a cache against a map in one table rewards the cache
// for losing data.
//
// The ratio cells sweep two key counts, and the suites divide on them: "rm"
// and "bal" run the hundred thousand key sweep, and "ratiosmall" runs the ten
// thousand key one of the read-heavy family. That is where mem-cowsingle is
// measured. It copies every entry in the store on every write, so a population
// of it grows with the square of the key count; it skips every cell at the
// larger key count, where that square is what the suite would wait on, and
// runs at the smaller one, against every other engine at the same size. A
// skipped cell prints its reason only under -v, so a raw file shows the
// absence and this comment is the explanation.
//
// The small sweep is in the campaign because the experiment records of the
// optimisation register state their metric at both key counts and a sweep no
// campaign runs is a metric nobody can read. It is the read-heavy family
// alone, and that is a cut this round made deliberately: of the records that
// give a metric at ten thousand keys on a ratio cell, every one names the
// read-heavy ratios, no decision's criterion is computed from the
// write-heavy family at that size, and the campaign had four seconds of its
// ceiling left. The write-heavy sweep at ten thousand keys is built, is smoked
// by the same pass as everything else, and is run by hand from the development
// module with
//
//	go test -run '^$' -bench '^BenchmarkBalanced$/^engine=/^ratio=/^write=/^keys=1e4$' \
//	    -benchtime 200ms -count 3 -benchmem -cpu 16 ./bench/cells
//
// which is what this suite's registration passes go test, less the name.
// Widening the campaign back to it is a change to the match and the count
// beside it and to nothing in the cells. What goes with it is the only
// write-heavy row mem-cowsingle has anywhere, because that engine skips every
// cell of the "bal" suite.
//
// Which identifiers a suite implements is decided by the rule on
// [Suite.Provides]: a suite lists an identifier when the decision's
// selection criterion is computed from its cells, and nothing else earns one.
// Each suite that lists none says why, because an omission that looks like an
// oversight would be corrected by the next reader into an over-claim.
//
// How many cells each suite has is stated beside it, as the sweep the cells
// package performs written out: so many ratios at so many key counts over the
// engines of a class. The engine count is read from the engines package rather
// than written down, because an engine registered there is measured by every
// sweep of its class without anybody editing this file, and the count here has
// to move with it. The sweep sizes are the lengths of lists in the cells
// package, which a test there is meant to hold this file to; until it exists
// they were confirmed against one smoke pass of every family.

// Package paths the suites draw from.
const (
	cellsPkg    = "./bench/cells"
	sentinelPkg = "./bench/sentinel"
)

// mapEngines is how many engines the map-class sweeps run per configuration,
// the factor every count in this file but the cache's and the sentinel's has
// in common.
func mapEngines() int { return len(engines.OfClass(engines.ClassMap)) }

// evictingEngines is how many engines the cache suite runs per configuration.
func evictingEngines() int { return len(engines.OfClass(engines.ClassEvicting)) }

// The sweep sizes of the families in the cells package, each the length of a
// list there: the ratios BenchmarkReadMostly and BenchmarkBalanced walk, the
// key counts both walk them at, the write types, the distributions, the hit
// rates, the value sizes, the parallel ratios, and the evicting engine's ratios
// and its two write types. The key counts are no longer a factor of any count
// here, because each ratio suite now runs one of them.
const (
	readMostlyRatios = 6
	balancedRatios   = 5
	writeTypes       = 4
	distributions    = 3
	hitRates         = 3
	valueSizes       = 4
	parallelRatios   = 2
	evictingRatios   = 4
	evictingWrites   = 2
	// sentinelCells is the three benchmarks of the sentinel package, which
	// must stay as they are because changing them invalidates the
	// calibration, so the number is as fixed as anything in this file.
	sentinelCells = 3
)

// The keyspaces the ratio sweeps run at, written as the cells name them, so
// that a match can select one of the two.
//
// They are string labels rather than counts because the only place a suite can
// select a keyspace is the cell's name, and the name carries the count in the
// compact form the harness renders. A smoke run scales every keyspace by a
// hundredth and renames the cells with it, so a match that names a keyspace
// selects nothing under -short; no measurement run passes -short and the
// runner never does.
const (
	largeKeyspace = "keys=1e5"
	smallKeyspace = "keys=1e4"
)

// ratioSweep returns the match that selects one keyspace of the named ratio
// families.
//
// The keyspace sits at the fourth part of a cell's name and go test matches
// each part at its own depth, so the parts before it have to be named to reach
// it. They are named by their key rather than matched with a wildcard, because
// a wildcard would still be selecting by position and this way the match says
// which position it means.
func ratioSweep(families, keyspace string) string {
	return "^Benchmark" + families + "$/^engine=/^ratio=/^write=/^" + keyspace + "$"
}

// largePopulation is the shape of a cell that populates the hundred thousand
// key sweep: an ordinary cell in every other way, and charged
// [harness.PopulationAllowance] for its setup rather than the ordinary
// allowance.
//
// It is stated because the projection cannot see a population. These cells
// build every engine of the map class at the larger of the two key counts the
// ratio families sweep, and on several of those engines a write is a copy or a
// layer, so the preparation is most of what an execution spends; charged the
// ordinary allowance the release suite was admitted at a projection its run
// went past. The guard in the cells bounds each of these setups and reports
// what it cost, and the runner averages what it reported over the suite's
// cells and compares it with what the registration charged, so the allowance
// is checked against the suite's own results and not against the wall clock
// alone. It was not, for one round: the comment said it was and nothing
// anywhere read a setup-ms figure back.
//
// One thing this does not close, written down because it is the campaign's
// nearest failure and nothing here can reach it. The allowance is an average
// and the guard is the bound, and the engine of this class whose index is
// cloned for every key added sits nearer the guard than its own preparation
// varies from one run of a cell to the next. A slower machine, or a machine
// somebody else is also using, therefore fails that cell rather than running
// it long, and a failed cell prints no row: the suite would come back missing
// the engine the read-mostly decision is most interested in, part way through
// a campaign. What would fix it is a population ceiling on that engine beside
// the one the unsharded copy-on-write table already carries, which is a field
// of the engines package and not of this file, and
// TestThePopulationOfACellFitsTheSetupBudget in the cells package is where the
// figures a reader needs to set one are printed.
func largePopulation(cells int) []Shape {
	return []Shape{{Cells: cells, Setup: harness.PopulationAllowance}}
}

func registerCore() {
	register(Suite{
		Name:        "rm",
		Description: "read-heavy ratios, every non-evicting engine, 1e6:1 down to 10:1, at a hundred thousand keys",
		Package:     cellsPkg,
		Match:       ratioSweep("ReadMostly", largeKeyspace),
		BenchTime:   harness.BenchTime,
		Count:       harness.Count,
		Cells:       readMostlyRatios * mapEngines(),
		Shapes:      largePopulation(readMostlyRatios * mapEngines()),
		Criteria: []int{
			7, 5,
		},
		// the read-mostly engine selection computes the ReadMostly score as the geometric mean of read
		// throughput across the 100 000:1 cells, and those cells are here. The
		// design numbers the structure measurements of criterion
		// 7 as one range without saying which number is which, so the range
		// is listed whole. The shard-sizing sweep, the SIMD probe and ordered
		// scan are pinned to segment occupancy, lookup probing and ordered scan, and each is a suite
		// of its own.
		//
		// The score is computed over the hundred thousand key cells alone.
		// This suite used to sweep both key counts and the mean was taken over
		// the 100 000:1 cells of each; the ten thousand key sweep is the
		// ratiosmall suite's, which the campaign runs beside this one. Every
		// record whose metric line says both key counts now names both suites
		// on its raw line, and the read-mostly engine selection says under its criterion which cells
		// the mean is taken over and that the set changed when the sweeps were
		// split. Neither was true when the split was made: the records went on
		// naming this suite alone for a figure it had stopped taking, and the
		// change was written down in this comment and nowhere a decision
		// reader looks.
		Provides: []string{
			"B-RM-01", "B-RM-02", "B-RM-03", "B-RM-04",
			"B-RM-05", "B-RM-06", "B-RM-07", "B-RM-08",
		},
	})
	register(Suite{
		Name:        "bal",
		Description: "write-heavy ratios, every non-evicting engine, 1e5:1 down to 1:1, at a hundred thousand keys",
		Package:     cellsPkg,
		Match:       ratioSweep("Balanced", largeKeyspace),
		BenchTime:   harness.BenchTime,
		Count:       harness.Count,
		Cells:       balancedRatios * mapEngines(),
		Shapes:      largePopulation(balancedRatios * mapEngines()),
		Criteria: []int{
			25, 12, 24,
		},
		// the balanced engine selection computes the Balanced score as the geometric mean over the
		// 10:1 cells, which are here. The range for criterion 25 is
		// listed whole for the same reason as the ReadMostly one, except
		// the resize strategy from criterion 12, which this suite does not vary; the shard
		// count sweep and ordered scan are shard count and ordered scan and are
		// suites of their own. The score is computed over the hundred thousand
		// key cells alone. The write-heavy sweep at ten thousand keys is not
		// in the campaign at all, for the reason the file comment gives, so
		// this family has one key count in a default run and the file comment
		// says how to run the other.
		Provides: []string{
			"B-BAL-01", "B-BAL-02", "B-BAL-03", "B-BAL-04",
			"B-BAL-06", "B-BAL-07", "B-BAL-08",
		},
	})
	register(Suite{
		Name: "ratiosmall",
		Description: "the read-heavy ratio sweep at ten thousand keys, which is where the engine that copies its whole store " +
			"on every write is measured against the rest at a size it can be populated at; the write-heavy sweep at that " +
			"size is built and run by hand, as registry.go says",
		Package:   cellsPkg,
		Match:     ratioSweep("ReadMostly", smallKeyspace),
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     readMostlyRatios * mapEngines(),
		Criteria: []int{
			7,
		},
		// None. The rm suite used to sweep both key counts and this sweep was
		// half of it; the read-mostly score is computed over the hundred
		// thousand key cells, so no selection criterion is computed from these
		// and they list nothing.
		//
		// A campaign runs them all the same, and the reason is the optimisation
		// register: ten of its experiment records state their metric at both
		// key counts or at ten thousand alone, and one of them, the single
		// copy-on-write table, can be measured nowhere else, because that
		// engine skips every cell at the larger count. A suite whose cells a
		// record's metric line names is a measurement the campaign takes, or
		// the record is citing something nobody runs. This was out of the
		// campaign for one round and that is exactly what happened.
		//
		// criterion 25 is off this registration with the write-heavy
		// half. A suite informs a criterion by measuring something the
		// decision reads, and a campaign that does not run those cells leaves
		// the entry claiming a measurement nobody takes, which is the failure
		// the rule on [Suite.OnDemand] was written for.
	})
	register(Suite{
		Name:        "writes",
		Description: "every kind of write at one ratio, which is where engines differ most",
		Package:     cellsPkg,
		Match:       "^BenchmarkWriteTypes$",
		BenchTime:   harness.BenchTime,
		Count:       harness.Count,
		Cells:       writeTypes * mapEngines(),
		Shapes:      largePopulation(writeTypes * mapEngines()),
		OnDemand:    true,
		// None. the read-mostly engine selection and the balanced engine selection both name write tail latency by write
		// type in their criteria, and this suite reports the mean cost of each
		// write type at one ratio. A tail cannot be derived from a mean, so
		// neither decision can be computed from these cells; the tail by write
		// type is computed from the baltail, balfresh and balshards suites,
		// which a campaign runs, and this suite is where the mean beside it is
		// measured.
		//
		// It is on demand, and the reason is the ceiling rather than the
		// measurement's worth. It is the most expensive suite in the campaign
		// that no selection criterion is computed from: every cell populates a
		// hundred thousand keys on every engine of the map class, for each of
		// the four write classes, and the churn class builds a second key set
		// of the same size on top. One experiment record gives part of its
		// metric from these rows, the paged copy-on-write payload, and that
		// record now says on its raw line that the write classes are run by
		// name; what a campaign no longer produces is the mean cost of a
		// write class on any engine, and the read-mostly engine selection says so under its criterion.
		// It is run from the development module with
		//
		//	iqkvs-bench run -suite writes -out <directory>
		//
		// which is the run a campaign used to make. Putting it back is a
		// change to this one field, and `iqkvs-bench budget` says what it
		// costs.
	})
	register(Suite{
		Name:        "shape",
		Description: "access distribution, miss rate and value size",
		Package:     cellsPkg,
		Match:       "^Benchmark(Distributions|Misses|ValueSizes)$",
		BenchTime:   harness.BenchTime,
		Count:       harness.Count,
		Cells:       (distributions + hitRates + valueSizes) * mapEngines(),
		Shapes:      largePopulation((distributions + hitRates) * mapEngines()),
		OnDemand:    true,
		// None. No record's criterion is computed from the access
		// distribution, the miss rate or the value size, and no experiment
		// record of the optimisation register names this suite in the raw
		// files its metric is read from. These are the cells a reader consults
		// when a score surprises them, which is evidence, not the measurement
		// a decision was made from, and that is why a campaign does not run
		// them. The value size sweep populates ten thousand keys at a value of
		// sixteen kilobytes, which is the largest population any cell of this
		// file builds and is held to the setup budget by the same guard as the
		// rest.
	})
	register(Suite{
		Name:        "parallel",
		Description: "scaling across processors, the noisiest measurement on a shared machine",
		Package:     cellsPkg,
		Match:       "^BenchmarkParallel$",
		BenchTime:   harness.BenchTime,
		Count:       harness.Count,
		Cells:       parallelRatios * mapEngines(),
		// These cells count their iterations with b.N rather than b.Loop,
		// because they fan out with RunParallel, so the framework calls each
		// of them again for every larger count and the population runs again
		// with it. Each of those setups is under the guard like every other,
		// so each is charged the allowance and an execution of one of these
		// cells stays inside the cell budget.
		Shapes: []Shape{{
			Cells:  parallelRatios * mapEngines(),
			Setups: harness.RampRuns,
		}},
		OnDemand: true,
		// None. the balanced engine selection weights same-shard contention and a single hot key,
		// and this sweep applies neither: it scales a uniform workload over
		// every processor, which no criterion is computed from and which no
		// experiment record reads a raw file of. It is also the one family
		// here whose population the iteration ramp repeats, so an execution of
		// one of its cells is charged for every setup the ramp runs and not
		// for one; six of them at the allowance and the loop is what such an
		// execution costs, and that is inside the cell budget because the
		// guard holds each of the six to the setup budget.
	})
	register(Suite{
		Name:        "cache",
		Description: "the evicting engine, ranked apart from the maps because it may discard what it was given",
		Package:     cellsPkg,
		Match:       "^BenchmarkEvicting$",
		BenchTime:   harness.BenchTime,
		Count:       harness.Count,
		Cells:       (evictingRatios + evictingWrites) * evictingEngines(),
		Shapes:      largePopulation((evictingRatios + evictingWrites) * evictingEngines()),
		Criteria: []int{
			10,
		},
		// the eviction policy's criterion is hit-rate-adjusted throughput with a
		// throughput cost of at most ten percent against unbounded, and the
		// table's own throughput at the leading policy is measured here. The
		// hit-ratio traces at the four cache sizes are the evicthit suite's,
		// and what each policy costs against the unbounded controls is the
		// evictcost and evictwrite suites'; all three list B-EV-01 as well,
		// because the criterion is computed from every one of them. the capacity and coalescing rules
		// cites the same identifier for the capacity behaviour of decision
		// point 22.
		Provides: []string{"B-EV-01"},
	})
	register(Suite{
		Name:        "sentinel",
		Description: "a deliberately boring workload, used to measure how noisy a machine is",
		Package:     sentinelPkg,
		Match:       ".",
		BenchTime:   harness.BenchTime,
		Count:       harness.Count,
		Cells:       sentinelCells,
		// None. It measures the machine, not an engine, and the benchmark policy, which
		// governs that measurement, cites no suite.
	})
	register(Suite{
		Name:        "release",
		Description: "everything a release is gated on: the two ratio sweeps at a hundred thousand keys, and the cache measured apart",
		Package:     cellsPkg,
		Match:       ratioSweep("(ReadMostly|Balanced|Evicting)", largeKeyspace),
		BenchTime:   harness.BenchTime,
		Count:       harness.Count,
		// A composite: its cells are its members' and its cost is the sum of
		// theirs rather than the default charged to their number, because a
		// member that shapes its cells has said something the sum has to keep.
		// It is this suite rather than the members that a campaign runs.
		//
		// What it no longer runs is the write types, the shape sweeps and the
		// parallel scaling, and what it never ran is the ten thousand key
		// sweep. Each of those is a suite of its own: the campaign runs the
		// write types and the small sweep because experiment records read
		// their raw files, and leaves the shape sweeps and the parallel
		// scaling on demand because none does. A release is gated on the two
		// scores and the cache, which are computed from these cells alone, so
		// this is the suite a gate runs and the others are measurements a
		// campaign takes rather than gate inputs.
		Members: []string{"rm", "bal", "cache"},
		// None. A composite answers through its members. Repeating their
		// identifiers here would send a reader following one of them to two
		// suites, and the smaller is the one they should run.
	})
}
