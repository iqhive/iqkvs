package suites

import "github.com/iqhive/iqkvs/dev/bench/harness"

// This file registers the pair of suites for criterion 1, the unsafe
// build.
//
// One binary holds one build, so the comparison is two runs rather than one
// cell: the same benchmark compiled under each tag, and benchstat across the
// two raw files. The tags are named explicitly on both sides, including the
// safe one, because iqkvs_safe forces the copying implementation whatever the
// default becomes; a suite that relied on the untagged build being the safe
// one would measure the same thing twice the day the default changed, and
// the record citing it would not know.
//
// Both suites match the same cells under the same names, because benchstat
// pairs a cell from one file with a cell from the other by name and nothing
// else, and a name that carried the build would pair with nothing, which is
// what the first draft of these cells did and what produced an empty table.
// Each run goes to a directory of its own, because the runner writes one
// environment manifest and one summary per directory and a second run into
// the same one would overwrite the first's. The comparison is therefore,
// from the development module, with the two runs under the machine's
// results directory:
//
//	go run ./bench/cmd/iqkvs-bench run -suite safe -out bench/results/bakeoff-20250528/refbox-amd64/safe
//	go run ./bench/cmd/iqkvs-bench run -suite unsafe -out bench/results/bakeoff-20250528/refbox-amd64/unsafe
//	benchstat -col unsafe bench/results/bakeoff-20250528/refbox-amd64/safe/raw/safe.txt \
//	    bench/results/bakeoff-20250528/refbox-amd64/unsafe/raw/unsafe.txt
//
// which prints one table with one row per cell, a column headed off for the
// safe build and a column headed on for the unsafe one, and the change
// between them. The column flag is not decoration. Each raw file begins with
// a config line, "unsafe: off" or "unsafe: on", that the cell prints from the
// build it was compiled as, so that a raw file says on its own which build
// produced it. benchstat as published since 2023 groups results into tables
// by every config line it has not been told to use for something else, so
// without -col unsafe the two files land in two tables of one column each
// and nothing is compared; naming the key as the column is what turns the
// line into the two headings. The benchstat before that ignores the line,
// takes no -col flag, and pairs the two files by name with no flag at all.
// Which build a run was is enforced in the cell rather than by the match: it
// reads the tags the binary was built with from the binary itself, refuses a
// measurement run built with neither tag or with a tag that did not select
// the build it names, and checks the read path allocates the way that build's
// conversion does. TestStatsBuildSuitesSelectTheBuildTheyName in the cells
// package holds these two registrations to that cell.
//
// The cells run at ten thousand keys rather than the headline hundred
// thousand, for the reason the stats registration and the cells' file comment
// give: no path through the store's public surface populates a copy-on-write
// engine with a hundred thousand keys in a time the setup guard allows. What
// that does to this decision is to overstate the win, because what the unsafe
// build removes is an allocation per read and the read it is removed from is
// cheaper when its key is nearer the processor. the unsafe-code policy's criterion is a
// fifteen per cent win on a headline cell, so a win short of that here is
// short of it at the headline count too, and a win past it here is not yet
// shown to be; a record that adopts the unsafe build on this suite must say
// which key count it was met at, and the headline number waits on a way to
// populate the store that costs neither a clone per key nor a comparison per
// pair.
//
// The cells run on one goroutine, which is the shape of the headline table
// the criterion names, so the processor cap does not reach them: the runner
// still passes it as -cpu and the names carry the suffix go test adds for
// that, which is the same suffix in both files and pairs as part of the name.

// The sweep size of the unsafe build cell: the read tiers it measures on every
// engine, which are the portable read that copies by contract, the string
// read that never copies on its way out, and the borrowed read that goes
// through the conversion. The engine count is [statsEngines], shared with
// the statistics suite because both cells sweep the same byte engines; the
// generic stores the statistics suite adds are not here, because they have
// no string or borrowed read and hand a slice back without converting it.
const statsAPIs = 3

// statsUnsafeBenchmark is the benchmark both halves of the pair run.
const statsUnsafeBenchmark = "^BenchmarkStatsUnsafeBuild$"

func registerUnsafe() {
	register(Suite{
		Name:        "safe",
		Description: "the copying build of the memory engines at ten thousand keys, on the portable, string and borrowed reads; the control for the unsafe suite",
		Package:     cellsPkg,
		BuildTags:   []string{"iqkvs_safe"},
		Match:       statsUnsafeBenchmark,
		BenchTime:   harness.BenchTime,
		Count:       harness.Count,
		Cells:       statsAPIs * statsEngines(),
		Criteria: []int{
			1,
		},
		// the unsafe-code policy's criterion is a fifteen per cent win on a headline cell,
		// and a win is a difference between this suite and the unsafe one,
		// so the criterion is computed from both.
		Provides: []string{"B-MEM-05"},
	})
	register(Suite{
		Name:        "unsafe",
		Description: "the zero-copy build of the memory engines at ten thousand keys, on the portable, string and borrowed reads; compare against the safe suite",
		Package:     cellsPkg,
		BuildTags:   []string{"iqkvs_unsafe"},
		Match:       statsUnsafeBenchmark,
		BenchTime:   harness.BenchTime,
		Count:       harness.Count,
		Cells:       statsAPIs * statsEngines(),
		Criteria: []int{
			1,
		},
		// The other half of the same comparison; see the safe suite.
		Provides: []string{"B-MEM-05"},
	})
}
