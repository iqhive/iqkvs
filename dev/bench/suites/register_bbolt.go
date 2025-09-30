package suites

import (
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// The bbolt driver's raw-client-versus-adapter suite.
//
// the driver report's eleventh item asks every driver in a module of its own to price
// its adapter against the client library it is built on. bbolt's is bbolt, and
// the cells are in dev/bench/drivers/bbolt beside the other drivers' overhead
// cells, so that a row of this shape is comparable with a row of theirs: all of
// them are written against one harness, and a suite that built its own sweep
// would be producing numbers that compare with nothing.
//
// It names no backend. Every other overhead suite in this repository reserves
// nothing from the campaign ceiling because it cannot run at all without a
// container; this one can run anywhere, so it is charged against the ceiling
// like any other suite that runs.

// bboltPkg is where the cells live.
const bboltPkg = "./bench/drivers/bbolt"

// bboltSetup is what the projection charges one preparation of a cell.
//
// A preparation opens two bbolt files, writes the shape's thousand keys through
// the arm one key at a time, takes the sample either side of the timed region
// and builds the trace. Every one of those writes is a committed transaction
// against a file, which is why this is stated rather than left at the allowance
// a cell whose population is a map is charged. Syncing is off on both arms, so
// a commit is a write to the page cache rather than to the disk.
const bboltSetup = 120 * time.Millisecond

func registerBbolt() {
	register(Suite{
		Name: "bbolt",
		Description: "The bbolt driver against the library it adapts, with the raw-client-versus-adapter shape's " +
			"sweep on one goroutine. The four seam figures of section 10 are not part of it: bbolt is linked " +
			"into the process, so there is no socket, no request, no wait and no connection to count, and the " +
			"cells publish a dash where a remote driver publishes a figure",
		Package:   bboltPkg,
		Match:     "^BenchmarkBboltOverhead$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     bboltOverheadCells(),
		Shapes: []Shape{
			{Cells: bboltOverheadCells(), Setups: 1, Setup: bboltSetup},
		},
	})
}

// bboltOverheadCells is how many benchmarks the suite runs: both arms of every
// cell of one goroutine, less the pipelined cell, which has no meaning where a
// call is not a request.
//
// The arithmetic is here and the cells are in a test package this file cannot
// import, so the two are held together by
// TestTheRegistrationCountsTheCellsThisPackageRuns beside the cells.
func bboltOverheadCells() int {
	const arms = 2
	const goroutineCounts = 1
	const pipelinedCellsPerValueSize = 1
	perValueSize := harness.RemoteCellCount(1, goroutineCounts)/len(harness.RemoteValueLens()) - pipelinedCellsPerValueSize
	return arms * perValueSize * len(harness.RemoteValueLens())
}
