package suites

import (
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// The Pebble driver's raw-client-versus-adapter suite.
//
// It is bbolt's suite over a different library, for the reasons given there:
// the cells are in dev/bench/drivers/pebble, written against the one harness
// every overhead row is, and the suite names no backend because Pebble is
// linked into the process and runs anywhere.

// pebblePkg is where the cells live.
const pebblePkg = "./bench/drivers/pebble"

// pebbleSetup is what the projection charges one preparation of a cell.
//
// A preparation opens two Pebble directories, each of which creates a
// manifest, a write-ahead log and an options file, writes the shape's thousand
// keys through the arm, and closes both, which flushes the memtable. Writes do
// not sync, so the cost is directory creation and a flush rather than the disk.
const pebbleSetup = 150 * time.Millisecond

func registerPebble() {
	register(Suite{
		Name: "pebble",
		Description: "The Pebble driver against the library it adapts, with the raw-client-versus-adapter shape's " +
			"sweep on one goroutine. The four seam figures of section 10 are not part of it: Pebble is linked " +
			"into the process, so the cells publish a dash where a remote driver publishes a figure",
		Package:   pebblePkg,
		Match:     "^BenchmarkPebbleOverhead$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     pebbleOverheadCells(),
		Shapes: []Shape{
			{Cells: pebbleOverheadCells(), Setups: 1, Setup: pebbleSetup},
		},
	})
}

// pebbleOverheadCells is how many benchmarks the suite runs: both arms of
// every cell of one goroutine, less the pipelined cell, which has no meaning
// where a call is not a request. It is held to the cells by
// TestTheRegistrationCountsTheCellsThisPackageRuns beside them.
func pebbleOverheadCells() int {
	const arms = 2
	const goroutineCounts = 1
	const pipelinedCellsPerValueSize = 1
	perValueSize := harness.RemoteCellCount(1, goroutineCounts)/len(harness.RemoteValueLens()) - pipelinedCellsPerValueSize
	return arms * perValueSize * len(harness.RemoteValueLens())
}
