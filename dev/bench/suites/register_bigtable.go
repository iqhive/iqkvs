package suites

import (
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// The Bigtable driver's raw-client-versus-adapter suite.
//
// Its server is bttest, started inside the benchmark process, so like the two
// embedded suites it names no backend and runs anywhere; unlike them it has a
// wire, a loopback gRPC connection, and counts round trips and connections at
// it. See dev/bench/drivers/bigtable for what a figure from it can and cannot
// say about a production instance.

// bigtablePkg is where the cells live.
const bigtablePkg = "./bench/drivers/bigtable"

// bigtableSetup is what the projection charges one preparation of a cell: a
// server started, two tables created, two clients dialled, and the shape's
// thousand keys written through each arm one request at a time over loopback.
const bigtableSetup = 400 * time.Millisecond

func registerBigtable() {
	register(Suite{
		Name: "bigtable",
		Description: "The Bigtable driver against cloud.google.com/go/bigtable, over bttest in this process, with the " +
			"raw-client-versus-adapter shape's sweep on one goroutine; round trips and connections are counted " +
			"at the gRPC transport",
		Package:   bigtablePkg,
		Match:     "^BenchmarkBigtableOverhead$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     bigtableOverheadCells(),
		Shapes: []Shape{
			{Cells: bigtableOverheadCells(), Setups: 1, Setup: bigtableSetup},
		},
		// Out of the default campaign. The driver is Tier 2, whose
		// benchmark the driver report owes once rather than on every release, and
		// no decision's criterion is computed from these cells; the
		// run that publishes them is 'go run ./dev/bench/cmd/iqkvs-bench run -suite bigtable -out "$out"'.
		OnDemand: true,
	})
}

// bigtableOverheadCells is both arms of every cell of one goroutine, less the
// pipelined cell, held to the cells by the test beside them.
func bigtableOverheadCells() int {
	const arms = 2
	const goroutineCounts = 1
	const pipelinedCellsPerValueSize = 1
	perValueSize := harness.RemoteCellCount(1, goroutineCounts)/len(harness.RemoteValueLens()) - pipelinedCellsPerValueSize
	return arms * perValueSize * len(harness.RemoteValueLens())
}
