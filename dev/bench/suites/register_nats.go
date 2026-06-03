package suites

import (
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// The NATS driver's raw-client-versus-adapter suite.

// natsPkg is where the cells live.
const natsPkg = "./bench/drivers/nats"

// natsSetup is what the projection charges one preparation of a cell: a
// server started with JetStream, two buckets created, two connections dialled,
// and the shape's thousand keys written through each arm one publish at a time
// over loopback.
const natsSetup = 400 * time.Millisecond

func registerNats() {
	register(Suite{
		Name: "nats",
		Description: "The NATS driver against nats.go's jetstream key-value API, over nats-server in this process, " +
			"with the raw-client-versus-adapter shape's sweep on one goroutine; the seam figures are charged at the call site",
		Package:   natsPkg,
		Match:     "^BenchmarkNATSOverhead$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     natsOverheadCells(),
		Shapes: []Shape{
			{Cells: natsOverheadCells(), Setups: 1, Setup: natsSetup},
		},

		OnDemand: true,
	})
}

// natsOverheadCells is both arms of every cell of one goroutine, less the
// pipelined cell, held to the cells by the test beside them.
func natsOverheadCells() int {
	const arms = 2
	const goroutineCounts = 1
	const pipelinedCellsPerValueSize = 1
	perValueSize := harness.RemoteCellCount(1, goroutineCounts)/len(harness.RemoteValueLens()) - pipelinedCellsPerValueSize
	return arms * perValueSize * len(harness.RemoteValueLens())
}
