package suites

import (
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// The Consul driver's raw-client-versus-adapter suite.
//
// Its cells need a dev-mode Consul agent from dev/integration/compose.yml, which the
// registration names, so a campaign on a machine without the stack leaves it
// out rather than failing, the way it leaves out the Redis and memcached
// suites. See dev/bench/drivers/consul for what its figures price.

// consulPkg is where the cells live.
const consulPkg = "./bench/drivers/consul"

// consulSetup is what the projection charges one preparation of a cell: the
// arms' storage created on the server and the shape's thousand keys written
// through each arm, one request at a time, over loopback.
const consulSetup = 1200 * time.Millisecond

func registerConsul() {
	register(Suite{
		Name: "consul",
		Description: "The Consul driver against the client library it adapts, over the stack's a dev-mode Consul agent, with the " +
			"raw-client-versus-adapter shape's sweep on one goroutine; the seam figures are charged at the call site",
		Package:   consulPkg,
		Match:     "^BenchmarkConsulOverhead$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     consulOverheadCells(),
		Shapes: []Shape{
			{Cells: consulOverheadCells(), Setups: 1, Setup: consulSetup},
		},
		// The service in dev/integration/compose.yml.
		Backend: "consul",
	})
}

// consulOverheadCells is both arms of every cell of one goroutine, less the
// pipelined cell, held to the cells by the test beside them.
func consulOverheadCells() int {
	const arms = 2
	const goroutineCounts = 1
	const pipelinedCellsPerValueSize = 1
	perValueSize := harness.RemoteCellCount(1, goroutineCounts)/len(harness.RemoteValueLens()) - pipelinedCellsPerValueSize
	return arms * perValueSize * len(harness.RemoteValueLens())
}
