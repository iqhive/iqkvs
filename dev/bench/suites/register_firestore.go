package suites

import (
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// The Firestore driver's raw-client-versus-adapter suite.
//
// Its cells need the Firestore emulator from dev/integration/compose.yml,
// which the registration names, so a campaign on a machine without the stack
// leaves it out rather than failing, the way it leaves out the DynamoDB and
// Consul suites. See dev/bench/drivers/firestore for what its figures price.

// firestorePkg is where the cells live.
const firestorePkg = "./bench/drivers/firestore"

// firestoreSetup is an unmeasured scheduling allowance for preparing the
// paired arms. It is a projection estimate, not a benchmark result.
const firestoreSetup = 400 * time.Millisecond

func registerFirestore() {
	register(Suite{
		Name: "firestore",
		Description: "The Firestore driver against the client library it adapts, over the stack's Firestore emulator, with the " +
			"raw-client-versus-adapter shape's sweep on one goroutine; the seam figures are charged at the call site",
		Package:   firestorePkg,
		Match:     "^BenchmarkFirestoreOverhead$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     firestoreOverheadCells(),
		Shapes: []Shape{
			{Cells: firestoreOverheadCells(), Setups: 1, Setup: firestoreSetup},
		},
		// The service in dev/integration/compose.yml.
		Backend: "firestore",
	})
}

// firestoreOverheadCells is both arms of every cell of one goroutine, less the
// pipelined cell, held to the cells by the test beside them.
func firestoreOverheadCells() int {
	const arms = 2
	const goroutineCounts = 1
	const pipelinedCellsPerValueSize = 1
	perValueSize := harness.RemoteCellCount(1, goroutineCounts)/len(harness.RemoteValueLens()) - pipelinedCellsPerValueSize
	return arms * perValueSize * len(harness.RemoteValueLens())
}
