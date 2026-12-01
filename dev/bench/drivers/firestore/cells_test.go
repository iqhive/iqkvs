package firestorebench

import (
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// benchDriver is the driver name a row carries.
const benchDriver = "firestore"

// benchTopologies is the one arrangement the stack has for this backend: one
// emulator, standalone.
func benchTopologies() []string { return []string{harness.RemoteStandalone} }

// benchCells returns every cell of the shape's sweep for this driver.
func benchCells() []harness.RemoteParams {
	return harness.RemoteCells(benchDriver, benchTopologies())
}

// registeredCells returns the cells a campaign runs, which is what the suite's
// registration counts.
//
// Two of the sweep's axes are dropped, each for a reason a reader can check.
// The parallel cells are dropped because the iteration ramp runs a cell's
// preparation again on every step, and a preparation here writes the shape's
// thousand keys through each arm, one request at a time, into an emulator.
// The pipelined cell is dropped because neither client pipelines: the raw
// arm's pipelined form and its batch would be the same program.
func registeredCells() []harness.RemoteParams {
	var out []harness.RemoteParams
	for _, p := range benchCells() {
		if p.Parallel == 1 && p.Op != harness.RemotePipeline {
			out = append(out, p)
		}
	}
	return out
}

// RegisteredCellCount is how many benchmarks a campaign runs of this family,
// counting both arms of every cell.
func RegisteredCellCount() int { return len(registeredCells()) * 2 }

// BenchmarkFirestoreOverhead runs the raw-client-versus-adapter shape for this
// driver, over the cells the suite registers and no others: the runner counts a
// skipped cell as one it ran. A short run is the bench smoke of make verify,
// which starts no backend, so it builds nothing.
func BenchmarkFirestoreOverhead(b *testing.B) {
	if testing.Short() {
		b.Skip("a short run does not start a backend, and every cell here needs one")
	}
	for _, p := range registeredCells() {
		b.Run(p.Name(), func(b *testing.B) {
			harness.RunRemoteCell(b, p, fixture(b))
		})
	}
}
