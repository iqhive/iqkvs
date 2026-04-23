package pebblebench

import (
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// benchDriver is the driver name a row carries.
const benchDriver = "pebble"

// benchTopology is the one arrangement an embedded store has.
//
// The axis exists so that a driver whose cells all say standalone and a driver
// whose cells say nothing can be told apart in a table. A directory on this machine
// is the only arrangement there is, so the sweep runs one value of it and the
// cluster half of the shape's axis is left to the drivers that have one.
func benchTopologies() []string { return []string{harness.RemoteStandalone} }

// benchCells returns every cell of the shape's sweep for this driver.
func benchCells() []harness.RemoteParams {
	return harness.RemoteCells(benchDriver, benchTopologies())
}

// registeredCells returns the cells a campaign runs, which is what the suite's
// registration counts.
//
// Two of the sweep's axes are dropped and each is dropped for a reason a reader
// should be able to check. The parallel cells are dropped because the iteration
// ramp runs a cell's preparation again on every step and a preparation here
// writes a thousand keys through the arm, which does not fit the budget a
// repeated setup has. The pipelined cell is dropped because there is no client
// here to pipeline: a library call is not a request, so the raw arm's
// pipelined form and its batch are the same program, and a cell comparing a
// thing with itself is a row that means nothing.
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

// BenchmarkPebbleOverhead runs the raw-client-versus-adapter shape for this
// driver, over the cells the suite registers and no others.
//
// The dropped cells are not built and skipped: the runner counts a skipped
// cell as one it ran, so a skip would have the run disagree with the
// registration about how many cells the suite has. registeredCells says why
// each is dropped.
func BenchmarkPebbleOverhead(b *testing.B) {
	for _, p := range registeredCells() {
		b.Run(p.Name(), func(b *testing.B) {
			// One directory per cell, holding both arms' directories. Pebble
			// locks the directory it opens, so the two arms cannot share one.
			harness.RunRemoteCell(b, p, fixture(b.TempDir()))
		})
	}
}
