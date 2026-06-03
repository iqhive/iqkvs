package natsbench

import (
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// benchDriver is the driver name a row carries.
const benchDriver = "nats"

// benchTopologies is the one arrangement this suite has: a single nats-server in this process, with JetStream in memory.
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
// preparation again on every step, and a preparation here starts a server and
// writes the shape's thousand keys through each arm over a socket. The
// pipelined cell is dropped because neither arm has a batch read, so the pipelined form and the batch would be the same loop.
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

// BenchmarkNATSOverhead runs the raw-client-versus-adapter shape for this driver, over
// the cells the suite registers and no others: the runner counts a skipped
// cell as one it ran.
func BenchmarkNATSOverhead(b *testing.B) {
	for _, p := range registeredCells() {
		b.Run(p.Name(), func(b *testing.B) {
			// A server of its own per cell, with a place for each arm.
			harness.RunRemoteCell(b, p, fixture(b))
		})
	}
}
