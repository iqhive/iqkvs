package suites

import (
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// This file registers B-MC-01, the memcached comparison criterion 35
// and the memcached protocol choice rest on.
//
// The decision is which of the four values of Config.Protocol a caller who
// names none should get, and the criterion has three terms: throughput, the
// ninety-ninth percentile, and what each parser cost to write. The first two
// are cells and are in the package this registration names. The third is not a
// cell at all and is at the foot of this file, so that all three terms are read
// from one place.
//
// The suite names a backend, which is what keeps it out of the default
// campaign's ceiling without making it a suite nobody runs. Every cell of it
// needs a memcached: the comparison is a client against a client and neither
// arm has anything to talk to on a machine with no container. The cells skip
// when the stack is not meant to be up and under a short run, which is how the
// bench smoke of `make verify` compiles and passes them with nothing running,
// and a campaign with the stack up runs the suite by name:
//
//	iqkvs-bench run -suite memcached -out <directory>
//
// Nothing here has been run. No memcached was available when it was written, so
// the cells are written, the projection is stated and the first run against a
// container is what turns either into a measurement. The setup charge below is
// the number that run will hold this registration to.

// The sweep the memcached cells perform, as the registration needs it counted.
//
// The shape is the harness's and is the same for every driver; what this driver
// adds is a fourth factor nobody else has, because criterion 35 ships four wire
// implementations and the comparison is each of them against the one maintained
// client. Every cell runs both arms, which is what makes it a comparison rather
// than two runs.
const (
	memcachedProtocols  = 4
	memcachedTopologies = 1
	memcachedArms       = 2
)

// memcachedSetup is what the projection charges one preparation of an overhead
// cell.
//
// A preparation opens a client, writes the shape's keyspace through it one key
// at a time, takes the sample either side of the timed region, builds the trace
// and the ring of batches and takes one connection per goroutine. Every one of
// those keys crosses a socket, which is why this is stated rather than left at
// the allowance a cell whose population is a map is charged.
//
// The charge has room in it and no comment here says how much, for the reason
// the stand-in's registration gives: it is an average the runner compares a
// run's own setup figures against, and a charge with no room in it reports
// drift whenever the machine is busy. What it has never been compared with is a
// preparation that ran, because nothing here has spoken to a memcached; the
// first campaign against the container is what settles it, and if a real
// population costs more than the guard allows a cell whose iteration ramp
// repeats it, what changes is the keyspace or the shape rather than this
// number.
const memcachedSetup = 150 * time.Millisecond

// memcachedOverheadSerialCells is how many benchmarks of the overhead family
// prepare once, which is both arms of every cell that runs on one goroutine.
func memcachedOverheadSerialCells() int {
	return memcachedProtocols * memcachedArms * harness.RemoteCellCount(memcachedTopologies, 1)
}

// memcachedOverheadParallelCells is how many of them have their preparation
// repeated by the iteration ramp, which is both arms of every cell that fans
// out.
func memcachedOverheadParallelCells() int {
	return memcachedProtocols * memcachedArms *
		harness.RemoteCellCount(memcachedTopologies, len(harness.RemoteParallelism())-1)
}

// The tail family's size, written as the cells package sweeps it: three
// operations over the maintained client and the four protocols, at one value
// size and one goroutine.
//
// It is a separate count from the overhead family's because it is a separate
// measurement: the overhead cells subtract one arm from the other and report a
// mean, and these report a distribution. A percentile cannot be derived from a
// mean, which is why the criterion's second term needs cells of its own, and
// they are small because a tail is read from one caller's operations rather
// than from a machine's worth of them.
const (
	memcachedTailOps  = 3
	memcachedTailArms = memcachedProtocols + 1
)

// memcachedTailCells is how many benchmarks the tail family runs.
//
// They prepare once and their population is a hundredth of the shape's, so they
// are charged the ordinary allowance rather than the charge above, which is
// what leaving them out of the shapes below means.
func memcachedTailCells() int { return memcachedTailOps * memcachedTailArms }

func registerMemcached() {
	register(Suite{
		Name: "memcached",
		Description: "B-MC-01: the memcached driver against the maintained client it adapts, once for each of the four " +
			"values of Config.Protocol, with the raw-client-versus-adapter shape's sweep and its four seam figures on " +
			"both arms, and a tail family beside it reporting the median, the ninety-ninth and the ninety-ninth point " +
			"nine percentiles of one caller's operations on each of the five clients",
		Package:   memcachedPkg,
		Match:     "^BenchmarkMemcachedOverhead$|^BenchmarkMemcachedTail$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     memcachedOverheadSerialCells() + memcachedOverheadParallelCells() + memcachedTailCells(),
		Shapes: []Shape{
			{Cells: memcachedOverheadSerialCells(), Setups: 1, Setup: memcachedSetup},
			{Cells: memcachedOverheadParallelCells(), Setups: harness.RampRuns, Setup: memcachedSetup},
		},
		// The service in dev/integration/compose.yml, which is the memcached
		// 1.6 image pinned there by digest.
		Backend: "memcached",
		Provides: []string{
			// the memcached protocol choice's bench list names it, and the decision's criterion is
			// computed from these cells: the throughput and the overhead from
			// the first family, the ninety-ninth percentile from the second.
			"B-MC-01",
		},
		Criteria: []int{35},
	})
}

// memcachedPkg is where the cells live.
//
// A package of its own rather than the cells package, because that package
// measures the memory engines and takes no network client, and a reader running
// the memory sweeps should not be linking a memcached client to do it.
const memcachedPkg = "./bench/drivers/memcached"

// What each parser cost to write, and what fuzzing found in it.
//
// This is criterion 35's third term and it is deliberately not a cell: it is what each
// parser cost to write and what fuzzing found in it, which no benchmark
// measures. It is recorded here so that the memcached protocol choice reads all three terms from one
// place, and every sentence of it is a statement about the tree that a reader
// can check against the tree rather than a figure this package produced.
//
//   - The classic text parser is the smallest of the three. Its framing is a
//     line and a counted body, and the end-of-response condition is the part a
//     reader gets wrong: one that stopped at the first value would leave the
//     rest of a batch on the connection for whoever took it next.
//   - The binary parser is the easiest to frame, its header being fixed width
//     and carrying both the opaque and the compare-and-swap token. It is also
//     the one whose key length is a declared number rather than an arriving
//     byte, which is where its one bounded-allocation defect was, and the seed
//     that would have found it is now in its corpus.
//   - The meta parser is the largest. Its flags encode both the request and the
//     response, its opaque tokens match a pipelined reply to its request and a
//     no-op ends a batch, which is machinery the other two do not have. It is
//     also the only one that reads a remaining expiry, which is why the four
//     descriptors differ.
//
// What fuzzing found before the first campaign is one finding, in the
// connection-string target rather than in a parser, and it was a collision
// between a password and a parameter name rather than a leak; driver/memcached
// MAPPING.md carries it with the input, and the input is in the target's
// corpus. The three parser targets, their encoder counterparts and the expiry
// target are in dev/fuzz/targets.txt with their shares, and each of the parser
// targets asserts bounded allocation as well as the absence of a crash. What a
// campaign adds to that count is the runner's to record.
