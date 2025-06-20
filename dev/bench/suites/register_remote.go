package suites

import (
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// This file registers the suite that runs the raw-client-versus-adapter shape
// against a stand-in.
//
// The shape itself is in the harness package, because every Tier 1 driver owes
// this benchmark and their numbers compare with each other only if the cells
// are the same cells: the sweep, the interleaving of the two arms inside one
// run, the four figures counted at the client seam and the arithmetic that
// turns two arms into an overhead are built once and no driver builds any of
// them again. What this suite runs is that shape with the fake store of kvtest
// as the raw arm and a thin wrapper over it as the adapter arm, which is how
// the apparatus is shown to work before a network client exists anywhere in
// the tree.
//
// It claims no identifier and informs no criterion, and that is the whole
// reason it is on demand. The design's identifiers for the remote
// comparisons belong to the drivers that will run them, and each falls out of
// the exemption table in coverage_test.go when its driver arrives rather than
// here; a suite that claimed one for a fake would point a decision at a
// measurement of nothing. What is left is a suite whose cells measure a fake
// against a wrapper over the same fake, which is evidence about the apparatus
// rather than a measurement a release rests on, and the campaign's ceiling
// belongs to the measurements decisions rest on. It is registered, projected,
// held to the suite budget and run by name:
//
//	iqkvs-bench run -suite remoteshape -out <directory>
//
// The first cells of this shape a campaign runs are a driver's.
//
// One thing this registration cannot state, written here because the number
// below would otherwise look like a measurement of a driver. What the stand-in
// prepares is a map behind a mutex; what a driver prepares is a thousand
// writes across a connection to a backend a container away, which is not the
// same thing and is not charged here. A driver's own registration states its
// own charge, and the population of the shape is small for exactly that
// reason.

// The stand-in's sweep, as the registration needs it counted.
//
// The stand-in runs one topology, because a fake store is neither a standalone
// server nor a cluster and the cells say so; a driver sweeps the two the shape
// names. Every cell runs both arms, which is what makes it a comparison rather
// than two runs.
const (
	remoteShapeTopologies = 1
	remoteShapeArms       = 2
)

// remoteShapeSetup is what the projection charges one preparation of a cell of
// this suite.
//
// A preparation opens an arm, writes the shape's keyspace through it, takes
// the sample either side of the timed region, builds the trace and the ring of
// batches and takes one connection per goroutine. It is inside the ordinary
// allowance because the keyspace is a thousand keys through a map, and it is
// stated rather than left at that allowance because every parallel cell of
// this suite has its preparation repeated by the iteration ramp: a
// registration that said nothing would be charged the whole allowance once for
// every run of the ramp on every one of those cells, and what admits a suite
// is its projection rather than a stopwatch.
//
// The charge has room in it on purpose, and no comment here says how much: it
// is an average the runner compares a run's own setup figures with, the
// machines these suites run on are shared, and a charge with no room in it
// would report drift every time somebody else was busy.
//
// TestTheStandInPreparationFitsTheSetupBudget in the cells package is what
// holds this true. It runs the costliest cells of the family and reads the
// preparation the harness timed, rather than timing a copy of it, so that a
// step added to the preparation appears in what the charge is held to; it
// prints what each preparation cost.
const remoteShapeSetup = 25 * time.Millisecond

// remoteShapeSerialCells is how many benchmarks of this suite prepare once,
// which is both arms of every cell that runs on one goroutine.
func remoteShapeSerialCells() int {
	return remoteShapeArms * harness.RemoteCellCount(remoteShapeTopologies, 1)
}

// remoteShapeParallelCells is how many of them have their preparation repeated
// by the iteration ramp, which is both arms of every cell that fans out.
//
// A parallel cell counts its iterations with b.N because it fans out with the
// framework's parallel loop, so the framework calls it again for every larger
// count of the ramp and the preparation runs again with it. That is a property
// of the cells, which live in a test package this one cannot import, so the
// registration states it and the cells package holds it true.
func remoteShapeParallelCells() int {
	return remoteShapeArms * harness.RemoteCellCount(remoteShapeTopologies, len(harness.RemoteParallelism())-1)
}

func registerRemote() {
	register(Suite{
		Name: "remoteshape",
		Description: "the raw-client-versus-adapter shape run over the " + remoteStandInDriver +
			" arms: the fake store reached through a modelled client seam against the same seam under a thin store " +
			"wrapper, with both arms interleaved inside one run, the four remote figures counted at the seam and the " +
			"overhead computed from the two; it measures the apparatus rather than a driver, which is why it claims " +
			"no identifier and is on demand",
		Package:   cellsPkg,
		Match:     "^BenchmarkRemoteShape$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     remoteShapeSerialCells() + remoteShapeParallelCells(),
		Shapes: []Shape{
			{Cells: remoteShapeSerialCells(), Setups: 1, Setup: remoteShapeSetup},
			{Cells: remoteShapeParallelCells(), Setups: harness.RampRuns, Setup: remoteShapeSetup},
		},
		OnDemand: true,
		// None, and the file comment says why: the identifiers of the remote
		// comparisons belong to the drivers that will run them, and the
		// exemption table in coverage_test.go keeps every one of them until
		// the driver that earns it lands.
	})
}

// remoteStandInDriver is the name the stand-in's rows carry in place of a
// driver's, restated here because the description names it and the cells
// package, where it is declared, is a test package this one cannot import.
// TestTheRemoteShapeSuiteIsOutOfTheCampaignForTheReasonItStates there holds
// the two spellings together.
const remoteStandInDriver = "standin"
