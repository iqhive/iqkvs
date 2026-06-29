package suites

import (
	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// This file registers B-OB-01, the measurement criterion 21 is decided
// from: what attaching instrumentation costs, for the three attachments the
// design's criterion names.
//
// # The stand-in, stated here as well as in the cells
//
// The criterion names the memory engine's get path and these cells do not run
// it. Candidate (b) of the instrumentation attachment — a hook interface inside the drivers — exists
// in the design, in that record's candidate list and in no Go file, so
// the arm has to be written before it can be measured. Writing it as a field on
// memory.Config would ship the candidate before the measurement had decided
// whether it should, and writing it behind a build tag would make it a second
// run, which dev/bench/harness/remote.go forbids as a rule rather than as a
// preference. So the arms are prototypes in dev/apilab over the same internals
// every other prototype there uses.
//
//
// # What the criterion is computed from
//
// The isolated family, family=call. It is a call and nothing else — the same
// method reached directly, after a nil check that fails, and through an
// interface — which is a difference this machine has some chance of resolving.
//
// Whole-read timings need a source-linked calibration before a small
// difference can establish an overhead verdict.
//
// The allocation half of the criterion is decidable either way, because an
// allocation is a discrete event rather than a measurement. Every cell reports
// allocations.

// The sweep, as the registration needs it counted.
//
// Two families of three attachments. It stays this small deliberately: the
// question is the cost of a call and not the cost of a store, and a sweep over
// value sizes, goroutine counts and engines would spend the campaign's ceiling
// answering something nobody asked.
const (
	observeFamilies    = 2
	observeAttachments = 3
)

// observeCells is how many cells the match selects.
func observeCells() int { return observeFamilies * observeAttachments }

func registerObserve() {
	register(Suite{
		Name: "observe",
		Description: "what attaching instrumentation costs, for the three attachments criterion 21 names: " +
			"a nil hook, a no-op hook and a no-op wrapper, measured both as a call with nothing around it and " +
			"inside a whole read; the arms are prototypes in dev/apilab rather than the memory engine's own get " +
			"path, because the hook candidate exists in the design and in no Go file and writing it into " +
			"the engine would ship it before the measurement had decided whether it should",
		Package:   observePkg,
		Match:     "^BenchmarkObservabilityAttachment$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     observeCells(),
		Criteria: []int{
			21,
		},
		// criterion 21 is the cost of the three attachments, and it is
		// computed from these cells and no others: every arm of it is here and
		// nothing else in the repository puts the three side by side. So this
		// suite lists the identifier.
		Provides: []string{"B-OB-01"},
		// No backend and no dials. Every arm is in-process by construction:
		// the decision is about what a call costs, and a call that crossed a
		// socket would be measuring the socket.
	})
}

// observePkg is the package holding the cells, relative to the development
// module.
const observePkg = "./bench/observe"
