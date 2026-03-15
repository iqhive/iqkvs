package redisdecisions

import (
	"reflect"
	"strings"
	"testing"
)

// How a test in this package sees what a benchmark cell did.
//
// Every in-process check here runs a cell through testing.Benchmark and then
// reads the run back, and the value that call returns is not enough to read it
// back with. A body that failed or skipped during the framework's first
// calibration iteration reports no iterations, which is the one failure a count
// catches; a body that reported an error at any iteration after that reports the
// count it reached, and the framework hands the body an output writer that
// throws what it wrote away. So a cell whose own guard fired on the tenth
// iteration returns a result nothing can tell from a cell that passed, and a
// check written against the count alone was passing whatever the cell said about
// itself.
//
// What can be read back is the benchmark's own state, because the body is handed
// the *testing.B that carries it. A cleanup registered before the body runs
// reads the failure and the skip off that value once the body and everything it
// registered have finished, which is the one place all of them are true and none
// has been discarded yet.
//
// What the cell said is read there too, and it is the half that was missing.
// A test that could only report that a cell failed sent whoever read the failure
// off to run the cell again as a benchmark, which on a CI runner is a run nobody
// can make: the failure the coverage job reported for one delete cell said that
// it had failed and nothing about why, and the why was a guard naming its own
// figure and its own declaration.

// cellRun is one run of a benchmark cell, as a test can see it.
type cellRun struct {
	// result is what the framework measured, which is what a count of
	// iterations and a reported metric are read from.
	result testing.BenchmarkResult
	// failed is whether the body, or a cleanup it registered, reported an error
	// at any iteration, which the result cannot say.
	failed bool
	// skipped is whether the body skipped, which a result of no iterations
	// cannot be told from a failure.
	skipped bool
	// said is everything the cell wrote, which is what the framework would have
	// printed under the cell's name had it been run as a benchmark. It is read
	// only when the cell failed or skipped, because nothing reads it otherwise.
	said string
	// heard is whether said could be read at all; see [benchOutput].
	heard bool
}

// runCell runs one cell and reports what it did.
//
// The read is a cleanup rather than a statement after the body, for two
// reasons. A fatal leaves the body through a goexit, which runs deferred calls
// and cleanups and returns from nothing. And the framework runs a benchmark's
// cleanups last-registered first, so the one registered before the body is the
// last to run: it sees what the cell's own cleanups reported, the sweep of what
// the cell wrote among them, and what the framework itself reports about a body
// once it has returned.
//
// It accumulates rather than assigns because the framework calls the body again
// for every larger count of a b.N cell's ramp, and what is wanted is whether any
// of those calls failed rather than whether the last one did. What was said is
// assigned, because the framework keeps one buffer for the whole run and the
// last read holds every call's. Nothing is guarded: the framework waits for the
// body and its cleanups on a channel before this call returns, so the writes
// here are ordered before the read there.
func runCell(body func(b *testing.B)) cellRun {
	var run cellRun
	run.result = testing.Benchmark(func(b *testing.B) {
		b.Cleanup(func() {
			failed, skipped := b.Failed(), b.Skipped()
			run.failed = run.failed || failed
			run.skipped = run.skipped || skipped
			if failed || skipped {
				run.said, run.heard = benchOutput(b)
			}
		})
		body(b)
	})
	return run
}

// benchOutput is what a benchmark has written so far, and whether it could be
// read.
//
// The framework offers no way to ask for it. A benchmark run through
// testing.Benchmark is given a writer that discards, and what the benchmark says
// waits in an unexported buffer of its own until the run is over and is then
// written to that writer. So it is read out of the buffer by reflection, which
// reads one field it names and changes nothing.
//
// That is a reliance on how the testing package is written, and it is held
// rather than hoped for. A Go whose testing package keeps the text somewhere
// else makes this report that it could not read it, which is what the failure
// then says instead of saying nothing; and
// TestARunIsReadBackFromTheBenchmarkAndNotFromItsCount requires a failing cell's
// own words to come back, so the first run on such a Go fails there rather than
// every cell failure after it going quiet again.
func benchOutput(b *testing.B) (string, bool) {
	common := reflect.ValueOf(b).Elem().FieldByName("common")
	if common.Kind() != reflect.Struct {
		return "", false
	}
	output := common.FieldByName("output")
	if output.Kind() != reflect.Slice || output.Type().Elem().Kind() != reflect.Uint8 {
		return "", false
	}
	return string(output.Bytes()), true
}

// told renders what a cell said, for a test's failure message.
//
// A cell that said nothing is reported as such rather than as an empty line,
// and one whose words could not be read says why and what to do instead, which
// is the one case in which running the cell as a benchmark is still the advice.
func (r cellRun) told() string {
	switch {
	case !r.heard:
		return "what it said could not be read, because this Go's testing package does not keep a benchmark's output where " +
			"benchOutput looks for it; run this cell as a benchmark to read it"
	case strings.TrimSpace(r.said) == "":
		return "it said nothing"
	default:
		return "it said:\n" + strings.TrimRight(r.said, "\n")
	}
}

// mustRunCell runs one cell and fails the test unless the cell ran to the end
// and reported nothing.
//
// The three outcomes are told apart because they mean different things to
// whoever reads the failure. A cell that failed has a guard of its own that
// fired, and the guard names the axis it holds. A cell that skipped found the
// deployment it needs absent, which is what the two strategies nothing has
// deployed do and what the cells here are chosen not to do. A cell that reported
// no iterations did neither, so it never reached its loop and never said why.
//
// The first two carry what the cell said, because the guard that fired and the
// reason for the skip are in it and nowhere else.
func mustRunCell(t *testing.T, body func(b *testing.B)) testing.BenchmarkResult {
	t.Helper()
	run := runCell(body)
	switch {
	case run.failed:
		t.Fatalf("the cell reported a failure, and %s", run.told())
	case run.skipped:
		t.Fatalf("the cell skipped rather than running, and the cells driven here are the ones this server can run; %s", run.told())
	case run.result.N == 0:
		t.Fatal("the cell reported no iteration, so it reached neither its loop nor a reason for not reaching one")
	}
	return run.result
}

// TestARunIsReadBackFromTheBenchmarkAndNotFromItsCount is the control for the
// paragraphs above, and it is the one that says why they were written.
//
// Five bodies, each of which the framework reports differently. A body that
// fails on its first iteration never reaches the measured run, so the count is
// nought and a check written against the count catches it; that is the case the
// package was already holding and the reason the hole looked closed. A body that
// counts its own iterations and fails after the framework has ramped past them
// reports the count it reached, which is the case nothing could see. A body
// whose cleanup fails has finished its loop and reported its count, and its
// failure arrives after the body has returned. The other two are the outcomes a
// failure must not be confused with: a body that skipped and a body that ran to
// the end.
//
// Each failure and the skip is also read back in the cell's own words, because
// those are what a test reports when a cell fails, and a run that came back
// knowing that a cell failed and not what it said is the run that sent the
// reader of a CI log off to reproduce it.
func TestARunIsReadBackFromTheBenchmarkAndNotFromItsCount(t *testing.T) {
	benchPinTime(t, "20x")

	// What each body says, which is what has to come back. They are phrases a
	// cell would not say by accident, so that finding one is finding it.
	const (
		saidLate    = "a guard that fires once the framework has ramped past its first iteration"
		saidEarly   = "a guard that fires on the framework's first iteration"
		saidCleanup = "a sweep that left what the cell wrote behind"
		saidSkip    = "a deployment this server has not got"
	)
	heardIt := func(name string, run cellRun, said string) {
		t.Helper()
		if !run.heard {
			t.Errorf("what %s said could not be read, so every cell failure in this package reports that it failed and not why", name)
			return
		}
		if !strings.Contains(run.said, said) {
			t.Errorf("%s said %q and what was read back is %q", name, said, run.said)
		}
	}

	// The shape of Redis compare-and-swap's cells, which count with b.N because their work is
	// spread over goroutines: the framework runs the body again for every larger
	// count of the ramp, and the count it reports is the last one it reached.
	late := runCell(func(b *testing.B) {
		if b.N > 1 {
			b.Errorf(saidLate+", at %d", b.N)
		}
	})
	if !late.failed {
		t.Error("a cell that reported an error after the first iteration was read back as a cell that said nothing")
	}
	if late.result.N == 0 {
		t.Error("the framework reported no iteration for that cell, so a check written against the count would have caught it " +
			"and the hole this file exists to close was never open")
	}
	heardIt("a cell that failed after its first iteration", late, saidLate)

	early := runCell(func(b *testing.B) { b.Fatal(saidEarly) })
	if !early.failed {
		t.Error("a cell that failed on its first iteration was read back as a cell that said nothing")
	}
	if early.result.N != 0 {
		t.Errorf("the framework reported %d iterations for a cell that failed on its first, so the two failures are one case", early.result.N)
	}
	heardIt("a cell that failed on its first iteration", early, saidEarly)

	// The shape of every cell here, which sweeps what it wrote in a cleanup and
	// reports a sweep that failed, because keys that survive are what the next
	// run trips over.
	swept := runCell(func(b *testing.B) {
		b.Cleanup(func() { b.Error(saidCleanup) })
		for b.Loop() {
		}
	})
	if !swept.failed {
		t.Error("a cell whose cleanup reported an error was read back as a cell that said nothing")
	}
	heardIt("a cell whose cleanup failed", swept, saidCleanup)

	skipped := runCell(func(b *testing.B) { b.Skip(saidSkip) })
	if skipped.failed {
		t.Error("a cell that skipped was read back as a cell that failed, and the two are what a reader of the failure acts on differently")
	}
	if !skipped.skipped {
		t.Error("a cell that skipped was read back as a cell that ran")
	}
	heardIt("a cell that skipped", skipped, saidSkip)

	clean := runCell(func(b *testing.B) {
		for b.Loop() {
		}
	})
	if clean.failed || clean.skipped {
		t.Error("a cell that ran to the end and said nothing was read back as a cell that failed or skipped")
	}
	if clean.result.N == 0 {
		t.Error("a cell that ran to the end reported no iteration")
	}
}
