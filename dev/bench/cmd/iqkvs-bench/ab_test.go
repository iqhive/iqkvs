package main

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/machine"
	"github.com/iqhive/iqkvs/dev/bench/suites"
)

// These tests hold the A/B runner to what the bench-pr job may conclude, which
// is the part of it that cannot be checked by reading a figure. What it costs
// to measure is not tested here: a test that ran the suite would be a
// benchmark campaign in the test suite, and the runs in the pull request that
// added this file are the evidence that the measurement works.

// abTestArms builds two sides out of benchmark output, which is what the
// runner has at the point where it decides anything.
//
// The output is written as the toolchain writes it, rather than as cells
// constructed by hand, because the step being tested is the one that turns one
// side's rounds into the samples of one side.
func abTestArms(t *testing.T, baseRaw, treeRaw string) ab {
	t.Helper()
	s, ok := suites.Lookup(abCalibrationSuite)
	if !ok {
		t.Fatalf("the %s suite is not registered, and it is what this job runs", abCalibrationSuite)
	}
	r := ab{
		Suite:       s,
		Rounds:      abDefaultRounds,
		BaseRef:     "0123456789abcdef0123456789abcdef01234567",
		MachineName: "a-runner",
		Machine:     machine.Profile{Name: "a-runner", CPU: machine.CPU{VisibleCPUs: 2}, Go: machine.Go{GOOS: "linux", GOARCH: "amd64"}},
		Base:        &abArm{Label: "the base", Revision: "0123456789abcdef0123456789abcdef01234567", Runs: abDefaultRounds},
		Tree:        &abArm{Label: "this tree", Revision: "89abcdef0123456789abcdef0123456789abcdef", Dirty: true, Runs: abDefaultRounds},
		// The ordinary case on this job, and the one the report has to be
		// most careful about: a pull request that did not touch the suite, so
		// the two sides compiled the same program and the table below is the
		// runner rather than the change.
		Source: abDifference{Established: true, Differs: false, Files: 1, External: 31},
	}
	r.Projection, _ = suites.Project(s)
	r.Base.Raw.WriteString(baseRaw)
	r.Tree.Raw.WriteString(treeRaw)
	return r
}

// abTestFlat is a report with its line breaks taken out.
//
// These tests ask what the report says and not how it is wrapped. A sentence
// that a later edit rewraps says exactly what it said before, so a check that
// failed on the wrapping would be a check that fails for no reason, and the
// first person to meet one learns to rewrap the prose around the test rather
// than to read it.
func abTestFlat(report string) string {
	return strings.Join(strings.Fields(report), " ")
}

// abTestRaw is one side's output: one line per sample, as go test -benchmem
// prints it.
func abTestRaw(name string, nsPerOp []float64, bytesOp, allocsOp int) string {
	var b strings.Builder
	for _, ns := range nsPerOp {
		fmt.Fprintf(&b, "%s-16\t1000000\t%v ns/op\t%d B/op\t%d allocs/op\n", name, ns, bytesOp, allocsOp)
	}
	return b.String()
}

// TestATimedDifferenceIsNotCalledAnything is the promise the bench-pr job's own
// comment makes, and the one a table of percentages invites a reader to break.
//
// The machine cannot decide that a timed difference is a regression, so a
// report from it may not say that one is, may not say a side is faster or
// slower, and may not mark a row as the one to look at. A doubling is used
// because it is the case where a reader most wants the report to say something
// and where the report has least business saying it.
func TestATimedDifferenceIsNotCalledAnything(t *testing.T) {
	r := abTestArms(t,
		abTestRaw("BenchmarkMapGet", []float64{20, 20.1, 19.9, 20.2}, 0, 0),
		abTestRaw("BenchmarkMapGet", []float64{40, 40.2, 39.8, 40.4}, 0, 0))
	c, _, err := r.comparison()
	if err != nil {
		t.Fatalf("comparing: %v", err)
	}
	report := abTestFlat(string(renderAB(r, c)))

	if !strings.Contains(report, "+100.0%") {
		t.Error("the figure doubled and the report does not carry the change")
	}
	// The report uses these words in two places and only two, and in both it
	// is refusing to use them. Those sentences are taken out first, so that
	// what the check runs over is everywhere else. Their absence fails the
	// test as well, because a report that no longer refuses is a report that
	// has quietly stopped promising anything.
	rest := report
	for _, refusal := range []string{abNoVerdict, abNoWords} {
		if !strings.Contains(rest, refusal) {
			t.Fatalf("the report no longer says %q, which is where it refuses to call a timed difference anything", refusal)
		}
		rest = strings.ReplaceAll(rest, refusal, "")
	}
	for _, verdict := range []string{"slower", "faster", "speed-up", "regression", "improvement"} {
		if strings.Contains(strings.ToLower(rest), verdict) {
			t.Errorf("the report calls something %q on a machine whose calibration says it cannot decide that", verdict)
		}
	}
	if !strings.Contains(report, "not a reference machine") {
		t.Error("the report does not say the machine is not a reference machine")
	}
	if !strings.Contains(report, "no column for whether a difference is") {
		t.Error("the report does not say that it has no column for whether a difference is real")
	}
}

// TestACountedDifferenceIsStatedInTheIndicative holds the one distinction this
// runner draws between what it records and what it decides.
//
// An allocation is a discrete event, so the machine's noise has nothing to do
// with it and the report says it happened rather than that it may have. The
// report also has to say that it is not blocking on it, because the reader who
// sees a firm statement in a job that did not fail will otherwise conclude the
// job is broken.
func TestACountedDifferenceIsStatedInTheIndicative(t *testing.T) {
	r := abTestArms(t,
		abTestRaw("BenchmarkSyncMapGet", []float64{50, 50, 50, 50}, 0, 0),
		abTestRaw("BenchmarkSyncMapGet", []float64{50, 50, 50, 50}, 64, 1))
	c, _, err := r.comparison()
	if err != nil {
		t.Fatalf("comparing: %v", err)
	}
	if rows := countedFigures(c); len(rows) != 2 {
		t.Fatalf("an allocation and its bytes were added and the counted rows are %v", rows)
	}
	report := abTestFlat(string(renderAB(r, c)))
	counted, timed, found := strings.Cut(report, "## Timed figures")
	if !found {
		t.Fatal("the report has no timed section, so the counted one cannot be read apart from it")
	}
	if !strings.Contains(counted, "allocations per operation") || !strings.Contains(counted, "from zero to 1") {
		t.Error("the counted section does not say that a cell that allocated nothing now allocates something")
	}
	if strings.Contains(counted, "Neither side allocates") {
		t.Error("an allocation was added and the counted section says neither side allocates anything the other does not")
	}
	if !strings.Contains(counted, "is a difference") {
		t.Error("the counted section hedges a difference that needs no threshold")
	}
	if !strings.Contains(counted, "`ci` workflow") {
		t.Error("the counted section states a difference firmly and does not say where the gate that blocks on it lives")
	}
	if strings.Contains(timed, "from zero to") {
		t.Error("a counted figure was rendered in the timed table as well")
	}
}

// TestNothingRoseIsSaidPlainly is the ordinary case, and the one the report is
// most likely to get wrong: a comparison of two trees that differ in nothing
// this suite measures must not read as though it found something.
func TestNothingRoseIsSaidPlainly(t *testing.T) {
	r := abTestArms(t,
		abTestRaw("BenchmarkMapGet", []float64{20, 20.1, 19.9, 20.2}, 0, 0),
		abTestRaw("BenchmarkMapGet", []float64{20.05, 20, 20.15, 19.95}, 0, 0))
	c, _, err := r.comparison()
	if err != nil {
		t.Fatalf("comparing: %v", err)
	}
	report := abTestFlat(string(renderAB(r, c)))
	if !strings.Contains(report, "Neither side allocates anything the other does not") {
		t.Error("nothing was allocated on either side and the counted section does not say so")
	}
	if !strings.Contains(report, "| `BenchmarkMapGet` | ns_op |") {
		t.Error("the timed table leaves out a cell, and it is meant to be the whole suite")
	}
}

// TestTheReportSaysWhatItRanOn is what the bench-pr job's comment is for. A
// reader who cannot see the machine, the number of rounds and the two
// revisions has no way to judge how much the table below is worth.
func TestTheReportSaysWhatItRanOn(t *testing.T) {
	r := abTestArms(t,
		abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0),
		abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0))
	r.Base.Elapsed, r.Tree.Elapsed = 12*time.Second, 13*time.Second
	c, _, err := r.comparison()
	if err != nil {
		t.Fatalf("comparing: %v", err)
	}
	report := abTestFlat(string(renderAB(r, c)))
	for _, want := range []string{
		"a-runner",
		"linux/amd64",
		fmt.Sprintf("**Rounds**: %d", abDefaultRounds),
		"`0123456789ab`",
		"with uncommitted changes",
		"alternating",
	} {
		if !strings.Contains(report, want) {
			t.Errorf("the report does not say %q", want)
		}
	}
}

// TestTwoSidesThatMeasuredDifferentCellsIsARunnerFailure is one of the four
// things this job fails for, and it is the one that looks most like a finding.
//
// A cell only one side ran is not a comparison with a large difference; it is
// no comparison, and a table of whatever the two happened to share would be a
// report on the part nobody changed.
func TestTwoSidesThatMeasuredDifferentCellsIsARunnerFailure(t *testing.T) {
	r := abTestArms(t,
		abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0),
		abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0)+abTestRaw("BenchmarkAdded", []float64{5}, 0, 0))
	_, _, err := r.comparison()
	if err == nil {
		t.Fatal("one side measured a cell the other did not and the comparison was rendered anyway")
	}
	if !strings.Contains(err.Error(), "BenchmarkAdded") {
		t.Errorf("the failure does not name the cell only one side measured: %v", err)
	}
	if strings.Contains(err.Error(), "only at") {
		t.Errorf("the base measured no cell of its own and the failure says it did: %v", err)
	}
}

// TestASideThatMeasuredNothingIsARunnerFailure keeps a run that produced no
// benchmark line from being reported as a suite whose cells all vanished.
func TestASideThatMeasuredNothingIsARunnerFailure(t *testing.T) {
	r := abTestArms(t, "", abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0))
	_, _, err := r.comparison()
	if err == nil {
		t.Fatal("a side produced no benchmark line and the comparison was rendered anyway")
	}
	if !strings.Contains(err.Error(), "no benchmark line") {
		t.Errorf("the failure does not say that a side measured nothing: %v", err)
	}
}

// TestAFailureIsStillAReport holds the file the job posts whatever happened.
//
// The comment is the only thing most readers of this job will see, so a
// comparison that never ran has to say that it never ran, that the fault is
// the runner's, and that nothing about the change has been established.
func TestAFailureIsStillAReport(t *testing.T) {
	r := abTestArms(t, "", "")
	report := abTestFlat(string(renderABFailure(r, faultRunner, errors.New("the archive could not be taken"))))
	for _, want := range []string{
		"did not run",
		"the runner rather than the change",
		"the archive could not be taken",
		"nothing here is a gate",
	} {
		if !strings.Contains(report, want) {
			t.Errorf("the failure report does not say %q", want)
		}
	}
}

// TestAFailureInTheTreeIsNotBlamedOnTheRunner is the reader this report used to
// send the wrong way.
//
// Of the four things the command fails for, one is a suite run that did not
// finish, and on the arm built from the pull request's own tree that is most
// often the branch's own code: something that does not compile, or a benchmark
// that panicked. A report whose first sentence says in bold that the runner is
// at fault sends that author to the one place the fault is not.
func TestAFailureInTheTreeIsNotBlamedOnTheRunner(t *testing.T) {
	r := abTestArms(t, "", "")
	r.Tree.Runs = 1
	report := abTestFlat(string(renderABFailure(r, faultChange, errors.New("the run of sentinel at this tree in round 1 did not finish"))))
	if !strings.Contains(report, "this branch rather than the runner") {
		t.Error("the tree's own run failed and the report still says the runner is at fault")
	}
	if strings.Contains(report, "the runner rather than the change") {
		t.Error("the report carries both verdicts at once, so it decides nothing")
	}
	for _, want := range []string{
		"does not compile",
		"this job's log",
		fmt.Sprintf("ran %d time(s) on this machine", abDefaultRounds),
	} {
		if !strings.Contains(report, want) {
			t.Errorf("the failure report does not say %q, which is what sends the author to the right place", want)
		}
	}
}

// TestWhoseFaultADifferentSetOfCellsIsFollowsTheSource holds the one failure
// whose cause cannot be read off which arm it came from.
//
// A set of cells that moved between two arms built from different source is
// the change adding or removing a benchmark. The same thing between two arms
// built from identical source is a cell that vanished from a program nobody
// altered, which is the machine and nobody else.
func TestWhoseFaultADifferentSetOfCellsIsFollowsTheSource(t *testing.T) {
	for _, c := range []struct {
		name  string
		diff  abDifference
		want  abFault
		blame string
	}{
		{"the sides compiled different source", abDifference{Established: true, Differs: true}, faultCells, "this change rather than the runner"},
		{"the sides compiled the same source", abDifference{Established: true}, faultRunner, "the runner rather than the change"},
		{"the source could not be established", abDifference{Why: errors.New("go list failed")}, faultRunner, "the runner rather than the change"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := abTestArms(t,
				abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0),
				abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0)+abTestRaw("BenchmarkAdded", []float64{5}, 0, 0))
			r.Source = c.diff
			_, fault, err := r.comparison()
			if err == nil {
				t.Fatal("one side measured a cell the other did not and the comparison was rendered anyway")
			}
			if fault != c.want {
				t.Errorf("the fault is %v and the source says it is %v", fault, c.want)
			}
			if report := abTestFlat(string(renderABFailure(r, fault, err))); !strings.Contains(report, c.blame) {
				t.Errorf("the report does not blame %q", c.blame)
			}
		})
	}
}

// TestACellsMismatchIsNotToldAsAFailedRun is the story the fix above it left
// without one.
//
// A set of cells that moved between two sides built from different source is
// the change's doing, so the report blames the change. It is not the other
// thing the report blames the change for. Both sides built, both sides ran
// every round they were asked for, nothing failed and there is no tail of a
// failed run anywhere to be read. A report that reached for the sentences
// about a suite that did not finish would tell an author their code does not
// compile when it had just compiled twice, and send them to a log to look for
// a tail that is not in it.
func TestACellsMismatchIsNotToldAsAFailedRun(t *testing.T) {
	r := abTestArms(t,
		abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0),
		abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0)+abTestRaw("BenchmarkAdded", []float64{5}, 0, 0))
	r.Source = abDifference{
		Established: true, Differs: true, Files: 2, Build: 3, External: 31,
		Changed: []string{"dev/bench/sentinel/sentinel_test.go"},
	}
	_, fault, err := r.comparison()
	if err == nil {
		t.Fatal("the two sides measured different cells and the comparison was rendered anyway")
	}
	if fault != faultCells {
		t.Fatalf("a set of cells the change moved is reported as fault %v", fault)
	}
	report := abTestFlat(string(renderABFailure(r, fault, err)))
	for _, want := range []string{
		"this change rather than the runner",
		"Nothing failed",
		"both sides ran every round they were asked for",
		"The source line below says the two sides compiled different programs",
		"added a benchmark or took one away",
		"BenchmarkAdded",
		fmt.Sprintf("The base finished %d run(s) and this tree finished %d run(s)", abDefaultRounds, abDefaultRounds),
	} {
		if !strings.Contains(report, want) {
			t.Errorf("the report of a cells mismatch does not say %q", want)
		}
	}
	for _, mustNot := range []string{
		"it did not finish",
		"does not compile",
		"panicked",
		"The tail of the failed run is in",
		"the runner rather than the change",
	} {
		if strings.Contains(report, mustNot) {
			t.Errorf("both sides ran to the end and the report still says %q", mustNot)
		}
	}
}

// TestARunThatDidNotFinishIsNotCountedAsARun holds the one bullet a reader
// consults to see how far the job got.
//
// The count used to be taken before the run's error was looked at, so a report
// whose prose said the tree's suite had not finished carried a bullet a few
// lines below saying the tree had run. Of everything in that report, the line
// a reader goes to for how far it got was the line that was false.
func TestARunThatDidNotFinishIsNotCountedAsARun(t *testing.T) {
	r := abTestArms(t, "", "")
	// Round one runs the base and then this tree, so a tree that breaks on its
	// first run breaks with one finished run behind it and none of its own.
	r.Base.Runs, r.Tree.Runs = 1, 0
	report := abTestFlat(string(renderABFailure(r, faultChange, errors.New("the run of sentinel at this tree in round 1 did not finish"))))
	if !strings.Contains(report, "The base finished 1 run(s) and this tree finished 0 run(s)") {
		t.Errorf("the report does not say how far each side got, or says the broken side ran: %s", report)
	}
	if !strings.Contains(report, "a run that did not finish is not counted among them") {
		t.Error("the report gives a count that excludes the failed run and does not say that is what it is doing")
	}
	if strings.Contains(report, "this tree finished 1 run(s)") {
		t.Error("the tree's run did not finish and the report counts it as a run")
	}
}

// TestTheFingerprintCoversHowTheSourcesAreCompiled is the headline claim of
// this whole report, and it had a hole in it.
//
// The comparison covered the closure's source files and the versions of the
// modules outside the tree, and nothing else. Appending a godebug directive to
// the development module's go.mod changes what the compiled program does at
// run time, and the report went on asserting in bold that the two sides had
// compiled the same program. A go.mod also carries the language version, the
// toolchain line and every replace, and a go.work decides which modules take
// part at all, so this is the general case rather than one directive.
func TestTheFingerprintCoversHowTheSourcesAreCompiled(t *testing.T) {
	s, ok := suites.Lookup(abCalibrationSuite)
	if !ok {
		t.Fatalf("the %s suite is not registered", abCalibrationSuite)
	}
	root, err := repoRoot()
	if err != nil {
		t.Skipf("not a git working tree, and this reads one: %v", err)
	}
	tree := abArmAt("this tree", root)
	src := abSourceOf(tree, s)
	if src.Err != nil {
		t.Fatalf("listing what %s compiles: %v", s.Name, src.Err)
	}
	// The module the suite lives in and the workspace that decides which
	// modules the build uses. Both are read out of the tree rather than named
	// here as strings a later move would leave pointing at nothing. The names
	// have forward slashes on every platform, as git gives them.
	for _, want := range []string{"dev/go.mod", "go.work"} {
		if _, ok := src.Build[want]; !ok {
			t.Errorf("%s is not among the files that decide how the sources are compiled: %v", want, slices.Sorted(maps.Keys(src.Build)))
		}
	}
	for rel, sum := range src.Build {
		if strings.HasPrefix(sum, "unreadable") {
			t.Errorf("%s was not read: %s", rel, sum)
		}
		if filepath.IsAbs(rel) || strings.HasPrefix(rel, "..") {
			t.Errorf("%s is not named relative to the tree it belongs to, so the two sides cannot be compared by it", rel)
		}
	}

	// The reader's case: one module file differs and not a line of Go. The two
	// sides compiled different programs and the report has to say so rather
	// than reach for the sentence that disclaims the table.
	gomod := "dev/go.mod"
	godebug := abSource{
		Files: src.Files, Build: maps.Clone(src.Build), External: src.External, Fingerprint: "elsewhere",
	}
	godebug.Build[gomod] = "the same file with a godebug directive appended"
	d := abCompare(src, godebug)
	if !d.Established || !d.Differs {
		t.Fatalf("a module file changed and the comparison says the two sides are the same: %+v", d)
	}
	if !slices.Contains(d.ChangedBuild, gomod) {
		t.Errorf("%s is not named among the module files that differ: %v", gomod, d.ChangedBuild)
	}
	if len(d.Changed) != 0 {
		t.Errorf("no source file changed and the report names %v as source files that differ", d.Changed)
	}

	r := abTestArms(t,
		abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0),
		abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0))
	r.Source = d
	c, _, err := r.comparison()
	if err != nil {
		t.Fatalf("comparing: %v", err)
	}
	report := abTestFlat(string(renderAB(r, c)))
	if strings.Contains(strings.ToLower(report), "compiled the same program") {
		t.Error("a module file that decides how the sources are compiled differs and the report says the two sides compiled the same program")
	}
	for _, want := range []string{"compiled different programs", "`" + gomod + "`", "decide how those sources are compiled"} {
		if !strings.Contains(strings.ToLower(report), strings.ToLower(want)) {
			t.Errorf("the report does not say %q", want)
		}
	}

	// And the claim, where it is made, says where it stops. A bold claim whose
	// edge a reader has to find by driving it is the thing this came from.
	same := abTestFlat(string(renderAB(abTestArms(t,
		abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0),
		abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0)), c)))
	for _, want := range []string{
		"compiled the same program",
		"every module and workspace file that decides how those sources are compiled",
		"does not cover is the toolchain and the module cache",
	} {
		if !strings.Contains(same, want) {
			t.Errorf("the report claims the two sides are the same program and does not say %q", want)
		}
	}
}

// TestTheReportNeverRendersAFormattingError holds the whole of this report to
// being prose.
//
// Its sentences are assembled by format verbs, and [abCount] takes the plural
// of a count as a format string because the plural is the one that has a
// number in it. A plural written without a verb goes through Sprintf and comes
// out with the count appended as a formatting error, in bold, in the opening
// paragraph of a pull request comment. That is what happened, on the section
// that is the first thing a reader of this job sees, and no test caught it
// because every test asked what the report said and none asked whether it had
// been rendered at all. The counts below are chosen to take each branch at one
// and at more than one, since it is the plural that carries the risk.
func TestTheReportNeverRendersAFormattingError(t *testing.T) {
	for _, d := range []abDifference{
		{Established: true, Files: 1, Build: 1, External: 1},
		{Established: true, Files: 12, Build: 2, External: 130},
		{Established: true, Differs: true, Files: 12, Build: 2, External: 130},
		{Established: true, Differs: true, Files: 12, Build: 2, External: 130, Changed: []string{"a_test.go"}},
		{Established: true, Differs: true, Files: 12, Build: 2, External: 130, ChangedBuild: []string{"dev/go.mod"}},
		{
			Established: true, Differs: true, Files: 12, Build: 2, External: 130,
			Changed:      []string{"a_test.go", "b_test.go"},
			ChangedBuild: []string{"dev/go.mod", "go.work"},
		},
		{
			Established: true, Differs: true, Files: 40, Build: 2, External: 130,
			Changed:      make([]string, abNamedFiles+3),
			ChangedBuild: []string{"dev/go.mod"},
		},
		{Why: errors.New("go list failed")},
		{},
	} {
		r := abTestArms(t,
			abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0),
			abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0))
		r.Source = d
		c, _, err := r.comparison()
		if err != nil {
			t.Fatalf("comparing: %v", err)
		}
		// The marker every failed verb in the standard library's formatting
		// begins with, which is the one thing they all have in common.
		for what, report := range map[string]string{
			"the comparison":   string(renderAB(r, c)),
			"a runner fault":   string(renderABFailure(r, faultRunner, errors.New("the archive could not be taken"))),
			"a failed run":     string(renderABFailure(r, faultChange, errors.New("the run did not finish"))),
			"a cells mismatch": string(renderABFailure(r, faultCells, errors.New("the two sides did not measure the same cells"))),
		} {
			if i := strings.Index(report, "%!"); i >= 0 {
				t.Errorf("%s of %+v renders a formatting error: %s", what, d, abTestFlat(report[i:min(i+120, len(report))]))
			}
		}
	}
}

// TestTheLocalRunnerAndTheWorkflowAskForTheSameBase is why the local target
// exists at all.
//
// It exists because a CI job with nothing local to run it rots, and a local
// target that compares against a different commit than the job does is not
// something that runs the job. The workflow used the tip of the base branch at
// the event and the target used the merge base, which agree only on a branch
// whose base has not moved since it forked, so on every other branch the local
// run answered a different question and nobody would have noticed.
func TestTheLocalRunnerAndTheWorkflowAskForTheSameBase(t *testing.T) {
	root, err := repoRoot()
	if err != nil {
		t.Skipf("not a git working tree, and this reads one: %v", err)
	}
	makefile, err := os.ReadFile(filepath.Join(root, "Makefile"))
	if err != nil {
		t.Fatalf("reading the Makefile, which is what runs this locally: %v", err)
	}
	workflow, err := os.ReadFile(filepath.Join(root, ".github", "workflows", "bench-pr.yml"))
	if err != nil {
		t.Fatalf("reading the workflow, which is what runs this on a pull request: %v", err)
	}
	for _, c := range []struct {
		where string
		body  string
		want  string
	}{
		{"the Makefile", string(makefile), `git merge-base "origin/$(DEFAULT_BRANCH)" HEAD`},
		{"the workflow", string(workflow), `git merge-base "origin/$BASE_BRANCH" HEAD`},
	} {
		if !strings.Contains(c.body, c.want) {
			t.Errorf("%s does not take the base as %s, so the two compare against different commits", c.where, c.want)
		}
	}
	// The tip of the base branch is still read, and only after the merge base
	// could not be had. Ahead of it, it would be the disagreement again.
	mergeBase := strings.Index(string(workflow), `base="$(git merge-base`)
	fallback := strings.Index(string(workflow), `base="$BASE_SHA"`)
	switch {
	case mergeBase < 0 || fallback < 0:
		t.Fatal("the workflow no longer has both a merge base and a fallback, so which commit it compares against cannot be checked here")
	case fallback < mergeBase:
		t.Error("the workflow takes the tip of the base branch before the merge base, which is the commit the local target does not use")
	}
}

// TestTheRoundsAlternate is the interleaving, which is the whole method.
//
// What it holds is the property the method rests on: over an even number of
// rounds each side runs the same number of times and holds the earlier slot of
// a round the same number of times. A runner that ran base then tree every
// round would give one side every earlier slot, and a machine that warms up
// inside a round would then charge the difference to whichever side that was.
func TestTheRoundsAlternate(t *testing.T) {
	base, tree := &abArm{Label: "the base"}, &abArm{Label: "this tree"}
	for _, rounds := range []int{2, 4, 6, 8} {
		runs, first := map[string]int{}, map[string]int{}
		for round := 1; round <= rounds; round++ {
			order := abOrder(round, base, tree)
			if len(order) != 2 || order[0] == order[1] {
				t.Fatalf("round %d runs %d arm(s)", round, len(order))
			}
			first[order[0].Label]++
			for _, arm := range order {
				runs[arm.Label]++
			}
		}
		if runs[base.Label] != rounds || runs[tree.Label] != rounds {
			t.Errorf("over %d rounds the sides ran %v", rounds, runs)
		}
		if first[base.Label] != first[tree.Label] {
			t.Errorf("over %d rounds the earlier slot of a round went to %v, so a drift inside a round is charged to one side", rounds, first)
		}
	}
}

// TestTheDefaultRoundCountIsEven is what the test above rests on. An odd
// default would leave one side holding the earlier slot once more than the
// other on every run of this job, for ever.
func TestTheDefaultRoundCountIsEven(t *testing.T) {
	if abDefaultRounds%2 != 0 {
		t.Errorf("the default is %d rounds, and an odd number does not balance the two sides", abDefaultRounds)
	}
}

// TestAComparisonNobodyCanAffordIsRefusedBeforeItRuns holds the budget in
// front of the measurement rather than behind it, which is the rule the run
// command follows for the same reason: a refusal should cost nothing.
func TestAComparisonNobodyCanAffordIsRefusedBeforeItRuns(t *testing.T) {
	s, ok := suites.Lookup(abCalibrationSuite)
	if !ok {
		t.Fatalf("the %s suite is not registered", abCalibrationSuite)
	}
	p, err := suites.Project(s)
	if err != nil {
		t.Fatalf("projecting %s: %v", s.Name, err)
	}
	if err := abAffordable(p, abDefaultRounds); err != nil {
		t.Errorf("the suite this job runs at its default rounds is refused as too expensive: %v", err)
	}
	// One more round than the budget holds, computed from the projection so
	// that this stays a statement about the budget and not about a constant
	// somebody has to remember to change.
	rounds := int(harness.SuiteBudget/(2*p.Duration)) + 1
	if err := abAffordable(p, rounds); err == nil {
		t.Errorf("%d rounds of %v a side is over the %v budget and was not refused", rounds, p.Duration, harness.SuiteBudget)
	}
}

// TestTheWorkspaceIsPinnedToTheTreeItBelongsTo is the defect the extraction
// would otherwise have, and the one that would be invisible in the output.
//
// The go command finds a workspace by walking up from the directory it runs
// in, and an environment can carry one outright. Either way the base could be
// built against the working tree it is meant to be compared with, and the
// report would then show two identical sides and read as a change that did
// nothing.
func TestTheWorkspaceIsPinnedToTheTreeItBelongsTo(t *testing.T) {
	dir := t.TempDir()
	if got := workspaceOf(dir); got != "off" {
		t.Errorf("a tree with no workspace resolves to %q, and a workspace found above it would be the wrong one", got)
	}
	work := filepath.Join(dir, "go.work")
	if err := os.WriteFile(work, []byte("go 1.26\n"), 0o644); err != nil {
		t.Fatalf("writing a workspace: %v", err)
	}
	if got := workspaceOf(dir); got != work {
		t.Errorf("a tree with a workspace resolves to %q and not to its own %q", got, work)
	}
}

// TestTheTailOfAFailedRunIsWhatReachesTheLog keeps the whole of a benchmark's
// output out of a pull request's log, which is how a reader learns to stop
// opening it.
func TestTheTailOfAFailedRunIsWhatReachesTheLog(t *testing.T) {
	var all strings.Builder
	for i := range 100 {
		fmt.Fprintf(&all, "line %d\n", i)
	}
	got := string(tail([]byte(all.String()), 10))
	if strings.Count(got, "\n") > 11 {
		t.Errorf("the tail carries %d lines", strings.Count(got, "\n"))
	}
	if !strings.Contains(got, "line 99") {
		t.Error("the tail does not carry the last line, which is where a failure says what it was")
	}
	if short := "one line, no newline at the end"; string(tail([]byte(short), 10)) != short {
		t.Error("output with fewer lines than the tail asks for is not returned whole")
	}
}

// TestTwoIdenticalProgramsAreNotReportedAsAVerdict is the thing this report
// gets wrong most often, because it gets it wrong on almost every pull request.
//
// The suite this job runs benchmarks a native Go map and a sync.Map and imports
// nothing from this repository, so a pull request that does not touch the suite
// gives both sides the same program to compile. The table is then a measurement
// of the runner with a Change column on it, and a reader who has just pushed a
// change will take a column of percentages for a verdict on that change unless
// the report says otherwise before they reach it.
func TestTwoIdenticalProgramsAreNotReportedAsAVerdict(t *testing.T) {
	r := abTestArms(t,
		abTestRaw("BenchmarkMapGet", []float64{20, 20, 20, 20}, 0, 0),
		abTestRaw("BenchmarkMapGet", []float64{26, 26, 26, 26}, 0, 0))
	c, _, err := r.comparison()
	if err != nil {
		t.Fatalf("comparing: %v", err)
	}
	report := abTestFlat(string(renderAB(r, c)))

	head, _, found := strings.Cut(report, "## Timed figures")
	if !found {
		t.Fatal("the report has no timed section")
	}
	for _, want := range []string{
		"the two sides compiled the same program",
		"not a verdict on this change",
		"this runner's own spread over two identical programs",
		"the number to hold any other number against",
	} {
		if !strings.Contains(strings.ToLower(head), strings.ToLower(want)) {
			t.Errorf("the sides compiled the same program and the report does not say %q before the table", want)
		}
	}
	// Before the table and before the machine, because a reader who has
	// reached a percentage has already drawn the conclusion.
	if strings.Index(report, "compiled the same program") > strings.Index(report, "## Timed figures") {
		t.Error("the report says the two sides are the same program only after the table it qualifies")
	}
}

// TestSidesThatDifferAreReportedAsDiffering is the other half, and the reason
// the question is asked of the extraction rather than answered from the suite's
// name. A pull request that does touch the suite is an ordinary thing, and a
// report that assumed its way to "these are identical" would state the wrong
// answer confidently on exactly the pull requests where it matters.
func TestSidesThatDifferAreReportedAsDiffering(t *testing.T) {
	r := abTestArms(t,
		abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0),
		abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0))
	r.Source = abDifference{
		Established: true, Differs: true, Files: 2, External: 31,
		Changed: []string{"dev/bench/sentinel/sentinel_test.go"},
	}
	c, _, err := r.comparison()
	if err != nil {
		t.Fatalf("comparing: %v", err)
	}
	report := abTestFlat(string(renderAB(r, c)))
	for _, want := range []string{
		"the two sides compiled different programs",
		"`dev/bench/sentinel/sentinel_test.go`",
		"a comparison of two programs rather than of one program with itself",
	} {
		if !strings.Contains(strings.ToLower(report), strings.ToLower(want)) {
			t.Errorf("the suite's own source differs and the report does not say %q", want)
		}
	}
	if strings.Contains(strings.ToLower(report), "not a verdict on this change") {
		t.Error("the two sides compiled different programs and the report still disclaims the table as the runner's own spread")
	}
}

// TestAnUnestablishedSourceIsNotGuessedAt keeps the report from filling in the
// comfortable answer when it does not have one. Saying "these were identical"
// on a run that could not find out would be the one wrong answer that cannot be
// recovered from, because a reader who believes it discounts a real difference.
func TestAnUnestablishedSourceIsNotGuessedAt(t *testing.T) {
	r := abTestArms(t,
		abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0),
		abTestRaw("BenchmarkMapGet", []float64{20}, 0, 0))
	r.Source = abDifference{Why: errors.New("go list failed at the base")}
	c, _, err := r.comparison()
	if err != nil {
		t.Fatalf("comparing: %v", err)
	}
	report := abTestFlat(string(renderAB(r, c)))
	if !strings.Contains(report, "could not be established") || !strings.Contains(report, "go list failed at the base") {
		t.Error("the source comparison failed and the report does not say so, or does not say why")
	}
	for _, mustNot := range []string{"compiled the same program", "compiled different programs"} {
		if strings.Contains(strings.ToLower(report), mustNot) {
			t.Errorf("the source comparison failed and the report asserts %q anyway", mustNot)
		}
	}
}

// TestWhatTheSidesCompileIsReadOutOfTheTree is the machinery the two tests
// above stand on, driven over real directories rather than over a struct
// somebody filled in.
//
// It is the part that could silently answer "identical" for the wrong reason:
// a file it failed to read, a path it compared against the wrong root, or a
// closure it took from the working tree for both sides.
func TestWhatTheSidesCompileIsReadOutOfTheTree(t *testing.T) {
	s, ok := suites.Lookup(abCalibrationSuite)
	if !ok {
		t.Fatalf("the %s suite is not registered", abCalibrationSuite)
	}
	root, err := repoRoot()
	if err != nil {
		t.Skipf("not a git working tree, and this reads one: %v", err)
	}
	tree := abArmAt("this tree", root)
	src := abSourceOf(tree, s)
	if src.Err != nil {
		t.Fatalf("listing what %s compiles: %v", s.Name, src.Err)
	}
	if len(src.Files) == 0 {
		t.Fatal("the suite compiles no file of this repository, which would make every comparison come out identical")
	}
	for rel, sum := range src.Files {
		if strings.HasPrefix(sum, "unreadable") {
			t.Errorf("%s was not read: %s", rel, sum)
		}
		if filepath.IsAbs(rel) || strings.HasPrefix(rel, "..") {
			t.Errorf("%s is not named relative to the tree it belongs to, so the two sides cannot be compared by it", rel)
		}
	}
	if len(src.External) == 0 {
		t.Error("the closure takes nothing from outside the tree, and it compiles against the standard library at least")
	}

	// The same arm listed twice is the same fingerprint, or nothing built on
	// it means anything.
	if again := abSourceOf(tree, s); again.Fingerprint != src.Fingerprint {
		t.Error("two listings of one tree disagree, so a difference between the two sides would not mean the source differed")
	}
	if d := abCompare(src, src); !d.Established || d.Differs || len(d.Changed) != 0 {
		t.Errorf("a tree compared with itself came out as differing: %+v", d)
	}

	// A file whose contents differ is the case the whole report turns on, so
	// it is driven rather than reasoned about.
	moved := abSource{Files: maps.Clone(src.Files), Build: src.Build, External: src.External, Fingerprint: "elsewhere"}
	var any string
	for rel := range moved.Files {
		any = rel
		break
	}
	moved.Files[any] = "a different hash"
	d := abCompare(src, moved)
	if !d.Established || !d.Differs {
		t.Fatalf("a file's contents changed and the comparison says the two sides are the same: %+v", d)
	}
	if !slices.Contains(d.Changed, any) {
		t.Errorf("the changed file %s is not named among %v", any, d.Changed)
	}
}

// TestTheTreeIsFoundHoweverItsRootIsSpelled is why the two tests above failed
// on Windows, and the defect was in the tool rather than in the tests.
//
// The root of a tree comes from git, which writes it with forward slashes on
// every platform, and the directories held against it come from go list, which
// writes them the way the platform does. On Windows the two never shared a
// prefix, so no source file and no module file of the repository was counted as
// part of this tree. The base, extracted under a temporary directory that is
// spelled the platform's way, kept all of its files, so every comparison came
// out as two different programs and named each file the suite compiles as
// changed, whatever the change touched. A symbolic link above the tree is the
// same defect by another route: macOS keeps its temporary directories, and so
// the base's extraction, behind one, and go list names the directory it runs
// in by where the link points. A separator at the end is a third route.
//
// So one tree is listed under each spelling and has to come out as that one
// tree, with its files named relative to its top and with forward slashes, as
// git names the files the base is extracted from.
func TestTheTreeIsFoundHoweverItsRootIsSpelled(t *testing.T) {
	s, ok := suites.Lookup(abCalibrationSuite)
	if !ok {
		t.Fatalf("the %s suite is not registered", abCalibrationSuite)
	}
	root, err := repoRoot()
	if err != nil {
		t.Skipf("not a git working tree, and this reads one: %v", err)
	}
	if native := filepath.Clean(filepath.FromSlash(root)); root != native {
		t.Errorf("the root is %s as git writes it rather than %s as this platform does", root, native)
	}
	// The side as the command builds it. Below, only its root is spelled
	// another way: the go command runs where and against what it always does,
	// and what is tried is how the paths it prints are held against the root.
	tree := abArmAt("this tree", root)
	want := abSourceOf(tree, s)
	if want.Err != nil {
		t.Fatalf("listing what %s compiles: %v", s.Name, want.Err)
	}
	if len(want.Files) == 0 || len(want.Build) == 0 {
		t.Fatalf("the tree as git names it holds %d source file(s) and %d module or workspace file(s) of the suite, so there is nothing to compare its other spellings with",
			len(want.Files), len(want.Build))
	}
	for _, names := range []map[string]string{want.Files, want.Build} {
		for rel := range names {
			if strings.Contains(rel, `\`) || path.Clean(rel) != rel {
				t.Errorf("%s is not a clean name with forward slashes, which is how git names the files of the commit the base is extracted from", rel)
			}
		}
	}

	spellings := []struct{ how, root string }{
		{"with forward slashes, as git writes it", filepath.ToSlash(root)},
		{"with a separator at the end", root + string(filepath.Separator)},
	}
	link := filepath.Join(t.TempDir(), "tree")
	switch err := os.Symlink(root, link); {
	case err != nil:
		t.Logf("a symbolic link cannot be made here, so the tree is not reached through one: %v", err)
	default:
		spellings = append(spellings, struct{ how, root string }{"through a symbolic link", link})
	}
	for _, sp := range spellings {
		got := abSourceOf(&abArm{Label: tree.Label, Root: sp.root, Dir: tree.Dir, Workspace: tree.Workspace}, s)
		switch {
		case got.Err != nil:
			t.Errorf("the tree with its root spelled %s cannot be listed: %v", sp.how, got.Err)
		case got.Fingerprint != want.Fingerprint:
			t.Errorf("the tree with its root spelled %s comes out as another tree: %d source file(s) against %d, and module and workspace files %v against %v",
				sp.how, len(got.Files), len(want.Files), slices.Sorted(maps.Keys(got.Build)), slices.Sorted(maps.Keys(want.Build)))
		}
	}
}

// TestASideReachedThroughALinkCanBeListed is the A/B's base on macOS, which
// it could neither list nor run.
//
// The go command takes the directory it runs in from PWD when PWD names that
// directory, and from the system otherwise, and the system names a directory
// reached through a symbolic link by where the link points. The two go
// commands the A/B starts were given an environment of their own, which keeps
// this process's PWD and not the directory they were started in, so they named
// their directory without the link while their workspace, pinned by a path,
// named it with the link. To the go command those are two places, and it
// refused: the package is "contained in a module that is not one of the
// workspace modules". macOS keeps the temporary directory the base is
// extracted into behind /var, a link to /private/var, so this happened on
// every comparison run there.
//
// The other half is a shell that came into the tree through a link. The tree's
// module directory was found from this process's working directory, which
// keeps the link, and its workspace from git's root, which does not.
func TestASideReachedThroughALinkCanBeListed(t *testing.T) {
	s, ok := suites.Lookup(abCalibrationSuite)
	if !ok {
		t.Fatalf("the %s suite is not registered", abCalibrationSuite)
	}
	root, err := repoRoot()
	if err != nil {
		t.Skipf("not a git working tree, and this reads one: %v", err)
	}
	want := abSourceOf(abArmAt("this tree", root), s)
	if want.Err != nil {
		t.Fatalf("listing what %s compiles: %v", s.Name, want.Err)
	}
	link := filepath.Join(t.TempDir(), "tree")
	if err := os.Symlink(root, link); err != nil {
		t.Skipf("a symbolic link cannot be made here, and this is about one: %v", err)
	}

	// The base's case: the whole side is reached through the link.
	switch got := abSourceOf(abArmAt("the base", link), s); {
	case got.Err != nil:
		t.Errorf("a side reached through a symbolic link cannot be listed: %v", got.Err)
	case got.Fingerprint != want.Fingerprint:
		t.Errorf("a side reached through a symbolic link comes out as another tree: %d source file(s) against %d", len(got.Files), len(want.Files))
	}

	// The tree's case: this process came in through the link, as a shell does
	// when the checkout is reached through one, and the side is set up from
	// there as the command sets it up.
	t.Chdir(filepath.Join(link, "dev"))
	if root, err = repoRoot(); err != nil {
		t.Fatalf("the tree is no longer a git working tree when reached through a symbolic link: %v", err)
	}
	switch got := abSourceOf(abArmAt("this tree", root), s); {
	case got.Err != nil:
		t.Errorf("this tree, entered through a symbolic link, cannot be listed: %v", got.Err)
	case got.Fingerprint != want.Fingerprint:
		t.Errorf("this tree, entered through a symbolic link, comes out as another tree: %d source file(s) against %d", len(got.Files), len(want.Files))
	}
}

// TestASideGivenARelativeRootCanBeListed is -work given a relative path. The
// command accepted it and could then do nothing with it: the workspace it
// pinned was relative too, and the go command takes GOWORK only as an absolute
// path, so neither the listing nor any run of the base could start.
func TestASideGivenARelativeRootCanBeListed(t *testing.T) {
	s, ok := suites.Lookup(abCalibrationSuite)
	if !ok {
		t.Fatalf("the %s suite is not registered", abCalibrationSuite)
	}
	root, err := repoRoot()
	if err != nil {
		t.Skipf("not a git working tree, and this reads one: %v", err)
	}
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("the working directory cannot be had: %v", err)
	}
	rel, err := filepath.Rel(wd, root)
	if err != nil {
		t.Skipf("the tree cannot be named relative to %s: %v", wd, err)
	}
	arm := abArmAt("the base", rel)
	if !filepath.IsAbs(arm.Dir) || (arm.Workspace != "off" && !filepath.IsAbs(arm.Workspace)) {
		t.Errorf("a side given the relative root %s runs in %s against the workspace %s, and the go command takes a workspace only by an absolute path",
			rel, arm.Dir, arm.Workspace)
	}
	if got := abSourceOf(arm, s); got.Err != nil {
		t.Errorf("a side given a relative root cannot be listed: %v", got.Err)
	}
}

// TestTheOrderIsDescribedAsItHappened holds the report to the run rather than
// to the default.
//
// At one round nothing swapped and nothing alternated, and at any odd count the
// swap did not come out even. A report that said "the order swapped and the
// sides alternated" in all three cases would be false in two of them, and the
// reader it is false to is the one who asked for an unusual count because they
// were chasing something.
func TestTheOrderIsDescribedAsItHappened(t *testing.T) {
	if got := abSequence(1); got != "base, tree" {
		t.Errorf("one round ran %q", got)
	}
	if got := abSequence(2); got != "base, tree, tree, base" {
		t.Errorf("two rounds ran %q", got)
	}

	single := abTestFlat(abWhyTheOrder(1) + " " + abRoundNote(1))
	for _, want := range []string{"nothing alternated and nothing swapped", "the order base then tree"} {
		if !strings.Contains(single, want) {
			t.Errorf("at one round the report does not say %q", want)
		}
	}
	if strings.Contains(single, "swapped between rounds") {
		t.Error("at one round the report claims the order swapped between rounds, and there was one round")
	}

	odd := abTestFlat(abWhyTheOrder(3) + " " + abRoundNote(3))
	if !strings.Contains(odd, "did not come out even") {
		t.Error("at three rounds the report does not say the swap did not come out even")
	}
	if !strings.Contains(odd, "the base held the earlier slot of a round 2 time(s)") {
		t.Errorf("at three rounds the report does not say who held the earlier slot the once more: %s", odd)
	}

	even := abTestFlat(abWhyTheOrder(abDefaultRounds) + " " + abRoundNote(abDefaultRounds))
	if !strings.Contains(even, "came out even") || strings.Contains(even, "did not come out even") {
		t.Errorf("at the default the report does not say the swap came out even: %s", even)
	}
}

// TestARoundCountThatCannotBeCostedIsRefused is the guard that was defeated by
// the arithmetic meant to enforce it.
//
// The total of a comparison is the projection multiplied by twice the rounds,
// in an int64 of nanoseconds. A count large enough carried that product past
// the end of the integer and wrapped it negative, and a negative total is under
// every budget, so the one guard that exists to refuse before anything is
// extracted waved the largest comparisons through.
func TestARoundCountThatCannotBeCostedIsRefused(t *testing.T) {
	s, ok := suites.Lookup(abCalibrationSuite)
	if !ok {
		t.Fatalf("the %s suite is not registered", abCalibrationSuite)
	}
	p, err := suites.Project(s)
	if err != nil {
		t.Fatalf("projecting %s: %v", s.Name, err)
	}
	// The smallest count whose product leaves the integer, computed from the
	// projection so that this stays a statement about the arithmetic rather
	// than about a constant somebody has to remember to change.
	wraps := int(math.MaxInt64/int64(p.Duration)/2) + 1
	if old := time.Duration(2*wraps) * p.Duration; old >= 0 {
		t.Fatalf("%d rounds was meant to wrap the old arithmetic and gives %v", wraps, old)
	}
	if total := abTotal(p, wraps); total <= 0 {
		t.Errorf("%d rounds of %v costs %v, and a total that is not positive is under every budget", wraps, p.Duration, total)
	}
	if err := abAffordable(p, wraps); err == nil {
		t.Errorf("%d rounds of %v a side was not refused", wraps, p.Duration)
	}
	if err := abAffordable(p, math.MaxInt); err == nil {
		t.Error("the largest round count there is was not refused")
	}
	if err := abAffordable(p, abMaxRounds+1); err == nil {
		t.Errorf("more than the %d rounds this command takes was not refused", abMaxRounds)
	}
	if err := abAffordable(p, abDefaultRounds); err != nil {
		t.Errorf("the default was refused: %v", err)
	}

	// The doubling was itself unguarded, which is a smaller thing than the
	// above and the same kind of thing. Above half the largest int64 the
	// product of the rounds and two leaves the integer before the projection is
	// multiplied in at all, so the test that followed it compared a number that
	// had already wrapped and passed, and the function returned a negative
	// duration from the line whose purpose was to prevent one. No caller here
	// can reach those counts, because both refuse anything above abMaxRounds
	// first, so what this holds is the function's promise rather than the
	// command's behaviour: a promise that holds only because of where it
	// happens to be called from is one the next caller breaks.
	for _, rounds := range []int{math.MaxInt/2 + 1, math.MaxInt - 1, math.MaxInt} {
		if total := abTotal(p, rounds); total != time.Duration(math.MaxInt64) {
			t.Errorf("%d round(s) costs %v, and a total that does not fit is promised as the largest duration there is", rounds, total)
		}
	}
	if got, want := abTotal(p, abDefaultRounds), time.Duration(2*abDefaultRounds)*p.Duration; got != want {
		t.Errorf("the default costs %v and both sides of %d round(s) of %v is %v", got, abDefaultRounds, p.Duration, want)
	}
	if got := abTotal(p, 0); got != 0 {
		t.Errorf("no round costs %v", got)
	}
}

// TestEveryRefusalStillWritesAReport holds the promise the bench-pr job's
// design rests on: the comment is never a silent absence.
//
// The refusals that happen before anything runs used to print a line to the
// standard error and exit, so a pull request whose command line was wrong got
// no comment at all and its author was left with a job that had done something
// unexplained. Every exit the workflow could comment on writes the file first.
func TestEveryRefusalStillWritesAReport(t *testing.T) {
	for _, c := range []struct {
		name string
		args []string
		want string
	}{
		{"no base", []string{"-rounds", "2"}, "-base is required"},
		{"no rounds", []string{"-base", "HEAD", "-rounds", "0"}, "at least one round"},
		{"too many rounds", []string{"-base", "HEAD", "-rounds", strconv.Itoa(abMaxRounds + 1)}, "may be asked for"},
		{"no such suite", []string{"-base", "HEAD", "-suite", "nosuchsuite"}, "no suite named"},
	} {
		t.Run(c.name, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "report.md")
			run := exec.Command(os.Args[0], "-test.run=TestAbCmdHelper", "--")
			run.Args = append(run.Args, append(append([]string{"ab"}, c.args...), "-out", out)...)
			run.Env = append(os.Environ(), "IQKVS_AB_HELPER=1")
			output, err := run.CombinedOutput()
			if err == nil {
				t.Fatalf("the command was asked for something it does not take and succeeded: %s", output)
			}
			report, rerr := os.ReadFile(out)
			if rerr != nil {
				t.Fatalf("no report was written, so the job would have commented nothing: %v", rerr)
			}
			flat := abTestFlat(string(report))
			if !strings.Contains(flat, c.want) {
				t.Errorf("the report does not say why it refused; it says %q", flat)
			}
			if !strings.Contains(flat, "did not run") {
				t.Error("the report does not say that the comparison did not run")
			}
			if !strings.HasPrefix(string(report), abCommentMarker) {
				t.Error("the report carries no marker, so the job would append a second comment rather than update its own")
			}
		})
	}
}

// TestAbCmdHelper is the command under test, run as a process of its own
// because every one of these paths ends in an exit status.
func TestAbCmdHelper(t *testing.T) {
	if os.Getenv("IQKVS_AB_HELPER") != "1" {
		t.Skip("a helper for TestEveryRefusalStillWritesAReport, run as its own process")
	}
	args := os.Args[len(os.Args)-argsAfterDoubleDash(os.Args):]
	abCmd(args[1:])
	t.Fatal("the command returned rather than exiting, and every path this helper is given ends in an exit")
}

// argsAfterDoubleDash is the helper's own arguments, which are everything the
// test binary was given after the separator it does not itself read.
func argsAfterDoubleDash(all []string) int {
	for i, a := range all {
		if a == "--" {
			return len(all) - i - 1
		}
	}
	return 0
}

// TestTheReportGoesWhereItCannotDirtyTheTree is the defect a local run used to
// leave behind.
//
// revision() counts an untracked file as a dirty tree, so a report written into
// the repository by one run makes every later iqkvs-bench command record its
// artifact as measured on a tree nobody can name. That is what the capability
// matrix had to be re-captured for, and a comparison that is nobody's artifact
// has no business causing it.
func TestTheReportGoesWhereItCannotDirtyTheTree(t *testing.T) {
	root, err := repoRoot()
	if err != nil {
		t.Skipf("not a git working tree, and this reads one: %v", err)
	}
	got, want := abOutPath("", root), filepath.Join(root, abReportFile)
	if got != want {
		t.Errorf("the default report goes to %s and not to %s, which is the path .gitignore covers", got, want)
	}

	ignored := exec.Command("git", "check-ignore", "-q", want)
	ignored.Dir = root
	if err := ignored.Run(); err != nil {
		t.Errorf("git does not ignore %s, so one local run of this command makes every later artifact record a dirty tree: %v", want, err)
	}

	// The temporary writeAtomic writes beside the report and renames away. Its
	// own comment says a process killed before the rename leaves it there, and a
	// comparison that is measuring is interrupted by hand often enough that this
	// is the likely path rather than the unlikely one. An untracked file is an
	// untracked file whatever it is called, so ignoring the report and not this
	// would have left the defect open through the door people actually use.
	//
	// It is made here by the same call writeAtomic makes, so that what is
	// checked is the name that function would leave rather than a pattern this
	// test wrote down beside it.
	f, err := os.CreateTemp(filepath.Dir(want), "."+filepath.Base(want)+".tmp")
	if err != nil {
		t.Fatalf("making the temporary this is about: %v", err)
	}
	tmp := f.Name()
	f.Close()
	defer os.Remove(tmp)
	ignoredTmp := exec.Command("git", "check-ignore", "-q", tmp)
	ignoredTmp.Dir = root
	if err := ignoredTmp.Run(); err != nil {
		t.Errorf("git does not ignore %s, so an interrupted comparison leaves an untracked file and every later artifact records a dirty tree: %v", tmp, err)
	}

	// A path somebody named is theirs, wherever it points.
	if got := abOutPath("/tmp/elsewhere.md", root); got != "/tmp/elsewhere.md" {
		t.Errorf("a path given on the command line came out as %s", got)
	}
}
