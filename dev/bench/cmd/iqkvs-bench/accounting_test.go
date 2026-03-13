package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	"github.com/iqhive/iqkvs/dev/bench/summary"
)

// probeSuite is a suite of three cells that no package has to build, because
// every test here supplies the output instead of measuring anything.
func probeSuite(cells int) suites.Suite {
	return suites.Suite{
		Name:      "probe",
		Package:   "./bench/sentinel",
		Match:     "^BenchmarkProbe$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     cells,
	}
}

// measured is one cell's result line as the toolchain prints it under -v, with
// the name printed before it as the chatty output does.
func measured(id string) string {
	return id + "\n" + id + "-16   \t     100\t      12.00 ns/op\t      1.5 " + harness.SetupUnit + "\n"
}

// skipped is a cell that refused to run, as the toolchain prints it under -v.
func skipped(id, reason string) string {
	return id + "\n    cells_test.go:1: " + reason + "\n--- SKIP: " + id + "\n"
}

// ranWith runs a suite whose whole measurement is the output given, and
// returns what the runner did with it.
func ranWith(t *testing.T, dir string, s suites.Suite, out string, runErr error) error {
	t.Helper()
	return runWith(s, dir, "refbox-amd64", true, func(suites.Suite) ([]byte, time.Duration, error) {
		return []byte(out), 2 * time.Second, runErr
	})
}

// manifestOf reads back the run records a directory holds.
func manifestOf(t *testing.T, dir string) []manifestRun {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, "environment.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Runs []manifestRun `json:"runs"`
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	return doc.Runs
}

// TestASuiteThatFailedIsInTheArtifactAsOneRatherThanNotAtAll is the first of
// the campaign's findings about what a run records.
//
// Two of the eight driver suites stopped on a failing cell. The runner wrote
// their raw output and returned before it parsed anything, so several hundred
// result lines sat in the directory belonging to no summary, no manifest
// entry, no load window and no projection: a reader counting suites found the
// right number of files and the wrong number of results. What a partial run
// produced is recorded here, and what it is is recorded with it.
func TestASuiteThatFailedIsInTheArtifactAsOneRatherThanNotAtAll(t *testing.T) {
	dir := t.TempDir()
	out := measured("BenchmarkProbe/cell=a") + measured("BenchmarkProbe/cell=b") +
		"--- FAIL: BenchmarkProbe/cell=c\nFAIL\n"

	err := ranWith(t, dir, probeSuite(3), out, errors.New("exit status 1"))
	if err == nil {
		t.Fatal("a suite that did not finish was reported as a success")
	}
	for _, want := range []string{"did not complete", summary.Incomplete, "are recorded"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not say %q: %v", want, err)
		}
	}

	sum, _ := readDir(t, dir)
	if n := suitesOf(sum, "probe"); n != 2 {
		t.Errorf("the summary holds %d cell(s) of a run that measured two before it stopped", n)
	}
	if len(sum.Runs) != 1 {
		t.Fatalf("the summary holds %d run(s)", len(sum.Runs))
	}
	run := sum.Runs[0]
	if run.Status != summary.Incomplete {
		t.Errorf("the run is recorded as %q, and a reader of these cells has to be able to tell they are part of a sweep", run.Status)
	}
	if run.Declared != 3 || run.Cells != 2 {
		t.Errorf("the run says %d cell(s) declared and %d measured", run.Declared, run.Cells)
	}

	runs := manifestOf(t, dir)
	if len(runs) != 1 {
		t.Fatalf("the manifest holds %d run(s), and a suite that failed is one of them", len(runs))
	}
	a := runs[0].Accounting
	if a.Status != summary.Incomplete || a.Declared != 3 || a.Measured != 2 || a.Failed != 1 {
		t.Errorf("the manifest's accounting is %+v", a)
	}
	if runs[0].Load.Before.CPUs == 0 || runs[0].Execution.Elapsed == "" {
		t.Error("the run that failed carries no load window or no elapsed time, which is what the raw file on its own lacks")
	}
}

// TestASkippedCellIsNamedRatherThanMissing is the second finding: a cell that
// skips prints nothing without the chatty flag, so four suites came in short
// of their declared sweeps and no raw file in the campaign held the word.
func TestASkippedCellIsNamedRatherThanMissing(t *testing.T) {
	dir := t.TempDir()
	out := measured("BenchmarkProbe/source=feed") +
		measured("BenchmarkProbe/source=feed/condition=slow") +
		skipped("BenchmarkProbe/source=tracking", "this server does not do it, which is the finding the decision turns on")

	if err := ranWith(t, dir, probeSuite(3), out, nil); err != nil {
		t.Fatalf("a suite whose cell skipped by design was refused: %v", err)
	}

	runs := manifestOf(t, dir)
	a := runs[0].Accounting
	if a.Skipped != 1 || a.Unaccounted != 0 {
		t.Fatalf("the accounting is %+v, and the suite declared three cells of which one skipped", a)
	}
	if len(a.Outcomes) != 1 {
		t.Fatalf("the manifest names %d outcome(s)", len(a.Outcomes))
	}
	o := a.Outcomes[0]
	if o.ID != "BenchmarkProbe/source=tracking" || o.Suite != "probe" {
		t.Errorf("the skipped cell is recorded as %+v", o)
	}
	if !strings.Contains(o.Reason, "the finding the decision turns on") {
		t.Errorf("the reason the cell printed is not in the manifest: %q", o.Reason)
	}

	sum, _ := readDir(t, dir)
	if sum.Runs[0].Skipped != 1 {
		t.Errorf("the summary's run says %d cell(s) skipped", sum.Runs[0].Skipped)
	}
}

// TestACellThatVanishedWithoutATraceIsRefused is the third finding: the
// projected count and the produced count sat in two documents of one directory
// and nothing compared them.
//
// A skip is accounted for, because the cell says so. A cell that produces
// neither a row nor a word is a cell nobody can account for, and it means
// either that the match selects less than the registration counts or that the
// sweep is not building what it says it builds.
func TestACellThatVanishedWithoutATraceIsRefused(t *testing.T) {
	dir := t.TempDir()
	out := measured("BenchmarkProbe/cell=a") + measured("BenchmarkProbe/cell=b")

	err := ranWith(t, dir, probeSuite(3), out, nil)
	if err == nil {
		t.Fatal("a run that produced two of the three cells its registration declares was accepted")
	}
	if !strings.Contains(err.Error(), "neither a measurement nor a skip") {
		t.Errorf("the refusal does not say what is wrong: %v", err)
	}

	// The measurements are recorded all the same: the refusal is about the
	// registration and the rows are still evidence.
	sum, _ := readDir(t, dir)
	if n := suitesOf(sum, "probe"); n != 2 {
		t.Errorf("the refusal cost the run its cells: %d recorded", n)
	}
}

// TestARunThatProducedMoreCellsThanItDeclaresIsRefused is the same comparison
// the other way up, and it is worse for the campaign: every other suite was
// scheduled under a ceiling computed from the smaller number.
func TestARunThatProducedMoreCellsThanItDeclaresIsRefused(t *testing.T) {
	dir := t.TempDir()
	out := measured("BenchmarkProbe/cell=a") + measured("BenchmarkProbe/cell=b") + measured("BenchmarkProbe/cell=c")

	err := ranWith(t, dir, probeSuite(2), out, nil)
	if err == nil {
		t.Fatal("a run that produced three cells for a registration declaring two was accepted")
	}
	if !strings.Contains(err.Error(), "the wrong number") {
		t.Errorf("the refusal does not name the defect: %v", err)
	}
}

// TestARunThatSpentAFractionOfWhatItReservedIsRefused is the sixth finding.
//
// The setup accounting was checked in one direction only: a suite whose setups
// cost more than the charge was reported and refused alongside a suite that
// also ran long, and a suite that spent a small part of what it reserved was
// refused by nothing. One suite of the first campaign projected half a minute
// and ran in a couple of seconds on setups of a few milliseconds, which is a
// cell measuring less than its name says and a registration that took campaign
// time from the suites that would have used it.
func TestARunThatSpentAFractionOfWhatItReservedIsRefused(t *testing.T) {
	s := probeSuite(4)
	p, err := suites.Project(s)
	if err != nil {
		t.Fatal(err)
	}
	all := accounting{Status: summary.Complete, Declared: 4, Measured: 4}
	half := accounting{Status: summary.Complete, Declared: 4, Measured: 2, Skipped: 2}

	cases := []struct {
		name string
		a    accounting
		took time.Duration
		want string
	}{
		{"inside the projection", all, p.Duration, ""},
		{"comfortably under it", all, p.Duration / 2, ""},
		{"a fraction of it", all, p.Duration / 20, "under an eighth"},
		{
			// Half the cells skipped, so half the projection was reserved for
			// cells that never ran. That is the skip's finding and not this
			// one, and a suite must not be refused twice for one fact.
			"a fraction of the whole, spent on the half that ran", half, p.Duration / 8, "",
		},
		{
			name: "a run that did not finish",
			a:    accounting{Status: summary.Incomplete, Declared: 4, Measured: 1},
			took: time.Second,
		},
	}
	for _, c := range cases {
		err := underspentItsProjection(s, p, c.a, c.took)
		switch {
		case c.want == "" && err != nil:
			t.Errorf("%s: refused with %v", c.name, err)
		case c.want != "" && err == nil:
			t.Errorf("%s: accepted", c.name)
		case c.want != "" && !strings.Contains(err.Error(), c.want):
			t.Errorf("%s: refused with %q, which does not say %q", c.name, err, c.want)
		}
	}
}

// TestACellThatReportedAndThenStoppedIsCountedOnce keeps one fact in one
// column.
//
// Every suite runs each cell several times over, so a cell can report rows on
// an early repeat and stop on a later one. Counting it as measured and as
// failed would make the accounting say the suite ran cells its registration
// does not declare, and the run would be refused for a defect it does not
// have.
func TestACellThatReportedAndThenStoppedIsCountedOnce(t *testing.T) {
	dir := t.TempDir()
	out := measured("BenchmarkProbe/cell=a") + measured("BenchmarkProbe/cell=b") +
		measured("BenchmarkProbe/cell=c") +
		"--- FAIL: BenchmarkProbe/cell=c\n    cells_test.go:1: the arms disagree on the third repeat\n"

	if err := ranWith(t, dir, probeSuite(3), out, nil); err != nil {
		t.Fatalf("a run whose third cell reported and then stopped was refused: %v", err)
	}
	a := manifestOf(t, dir)[0].Accounting
	if a.Measured != 3 || a.Failed != 0 || a.Unaccounted != 0 {
		t.Errorf("the accounting is %+v", a)
	}
	if len(a.Outcomes) != 1 {
		t.Errorf("what the cell said on the repeat it stopped is not recorded: %+v", a.Outcomes)
	}
	found := false
	for _, n := range a.Notes {
		if strings.Contains(n, "reported on one repeat and stopped on another") {
			found = true
		}
	}
	if !found {
		t.Errorf("nothing tells a reader that one cell's figure rests on fewer samples: %v", a.Notes)
	}
}

// TestTheRunnerAsksTheToolchainToSayWhatItSkipped holds the one flag the
// second finding turns on.
//
// Without it the toolchain prints nothing at all for a skipped
// sub-benchmark, so no parser anywhere could recover one, and a suite whose
// argument is the silence of a cell publishes a table with the cell missing
// and nothing to say why.
func TestTheRunnerAsksTheToolchainToSayWhatItSkipped(t *testing.T) {
	args := benchArgs(probeSuite(3))
	chatty := false
	for _, a := range args {
		if a == "-v" {
			chatty = true
		}
	}
	if !chatty {
		t.Errorf("the runner asks for %v, and without -v a skipped cell leaves no trace anywhere", args)
	}
}

// TestTheAccountingIsInTheManifestWhateverHappened is what makes the
// comparison a fact of the artifact rather than a line in a log.
func TestTheAccountingIsInTheManifestWhateverHappened(t *testing.T) {
	dir := t.TempDir()
	out := measured("BenchmarkProbe/cell=a") + measured("BenchmarkProbe/cell=b") + measured("BenchmarkProbe/cell=c")
	if err := ranWith(t, dir, probeSuite(3), out, nil); err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile(filepath.Join(dir, "environment.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"cells_declared", "cells_measured", "cells_skipped", "cells_unaccounted", "setup_charge", "reserved_for_the_cells_that_ran"} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("the manifest does not record %q", want)
		}
	}
	runs := manifestOf(t, dir)
	if runs[0].Accounting.SetupMean == "" {
		t.Error("the manifest records no mean setup, and the cells reported one")
	}
}
