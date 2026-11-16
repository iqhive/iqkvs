package waiver

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// cellJSON is one summary cell, written the way a run writes it.
func cellJSON(benchmark, driver, op, keys, val string, added, against float64) map[string]any {
	return map[string]any{
		"suite":     "s",
		"id":        benchmark + "/driver=" + driver + "/op=" + op + "/keys=" + keys + "/val=" + val + "/arm=adapter",
		"benchmark": benchmark,
		"params": map[string]string{
			"driver": driver, "topology": "standalone", "op": op, "keys": keys, "val": val,
		},
		"metrics": map[string]float64{
			"over_allocs_op":   added,
			"budget_allocs_op": against,
		},
	}
}

func artefact(t *testing.T, root, version string, cells ...map[string]any) {
	t.Helper()
	dir := filepath.Join(root, "dev", "bench", "results", version, "refbox-amd64")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(map[string]any{"cells": cells})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "summary.json"), b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func register(waivers ...Waiver) Register {
	return Register{Schema: 1, Waivers: waivers}
}

func covering(id, driver string) Waiver {
	return Waiver{
		ID: id, Title: "t", Record: "the licence choice", Investigation: "dev/experiments/example/RESULT.md", Reason: "r",
		Cells: []Selector{{Benchmark: "B", Params: map[string]string{"driver": driver}}},
	}
}

// A driver beyond the target that nobody has waived is the thing section 39
// forbids, and the check has to fail rather than report it.
func TestACellBeyondTheTargetWithNoWaiverIsRefused(t *testing.T) {
	root := t.TempDir()
	artefact(t, root, "v9.9.9", cellJSON("B", "d", "hit", "1", "64", 4, 3))

	overruns, err := Overruns(root, "v9.9.9")
	if err != nil {
		t.Fatal(err)
	}
	cov := Compare(register(), overruns)
	if len(cov.Uncovered) != 1 {
		t.Fatalf("uncovered = %+v", cov.Uncovered)
	}
	problems := Problems(register(), cov, false)
	if len(problems) != 1 || !strings.Contains(problems[0], "no waiver covers it") {
		t.Fatalf("problems = %v", problems)
	}
	// The same artefact with the waiver in place is the passing case, which is
	// what makes the failure above about the waiver and not about the reading.
	if got := Problems(register(covering("w", "d")), Compare(register(covering("w", "d")), overruns), false); len(got) != 0 {
		t.Fatalf("with the waiver in place: %v", got)
	}
}

// A waiver that outlives the overrun it was written for is a claim in a release
// note with nothing behind it.
func TestAWaiverAboutNothingIsRefused(t *testing.T) {
	root := t.TempDir()
	artefact(t, root, "v9.9.9", cellJSON("B", "d", "hit", "1", "64", 1, 0))

	overruns, err := Overruns(root, "v9.9.9")
	if err != nil {
		t.Fatal(err)
	}
	if len(overruns) != 0 {
		t.Fatalf("a cell at the target is not an overrun: %+v", overruns)
	}
	reg := register(covering("w", "d"))
	problems := Problems(reg, Compare(reg, overruns), false)
	if len(problems) != 1 || !strings.Contains(problems[0], "nothing behind it") {
		t.Fatalf("problems = %v", problems)
	}
}

// An allocation is counted, so a cell a thousandth of an allocation above the
// allowance is a cell at the allowance and not a driver over budget.
func TestTheFractionOfAnAllocationIsNotAnOverrun(t *testing.T) {
	root := t.TempDir()
	artefact(t, root, "v9.9.9",
		cellJSON("B", "noise", "hit", "1", "64", 1.002, 0.002),
		cellJSON("B", "real", "hit", "1", "64", 1.999, 0.9993),
	)
	overruns, err := Overruns(root, "v9.9.9")
	if err != nil {
		t.Fatal(err)
	}
	if len(overruns) != 1 || overruns[0].Driver != "real" {
		t.Fatalf("overruns = %+v", overruns)
	}
	if overruns[0].Added != 2 || overruns[0].Target != 1 {
		t.Fatalf("the figures are rounded to whole allocations: %+v", overruns[0])
	}
}

// The allowance is the run's own, recovered from the pair of figures the cell
// carries. A copy of it in this package would be right about a run nobody
// publishes any more.
func TestTheTargetComesOutOfTheCellRatherThanOutOfThisPackage(t *testing.T) {
	root := t.TempDir()
	artefact(t, root, "v9.9.9", cellJSON("B", "d", "hit", "1", "64", 9, 4))

	overruns, err := Overruns(root, "v9.9.9")
	if err != nil {
		t.Fatal(err)
	}
	if len(overruns) != 1 || overruns[0].Target != 5 || overruns[0].Added != 9 {
		t.Fatalf("overruns = %+v", overruns)
	}
}

// Section 3's sentence is about a single-key read. A multi-key cell carries
// the same column, and this reports it rather than demanding a waiver for a
// path the budget does not name.
func TestAMultiKeyGroupIsReportedAndNotDemanded(t *testing.T) {
	root := t.TempDir()
	artefact(t, root, "v9.9.9", cellJSON("B", "d", "batch", "100", "64", 107, 106))

	overruns, err := Overruns(root, "v9.9.9")
	if err != nil {
		t.Fatal(err)
	}
	cov := Compare(register(), overruns)
	if len(cov.MultiKey) != 1 || len(cov.Uncovered) != 0 {
		t.Fatalf("coverage = %+v", cov)
	}
	if len(Problems(register(), cov, false)) != 0 {
		t.Fatal("a multi-key group must not be refused for want of a waiver")
	}
}

// Section 39 asks for an investigation and a tracking issue as well as the
// waiver, and the tracking issue is the clause a release is held to.
func TestOverheadBudgetAppliesToSingleKeyReads(t *testing.T) {
	root := t.TempDir()
	artefact(t, root, "v9.9.9", cellJSON("B", "d", "hit", "1", "64", 4, 3))
	overruns, err := Overruns(root, "v9.9.9")
	if err != nil {
		t.Fatal(err)
	}

	bare := covering("w", "d")
	bare.Record, bare.Investigation = "", ""
	reg := register(bare)
	if got := Problems(reg, Compare(reg, overruns), false); len(got) != 1 ||
		!strings.Contains(got[0], "names no record and no investigation") {
		t.Fatalf("problems = %v", got)
	}

	reg = register(covering("w", "d"))
	if got := Problems(reg, Compare(reg, overruns), false); len(got) != 0 {
		t.Fatalf("an unfiled issue is not a defect in the tree: %v", got)
	}
	if got := Problems(reg, Compare(reg, overruns), true); len(got) != 1 ||
		!strings.Contains(got[0], "no tracking issue") {
		t.Fatalf("at release time it is: %v", got)
	}

	filed := covering("w", "d")
	filed.Issue = "https://example.invalid/1"
	reg = register(filed)
	if got := Problems(reg, Compare(reg, overruns), true); len(got) != 0 {
		t.Fatalf("a filed issue satisfies it: %v", got)
	}
}

// The register in this tree is the one the release publishes, so it is read
// here rather than only in a fixture.
func TestTheCommittedRegisterParsesAndNamesItsInvestigations(t *testing.T) {
	reg, err := Read(filepath.Join("..", "..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range reg.Waivers {
		if w.ID == "" || w.Title == "" || w.Record == "" || w.Investigation == "" || w.Reason == "" {
			t.Errorf("a waiver is missing one of the things section 39 asks for: %+v", w)
		}
		if len(w.Cells) == 0 {
			t.Errorf("the waiver %q names no cells, so a reader cannot check it", w.ID)
		}
		if strings.ContainsAny(w.Reason, "0123456789") {
			t.Errorf("the waiver %q writes a figure into its reason; the figures come out of the artefact", w.ID)
		}
	}
}

func TestReadAtUsesOnlyReleasedInvestigations(t *testing.T) {
	root := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", root}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	runGit("init", "-q")
	runGit("config", "user.name", "Test")
	runGit("config", "user.email", "test@example.invalid")
	reg := register(covering("w", "d"))
	body, err := json.Marshal(reg)
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{registerPath: body, reg.Waivers[0].Investigation: []byte("Investigation for this revision.")} {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	runGit("add", registerPath)
	runGit("commit", "-qm", "Register only")
	if _, err := ReadAt(root, "HEAD"); err == nil {
		t.Fatal("an untracked investigation authorized a release waiver")
	}
	runGit("add", reg.Waivers[0].Investigation)
	runGit("commit", "-qm", "Include the investigation")
	if _, err := ReadAt(root, "HEAD"); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadAt(root, "HEAD^"); err == nil {
		t.Fatal("a later investigation was attributed to an earlier release")
	}
}

func TestReadRefusesMissingOrEmptyInvestigation(t *testing.T) {
	root := t.TempDir()
	p := filepath.Join(root, registerPath)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	w := covering("w", "d")
	for _, path := range []string{"missing.md", "../outside.md", "empty.md"} {
		w.Investigation = path
		body, err := json.Marshal(register(w))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, body, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "empty.md"), []byte(" \n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := Read(root); err == nil {
			t.Errorf("accepted %q", path)
		}
	}
}
