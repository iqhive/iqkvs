package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func write(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

// tree writes a repository holding one waiver and one cell beyond the target.
func tree(t *testing.T, waiverCells, cellDriver string) string {
	t.Helper()
	root := t.TempDir()
	write(t, filepath.Join(root, "compatibility.json"), `{"root":"v0.3.0"}`)
	write(t, filepath.Join(root, "dev/experiments/example/RESULT.md"), "Compared the native and adapter write paths.")
	write(t, filepath.Join(root, "dev/release/waivers.json"), `{"schema":1,"waivers":[{
		"id":"w","title":"t","record":"the licence choice","investigation":"dev/experiments/example/RESULT.md","reason":"r","issue":"",
		"cells":[{"benchmark":"B","params":{"driver":"`+waiverCells+`"}}]}]}`)
	write(t, filepath.Join(root, "dev/bench/results/v0.3.0/refbox-amd64/summary.json"), `{"cells":[
		{"id":"x","benchmark":"B","params":{"driver":"`+cellDriver+`","op":"hit","keys":"1","val":"64"},
		 "metrics":{"over_allocs_op":4,"budget_allocs_op":3}}]}`)
	commitWaiverInputs(t, root)
	return root
}

// The check passes over the tree it was written for, which is what makes the
// failures below about the thing each one names.
func TestARegisterThatDescribesTheRunPasses(t *testing.T) {
	var out, problems strings.Builder
	if err := run(&out, &problems, tree(t, "d", "d"), "", true, false); err != nil {
		t.Fatalf("%v\n%s", err, problems.String())
	}
	if !strings.Contains(out.String(), "1 cell groups beyond the target") {
		t.Errorf("the check should say what it read:\n%s", out.String())
	}
}

// A driver beyond the target that no waiver admits is what section 39
// forbids, and a check that only reported it would leave the release publishing
// it in silence.
func TestAnUnwaivedOverrunFailsTheCheck(t *testing.T) {
	var out, problems strings.Builder
	err := run(&out, &problems, tree(t, "somebody-else", "d"), "", true, false)
	if err == nil {
		t.Fatal("an unwaived overrun has to fail")
	}
	if !strings.Contains(problems.String(), "no waiver covers it") {
		t.Errorf("problems = %s", problems.String())
	}
}

// Section 39 lists a waiver in the release notes with a tracking issue, and
// the release is where that clause is enforced rather than the working tree.
func TestTheTrackingIssueIsRequiredAtReleaseTime(t *testing.T) {
	root := tree(t, "d", "d")
	var out, problems strings.Builder
	if err := run(&out, &problems, root, "", true, false); err != nil {
		t.Fatalf("an unfiled issue is not a defect in the tree: %v", err)
	}
	out.Reset()
	problems.Reset()
	if err := run(&out, &problems, root, "", true, true); err == nil {
		t.Fatal("at release time a waiver with no tracking issue is refused")
	}
	if !strings.Contains(problems.String(), "no tracking issue") {
		t.Errorf("problems = %s", problems.String())
	}
}

// A tree with no artefact for the version the manifest releases is a tree where
// the benchmark gate has already refused the release, and this has nothing to
// read rather than something to complain about.
func TestNoArtefactIsNotAFailure(t *testing.T) {
	root := t.TempDir()
	write(t, filepath.Join(root, "compatibility.json"), `{"root":"v9.9.9"}`)
	write(t, filepath.Join(root, "dev/release/waivers.json"), `{"schema":1,"waivers":[]}`)
	commitWaiverInputs(t, root)
	var out, problems strings.Builder
	if err := run(&out, &problems, root, "", true, true); err != nil {
		t.Fatalf("%v", err)
	}
	if !strings.Contains(out.String(), "nothing to hold the register to") {
		t.Errorf("out = %s", out.String())
	}
}

// The version read is the one the manifest releases, because that is the
// artefact a release publishes.
func TestTheVersionComesFromTheManifest(t *testing.T) {
	root := t.TempDir()
	write(t, filepath.Join(root, "compatibility.json"), `{"root":"v1.2.3"}`)
	got, err := manifestRoot(root)
	if err != nil || got != "v1.2.3" {
		t.Fatalf("manifestRoot = %q, %v", got, err)
	}
	write(t, filepath.Join(root, "compatibility.json"), `{}`)
	if _, err := manifestRoot(root); err == nil {
		t.Error("a manifest naming no root version has no artefact to read")
	}
}

func commitWaiverInputs(t *testing.T, root string) {
	t.Helper()
	for _, args := range [][]string{{"init", "-q"}, {"add", "dev"}, {"-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "Record waiver evidence"}} {
		if out, err := exec.Command("git", append([]string{"-C", root}, args...)...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
}
