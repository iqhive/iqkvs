package gate

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// artifacts builds a results tree for one machine.
func artifacts(t *testing.T, root, tag, machine, environment, summary string) {
	t.Helper()
	dir := filepath.Join(root, "dev", "bench", "results", tag, machine)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{
		"environment.json": environment,
		"summary.json":     summary,
		"SHA256SUMS":       "0000  summary.json\n",
	} {
		if content == "" {
			continue
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

const goodSummary = `{"suite":"release","cells":[{"id":"rm/get"}]}`

func env(commit string, provisional bool, status string) string {
	return `{"commit":"` + commit + `","dirty":false,"machine":{"name":"m","provisional":` +
		map[bool]string{true: "true", false: "false"}[provisional] + `,"status":"` + status + `","caveat":"c"}}`
}

func TestMissingResultsBlockTheRelease(t *testing.T) {
	problems := Refusals(t.TempDir(), "v1.0.0", "abc", false)
	if len(problems) != 1 || !strings.Contains(problems[0], "no results directory") {
		t.Fatalf("problems = %v", problems)
	}
}

// The project optimises for amd64 alone, so a release with results from
// refbox-amd64 and none from refbox-arm64 is complete.
func TestOnlyAmd64IsRequired(t *testing.T) {
	root := t.TempDir()
	artifacts(t, root, "v1.0.0", "refbox-amd64", env("abc", false, ""), goodSummary)

	if problems := Refusals(root, "v1.0.0", "abc", false); len(problems) != 0 {
		t.Fatalf("a release with amd64 results and no arm64 ones was refused: %v", problems)
	}
	if got := RequiredMachines(); len(got) != 1 || got[0] != "refbox-amd64" {
		t.Errorf("RequiredMachines() = %v, want refbox-amd64 alone", got)
	}
}

func TestCompleteArtifactsPass(t *testing.T) {
	root := t.TempDir()
	for _, m := range RequiredMachines() {
		artifacts(t, root, "v1.0.0", m, env("abc", false, ""), goodSummary)
	}
	if problems := Refusals(root, "v1.0.0", "abc", false); len(problems) != 0 {
		t.Fatalf("problems = %v", problems)
	}
}

func TestResultsFromAnotherCommitAreRejected(t *testing.T) {
	root := t.TempDir()
	for _, m := range RequiredMachines() {
		artifacts(t, root, "v1.0.0", m, env("0123456789abcdef", false, ""), goodSummary)
	}
	problems := Refusals(root, "v1.0.0", "fedcba9876543210", false)
	if len(problems) != len(RequiredMachines()) {
		t.Fatalf("problems = %v", problems)
	}
	for _, p := range problems {
		if !strings.Contains(p, "not the commit being released") {
			t.Errorf("unexpected problem: %s", p)
		}
	}
}

func TestDirtyTreeIsRejected(t *testing.T) {
	root := t.TempDir()
	dirty := `{"commit":"abc","dirty":true,"machine":{"name":"m"}}`
	for _, m := range RequiredMachines() {
		artifacts(t, root, "v1.0.0", m, dirty, goodSummary)
	}
	problems := Refusals(root, "v1.0.0", "abc", false)
	if len(problems) != len(RequiredMachines()) || !strings.Contains(problems[0], "dirty working tree") {
		t.Fatalf("problems = %v", problems)
	}
}

func TestProvisionalMachineNeedsAnExplicitOptIn(t *testing.T) {
	root := t.TempDir()
	for _, m := range RequiredMachines() {
		artifacts(t, root, "v0.2.0", m, env("abc", true, ""), goodSummary)
	}

	problems := Refusals(root, "v0.2.0", "abc", false)
	if len(problems) != len(RequiredMachines()) || !strings.Contains(problems[0], "provisional") {
		t.Fatalf("without the opt-in: %v", problems)
	}
	if problems := Refusals(root, "v0.2.0", "abc", true); len(problems) != 0 {
		t.Fatalf("with the opt-in: %v", problems)
	}
}

// The escape hatch that lets a pre-v1 release ship on a provisional machine
// must not survive into a stable release.
func TestProvisionalOptInIsRefusedAtV1(t *testing.T) {
	root := t.TempDir()
	for _, m := range RequiredMachines() {
		artifacts(t, root, "v1.0.0", m, env("abc", true, ""), goodSummary)
	}
	problems := Refusals(root, "v1.0.0", "abc", true)
	if len(problems) != 1 || !strings.Contains(problems[0], "not permitted for a v1") {
		t.Fatalf("problems = %v", problems)
	}
}

func TestUnprocuredMachineIsRejected(t *testing.T) {
	root := t.TempDir()
	artifacts(t, root, "v0.2.0", "refbox-amd64", env("abc", true, "unprocured"), goodSummary)

	problems := Refusals(root, "v0.2.0", "abc", true)
	if len(problems) != 1 || !strings.Contains(problems[0], "unprocured") {
		t.Fatalf("problems = %v", problems)
	}
}

func TestEmptySummaryIsRejected(t *testing.T) {
	root := t.TempDir()
	for _, m := range RequiredMachines() {
		artifacts(t, root, "v1.0.0", m, env("abc", false, ""), `{"suite":"release","cells":[]}`)
	}
	problems := Refusals(root, "v1.0.0", "abc", false)
	if len(problems) != len(RequiredMachines()) || !strings.Contains(problems[0], "no cells") {
		t.Fatalf("problems = %v", problems)
	}
}

// A caller that does not know which commit is being released gets the rest of
// the gate rather than a refusal it has no way to act on.
func TestAnUnknownCommitIsNotARefusal(t *testing.T) {
	root := t.TempDir()
	for _, m := range RequiredMachines() {
		artifacts(t, root, "v1.0.0", m, env("0123456789abcdef", false, ""), goodSummary)
	}
	if problems := Refusals(root, "v1.0.0", "", false); len(problems) != 0 {
		t.Fatalf("problems = %v", problems)
	}
}

// The notes, tagcheck and benchgate, which the release workflow runs with
// -provisional-before-v1, all decide whether the provisional opt-in was
// available with this function, so they cannot disagree about what the gate
// saw. TestTheWorkflowLeavesTheProvisionalRuleToTheGate in benchgate holds the
// workflow to that. The table is the rule as PreV1's comment, benchgate's and
// the release process state it: a v0 tag or any pre-release tag, a beta and a
// later major version's release candidate among them, and no other.
func TestPreV1IsTheOptInTheWorkflowPasses(t *testing.T) {
	for tag, want := range map[string]bool{
		"v0.3.0":              true,
		"v1.0.0-rc.1":         true,
		"v1.0.0-beta.1":       true,
		"v2.1.0-rc.1":         true,
		"driver/redis/v0.3.0": true,
		"v1.0.0":              false,
		"v2.1.0":              false,
		"driver/redis/v1.2.3": false,
	} {
		if got := PreV1(tag); got != want {
			t.Errorf("PreV1(%q) = %v", tag, got)
		}
	}
}

// A document that quotes a figure has to say what it was measured on, and it
// reads that from the same file the gate judges.
func TestReadEnvironmentReportsTheMachineAndTheCommit(t *testing.T) {
	root := t.TempDir()
	artifacts(t, root, "v0.3.0", "refbox-amd64", env("0123456789abcdef", true, ""), goodSummary)

	got, err := ReadEnvironment(root, "v0.3.0", "refbox-amd64")
	if err != nil {
		t.Fatal(err)
	}
	if got.Commit != "0123456789abcdef" || !got.Machine.Provisional || got.Machine.Caveat != "c" {
		t.Errorf("environment = %+v", got)
	}
	if _, err := ReadEnvironment(root, "v0.3.0", "refbox-arm64"); err == nil {
		t.Error("a machine with no results should report that rather than an empty manifest")
	}
}

// A mixed-revision marker is not a source revision. List the constituent
// revisions in refusals so the artifact's source identity can be inspected.
func TestAMixedDirectoryIsRefusedByItsRevisions(t *testing.T) {
	root := t.TempDir()
	mixed := `{"commit":"(several)","commits":["0123456789abcdef","fedcba9876543210"],` +
		`"dirty":false,"machine":{"name":"m"}}`
	for _, m := range RequiredMachines() {
		artifacts(t, root, "v1.0.0", m, mixed, goodSummary)
	}
	problems := Refusals(root, "v1.0.0", "fedcba9876543210", false)
	if len(problems) != len(RequiredMachines()) {
		t.Fatalf("a directory holding the released commit among others is still refused: %v", problems)
	}
	for _, p := range problems {
		if strings.Contains(p, "(several)") {
			t.Errorf("the refusal prints the marker as a commit: %s", p)
		}
		if !strings.Contains(p, "2 revisions (0123456789ab, fedcba987654)") {
			t.Errorf("the refusal should name the revisions: %s", p)
		}
	}

	got, err := ReadEnvironment(root, "v1.0.0", "refbox-amd64")
	if err != nil {
		t.Fatal(err)
	}
	if !got.Mixed() {
		t.Error("the marker should read as a mixed directory")
	}
	unlisted := Environment{Commit: "(several)"}
	if m := unlisted.Measured(); strings.Contains(m, "(several)") || !strings.Contains(m, "several revisions") {
		t.Errorf("a manifest that lists no revisions should still not print the marker: %q", m)
	}
	if m := (Environment{Commit: "0123456789abcdef"}).Measured(); m != "commit 0123456789ab" {
		t.Errorf("a single commit reads as one: %q", m)
	}
}
