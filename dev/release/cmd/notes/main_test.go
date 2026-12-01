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

// Every machine this repository declares is listed with what the release has
// from it, so a machine with no results is named with its profile's status.
// Only the machines gate.RequiredMachines names can be refused for their
// absence: refbox-arm64 is declared and unprocured, and a release with complete
// refbox-amd64 results is one the gate has nothing to refuse, so the notes must
// not say it was made outside the workflow.
func TestProcessNamesAMachineWithNoResults(t *testing.T) {
	root := t.TempDir()
	write(t, filepath.Join(root, "dev/bench/machines/a.json"),
		`{"name":"refbox-amd64","provisional":true,"caveat":"shared host"}`)
	write(t, filepath.Join(root, "dev/bench/machines/b.json"),
		`{"name":"refbox-arm64","status":"unprocured","caveat":"none has been bought"}`)
	results(t, root, "v0.3.0", "refbox-amd64",
		`{"commit":"abc","machine":{"name":"refbox-amd64","provisional":true,"caveat":"shared host"}}`)

	got := process(root, "v0.3.0", commitSource{"abc", "a test"})
	for _, want := range []string{
		"`refbox-amd64`: results are in this release.",
		"`refbox-arm64`: no results, and the machine profile records it as unprocured.",
		"has nothing to refuse",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the notes should say %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "made outside") || strings.Contains(got, "no results for this machine") {
		t.Errorf("the notes count the missing arm64 run as a refusal, which no release needs:\n%s", got)
	}
}

// A required machine whose artefact is incomplete is a refusal, and the notes
// name the refusal's cause rather than only the conclusion that the tag was
// made by hand.
func TestProcessNamesWhyARequiredMachineIsRefused(t *testing.T) {
	root := t.TempDir()
	write(t, filepath.Join(root, "dev/bench/machines/a.json"),
		`{"name":"refbox-amd64","provisional":true,"caveat":"shared host"}`)
	write(t, filepath.Join(root, "dev/bench/results/v0.3.0/refbox-amd64/summary.json"), `{}`)

	got := process(root, "v0.3.0", commitSource{"abc", "a test"})
	for _, want := range []string{
		"made outside the workflow",
		"refbox-amd64: environment.json is missing",
		"refbox-amd64: SHA256SUMS is missing",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the notes should say %q:\n%s", want, got)
		}
	}
}

// A release the gate has nothing to refuse is not a release the workflow made,
// and this must not say it was either way.
func TestProcessClaimsNothingWhenTheGateIsSatisfied(t *testing.T) {
	root := t.TempDir()
	for _, m := range []string{"refbox-amd64", "refbox-arm64"} {
		write(t, filepath.Join(root, "dev/bench/machines/"+m+".json"), `{"name":"`+m+`"}`)
		results(t, root, "v0.3.0", m, `{"commit":"abc","machine":{"name":"`+m+`"}}`)
	}

	got := process(root, "v0.3.0", commitSource{"abc", "a test"})
	if strings.Contains(got, "outside") {
		t.Errorf("a release whose gate is satisfied must not claim it was hand made:\n%s", got)
	}
	if !strings.Contains(got, "nothing in\nthis tree records either way") {
		t.Errorf("nor may it claim the workflow made it:\n%s", got)
	}
}

// results writes one machine's directory of a release artefact.
func results(t *testing.T, root, tag, machine, environment string) {
	t.Helper()
	dir := filepath.Join(root, "dev/bench/results", tag, machine)
	write(t, filepath.Join(dir, "environment.json"), environment)
	write(t, filepath.Join(dir, "summary.json"), `{"cells":[{"id":"c"}]}`)
	write(t, filepath.Join(dir, "SHA256SUMS"), "0  summary.json\n")
}

// The gate refuses a release for several reasons and a missing machine is only
// one of them. This section used to decide the verdict from that one input, so
// an artefact measured somewhere else read as a release the gate was happy
// with, which is the state this repository is actually in.
func TestEveryReasonTheGateGivesIsReported(t *testing.T) {
	root := t.TempDir()
	for _, m := range []string{"refbox-amd64", "refbox-arm64"} {
		write(t, filepath.Join(root, "dev/bench/machines/"+m+".json"), `{"name":"`+m+`"}`)
		results(t, root, "v0.3.0", m,
			`{"commit":"0123456789abcdef","machine":{"name":"`+m+`","provisional":true,"caveat":"shared host"}}`)
	}

	got := process(root, "v0.3.0", commitSource{"fedcba9876543210", "this tree's HEAD"})
	if !strings.Contains(got, "not the commit being released") {
		t.Errorf("an artefact from another commit is a refusal and has to be reported:\n%s", got)
	}
	if !strings.Contains(got, "made outside the workflow") {
		t.Errorf("a refused release cannot have been published by the workflow:\n%s", got)
	}
	if !strings.Contains(got, "fedcba987654") {
		t.Errorf("the commit the reasons compare against has to be named:\n%s", got)
	}
	// A v0 tag may quote a provisional machine, and the workflow opts into
	// that, so the opt-in must not appear as a reason the workflow never saw.
	if strings.Contains(got, "may not be quoted") {
		t.Errorf("the provisional opt-in the workflow passes is missing:\n%s", got)
	}
}

// Release notes are read as a diff against the previous release, so a table
// whose rows move on every run is worse than no table.
func TestCompatibilityTableIsOrdered(t *testing.T) {
	root := t.TempDir()
	write(t, filepath.Join(root, "compatibility.json"), `{
		"go":["1.26"],
		"root":"v0.3.0",
		"modules":{
			"middleware/validate":{"requires_root":"v0.3.0"},
			"driver/redis":{"requires_root":"v0.3.0","tier":1},
			"driver/etcd":{"requires_root":"v0.3.0","tier":1}
		}}`)
	first := compatibility(root)
	for range 20 {
		if compatibility(root) != first {
			t.Fatal("the compatibility table is not stable between runs")
		}
	}
	etcd := strings.Index(first, "driver/etcd")
	redis := strings.Index(first, "driver/redis")
	validate := strings.Index(first, "middleware/validate")
	if etcd >= redis || redis >= validate {
		t.Errorf("the rows are not in order:\n%s", first)
	}
	if !strings.Contains(first, "| Tier 1 | — |") {
		t.Errorf("a driver's tier and its empty maturity should both show:\n%s", first)
	}
}

func TestTierName(t *testing.T) {
	if got := tierName(0); got != "—" {
		t.Errorf("a module with no tier should render a dash, got %q", got)
	}
	if got := tierName(2); got != "Tier 2" {
		t.Errorf("got %q", got)
	}
}

// A tag the workflow did not make says which of the workflow's steps this tree
// can account for, and says plainly that the rest are not recorded.
//
// The sentence this replaces asserted that everything except the benchmark gate
// had run. Two of its clauses were false in the tree that printed it, and a
// clause in a release note with nothing behind it is read by consumers who
// cannot check it.
func TestTheProcessSectionAccountsForEachWorkflowStep(t *testing.T) {
	root := t.TempDir()
	write(t, filepath.Join(root, "dev/bench/machines/a.json"),
		`{"name":"refbox-arm64","status":"unprocured","caveat":"none has been bought"}`)
	write(t, filepath.Join(root, "compatibility.json"), `{
		"root":"v0.3.0",
		"modules":{"driver/redis":{"path":"github.com/iqhive/iqkvs/driver/redis"},
		           "driver/etcd":{"path":"github.com/iqhive/iqkvs/driver/etcd"}}}`)

	got := process(root, "v0.3.0", commitSource{"abc", "a test"})
	for _, want := range []string{
		"the tag validation",
		"the fuzzing gate",
		"the integration run",
		"the bill of materials",
		"the signed provenance",
		"nothing in this tree records a run of it",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the notes should account for %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "Everything else the workflow runs was run") {
		t.Errorf("the notes must not assert steps nothing here decided:\n%s", got)
	}
}

// What tagcheck makes of a tag depends on whether the root tag every module
// names is published, so the clause says which of those two trees this is.
func TestTheTagValidationClauseSaysWhichTreeThisIs(t *testing.T) {
	man := releaseModules{root: "v0.3.0", modules: []string{"driver/etcd", "driver/redis"}}

	for _, tc := range []struct {
		name             string
		tag              string
		published, known bool
		want             string
	}{
		{"the root tag with the modules waiting", "v0.3.0", false, true, "refuses the tags of the 2 modules"},
		{"the root tag once it exists", "v0.3.0", true, true, "each require the root at v0.3.0"},
		{"a module tag while the root is unpublished", "driver/redis/v0.3.0", false, true, "refuses this module tag today"},
		{"a module tag where no git answered", "driver/redis/v0.3.0", false, false, "accepts a module tag once the root"},
		{"a tag the manifest does not release", "v0.4.0", false, true, "refuses this tag"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := tagValidationStep(tc.tag, man, tc.published, tc.known)
			if !strings.Contains(got, tc.want) {
				t.Errorf("the clause should say %q, and it said %q", tc.want, got)
			}
		})
	}
}

// The bill of materials is one per tag rather than one per module, which is
// what the sentence this replaces had backwards.
func TestTheBillOfMaterialsClauseNamesOneModule(t *testing.T) {
	man := releaseModules{root: "v0.3.0", modules: []string{"driver/etcd", "driver/redis"}}

	root := billOfMaterialsStep("v0.3.0", man)
	if !strings.Contains(root, "the root module's and no other") {
		t.Errorf("a root tag carries the root's bill: %q", root)
	}
	if !strings.Contains(root, "those tags wait on this one") {
		t.Errorf("the other modules' bills wait on this tag: %q", root)
	}
	module := billOfMaterialsStep("driver/redis/v0.3.0", man)
	if !strings.Contains(module, "`driver/redis`'s and no other") {
		t.Errorf("a module tag carries that module's bill: %q", module)
	}
}

// The performance section publishes figures, so it has to publish the two
// things beside them that decide whether they may be quoted: which machine, and
// which commit. It named the directory and stopped.
func TestPerformanceNamesTheMachineAndTheCommitTheFiguresCameFrom(t *testing.T) {
	root := t.TempDir()
	results(t, root, "v0.3.0", "refbox-amd64",
		`{"commit":"0123456789abcdef","machine":{"name":"refbox-amd64","provisional":true,"caveat":"runs in a container"}}`)

	got := performance(root, "v0.3.0", commitSource{"fedcba9876543210", "this tree's HEAD"})
	for _, want := range []string{
		"`refbox-amd64`",
		"measured at commit 0123456789ab",
		"not the commit this tag publishes (fedcba987654",
		"marked provisional",
		"runs in a container",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the performance section should say %q:\n%s", want, got)
		}
	}

	same := performance(root, "v0.3.0", commitSource{"0123456789abcdef", "the tag"})
	if !strings.Contains(same, "which is the commit this tag publishes") {
		t.Errorf("an artefact from the released commit should say so:\n%s", same)
	}
}

// A directory measured across revisions records a marker where its commit
// belongs. The notes for v0.3.0 printed it: "measured at commit (several)".
func TestPerformanceNamesTheRevisionsOfAMixedDirectory(t *testing.T) {
	root := t.TempDir()
	results(t, root, "v0.3.0", "refbox-amd64",
		`{"commit":"(several)","commits":["0123456789abcdef","fedcba9876543210"],"machine":{"name":"refbox-amd64"}}`)

	got := performance(root, "v0.3.0", commitSource{"fedcba9876543210", "the tag"})
	if strings.Contains(got, "(several)") {
		t.Errorf("the marker is printed as a commit:\n%s", got)
	}
	for _, want := range []string{
		"measured across 2 revisions (0123456789ab, fedcba987654) rather than at one commit",
		"so not at the commit this tag publishes (fedcba987654, the tag)",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the performance section should say %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "which is the commit this tag publishes") {
		t.Errorf("a mixed directory holding the released commit is not measured at it:\n%s", got)
	}
}

// A waiver is the paragraph of a release note a reader is most likely to act
// on, so its figures come out of the artefact. Nothing in this fixture's numbers
// appears anywhere in the program.
func TestTheWaiverSectionReadsItsFiguresOutOfTheArtefact(t *testing.T) {
	root := t.TempDir()
	write(t, filepath.Join(root, "dev/experiments/example/RESULT.md"), "Compared the native and adapter write paths.")
	write(t, filepath.Join(root, "dev/release/waivers.json"), `{"schema":1,"waivers":[{
		"id":"w","title":"a driver on a write","record":"the licence choice",
		"investigation":"dev/experiments/example/RESULT.md","reason":"because the record says so","issue":"",
		"cells":[{"benchmark":"B","params":{"driver":"d"}}]}]}`)
	write(t, filepath.Join(root, "dev/bench/results/v0.3.0/refbox-amd64/summary.json"), `{"cells":[
		{"id":"x","benchmark":"B","params":{"driver":"d","topology":"t","op":"write","keys":"1","val":"64"},
		 "metrics":{"over_allocs_op":7,"budget_allocs_op":4}}]}`)

	commitWaiverInputs(t, root)
	got := waivers(root, "v0.3.0", "HEAD")
	for _, want := range []string{
		"a driver on a write",
		"because the record says so",
		"Investigated in the licence choice",
		"none has been filed",
		"`B/driver=d/topology=t/op=write/keys=1/val=64` on `refbox-amd64`: 7 allocations over a target of 3 allocations",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the waiver section should say %q:\n%s", want, got)
		}
	}

	// A cell nobody waived is the thing section 39 forbids, and the notes say
	// so rather than omitting it.
	write(t, filepath.Join(root, "dev/release/waivers.json"), `{"schema":1,"waivers":[{
		"id":"w","title":"t","record":"the licence choice","investigation":"dev/experiments/example/RESULT.md","reason":"r","issue":"",
		"cells":[{"benchmark":"B","params":{"driver":"somebody-else"}}]}]}`)
	commitWaiverInputs(t, root)
	got = waivers(root, "v0.3.0", "HEAD")
	if !strings.Contains(got, "waived by nobody") {
		t.Errorf("an unwaived overrun has to be printed:\n%s", got)
	}

	// A waiver whose cells the artefact did not measure is unverified, and
	// a section without it reads as a release with no waivers at all.
	write(t, filepath.Join(root, "dev/release/waivers.json"), `{"schema":1,"waivers":[{
		"id":"w","title":"a driver this run did not measure","record":"the core interface scope","investigation":"dev/experiments/other/RESULT.md",
		"reason":"r","issue":"https://example.invalid/issues/7",
		"cells":[{"benchmark":"Unmeasured","params":{"driver":"d"}}]}]}`)
	write(t, filepath.Join(root, "dev/experiments/other/RESULT.md"), "Investigated the other driver separately.")
	commitWaiverInputs(t, root)
	got = waivers(root, "v0.3.0", "HEAD")
	for _, want := range []string{
		"did not measure the cells they\nare about",
		"a driver this run did not measure, investigated in the core interface scope: dev/experiments/other/RESULT.md. Tracking issue: https://example.invalid/issues/7.",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("a waiver this artefact did not measure should still be named, with %q:\n%s", want, got)
		}
	}
}

// The one paragraph about the project rather than the release was printed
// whatever the tag was, so a v1 release would have opened by saying it was
// before v1.
func TestTheStatusParagraphIsTrueOfTheTagBeingMade(t *testing.T) {
	if !strings.Contains(status("v0.3.0"), "Pre-v1") {
		t.Error("a v0 tag is before v1")
	}
	if !strings.Contains(status("driver/redis/v0.3.0"), "Pre-v1") {
		t.Error("a module tag of a v0 release is before v1 too")
	}
	if strings.Contains(status("v1.0.0"), "Pre-v1") {
		t.Errorf("a v1 tag is not: %q", status("v1.0.0"))
	}
}

// The API section is the accepted list, or a sentence saying there is none; it
// is never a claim the file does not make.
func TestTheAPISectionIsTheAcceptedList(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "dev/gates/apidiff.txt")
	write(t, path, "# header\n# baseline abc1234\n")
	if got := apiChanges(root); !strings.Contains(got, "no incompatible change") || !strings.Contains(got, "abc1234") {
		t.Errorf("an empty list reads as:\n%s", got)
	}
	write(t, path, "# header\n# baseline abc1234\ngithub.com/iqhive/iqkvs: github.com/iqhive/iqkvs: Open: changed from func() to func(int)\n")
	got := apiChanges(root)
	if !strings.Contains(got, "- github.com/iqhive/iqkvs: github.com/iqhive/iqkvs: Open: changed") {
		t.Errorf("an accepted change is missing:\n%s", got)
	}
	write(t, path, "# header\n# baseline none\n")
	if got := apiChanges(root); !strings.Contains(got, "first release") {
		t.Errorf("the baseline before the first release produced:\n%s", got)
	}
	write(t, path, "# no baseline line\n")
	if got := apiChanges(root); got != "" {
		t.Errorf("a file naming no baseline produced:\n%s", got)
	}
}

// The previous tag is the same module's, the greatest older one, and a
// pre-release sorts before its release.
func TestPreviousTagIsTheModulesOwn(t *testing.T) {
	tags := []string{
		"v0.1.0", "v0.2.0", "v0.10.0", "v0.3.0-rc.1", "v0.3.0",
		"driver/redis/v0.2.0", "driver/redis/v0.3.0", "driver/redis/v0.11.0",
		"middleware/validate/v0.3.0", "not-a-version",
	}
	for _, tc := range []struct{ tag, want string }{
		{"v0.3.0", "v0.3.0-rc.1"},
		{"v0.3.0-rc.1", "v0.2.0"},
		{"v0.11.0", "v0.10.0"},
		{"v0.1.0", ""},
		{"driver/redis/v0.4.0", "driver/redis/v0.3.0"},
		{"driver/etcd/v0.4.0", ""},
		{"middleware/validate/v0.4.0", "middleware/validate/v0.3.0"},
	} {
		if got := previousTag(tc.tag, tags); got != tc.want {
			t.Errorf("previousTag(%q) = %q, want %q", tc.tag, got, tc.want)
		}
	}
}

// The fuzzing clause reports the ledger's count, which is in the tree.
func TestTheFuzzingClauseReadsTheLedger(t *testing.T) {
	root := t.TempDir()
	if got := fuzzStep(root); !strings.Contains(got, "has no ledger") {
		t.Errorf("with no ledger: %s", got)
	}
	write(t, filepath.Join(root, "dev/fuzz/ledger.json"), `{"crashers_open": 2}`)
	if got := fuzzStep(root); !strings.Contains(got, "it counts 2 crashers open") {
		t.Errorf("with two open: %s", got)
	}
}

// TestNotesOverTheLimitAreRefused holds fits to its limit, counted in
// characters rather than bytes, which is how GitHub counts a release's body.
func TestNotesOverTheLimitAreRefused(t *testing.T) {
	if err := fits(strings.Repeat("a", maxNotes)); err != nil {
		t.Errorf("notes of exactly %d characters were refused: %v", maxNotes, err)
	}
	if err := fits(strings.Repeat("a", maxNotes+1)); err == nil {
		t.Errorf("notes of %d characters were accepted", maxNotes+1)
	}
	if err := fits(strings.Repeat("é", maxNotes)); err != nil {
		t.Errorf("notes of %d two-byte characters were refused: %v", maxNotes, err)
	}
}

// A module's tag reads the changelog's entry for its version, which the root
// and every module released at that version share, and not the unreleased
// section, which is empty once the changelog has been rolled.
func TestAModuleTagReadsItsVersionsEntry(t *testing.T) {
	root := t.TempDir()
	changelog := "# Changelog\n\n## [Unreleased]\n\n## [0.9.1] - 2026-10-12\n\n- the entry\n\n## [0.3.0]\n\n- older\n"
	if err := os.WriteFile(filepath.Join(root, "CHANGELOG.md"), []byte(changelog), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, tag := range []string{"v0.9.1", "driver/redis/v0.9.1", "middleware/otel/v0.9.1"} {
		if got := changelogSection(root, tag); got != "- the entry" {
			t.Errorf("%s reads %q, want the entry for 0.9.1", tag, got)
		}
	}
	if got := changelogSection(root, "driver/redis/v0.10.0"); got != "" {
		t.Errorf("a version with no entry reads %q, want the empty unreleased section", got)
	}
}

// TestThisTreesNotesFit assembles the notes for the newest version
// CHANGELOG.md records, from this tree, and holds them to the limit, so that a
// changelog or a results directory that makes them too long fails make verify
// rather than the release workflow after the tag is pushed.
func TestThisTreesNotesFit(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	b, err := os.ReadFile(filepath.Join(root, "CHANGELOG.md"))
	if err != nil {
		t.Fatal(err)
	}
	version := ""
	for line := range strings.SplitSeq(string(b), "\n") {
		if v, ok := strings.CutPrefix(line, "## ["); ok && !strings.HasPrefix(v, "Unreleased") {
			version, _, _ = strings.Cut(v, "]")
			break
		}
	}
	if version == "" {
		t.Fatal("CHANGELOG.md records no released version")
	}
	tag := "v" + version
	notes := assemble(root, tag, releasedCommit(root, tag, ""))
	if !strings.Contains(notes, "## Changes") {
		t.Fatalf("the notes for %s have no changes section, so their length says nothing", tag)
	}
	if err := fits(notes); err != nil {
		t.Error(err)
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
