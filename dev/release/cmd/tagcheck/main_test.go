package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseTag(t *testing.T) {
	cases := []struct {
		tag     string
		dir     string
		version version
		bad     bool
	}{
		{tag: "v1.2.3", dir: ".", version: version{1, 2, 3, ""}},
		{tag: "driver/redis/v0.3.0", dir: "driver/redis", version: version{0, 3, 0, ""}},
		{tag: "middleware/otel/v1.0.2", dir: "middleware/otel", version: version{1, 0, 2, ""}},
		{tag: "v0.99.0-rc.1", dir: ".", version: version{0, 99, 0, "-rc.1"}},
		{tag: "1.2.3", bad: true},
		{tag: "v1.2", bad: true},
		{tag: "release-1", bad: true},
	}
	for _, c := range cases {
		dir, v, err := parseTag(c.tag)
		if c.bad {
			if err == nil {
				t.Errorf("%s: expected an error", c.tag)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", c.tag, err)
			continue
		}
		if dir != c.dir || v != c.version {
			t.Errorf("%s: got (%q, %+v), want (%q, %+v)", c.tag, dir, v, c.dir, c.version)
		}
	}
}

func TestVersionOrdering(t *testing.T) {
	ordered := []version{
		{0, 1, 0, "-rc.1"},
		{0, 1, 0, ""},
		{0, 2, 0, ""},
		{0, 2, 1, ""},
		{1, 0, 0, ""},
	}
	for i := 0; i+1 < len(ordered); i++ {
		if !less(ordered[i], ordered[i+1]) {
			t.Errorf("%+v should precede %+v", ordered[i], ordered[i+1])
		}
		if less(ordered[i+1], ordered[i]) {
			t.Errorf("ordering is not antisymmetric at %+v", ordered[i])
		}
	}
	if less(ordered[0], ordered[0]) {
		t.Error("a version precedes itself")
	}
}

// repo builds a throwaway repository with a root module and one nested module,
// so the checks that need git and go.mod can be exercised for real.
func repo(t *testing.T, nestedRequires string, tag ...string) string {
	t.Helper()
	dir := t.TempDir()

	write := func(p, content string) {
		full := filepath.Join(dir, p)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", "module github.com/iqhive/iqkvs\n\ngo 1.27.0\n")
	write("doc.go", "package iqkvs\n")
	nested := "module github.com/iqhive/iqkvs/driver/redis\n\ngo 1.27.0\n"
	if nestedRequires != "" {
		nested += "\nrequire github.com/iqhive/iqkvs " + nestedRequires + "\n"
	}
	write("driver/redis/go.mod", nested)
	write("driver/redis/doc.go", "package redis\n")

	git := func(args ...string) {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.com",
			"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.com")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	git("init", "-q", "-b", "main")
	git("add", "-A")
	git("commit", "-qm", "init")
	for _, tg := range tag {
		git("tag", tg)
	}
	return dir
}

func TestRootTagIsValid(t *testing.T) {
	if err := check(repo(t, ""), "v0.1.0"); err != nil {
		t.Fatalf("check: %v", err)
	}
}

func TestTagMustMoveForward(t *testing.T) {
	dir := repo(t, "", "v0.2.0")
	err := check(dir, "v0.2.0-rc.1")
	if err == nil || !strings.Contains(err.Error(), "not newer") {
		t.Fatalf("err = %v, want a monotonicity error", err)
	}
	err = check(dir, "v0.1.0")
	if err == nil || !strings.Contains(err.Error(), "below the line v0.2") {
		t.Fatalf("err = %v, want a refusal of a line below v0.2", err)
	}
	if err := check(dir, "v0.3.0"); err != nil {
		t.Errorf("a newer tag should be accepted: %v", err)
	}
}

// A patch to an older line is cut from a release branch made at that line's
// tag once a later line exists, and the gate accepts it, because forward is
// along the tag's own line. Going backwards on a line is refused, and so is a
// tag that would start a line below one already released, whether below
// every line or between two of them.
func TestATagMovesForwardOnItsOwnLine(t *testing.T) {
	dir := repo(t, "", "v0.70.1", "v0.71.0", "v0.71.1")
	for _, tag := range []string{"v0.70.2", "v0.70.2-rc.1", "v0.71.2", "v0.72.0", "v1.0.0"} {
		if err := check(dir, tag); err != nil {
			t.Errorf("%s: %v", tag, err)
		}
	}
	for tag, want := range map[string]string{
		"v0.71.0":      "not newer than the existing tag v0.71.1 on its line v0.71",
		"v0.71.1-rc.1": "not newer than the existing tag v0.71.1 on its line v0.71",
		"v0.69.3":      "below the line v0.70, which v0.70.1 began",
	} {
		if err := check(dir, tag); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want one saying %q", tag, err, want)
		}
	}

	dir = repo(t, "", "v0.70.1", "v0.72.0")
	if err := check(dir, "v0.71.0"); err == nil || !strings.Contains(err.Error(), "below the line v0.72, which v0.72.0 began") {
		t.Errorf("a line between two released lines: err = %v", err)
	}

	// A nested module's lines are its own.
	dir = repo(t, "v0.70.1", "v0.70.1", "v0.71.0", "driver/redis/v0.70.1", "driver/redis/v0.71.0")
	if err := check(dir, "driver/redis/v0.70.2"); err != nil {
		t.Errorf("a nested module's patch to its older line: %v", err)
	}
	if err := check(dir, "driver/redis/v0.69.0"); err == nil || !strings.Contains(err.Error(), "below the line v0.70") {
		t.Errorf("a nested module's line below its released ones: err = %v", err)
	}
}

func TestNestedTagNeedsATaggedRoot(t *testing.T) {
	// The nested module requires a root version that was never tagged: it
	// builds through the workspace and fails for everyone else.
	dir := repo(t, "v0.9.9")
	err := check(dir, "driver/redis/v0.1.0")
	if err == nil || !strings.Contains(err.Error(), "not tagged") {
		t.Fatalf("err = %v, want an untagged-root error", err)
	}

	dir = repo(t, "v0.1.0", "v0.1.0")
	if err := check(dir, "driver/redis/v0.1.0"); err != nil {
		t.Errorf("with the root tagged this should pass: %v", err)
	}
}

func TestModulePathMustMatchTheTag(t *testing.T) {
	dir := repo(t, "")
	// Tag a directory whose module declares a different path.
	err := check(dir, "driver/memcached/v0.1.0")
	if err == nil || !strings.Contains(err.Error(), "not a module directory") {
		t.Fatalf("err = %v, want a missing-module error", err)
	}
}

func TestDevelopmentModulesAreNeverTagged(t *testing.T) {
	dir := repo(t, "")
	for _, tag := range []string{"dev/v0.1.0", "examples/v0.1.0"} {
		if err := check(dir, tag); err == nil || !strings.Contains(err.Error(), "never tagged") {
			t.Errorf("%s: err = %v, want a never-tagged error", tag, err)
		}
	}
}

// manifestIn writes a compatibility manifest into a fixture repository, which
// the fixture otherwise has none of, because most of these checks are about
// go.mod and git rather than about what was tested together.
func manifestIn(t *testing.T, dir, root, nestedRequires string) {
	t.Helper()
	body := `{"schema":1,"root":"` + root + `","modules":{"driver/redis":{` +
		`"path":"github.com/iqhive/iqkvs/driver/redis","requires_root":"` + nestedRequires + `"}}}`
	if err := os.WriteFile(filepath.Join(dir, "compatibility.json"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestRootTagMustMatchTheManifest(t *testing.T) {
	dir := repo(t, "")
	manifestIn(t, dir, "v0.3.0", "v0.3.0")
	if err := check(dir, "v0.3.0"); err != nil {
		t.Errorf("the tag the manifest releases should be accepted: %v", err)
	}
	err := check(dir, "v0.4.0")
	if err == nil || !strings.Contains(err.Error(), "compatibility manifest releases") {
		t.Fatalf("err = %v, want a manifest disagreement", err)
	}
}

func TestNestedTagMustMatchTheManifest(t *testing.T) {
	// The root is tagged, so the only thing left to disagree about is which
	// root version the set was tested against.
	dir := repo(t, "v0.2.0", "v0.2.0", "v0.3.0")
	manifestIn(t, dir, "v0.3.0", "v0.2.0")
	err := check(dir, "driver/redis/v0.3.0")
	if err == nil || !strings.Contains(err.Error(), "nobody tested") {
		t.Fatalf("err = %v, want a manifest disagreement", err)
	}

	dir = repo(t, "v0.3.0", "v0.3.0")
	manifestIn(t, dir, "v0.3.0", "v0.3.0")
	if err := check(dir, "driver/redis/v0.3.0"); err != nil {
		t.Errorf("a module in step with the manifest should be accepted: %v", err)
	}
}

func TestNestedTagOfAModuleTheManifestDoesNotList(t *testing.T) {
	dir := repo(t, "v0.3.0", "v0.3.0")
	body := `{"schema":1,"root":"v0.3.0","modules":{}}`
	if err := os.WriteFile(filepath.Join(dir, "compatibility.json"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	err := check(dir, "driver/redis/v0.3.0")
	if err == nil || !strings.Contains(err.Error(), "does not list") {
		t.Fatalf("err = %v, want an unlisted-module error", err)
	}
}

// The order is the rule this command already enforces, read forwards: the root
// tag is first because every module tag is refused until it exists.
func TestThePlansOrderPutsTheRootFirst(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "compatibility.json"), []byte(`{
		"root":"v0.3.0",
		"modules":{"middleware/validate":{},"driver/redis":{},"driver/etcd":{}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	man, err := manifest(root)
	if err != nil {
		t.Fatal(err)
	}
	got := man.steps()
	want := []string{".", "driver/etcd", "driver/redis", "middleware/validate"}
	if len(got) != len(want) {
		t.Fatalf("steps = %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("steps = %v, want %v", got, want)
		}
	}
}

// A plan is useful only if it tells a refusal that waits from a refusal that
// stops. The first is cleared by an earlier step of the same release; the
// second is a tree to repair, and reading them out of one message would send
// whoever is cutting the release straight through the second.
func TestThePlanTellsAnOrderingFromARepair(t *testing.T) {
	ordering := describeTag(false, unpublishedRoot{dir: "driver/redis", version: "v0.3.0"})
	if !strings.Contains(ordering, "step 1 is what clears it") {
		t.Errorf("an unpublished root is an ordering: %q", ordering)
	}
	wrapped := describeTag(false, fmt.Errorf("checking: %w", unpublishedRoot{dir: "driver/redis", version: "v0.3.0"}))
	if !strings.Contains(wrapped, "step 1 is what clears it") {
		t.Errorf("it is an ordering however it is wrapped: %q", wrapped)
	}
	repair := describeTag(false, errors.New("driver/redis/go.mod contains a replace directive"))
	if !strings.Contains(repair, "no other step of this release clears it") {
		t.Errorf("every other refusal stops the release: %q", repair)
	}
	if got := describeTag(true, nil); !strings.Contains(got, "already published") {
		t.Errorf("a published tag is a step already done: %q", got)
	}
	if got := describeTag(false, nil); !strings.Contains(got, "accepts this tag today") {
		t.Errorf("got %q", got)
	}
}

// The plan prints, for each tag, the command that makes it and the command
// that pushes it, in that order, and then the dispatch of the release that
// follows the push, so that a person cutting a release has no step to remember.
func TestThePlanMakesEachTagBeforePushingIt(t *testing.T) {
	dir := repo(t, "v0.10.0")
	if err := os.WriteFile(filepath.Join(dir, "compatibility.json"), []byte(`{
		"root":"v0.10.0",
		"modules":{"driver/redis":{}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	report, err := plan(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, tag := range []string{"v0.10.0", "driver/redis/v0.10.0"} {
		made := strings.Index(report, "git tag "+tag+"\n")
		pushed := strings.Index(report, "git push origin "+tag+"\n")
		dispatched := strings.Index(report, "gh workflow run release.yml --ref main -f tag="+tag+"\n")
		if made < 0 || pushed <= made || dispatched <= pushed {
			t.Errorf("the plan does not make, push and dispatch %s in that order:\n%s", tag, report)
		}
	}
}

// Both a null list and an omitted list mean no replacements; a populated
// list must still be counted.
func TestReadModEditCountsOnlyRealReplaceDirectives(t *testing.T) {
	for _, c := range []struct {
		name, json string
		version    string
		replaces   int
	}{
		{"no replacements", `{"Module":{"Path":"github.com/iqhive/iqkvs/driver/redis"},"Require":[{"Path":"github.com/iqhive/iqkvs","Version":"v0.4.0"}],"Replace":null,"Tool":null}`, "v0.4.0", 0},
		{"no replacements", `{"Module":{"Path":"github.com/iqhive/iqkvs/driver/redis"},"Require":[{"Path":"github.com/iqhive/iqkvs","Version":"v0.4.0"}]}`, "v0.4.0", 0},
		{"one replace", `{"Require":[{"Path":"github.com/iqhive/iqkvs","Version":"v0.4.0"}],"Replace":[{"Old":{"Path":"github.com/iqhive/iqkvs"},"New":{"Path":"../.."}}]}`, "v0.4.0", 1},
		{"no root requirement", `{"Require":[{"Path":"golang.org/x/sync","Version":"v0.10.0"}],"Replace":null}`, "", 0},
	} {
		version, replaces, err := readModEdit([]byte(c.json))
		if err != nil || version != c.version || replaces != c.replaces {
			t.Errorf("%s: got version %q, %d replace directives, %v; want %q and %d", c.name, version, replaces, err, c.version, c.replaces)
		}
	}
}
