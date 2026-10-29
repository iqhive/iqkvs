package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSlugMatchesWhatTheSiteGenerates(t *testing.T) {
	for heading, want := range map[string]string{
		"Three miss representations":               "three-miss-representations",
		"Memory values aliased the caller's slice": "memory-values-aliased-the-callers-slice",
		"A location with no colon gets 6379":       "a-location-with-no-colon-gets-6379",
		"A non-positive expiry":                    "a-non-positive-expiry",
		"`Adapt` and `Import`":                     "adapt-and-import",
	} {
		if got := slug(heading); got != want {
			t.Errorf("slug(%q) = %q, want %q", heading, got, want)
		}
	}
}

func TestMarkerIsFoundWhereverItSits(t *testing.T) {
	dir := t.TempDir()
	write(t, filepath.Join(dir, "x.go"), `package p

func f() {
	// Compat: Q-04 docs/migration/incumbent.md#a-section -- some prose
	_ = 1
		// Compat: Q-05 docs/migration/incumbent.md#another
}
// not a marker: Compat without the comment marker
`)
	found, err := findMarkers(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 2 {
		t.Fatalf("found %d markers, want 2: %+v", len(found), found)
	}
	if found[0].quirk != "Q-04" || found[0].anchor != "a-section" {
		t.Errorf("first marker is %+v", found[0])
	}
	if found[1].quirk != "Q-05" || found[1].doc != "docs/migration/incumbent.md" {
		t.Errorf("second marker is %+v", found[1])
	}
}

func TestTheTestColumnIsFoundByItsHeadingAndNotItsPosition(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "quirks.md")
	// Two tables whose Test column is in different places, which is why the
	// column is located by its heading.
	write(t, path, `# Register

| ID | Behaviour | Test | Guide |
|---|---|---|---|
| Q-01 | something | `+"`TestOne`"+` | [x](y.md#z) |

| ID | Behaviour | Why not | Option | Test | Guide |
|---|---|---|---|---|---|
| Q-02 | something else | reason | none | `+"`TestTwo`, `FuzzThree`"+` | [x](y.md#z) |
| Q-03 | a row with no test | reason | none | | [x](y.md#z) |
`)
	rows, err := readRegister(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 {
		t.Fatalf("read %d rows, want 3", len(rows))
	}
	if got := rows["Q-01"].tests; len(got) != 1 || got[0] != "TestOne" {
		t.Errorf("Q-01 names %v", got)
	}
	if got := rows["Q-02"].tests; len(got) != 2 || got[0] != "TestTwo" || got[1] != "FuzzThree" {
		t.Errorf("Q-02 names %v", got)
	}
	if got := rows["Q-03"].tests; len(got) != 0 {
		t.Errorf("Q-03 names %v, and it names none", got)
	}
}

func TestAnchorsComeFromHeadingsOfEveryLevel(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "doc.md")
	write(t, path, "# Top\n\ntext\n\n## A Section Here\n\n### Deeper Still\n\nnot # a heading\n")
	anchors, err := readAnchors(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"top", "a-section-here", "deeper-still"} {
		if !anchors[want] {
			t.Errorf("no anchor %q in %v", want, anchors)
		}
	}
	if anchors["not-a-heading"] {
		t.Error("a line beginning with text was read as a heading")
	}
}

func TestOnlyTestFilesContributeTestNames(t *testing.T) {
	dir := t.TempDir()
	write(t, filepath.Join(dir, "a_test.go"), "package p\n\nfunc TestReal(t *testing.T) {}\nfunc FuzzReal(f *testing.F) {}\n")
	write(t, filepath.Join(dir, "b.go"), "package p\n\nfunc TestLooksLikeOneButIsNot() {}\n")
	tests, err := findTests(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !tests["TestReal"] || !tests["FuzzReal"] {
		t.Errorf("a declared test was missed: %v", tests)
	}
	if tests["TestLooksLikeOneButIsNot"] {
		t.Error("a function in a non-test file was counted")
	}
}

func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}
