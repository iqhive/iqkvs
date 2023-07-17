package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func write(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

const source = "package main\n\nfunc main() {}\n"

func TestMatchingSnippetPasses(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "hello/main.go", source)
	write(t, dir, "README.md", "# T\n\n<!-- snippet:hello/main.go -->\n```go\n"+source+"```\n")

	n, problems, err := checkFile(dir, filepath.Join(dir, "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 0 {
		t.Fatalf("problems: %v", problems)
	}
	if n != 1 {
		t.Errorf("checked %d snippets, want 1", n)
	}
}

func TestDriftedSnippetFails(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "hello/main.go", source)
	write(t, dir, "README.md", "<!-- snippet:hello/main.go -->\n```go\npackage main\n\nfunc main() { panic(1) }\n```\n")

	_, problems, err := checkFile(dir, filepath.Join(dir, "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 1 || !strings.Contains(problems[0], "does not match") {
		t.Fatalf("problems: %v", problems)
	}
}

func TestMissingSourceFails(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "README.md", "<!-- snippet:nope/main.go -->\n```go\nx\n```\n")

	_, problems, err := checkFile(dir, filepath.Join(dir, "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 1 || !strings.Contains(problems[0], "snippet source") {
		t.Fatalf("problems: %v", problems)
	}
}

func TestUnmarkedBlocksAreIgnored(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "README.md", "```go\nanything at all\n```\n")

	n, problems, err := checkFile(dir, filepath.Join(dir, "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 || len(problems) != 0 {
		t.Fatalf("n=%d problems=%v", n, problems)
	}
}

func TestRegionExtraction(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("testdata", "source.go.txt"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write(t, dir, "x.go", string(b))

	got, err := readSource(filepath.Join(dir, "x.go"), "body")
	if err != nil {
		t.Fatal(err)
	}
	want := "func main() {\n\tfmt.Println(\"hello\")\n}\n"
	if strings.TrimRight(got, "\n")+"\n" != want {
		t.Errorf("got %q, want %q", got, want)
	}

	if _, err := readSource(filepath.Join(dir, "x.go"), "absent"); err == nil {
		t.Error("expected an error for a region that does not exist")
	}
}

func TestUnclosedFenceIsReported(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "hello/main.go", source)
	write(t, dir, "README.md", "<!-- snippet:hello/main.go -->\n```go\npackage main\n")

	_, problems, err := checkFile(dir, filepath.Join(dir, "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 1 || !strings.Contains(problems[0], "never closed") {
		t.Fatalf("problems: %v", problems)
	}
}

// A region name that is a prefix of another named the wrong lines, because the
// markers were matched as substrings: asking for "typed" found the line that
// begins "typedAndScoped" and compared a block against whatever followed it.
// One region silently standing in for another is the failure this tool exists
// to prevent, so it is worth a test of its own.
func TestARegionNameIsNotAPrefixOfAnother(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "x.go", `package main

func first() {
	// snippet:begin typed
	one()
	// snippet:end typed
}

func second() {
	// snippet:begin typedAndScoped
	two()
	// snippet:end typedAndScoped
}
`)

	for region, want := range map[string]string{"typed": "\tone()", "typedAndScoped": "\ttwo()"} {
		got, err := readSource(filepath.Join(dir, "x.go"), region)
		if err != nil {
			t.Fatalf("%s: %v", region, err)
		}
		if strings.TrimSpace(got) != strings.TrimSpace(want) {
			t.Errorf("the region %q is %q, want %q", region, got, want)
		}
	}
}
