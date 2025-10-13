package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The tier belongs to the driver's conformance mapping document, so the one
// thing that must not happen is for this tool to invent a value when the
// document says nothing.
func TestTierComesFromTheMappingDocument(t *testing.T) {
	cases := map[string]struct {
		body string
		want int
	}{
		"a tier in the front matter":    {"---\ndriver: redis\ntier: 1\n---\n\n# Mapping\n", 1},
		"a second tier":                 {"---\ndriver: bigtable\ntier: 2\n---\n", 2},
		"no front matter at all":        {"# Mapping\n\ntier: 1\n", 0},
		"front matter with no tier":     {"---\ndriver: redis\n---\n", 0},
		"a tier after the front matter": {"---\ndriver: redis\n---\ntier: 1\n", 0},
		"a tier that is not a number":   {"---\ntier: one\n---\n", 0},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "MAPPING.md"), []byte(c.body), 0o644); err != nil {
				t.Fatal(err)
			}
			if got := tier(dir); got != c.want {
				t.Errorf("got %d, want %d", got, c.want)
			}
		})
	}
}

func TestTierOfAModuleWithNoMappingDocument(t *testing.T) {
	if got := tier(t.TempDir()); got != 0 {
		t.Errorf("a module that is not a driver carries no tier, got %d", got)
	}
}

// The root version is taken from the modules because a release tags the root
// and the modules together, so on the run that prepares the release the tag
// does not exist yet.
func TestRootVersionIsTakenFromTheModules(t *testing.T) {
	mods := map[string]module{
		"driver/redis":        {RequiresRoot: "v0.3.0"},
		"driver/etcd":         {RequiresRoot: "v0.3.0"},
		"middleware/validate": {RequiresRoot: "v0.2.0"},
	}
	if got := rootVersion(t.TempDir(), mods); got != "v0.3.0" {
		t.Errorf("got %q, want the highest requirement v0.3.0", got)
	}
}

func TestRootVersionPrefersPrecedenceOverStringOrder(t *testing.T) {
	mods := map[string]module{
		"a": {RequiresRoot: "v0.9.1"},
		"b": {RequiresRoot: "v0.10.0"},
	}
	if got := rootVersion(t.TempDir(), mods); got != "v0.10.0" {
		t.Errorf("got %q, want v0.10.0", got)
	}
}

func TestRootVersionFallsBackWhenNothingRequiresTheRoot(t *testing.T) {
	// A directory that is not a git repository has no tags, so the fallback
	// reports nothing rather than guessing.
	if got := rootVersion(t.TempDir(), map[string]module{"x": {}}); got != "" {
		t.Errorf("got %q, want an empty version", got)
	}
}

// An upgrade of the generator's compiler must not relabel an older module.
func TestGoVersionsUsesTheRootDirective(t *testing.T) {
	for _, version := range []string{"1.20", "1.21.6", "1.23.0"} {
		dir := t.TempDir()
		body := "module example.org/root\n\ngo " + version + "\n"
		if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		got, err := goVersions(dir)
		parts := strings.Split(version, ".")
		want := parts[0] + "." + parts[1]
		if err != nil || len(got) != 1 || got[0] != want {
			t.Fatalf("go %s: got %v, %v; want %s", version, got, err, want)
		}
	}
	if _, err := goVersions(t.TempDir()); err == nil {
		t.Fatal("missing module was accepted")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.org/root\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := goVersions(dir); err == nil {
		t.Fatal("missing go directive was accepted")
	}
}
