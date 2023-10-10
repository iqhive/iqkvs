package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckVersionsNamesTheModuleLeftBehind(t *testing.T) {
	mods := []module{
		{dir: ".", released: false},
		{dir: "dev", rootVersion: "v0.3.0"},
		{dir: "driver/second", path: "github.com/iqhive/iqkvs/driver/second", rootVersion: "v0.3.0", released: true},
		{dir: "driver/sample", path: "github.com/iqhive/iqkvs/driver/sample", rootVersion: "v0.2.0", released: true},
	}
	problems := checkVersions("v0.3.0", mods)
	if len(problems) != 1 {
		t.Fatalf("expected exactly the stale module to be reported, got %v", problems)
	}
	if !strings.Contains(problems[0], "driver/sample") || !strings.Contains(problems[0], "v0.2.0") {
		t.Errorf("the problem should name the module and the version it holds: %q", problems[0])
	}
}

// A development module is built against this tree like any other, so it is held
// to the same version even though it is never published.
func TestCheckVersionsHoldsTheDevelopmentModuleToo(t *testing.T) {
	mods := []module{{dir: "dev", rootVersion: "v0.2.0"}}
	if problems := checkVersions("v0.3.0", mods); len(problems) != 1 {
		t.Fatalf("expected the development module to be reported, got %v", problems)
	}
}

func TestCheckVersionsRefusesAReplaceInAReleasedModule(t *testing.T) {
	released := []module{{dir: "driver/sample", rootVersion: "v0.3.0", rootReplaced: true, released: true}}
	if problems := checkVersions("v0.3.0", released); len(problems) != 1 {
		t.Fatalf("a released module with a replace must be reported, got %v", problems)
	}
	// The development module carries one on purpose, so it is not a problem.
	dev := []module{{dir: "dev", rootVersion: "v0.3.0", rootReplaced: true}}
	if problems := checkVersions("v0.3.0", dev); len(problems) != 0 {
		t.Fatalf("an unreleased module may replace the root: %v", problems)
	}
}

func TestCheckManifestBothWays(t *testing.T) {
	man := manifest{Root: "v0.3.0", Modules: map[string]manifestEntry{
		"driver/sample": {Path: "github.com/iqhive/iqkvs/driver/sample", RequiresRoot: "v0.3.0"},
		"driver/gone":   {Path: "github.com/iqhive/iqkvs/driver/gone", RequiresRoot: "v0.3.0"},
	}}
	mods := []module{
		{dir: "driver/sample", path: "github.com/iqhive/iqkvs/driver/sample", released: true},
		{dir: "driver/second", path: "github.com/iqhive/iqkvs/driver/second", released: true},
	}
	problems := strings.Join(checkManifest(man, mods), "\n")
	if !strings.Contains(problems, "driver/second is a releasable module") {
		t.Errorf("a module missing from the manifest must be reported: %q", problems)
	}
	if !strings.Contains(problems, "lists driver/gone") {
		t.Errorf("a manifest entry with no module must be reported: %q", problems)
	}
}

// Independent mismatches prevent a top-level version check from hiding
// disagreement in an individual module entry.
func TestCheckManifestReadsTheEntrysOwnRootVersion(t *testing.T) {
	for _, tc := range []struct {
		name  string
		entry manifestEntry
		mod   module
		want  string
	}{
		{
			name:  "no root version at all",
			entry: manifestEntry{Path: "github.com/iqhive/iqkvs/driver/sample"},
			mod:   module{dir: "driver/sample", path: "github.com/iqhive/iqkvs/driver/sample", rootVersion: "v0.3.0", released: true},
			want:  "with no root version",
		},
		{
			name:  "a version other than the one being released",
			entry: manifestEntry{Path: "github.com/iqhive/iqkvs/driver/sample", RequiresRoot: "v0.2.0"},
			mod:   module{dir: "driver/sample", path: "github.com/iqhive/iqkvs/driver/sample", rootVersion: "v0.3.0", released: true},
			want:  "releases the root at v0.3.0",
		},
		{
			name:  "a version the module's own go.mod does not name",
			entry: manifestEntry{Path: "github.com/iqhive/iqkvs/driver/sample", RequiresRoot: "v0.3.0"},
			mod:   module{dir: "driver/sample", path: "github.com/iqhive/iqkvs/driver/sample", rootVersion: "v0.2.0", released: true},
			want:  "driver/sample/go.mod requires it at v0.2.0",
		},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			man := manifest{Root: "v0.3.0", Modules: map[string]manifestEntry{"driver/sample": tc.entry}}
			problems := strings.Join(checkManifest(man, []module{tc.mod}), "\n")
			if !strings.Contains(problems, tc.want) {
				t.Errorf("the gate should say %q, and it said: %q", tc.want, problems)
			}
		})
	}
}

// An entry that agrees with its module and with the release is silent, so that
// the failures above mean something.
func TestCheckManifestAcceptsAnEntryThatAgrees(t *testing.T) {
	man := manifest{Root: "v0.3.0", Modules: map[string]manifestEntry{
		"driver/sample": {Path: "github.com/iqhive/iqkvs/driver/sample", RequiresRoot: "v0.3.0"},
	}}
	mods := []module{{dir: "driver/sample", path: "github.com/iqhive/iqkvs/driver/sample", rootVersion: "v0.3.0", released: true}}
	if problems := checkManifest(man, mods); len(problems) != 0 {
		t.Errorf("an entry that agrees with its module should be silent, got %v", problems)
	}
}

func TestCheckManifestCatchesADirectoryThatMoved(t *testing.T) {
	man := manifest{Root: "v0.3.0", Modules: map[string]manifestEntry{
		"driver/renamed": {Path: "github.com/iqhive/iqkvs/driver/sample"},
	}}
	mods := []module{{dir: "driver/renamed", path: "github.com/iqhive/iqkvs/driver/sample", released: true}}
	problems := strings.Join(checkManifest(man, mods), "\n")
	if !strings.Contains(problems, "should be github.com/iqhive/iqkvs/driver/renamed") {
		t.Errorf("a module path that is not its directory must be reported: %q", problems)
	}
}

func TestReleasable(t *testing.T) {
	for dir, want := range map[string]bool{
		".":                   false,
		"dev":                 false,
		"dev/consumer/memory": false,
		"examples":            false,
		"driver/sample":       true,
		"middleware/probe":    true,
	} {
		if got := releasable(dir); got != want {
			t.Errorf("releasable(%q) = %v, want %v", dir, got, want)
		}
	}
}

func TestParseGoMod(t *testing.T) {
	const edit = `{
		"Module": {"Path": "github.com/iqhive/iqkvs/driver/sample"},
		"Require": [
			{"Path": "github.com/iqhive/iqkvs", "Version": "v0.3.0"},
			{"Path": "example.test/client", "Version": "v1.0.0"}
		],
		"Replace": [{"Old": {"Path": "github.com/iqhive/iqkvs"}, "New": {"Path": "../.."}}]
	}`
	m, err := parseGoMod("driver/sample", []byte(edit))
	if err != nil {
		t.Fatal(err)
	}
	if m.path != "github.com/iqhive/iqkvs/driver/sample" || m.rootVersion != "v0.3.0" || !m.rootReplaced || !m.released {
		t.Errorf("got %+v", m)
	}
}

// rootSource is where the gate decides which tree it is comparing the modules
// with, and getting that wrong would make every other check meaningless.
func TestRootSource(t *testing.T) {
	dir := t.TempDir()

	t.Run("a version that is not tagged is the working tree", func(t *testing.T) {
		src, note, err := rootSource(dir, "v0.3.0", []string{"v0.1.0", "v0.2.0"})
		if err != nil {
			t.Fatal(err)
		}
		abs, _ := filepath.Abs(dir)
		if src.dir != abs {
			t.Errorf("got %q, want the working tree %q", src.dir, abs)
		}
		if !strings.Contains(note, "not tagged yet") {
			t.Errorf("the reader should be told the tag is pending: %q", note)
		}
	})

	t.Run("a version behind an existing tag is nobody's tree", func(t *testing.T) {
		if _, _, err := rootSource(dir, "v0.1.5", []string{"v0.1.0", "v0.2.0"}); err == nil {
			t.Fatal("expected a version older than an existing tag to be refused")
		}
	})

	t.Run("a version that is not a version is refused", func(t *testing.T) {
		if _, _, err := rootSource(dir, "latest", []string{"v0.2.0"}); err == nil {
			t.Fatal("expected a non-version to be refused")
		}
	})
}

func TestVersionOrdering(t *testing.T) {
	ordered := []version{
		{0, 1, 0, "-rc.1"},
		{0, 1, 0, ""},
		{0, 2, 0, ""},
		{0, 10, 0, ""},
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
}

func TestReadManifestRefusesOneWithNoRootVersion(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "compatibility.json"), []byte(`{"schema":1}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := readManifest(dir); err == nil {
		t.Fatal("a manifest naming no root version cannot anchor anything and must be refused")
	}
}

// The build outside the workspace replaces every module of this repository
// with its directory, so its sums for them are dropped, and nobody else's.
func TestWithoutRepositorySums(t *testing.T) {
	sum := "github.com/iqhive/iqkvs v0.2.3 h1:a=\n" +
		"github.com/iqhive/iqkvs v0.2.3/go.mod h1:b=\n" +
		"github.com/iqhive/iqkvs/driver/second v0.2.3 h1:c=\n" +
		"github.com/iqhive/iqkvsother v1.0.0 h1:d=\n" +
		"example.org/external v0.0.0 h1:e=\n"
	want := "github.com/iqhive/iqkvsother v1.0.0 h1:d=\n" +
		"example.org/external v0.0.0 h1:e=\n"
	if got := string(withoutRepositorySums([]byte(sum))); got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
