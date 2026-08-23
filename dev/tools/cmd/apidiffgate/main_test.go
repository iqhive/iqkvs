package main

import (
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// check type-checks one file as a package, standing in for the export data
// the gate reads, so a test can hold two versions of a package side by side.
func check(t *testing.T, src string) *types.Package {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "p.go", src, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	conf := types.Config{Importer: importer.Default()}
	p, err := conf.Check("example.com/scratch", fset, []*ast.File{f}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// A signature broken in a scratch package is a failure unless it is listed,
// and an addition is not one at all.
func TestABrokenSignatureFailsTheGate(t *testing.T) {
	released := check(t, "package scratch\n\nfunc Get(key string) ([]byte, bool) { return nil, false }\n")
	for name, tc := range map[string]struct {
		src   string
		fails bool
	}{
		"unchanged":           {"package scratch\n\nfunc Get(key string) ([]byte, bool) { return nil, false }\n", false},
		"a function added":    {"package scratch\n\nfunc Get(key string) ([]byte, bool) { return nil, false }\n\nfunc Set(key string) {}\n", false},
		"a parameter changed": {"package scratch\n\nfunc Get(key []byte) ([]byte, bool) { return nil, false }\n", true},
		"a function removed":  {"package scratch\n\nfunc Put() {}\n", true},
	} {
		t.Run(name, func(t *testing.T) {
			found := diff("scratch", map[string]*types.Package{"example.com/scratch": released},
				map[string]*types.Package{"example.com/scratch": check(t, tc.src)})
			added, _ := judge(found, nil)
			if (len(added) > 0) != tc.fails {
				t.Errorf("the gate found %q", added)
			}
			if !tc.fails {
				return
			}
			// Accepted, the same change passes; the list is what a
			// deliberate break adds.
			if added, stale := judge(found, found); len(added) != 0 || len(stale) != 0 {
				t.Errorf("an accepted change still fails: %q %q", added, stale)
			}
		})
	}
}

// A listed change that no longer happens is stale, so the list cannot keep
// excuses for breaks that were put back.
func TestAStaleAcceptanceFails(t *testing.T) {
	_, stale := judge(nil, []string{"scratch: example.com/scratch: Get: changed from func(string) to func([]byte)"})
	if len(stale) != 1 {
		t.Errorf("a stale acceptance was not reported: %q", stale)
	}
}

// A removed package is a break of every caller that imported it.
func TestARemovedPackageIsIncompatible(t *testing.T) {
	found := diff("m", map[string]*types.Package{"example.com/gone": check(t, "package scratch\n")}, nil)
	if len(found) != 1 || !strings.Contains(found[0], "removed") {
		t.Errorf("a removed package reported %q", found)
	}
}

// Only a module's own exported surface is anybody's contract.
func TestInternalPackagesAreNotCompared(t *testing.T) {
	for path, want := range map[string]bool{
		"github.com/x/m/internal":     true,
		"github.com/x/m/internal/foo": true,
		"github.com/x/m/testdata/foo": true,
		"github.com/x/m/internals":    false,
		"github.com/x/m/memory":       false,
	} {
		if got := internal(path); got != want {
			t.Errorf("internal(%q) = %v", path, got)
		}
	}
}

// Before the first release the baseline names no commit, and a list of
// accepted breaks beside it is a list of breaks of nothing.
func TestTheBaselineBeforeTheFirstRelease(t *testing.T) {
	dir := t.TempDir()
	write := func(body string) string {
		p := filepath.Join(dir, "apidiff.txt")
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	rev, accepted, err := readBaseline(write("# header\n" + baselineMarker + noRelease + "\n"))
	if err != nil || rev != noRelease || len(accepted) != 0 {
		t.Errorf("readBaseline = %q, %q, %v; want %q, none, nil", rev, accepted, err, noRelease)
	}
	if _, _, err := readBaseline(write(baselineMarker + noRelease + "\nm: p: Get: removed\n")); err == nil {
		t.Error("an accepted change with no release was not refused")
	}
}
