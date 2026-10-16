package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// writeModules lays out a set of local modules under one directory, each a
// go.mod and nothing else, and returns that directory.
func writeModules(t *testing.T, mods map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for dir, gomod := range mods {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, dir, "go.mod"), []byte(gomod), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// offlineGo keeps the go command these tests run off the network and on the
// toolchain that is running them, so that a test about how a graph resolves
// cannot pass or fail on what a proxy happened to answer.
func offlineGo(t *testing.T) {
	t.Helper()
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOFLAGS", "-mod=readonly")
	t.Setenv("GOTOOLCHAIN", "local")
}

// TestAGraphThatNeedsAnUpdateIsAnErrorAndNotAnEmptyGraph is the case the drift
// check passed silently.
//
// The layout is a driver's in miniature. The main module is the development
// module, requiring z at v0.1.0 and a sibling y that it replaces with a
// directory. The sibling requires z at v0.2.0. The graph selects v0.2.0,
// the main module's go.mod says v0.1.0, and the go command refuses to resolve
// it until go.mod is updated. The drift check read that refusal as a graph
// with nothing in it and reported no drift.
func TestAGraphThatNeedsAnUpdateIsAnErrorAndNotAnEmptyGraph(t *testing.T) {
	offlineGo(t)
	root := writeModules(t, map[string]string{
		"main": "module example.com/main\n\ngo 1.26\n\n" +
			"require (\n\texample.com/y v0.0.0\n\texample.com/z v0.1.0\n)\n\n" +
			"replace example.com/y => ../y\n\n" +
			"replace example.com/z v0.1.0 => ../z1\n\n" +
			"replace example.com/z v0.2.0 => ../z2\n",
		"y":  "module example.com/y\n\ngo 1.26\n\nrequire example.com/z v0.2.0\n",
		"z1": "module example.com/z\n\ngo 1.26\n",
		"z2": "module example.com/z\n\ngo 1.26\n",
	})

	g, err := readGraph(filepath.Join(root, "main"))
	if err == nil {
		t.Fatalf("a module whose go.mod needs an update resolved to a graph of %d module(s) and no error; "+
			"the drift check would have compared the lock with that and found nothing", len(g.selected))
	}
	if !strings.Contains(err.Error(), "updates to go.mod needed") {
		t.Errorf("the error does not carry what the go command said: %v", err)
	}
}

// TestAGraphThatResolvesIsRead is the same layout with the main module's
// requirement brought up to the one its sibling needs, which is what running
// go mod tidy in the development module does.
func TestAGraphThatResolvesIsRead(t *testing.T) {
	offlineGo(t)
	root := writeModules(t, map[string]string{
		"main": "module example.com/main\n\ngo 1.26\n\n" +
			"require (\n\texample.com/y v0.0.0\n\texample.com/z v0.2.0\n)\n\n" +
			"replace example.com/y => ../y\n\n" +
			"replace example.com/z v0.2.0 => ../z2\n",
		"y":  "module example.com/y\n\ngo 1.26\n\nrequire example.com/z v0.2.0\n",
		"z2": "module example.com/z\n\ngo 1.26\n",
	})

	g, err := readGraph(filepath.Join(root, "main"))
	if err != nil {
		t.Fatal(err)
	}
	if got := g.selected["example.com/z"]; got != "v0.2.0" {
		t.Errorf("the graph selects z at %q, want v0.2.0", got)
	}
}

// TestDriftIsAVersionTheGraphSelectsThatTheLockDoesNot holds the comparison
// itself to what it says, now that it is given the graph rather than reading
// it: a pinned module the graph selects at another version is drift, one the
// graph does not contain is not, and the standard library is never compared.
func TestDriftIsAVersionTheGraphSelectsThatTheLockDoesNot(t *testing.T) {
	lock := lockFile{
		Competitors: []competitor{
			{Name: "map", Module: "std", Version: "std"},
			{Name: "a", Module: "example.com/a", Version: "v1.0.0"},
			{Name: "b", Module: "example.com/b", Version: "v1.0.0"},
		},
		RawClients: []competitor{
			{Name: "c", Module: "example.com/c", Version: "v2.0.0"},
		},
	}
	drift := checkVersions(lock, map[string]string{
		"example.com/a": "v1.0.0",
		"example.com/c": "v2.1.0",
	})
	if len(drift) != 1 || !strings.Contains(drift[0], "example.com/c") {
		t.Fatalf("drift = %q, want exactly the raw client the graph selects at another version", drift)
	}
}
