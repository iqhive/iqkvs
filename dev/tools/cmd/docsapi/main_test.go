package main

import (
	"path/filepath"
	"strings"
	"testing"
)

// repoRoot is where the checker resolves this repository's import paths from.
// The tool is four directories down from it.
const repoRoot = "../../../.."

func TestCheckSample(t *testing.T) {
	got, err := check(filepath.Join("testdata", "sample.md"), ".", newIndex(repoRoot))
	if err != nil {
		t.Fatalf("check: %v", err)
	}

	// Line numbers are the sample's, and each is a defect shape the page
	// would otherwise publish: a call the package does not have, a call on
	// a package a page never imported, and an import path that is nothing.
	want := map[int]string{
		17: "OpenNothing",
		23: "Open",
		29: "driver/nosuch/register",
	}

	if len(got) != len(want) {
		for _, p := range got {
			t.Logf("line %d: %s", p.line, p.text)
		}
		t.Fatalf("got %d problems, want %d", len(got), len(want))
	}
	for _, p := range got {
		frag, ok := want[p.line]
		if !ok {
			t.Errorf("unexpected problem at line %d: %s", p.line, p.text)
			continue
		}
		if !strings.Contains(p.text, frag) {
			t.Errorf("line %d: %q does not mention %q", p.line, p.text, frag)
		}
	}
}

func TestAnEmptyPackageIsStillAPackage(t *testing.T) {
	// internal/docsapifixture exports no name at all: its code is all
	// benchmarks. Reporting it as no package would fail any page that
	// imports a package like it, for its effect or its documentation.
	ix := newIndex(repoRoot)
	names, ok := ix.exported("github.com/iqhive/iqkvs/internal/docsapifixture")
	if !ok {
		t.Fatal("internal/docsapifixture was not recognised as a package")
	}
	if len(names) != 0 {
		t.Errorf("internal/docsapifixture exports %d name(s), want none", len(names))
	}
}

func TestAPackageOutsideTheRepositoryIsLeftAlone(t *testing.T) {
	ix := newIndex(repoRoot)
	if _, ok := ix.exported("github.com/redis/go-redis/v9"); ok {
		t.Error("a third-party import path was resolved as this repository's")
	}
}
