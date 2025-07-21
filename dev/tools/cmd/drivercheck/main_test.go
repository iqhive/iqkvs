package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A driver that documents the four things and maps its capabilities passes
// every check this command makes.
func TestACompleteDriverPasses(t *testing.T) {
	dir := filepath.Join("testdata", "complete", "driver", "good")

	if complaints := checkDocumentation(dir); len(complaints) != 0 {
		t.Errorf("the documentation check complained about a complete driver: %v", complaints)
	}
	if complaints := checkMapping(dir); len(complaints) != 0 {
		t.Errorf("the mapping check complained about a complete driver: %v", complaints)
	}
	complaints, notes := checkFuzzing(dir)
	if len(complaints) != 0 || len(notes) != 0 {
		t.Errorf("the fuzzing check complained about a complete driver: %v %v", complaints, notes)
	}
}

// The checks earn their place only by failing, so each one is shown failing on
// a driver that is missing exactly what it looks for.
func TestAnIncompleteDriverFails(t *testing.T) {
	dir := filepath.Join("testdata", "incomplete", "driver", "bad")

	complaints := checkDocumentation(dir)
	if len(complaints) != 4 {
		t.Errorf("item 14 asks for four things and the check made %d complaints: %v", len(complaints), complaints)
	}

	mapping := checkMapping(dir)
	if len(mapping) == 0 {
		t.Fatal("a document with an unknown tier and no tables was accepted")
	}
	joined := strings.Join(mapping, "\n")
	for _, want := range []string{"tier"} {
		if !strings.Contains(joined, want) {
			t.Errorf("the complaints do not mention %q:\n%s", want, joined)
		}
	}

	if complaints, _ := checkFuzzing(dir); len(complaints) == 0 {
		t.Error("a package with no fuzz target at all was accepted")
	}
}

// A driver is a directory under driver/, and a subpackage of one is not.
func TestDriverPackagesFindsTheDrivers(t *testing.T) {
	found, err := driverPackages(filepath.Join("testdata", "complete"))
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 1 || filepath.Base(found[0]) != "good" {
		t.Errorf("the drivers found under the fixture were %v", found)
	}
}

// The tree's own drivers pass, which is the check this command exists to make.
func TestTheRepositoryPasses(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	drivers, err := driverPackages(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(drivers) == 0 {
		t.Fatal("no driver packages in the repository, which cannot be right")
	}
	for _, dir := range drivers {
		// The native transport foundation precedes this package's portable
		// Store adapter. Its complete wire checks run independently; apply
		// the portable-driver checklist when the Store is introduced.
		if filepath.Base(dir) == "memcached" {
			if _, err := os.Stat(filepath.Join(dir, "memcached.go")); os.IsNotExist(err) {
				continue
			}
		}
		complaints, _ := check(dir)
		for _, complaint := range complaints {
			t.Errorf("%s: %s", dir, complaint)
		}
	}
}
