package main

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

// Inventory standings must be internally consistent independently of whether
// benchmark results are available. Check the source metadata as well as the
// rendered headings so neither can imply contradictory comparison coverage.

// shippedLock is the lock file, from this package's own directory.
const shippedLock = "../../../bench/competitors.lock"

// The four network clients the design names that a driver
// suite measures, which is the set checkpoint 3.6a says must no longer be
// excluded.
var measuredRawClients = []string{"rueidis", "go-redis", "gomemcache", "etcd clientv3"}

func readShippedLock(t *testing.T) lockFile {
	t.Helper()
	b, err := os.ReadFile(shippedLock)
	if err != nil {
		t.Fatalf("reading the lock file this program renders: %v", err)
	}
	var lock lockFile
	if uerr := json.Unmarshal(b, &lock); uerr != nil {
		t.Fatalf("parsing %s: %v", shippedLock, uerr)
	}
	if lock.Schema != lockSchema {
		t.Fatalf("%s is schema %d and this program reads %d", shippedLock, lock.Schema, lockSchema)
	}
	return lock
}

// Mutually exclusive standings prevent a comparison row from claiming both
// an active adapter and an exclusion.
func TestEveryEntryStatesOneStanding(t *testing.T) {
	if undecided := checkDecided(readShippedLock(t)); len(undecided) > 0 {
		for _, u := range undecided {
			t.Error(strings.TrimSpace(u))
		}
	}
}

// Raw-client suite bindings and exclusions describe incompatible coverage.
// Check both fields so an inventory entry cannot assert both standings.
func TestTheMeasuredRawClientsAreNotExcluded(t *testing.T) {
	lock := readShippedLock(t)
	byName := map[string]competitor{}
	for _, c := range lock.RawClients {
		byName[c.Name] = c
	}
	for _, name := range measuredRawClients {
		c, ok := byName[name]
		if !ok {
			t.Errorf("%s is not among the raw clients this file pins, and a driver suite measures it as its raw arm", name)
			continue
		}
		if c.Excluded != "" {
			t.Errorf("%s says why nothing measures it, and %s says where it is measured", name, c.MeasuredBy)
		}
		if c.MeasuredBy == "" {
			t.Errorf("%s names no suite that measures it", name)
		}
	}
}

// TestTheDocumentPutsAMeasuredClientUnderAMeasuredHeading is the rendered half
// of the same thing.
//
// The lock file can be right and the document still wrong, because what a
// reader sees is the heading a row was rendered under. This reads the rendered
// document rather than the file it came from.
func TestTheDocumentPutsAMeasuredClientUnderAMeasuredHeading(t *testing.T) {
	doc := string(render(readShippedLock(t)))
	const (
		measuredElsewhere = "## Measured by a driver suite"
		notMeasured       = "## Named by the design and not measured"
	)
	start := strings.Index(doc, measuredElsewhere)
	end := strings.Index(doc, notMeasured)
	if start < 0 || end < 0 || end < start {
		t.Fatalf("the rendered document does not hold both headings in order: %q at %d, %q at %d",
			measuredElsewhere, start, notMeasured, end)
	}
	for _, name := range measuredRawClients {
		row := "| " + name + " |"
		if !strings.Contains(doc[start:end], row) {
			t.Errorf("%s is measured and the document does not put it under %q", name, measuredElsewhere)
		}
		if strings.Contains(doc[end:], row) {
			t.Errorf("%s is measured and the document also puts it under %q, which is the contradiction this test exists for",
				name, notMeasured)
		}
	}
}
