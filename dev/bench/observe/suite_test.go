package observebench

import (
	"testing"

	"github.com/iqhive/iqkvs/dev/apilab"
	"github.com/iqhive/iqkvs/dev/bench/suites"
)

// suiteName is the registration these cells belong to.
const suiteName = "observe"

// lookupSuite returns the registration, failing when it has gone.
func lookupSuite(t *testing.T) suites.Suite {
	t.Helper()
	s, ok := suites.Lookup(suiteName)
	if !ok {
		t.Fatalf("no suite named %s is registered, so these cells are cells no campaign runs", suiteName)
	}
	return s
}

// leafNames is every cell this package runs, under the name the framework gives
// it, which is what a suite's match is applied to.
func leafNames() []string {
	out := make([]string, 0, len(cells()))
	for _, c := range cells() {
		out = append(out, "BenchmarkObservabilityAttachment/"+c.name)
	}
	return out
}

// TestTheSuiteStatesTheCellsItRuns holds the registration to the cells this
// package would actually run.
//
// The registry cannot count a cell: the cells are built in this test package,
// which it cannot import, so the number in the registration is what the suite
// is projected from and this is the only thing that can hold it true.
func TestTheSuiteStatesTheCellsItRuns(t *testing.T) {
	s := lookupSuite(t)
	names := leafNames()
	if s.Cells != len(names) {
		t.Errorf("the %s suite states %d cells and this package runs %d", s.Name, s.Cells, len(names))
	}
	for _, name := range names {
		if !s.Selects(name) {
			t.Errorf("the %s suite does not select %s", s.Name, name)
		}
	}
	if s.Selects("BenchmarkReadMostly/engine=readmostly/ratio=10:1") {
		t.Errorf("the %s suite selects a cell of another family", s.Name)
	}
}

// TestTheCellNamesAreUnique is what makes a row attributable: two cells with one
// name are two measurements nobody can tell apart.
func TestTheCellNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for _, name := range leafNames() {
		if seen[name] {
			t.Errorf("two benchmarks are named %s", name)
		}
		seen[name] = true
	}
}

// TestEveryAttachmentTheCriterionNamesIsPresent holds the sweep to what the
// design asks B-OB-01 for.
//
// The criterion names a nil hook, a no-op hook and a no-op wrapper. A suite that
// quietly dropped one would still project, still run and still produce a table,
// and the record citing it would rest on a comparison with a side missing.
func TestEveryAttachmentTheCriterionNamesIsPresent(t *testing.T) {
	want := map[string]bool{
		"family=call/arm=direct":    false,
		"family=call/arm=nil":       false,
		"family=call/arm=interface": false,
		"family=get/arm=nil-hook":   false,
		"family=get/arm=hook":       false,
		"family=get/arm=wrapper":    false,
	}
	for _, c := range cells() {
		if _, ok := want[c.name]; !ok {
			t.Errorf("the suite runs %s, which the criterion does not name", c.name)
			continue
		}
		want[c.name] = true
	}
	for name, found := range want {
		if !found {
			t.Errorf("the criterion names %s and no cell runs it", name)
		}
	}
}

// TestTheHookArmsReallyReachTheHook is the property the whole comparison rests
// on, checked here rather than read off the suite's own numbers.
//
// An arm whose hook was never called would report the cost of the arm beside it
// and the comparison would silently measure nothing. The counting hook adds up
// what it is told, so a total of zero after a read means the call did not
// happen.
func TestTheHookArmsReallyReachTheHook(t *testing.T) {
	key := apilab.Key(1, keyLen)

	t.Run("hook", func(t *testing.T) {
		counter := &apilab.Counting{}
		store := apilab.NewHooked(fixture(), counter)
		if _, ok := store.Get(key); !ok {
			t.Fatal("the arm did not find the key it reads, so it is measuring a miss")
		}
		if counter.Total() != valueLen {
			t.Errorf("the hook arm told its hook about %d bytes, and the value is %d", counter.Total(), valueLen)
		}
	})

	t.Run("wrapper", func(t *testing.T) {
		counter := &apilab.Counting{}
		store := apilab.NewWrapping(apilab.NewHooked(fixture(), nil), counter)
		if _, ok := store.Get(key); !ok {
			t.Fatal("the arm did not find the key it reads, so it is measuring a miss")
		}
		if counter.Total() != valueLen {
			t.Errorf("the wrapper arm told its hook about %d bytes, and the value is %d", counter.Total(), valueLen)
		}
	})
}

// TestTheNilArmReachesNoHookAndStillReads is the other half: an arm that is
// supposed to cost a failed branch and nothing else must not be calling
// anything, and must still be doing the read the arms beside it do.
func TestTheNilArmReachesNoHookAndStillReads(t *testing.T) {
	store := apilab.NewHooked(fixture(), nil)
	value, ok := store.Get(apilab.Key(1, keyLen))
	if !ok {
		t.Fatal("the nil-hook arm did not find the key it reads, so it is measuring a miss")
	}
	if len(value) != valueLen {
		t.Errorf("the nil-hook arm read %d bytes and the arms beside it read %d", len(value), valueLen)
	}
}
