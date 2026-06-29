package codecsbench

import (
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
)

// suiteName is the registration these cells belong to.
const suiteName = "codec"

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
	cells := encodeCells()
	out := make([]string, 0, len(cells))
	for _, c := range cells {
		out = append(out, "BenchmarkCodecEncode/"+c.name)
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

// TestTheCellNamesAreUnique is what makes a row attributable: two cells with
// one name are two measurements nobody can tell apart.
func TestTheCellNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for _, name := range leafNames() {
		if seen[name] {
			t.Errorf("two benchmarks are named %s", name)
		}
		seen[name] = true
	}
}

// TestEveryArmOfTheCriterionIsPresent holds the sweep to what the design
// asks B-CD-01 for: three encodings, two shapes, two sizes, and no gaps.
//
// A suite that quietly dropped an arm would still project, still run and still
// produce a table, and the decision citing it would rest on a comparison
// with one side missing.
func TestEveryArmOfTheCriterionIsPresent(t *testing.T) {
	want := map[string]bool{}
	for _, encoding := range []string{"json", "msgpack", "proto"} {
		for _, size := range []string{"100", "10240"} {
			for _, shape := range []string{"append", "marshal"} {
				want["encoding="+encoding+"/size="+size+"/shape="+shape] = false
			}
		}
	}
	for _, c := range encodeCells() {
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

// TestTheAppendShapeEncodesIntoTheBufferItIsGiven is the property the whole
// comparison rests on, checked here rather than read off the suite's own
// numbers: the append arm writes after what the caller already had, and the
// marshal arm, reached through the adapter, does too.
//
// A cell whose arm ignored the buffer would report the same allocations as the
// other shape and the comparison would silently measure nothing.
func TestTheAppendShapeEncodesIntoTheBufferItIsGiven(t *testing.T) {
	prefix := []byte("keep me")
	for _, e := range encodings() {
		for _, s := range e.shapes {
			t.Run(e.name+"/"+s.name, func(t *testing.T) {
				arm := s.build(sizeSmall)
				encoded, err := arm.encode(append([]byte(nil), prefix...))
				if err != nil {
					t.Fatal(err)
				}
				if !strings.HasPrefix(string(encoded), string(prefix)) {
					t.Fatalf("the arm overwrote the caller's bytes")
				}
				if err := arm.check(encoded[len(prefix):]); err != nil {
					t.Fatalf("what the arm appended does not decode into its value: %v", err)
				}
			})
		}
	}
}

// TestTheTwoShapesEncodeTheSameBytes is what makes the comparison a comparison.
//
// The two arms of an encoding are the same library called two ways, so their
// output has to be the same bytes. If it were not, the cells would be measuring
// two encodings rather than two interfaces, and the allocation difference could
// be the encoder's rather than the shape's.
func TestTheTwoShapesEncodeTheSameBytes(t *testing.T) {
	for _, e := range encodings() {
		t.Run(e.name, func(t *testing.T) {
			if len(e.shapes) != 2 {
				t.Fatalf("the encoding has %d shapes, and the criterion names two", len(e.shapes))
			}
			for _, size := range benchSizes() {
				first, err := e.shapes[0].build(size).encode(nil)
				if err != nil {
					t.Fatal(err)
				}
				second, err := e.shapes[1].build(size).encode(nil)
				if err != nil {
					t.Fatal(err)
				}
				if string(first) != string(second) {
					t.Errorf("at %d bytes the two shapes encode differently: %d bytes against %d",
						size, len(first), len(second))
				}
			}
		})
	}
}

// TestThePreparationFitsTheSetupBudget holds the registration's silence about
// its shapes true.
//
// The registration declares no shape, which charges every cell the ordinary
// setup allowance. A preparation here builds one value and encodes it twice, so
// the allowance has room in it many times over; this runs the costliest of them
// and says what it cost, so that a preparation that grew would be seen here
// rather than in a campaign that no longer fits.
func TestThePreparationFitsTheSetupBudget(t *testing.T) {
	budget := float64(harness.SetupsBudget(1)) / float64(time.Millisecond)
	for _, e := range encodings() {
		for _, s := range e.shapes {
			name := e.name + "/" + s.name
			result := testing.Benchmark(func(b *testing.B) { runEncode(b, s.build(sizeLarge)) })
			if result.N == 0 {
				t.Errorf("%s: the guard refused the preparation, which allows %.0f%s",
					name, budget, harness.SetupUnit)
				continue
			}
			took, ok := result.Extra[harness.SetupUnit]
			if !ok {
				t.Errorf("%s: the cell reported %v and not %s, which is the figure the runner compares with what the registration charged",
					name, result.Extra, harness.SetupUnit)
				continue
			}
			if took > budget {
				t.Errorf("%s: the preparation took %.1f%s against a budget of %.0f",
					name, took, harness.SetupUnit, budget)
			}
			t.Logf("%s at %d bytes: %.2f%s to prepare, %d ns and %d allocations per operation",
				name, sizeLarge, took, harness.SetupUnit, result.NsPerOp(), result.AllocsPerOp())
		}
	}
}
