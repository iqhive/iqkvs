package summary_test

import (
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/summary"
)

// chatty is a parser fixture for verbose benchmark output. Its numeric
// fields test parsing and do not substantiate performance claims.
const chatty = `goos: linux
goarch: amd64
pkg: skipprobe
cpu: Example processor
BenchmarkOuter
BenchmarkOuter/kind=ok
BenchmarkOuter/kind=ok-16         	      10	        42.00 ns/op
BenchmarkOuter/kind=broken
    b_test.go:12: the two arms are not comparable: the raw arm waited 50 times and the adapter arm 100
--- FAIL: BenchmarkOuter/kind=broken
BenchmarkOuter/kind=skipped
    b_test.go:15: the native strategy is untested on this server
        and the probe did not find the modifier it needs
--- SKIP: BenchmarkOuter/kind=skipped
--- FAIL: BenchmarkOuter
FAIL
`

// quiet is the same run without -v, which is what the runner used to ask for.
const quiet = `goos: linux
goarch: amd64
pkg: skipprobe
cpu: Example processor
BenchmarkOuter/kind=ok-16         	      10	        42.00 ns/op
FAIL
`

// TestASkippedCellIsReadBackFromTheChattyOutput is the finding this parser
// exists for: a campaign of thirty-five raw files in which the string SKIP did
// not appear once, while four suites were short of the cells their projections
// declared.
func TestASkippedCellIsReadBackFromTheChattyOutput(t *testing.T) {
	out, err := summary.ParseOutcomes(strings.NewReader(chatty))
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 {
		t.Fatalf("read %d outcome(s) from a run with one skip and one failure: %+v", len(out), out)
	}

	broken, skipped := out[0], out[1]
	if broken.ID != "BenchmarkOuter/kind=broken" || broken.Kind != summary.Failed {
		t.Errorf("the failed cell reads as %+v", broken)
	}
	if !strings.Contains(broken.Reason, "not comparable") {
		t.Errorf("the failed cell's reason is %q, and the message it printed is what a reader needs", broken.Reason)
	}
	if strings.Contains(broken.Reason, "b_test.go") {
		t.Errorf("the reason repeats the file and line the toolchain prefixes: %q", broken.Reason)
	}
	if skipped.ID != "BenchmarkOuter/kind=skipped" || skipped.Kind != summary.Skipped {
		t.Errorf("the skipped cell reads as %+v", skipped)
	}
	for _, want := range []string{"untested on this server", "did not find the modifier"} {
		if !strings.Contains(skipped.Reason, want) {
			t.Errorf("the reason is %q and the cell printed %q on a line of its own", skipped.Reason, want)
		}
	}

	// The parent is not a cell. Counting it would make the number of cells a
	// suite accounts for depend on how deeply it nests its names.
	for _, o := range out {
		if o.ID == "BenchmarkOuter" {
			t.Error("the parent benchmark is reported as a cell of its own")
		}
	}
}

// TestTheIdentifiersMatchTheOnesTheCellsCarry is what makes the two counts
// comparable at all: a cell that ran and a cell that skipped have to be
// written the same way or the reconciliation would report every run as short.
func TestTheIdentifiersMatchTheOnesTheCellsCarry(t *testing.T) {
	cells, err := summary.Parse(strings.NewReader(chatty))
	if err != nil {
		t.Fatal(err)
	}
	if len(cells) != 1 {
		t.Fatalf("the run measured one cell and %d parsed", len(cells))
	}
	if cells[0].ID != "BenchmarkOuter/kind=ok" {
		t.Fatalf("the measured cell is %q", cells[0].ID)
	}

	out, err := summary.ParseOutcomes(strings.NewReader(chatty))
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range out {
		if strings.HasSuffix(o.ID, "-16") {
			t.Errorf("%q carries the processor count and no measured cell does", o.ID)
		}
	}
}

// TestWithoutTheChattyFlagThereIsNothingToRead is the other half of the
// finding, and the reason the runner passes -v.
//
// The same run without it prints the measured cell and nothing whatever about
// the two that did not produce one, so no parser here or anywhere else could
// have recovered them.
func TestWithoutTheChattyFlagThereIsNothingToRead(t *testing.T) {
	out, err := summary.ParseOutcomes(strings.NewReader(quiet))
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 0 {
		t.Fatalf("output without -v yielded %+v, which the toolchain does not print", out)
	}
}

// quietFailure is a parser fixture for failure output without -v.
// The source artifact is not retained; these values are not campaign evidence.
const quietFailure = `BenchmarkExample/driver=example/op=hit/arm=raw-16   13212	 17000 ns/op
--- FAIL: BenchmarkExample/driver=example/op=hit/arm=adapter
    remote.go:972: the two arms are not comparable: the raw arm put 1426359 bytes on the wire over 13212 operations and the adapter arm 107 over 1
--- FAIL: BenchmarkExample/driver=example/op=hit
FAIL
`

// Quiet output prints the marker before its message; reading only above
// the marker would discard the reason for the failure.
func TestAMessagePrintedAfterTheMarkerBelongsToTheCellAboveIt(t *testing.T) {
	out, err := summary.ParseOutcomes(strings.NewReader(quietFailure))
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Fatalf("read %d outcome(s): %+v", len(out), out)
	}
	if out[0].ID != "BenchmarkExample/driver=example/op=hit/arm=adapter" {
		t.Errorf("the failure is recorded against %q", out[0].ID)
	}
	if !strings.Contains(out[0].Reason, "not comparable") {
		t.Errorf("the reason the cell gave is not recorded: %q", out[0].Reason)
	}
	if strings.Contains(out[0].Reason, "remote.go") {
		t.Errorf("the reason carries the file and line the toolchain prefixed: %q", out[0].Reason)
	}
}

// TestALongRefusalIsCutRatherThanCarriedWhole keeps the manifest readable.
//
// A refusal that quotes a server's command documentation belongs in the raw
// output, where the whole of it is, and a manifest entry that carried it would
// bury the run record it is part of.
func TestALongRefusalIsCutRatherThanCarriedWhole(t *testing.T) {
	long := strings.Repeat("the server does not have this command. ", 40)
	out, err := summary.ParseOutcomes(strings.NewReader(
		"BenchmarkX/kind=a\n    x_test.go:1: " + long + "\n--- SKIP: BenchmarkX/kind=a\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Fatalf("read %d outcomes", len(out))
	}
	if n := len([]rune(out[0].Reason)); n > 600 {
		t.Errorf("the reason is %d runes long", n)
	}
	if !strings.HasSuffix(out[0].Reason, "...") {
		t.Errorf("a reason that was cut does not say so: %q", out[0].Reason)
	}
}

// shapeMisses supplies parser test inputs, not retained benchmark evidence.
const shapeMisses = `BenchmarkMisses/engine=a/dist=uniform
BenchmarkMisses/engine=a/dist=uniform-16      	 1128494	       206.1 ns/op
BenchmarkMisses/engine=a/dist=uniform/hit=50
BenchmarkMisses/engine=a/dist=uniform/hit=50-16	 1212522	       194.3 ns/op
BenchmarkMisses/engine=b/dist=uniform
    cells_test.go:445: b cannot be populated with 100000 keys in a time worth spending
--- SKIP: BenchmarkMisses/engine=b/dist=uniform
BenchmarkMisses/engine=b/dist=uniform/hit=50
    cells_test.go:445: b cannot be populated with 100000 keys in a time worth spending
--- SKIP: BenchmarkMisses/engine=b/dist=uniform/hit=50
BenchmarkMisses/engine=b/dist=uniform/hit=0
    cells_test.go:445: b cannot be populated with 100000 keys in a time worth spending
--- SKIP: BenchmarkMisses/engine=b/dist=uniform/hit=0
PASS
`

// TestACellNamedByAPrefixOfOthersIsACell holds the parser to telling a parent
// from a cell whose name other cells' names extend. A parent is reported after
// its children, which the chatty fixture's closing FAIL is; the shape suite's
// full-hit miss cell skips before its siblings are named, and it is a cell.
// Counted as a parent, it left the shape suite one cell short of its
// registration and failed the run.
func TestACellNamedByAPrefixOfOthersIsACell(t *testing.T) {
	out, err := summary.ParseOutcomes(strings.NewReader(shapeMisses))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"BenchmarkMisses/engine=b/dist=uniform",
		"BenchmarkMisses/engine=b/dist=uniform/hit=0",
		"BenchmarkMisses/engine=b/dist=uniform/hit=50",
	}
	if len(out) != len(want) {
		t.Fatalf("read %d outcome(s) from three skipped cells: %+v", len(out), out)
	}
	for i, o := range out {
		if o.ID != want[i] || o.Kind != summary.Skipped || !strings.Contains(o.Reason, "cannot be populated") {
			t.Errorf("outcome %d reads as %+v, want %s skipped with its reason", i, o, want[i])
		}
	}
}
