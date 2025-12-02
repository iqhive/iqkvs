package redis

import (
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// benchmarkCells runs the benchmarks this pattern names and returns the cells
// they reported.
//
// It re-executes this test binary rather than compiling anything, so what runs
// is the benchmark that ships and not a copy of its loop. One iteration per
// cell is enough: the question is which cells exist, and a cell that runs at
// all has been driven end to end, harness and store and generator included.
func benchmarkCells(t *testing.T, pattern string) []string {
	t.Helper()
	run := exec.CommandContext(t.Context(), os.Args[0],
		"-test.run=^$", "-test.bench="+pattern, "-test.benchtime=1x", "-test.timeout=10m")
	out, err := run.CombinedOutput()
	if err != nil {
		t.Fatalf("running %s in this binary: %v\n%s", pattern, err, out)
	}

	var cells []string
	for line := range strings.SplitSeq(string(out), "\n") {
		if !strings.HasPrefix(line, "Benchmark") {
			continue
		}
		name, _, _ := strings.Cut(line, " ")
		name, _, _ = strings.Cut(name, "\t")
		// The trailing -N is the number of processors the cell ran with, which
		// the name carries and a cell is not identified by.
		if at := strings.LastIndex(name, "-"); at > 0 {
			if _, err := strconv.Atoi(name[at+1:]); err == nil {
				name = name[:at]
			}
		}
		cells = append(cells, name)
	}
	if len(cells) == 0 {
		t.Fatalf("%s reported no cells at all, so this check decides nothing:\n%s", pattern, out)
	}
	return cells
}

// ranCell reports whether the run printed this cell.
func ranCell(cells []string, cell string) bool {
	return slices.Contains(cells, cell)
}
