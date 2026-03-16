package redis

import (
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// BenchmarkRedisCAS is B-RD-03, the suite criterion 34 is decided from.
//
// Its criterion is not throughput first. The design asks for the fewest
// round trips among the strategies that pass conformance everywhere, in that
// order, so the cells report round trips, storage overhead and script cache
// behaviour beside the time, and a candidate that is quick and does not pass
// conformance is not a candidate at all.
//
// The two contention levels are the ones the plan names. At nought per cent
// every operation reads and writes a key of its own, which is what a
// compare-and-swap costs when it always succeeds. At fifty per cent half of
// them contend for one key, which is what it costs when it sometimes does not:
// a candidate that retries, or that holds a connection while it does, pays here
// and not in the other cell.
//
// What this run cannot decide is written into the record beside it rather than
// left out: there is no backend here, so these cells run against an in-process
// Redis, which is a real client speaking the real protocol to something that is
// not a deployment. The three pinned servers, Valkey 9 and the cluster are what
// the criterion names, and each of them is recorded as untested.
func BenchmarkRedisCAS(b *testing.B) {
	for _, subject := range casSubjects() {
		for _, contended := range []int{0, 50} {
			b.Run(subject.name()+"/contention="+strconv.Itoa(contended), func(b *testing.B) {
				benchmarkCAS(b, subject, contended)
			})
		}
	}
}

// benchmarkCAS runs one cell.
//
// The work is the contention generator's own read-modify-write, so the cells
// measure the candidates rather than measuring five loops somebody wrote to
// exercise them.
// casBenchWorkers is how many goroutines one cell runs.
//
// It is a constant rather than the machine's processor count for two reasons
// this repository has already paid for. A cell whose concurrency followed the
// machine could not be compared with the same cell on another machine, and a
// suite that took every core on a shared machine is one nobody can run while
// anything else is happening.
const casBenchWorkers = 2

func benchmarkCAS(b *testing.B, subject casSubject, contended int) {
	h := newHarness(b, configAnswers, defaultSettings())
	subject.drive(b, h)
	if owed := subject.owed(); owed != "" {
		// A cell whose server was a double is a cell about this driver rather
		// than about a deployment, and the figure is reported with that beside
		// it rather than in a table nobody reads back to.
		b.Log("measured against a double: " + owed)
	}
	store := subject.openCAS(b, h)
	ctx := b.Context()
	generator := contention{store: store, key: "hot", attemptBound: 1 << 30}

	if err := store.Set(ctx, generator.key, []byte("0")); err != nil {
		b.Fatalf("seeding the contended key: %v", err)
	}

	var applied, refused atomic.Int64
	before := store.Metrics()
	b.ResetTimer()

	var wg sync.WaitGroup
	for worker := range casBenchWorkers {
		wg.Go(func() {
			private := "private-" + strconv.Itoa(worker)
			if err := store.Set(ctx, private, []byte("0")); err != nil {
				b.Error(err)
				return
			}
			for at, done := worker, 0; at < b.N; at, done = at+casBenchWorkers, done+1 {
				// The share is counted per worker rather than over the whole
				// run, because a run whose workers alternated in step would
				// have one of them on the contended key for ever and the other
				// never on it, which is no contention at all.
				key := private
				if contended > 0 && done%(100/contended) == 0 {
					key = generator.key
				}
				swapped, _, err := generator.increment(ctx, key)
				if err != nil {
					b.Error(err)
					return
				}
				switch {
				case swapped:
					applied.Add(1)
				default:
					refused.Add(1)
				}
			}
		})
	}
	wg.Wait()
	b.StopTimer()

	after := store.Metrics()
	operations := float64(b.N)
	if operations == 0 {
		return
	}
	if contended > 0 && refused.Load() == 0 && b.N > 64 {
		// A contended cell in which nothing was ever refused measured a
		// strategy that was never contended, which is the cell that looks like
		// a result and is not one.
		b.Errorf("no attempt was refused in %d operations at %d per cent contention", b.N, contended)
	}
	b.ReportMetric(float64(after.RoundTrips-before.RoundTrips)/operations, "rt/op")
	b.ReportMetric(float64(after.Retries-before.Retries)/operations, "retries/op")
	b.ReportMetric(float64(after.ScriptReloads-before.ScriptReloads)/operations, "reloads/op")
	b.ReportMetric(overheadPerValue(before, after), "overhead-B/value")
	b.ReportMetric(float64(after.Writes-before.Writes)/operations, "writes/op")
	b.ReportMetric(float64(refused.Load())/operations, "refused/op")
}

// casFlushEvery is how many operations a cell of the script-cache dimension
// performs between two flushes of the server's script cache.
//
// It is not every operation, because a cell that flushed before each call would
// be measuring the flush; and it is not once, because that is the cold start
// the other cells already amortise away. What it stands for is a server being
// restarted underneath a running process often enough to matter.
const casFlushEvery = 8

// BenchmarkRedisCASScriptCache is B-RD-03's script-cache dimension.
//
// Section 34 names script-cache failure handling as one of the things this
// comparison reports, and the cold start is not it: every candidate that caches
// a program reloads it once at the beginning, and a run long enough to time
// amortises that to nothing. What the criterion is about is what a candidate
// costs when the cache keeps going away, which is what a restart, a failover
// and an operator's SCRIPT FLUSH all look like from here.
//
// The candidates differ in kind rather than in degree, which is the point. The
// hash-cached programs pay a reload and a second round trip each time the cache
// is emptied; the function is not in that cache at all and pays nothing; the
// transaction and the native comparison have no program to lose. A row of
// zeroes here is a result rather than a cell that did not run.
func BenchmarkRedisCASScriptCache(b *testing.B) {
	for _, subject := range casSubjects() {
		b.Run(subject.name(), func(b *testing.B) {
			h := newHarness(b, configAnswers, defaultSettings())
			subject.drive(b, h)
			if owed := subject.owed(); owed != "" {
				b.Log("measured against a double: " + owed)
			}
			store := subject.openCAS(b, h)
			ctx := b.Context()
			generator := contention{store: store, key: "flushed", attemptBound: 1 << 30}
			if err := store.Set(ctx, generator.key, []byte("0")); err != nil {
				b.Fatalf("seeding the key: %v", err)
			}

			client := store.Client()
			before := store.Metrics()
			b.ResetTimer()
			for at := range b.N {
				if at%casFlushEvery == 0 {
					// The injection, on the store's own connection and outside
					// the strategy, so that the flush is not counted as one of
					// the round trips the candidate spent.
					if err := client.Do(ctx, client.B().ScriptFlush().Build()).Error(); err != nil {
						b.Fatalf("flushing the script cache: %v", err)
					}
				}
				if _, _, err := generator.increment(ctx, generator.key); err != nil {
					b.Fatalf("a swap after a flush failed rather than recovering: %v", err)
				}
			}
			b.StopTimer()

			after := store.Metrics()
			operations := float64(b.N)
			if operations == 0 {
				return
			}
			b.ReportMetric(float64(after.RoundTrips-before.RoundTrips)/operations, "rt/op")
			b.ReportMetric(float64(after.ScriptReloads-before.ScriptReloads)/operations, "reloads/op")
			b.ReportMetric(float64(after.Retries-before.Retries)/operations, "retries/op")
		})
	}
}

// overheadPerValue is the storage this strategy asked for beyond the bytes the
// caller wrote, per value written.
//
// It is the second term of criterion 34. The envelope pays it inside the
// value and the sidecar pays it in a second key, and a caller choosing between
// them is choosing between two ways of spending the same thing.
func overheadPerValue(before, after CASMetrics) float64 {
	writes := float64(after.Writes - before.Writes)
	if writes == 0 {
		return 0
	}
	return float64((after.StoredBytes-before.StoredBytes)-(after.ValueBytes-before.ValueBytes)) / writes
}

// TestTheBenchmarkDrivesEveryCandidate holds B-RD-03 to the fairness clause.
//
// The clause is that one suite drives all five candidates rather than five of
// them, and the only way to decide it is to run the suite and read what it
// printed. A check that walked the list the benchmark is built from would be
// comparing that list with itself: the candidates can be dropped in the loop
// that runs them, which is what happened to the check this replaced, and the
// table the decision is made from would then be missing two rows with
// everything in the tree still green.
//
// So the benchmarks are run, in this binary, one iteration per cell, and the
// cells they name are what this reads. Every candidate must appear at both
// contention levels of B-RD-03 and in its script-cache dimension, and every
// candidate driven against a double must still say what a real server would
// decide instead.
func TestTheBenchmarkDrivesEveryCandidate(t *testing.T) {
	for _, subject := range casSubjects() {
		if subject.needsDouble() && subject.owed() == "" {
			t.Errorf("%s is driven against a double and names no backend that would decide it", subject.name())
		}
		if !subject.needsDouble() && subject.owed() != "" {
			t.Errorf("%s needs no double and records something as owed to one", subject.name())
		}
	}

	contended := benchmarkCells(t, "^BenchmarkRedisCAS$")
	cached := benchmarkCells(t, "^BenchmarkRedisCASScriptCache$")
	for _, mode := range CASModes() {
		found := false
		for _, subject := range casSubjects() {
			if subject.mode != mode {
				continue
			}
			found = true
			for _, contention := range []int{0, 50} {
				cell := "BenchmarkRedisCAS/" + subject.name() + "/contention=" + strconv.Itoa(contention)
				if !ranCell(contended, cell) {
					t.Errorf("B-RD-03 printed no %s cell, so the comparison is missing a candidate: it ran %v", cell, contended)
				}
			}
			cell := "BenchmarkRedisCASScriptCache/" + subject.name()
			if !ranCell(cached, cell) {
				t.Errorf("the script-cache dimension printed no %s cell: it ran %v", cell, cached)
			}
		}
		if !found {
			t.Errorf("candidate %s is in neither the suite nor the record", mode)
		}
	}
}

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
