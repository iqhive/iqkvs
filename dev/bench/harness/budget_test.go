package harness

import (
	"strings"
	"testing"
	"time"
)

// TestBudgetHoldsTogether checks the arithmetic the budget's own comments rest
// on. Each number is explained in terms of the others, so a change to one of
// them that is not also a change to the reasoning beside it should fail here
// rather than be discovered by a cell that runs past three seconds.
func TestBudgetHoldsTogether(t *testing.T) {
	if got := RampRuns*SetupBudget + LoopBudget; got > CellBudget {
		t.Errorf("%d setups of %v and a loop of %v come to %v, which does not fit the %v cell budget",
			RampRuns, SetupBudget, LoopBudget, got, CellBudget)
	}
	if LoopBudget < 2*BenchTime {
		t.Errorf("the loop budget %v is under twice the bench time %v, and the loop overshoots by more than that",
			LoopBudget, BenchTime)
	}
	if SetupAllowance > SetupBudget {
		t.Errorf("the projection charges %v for a setup the guard caps at %v", SetupAllowance, SetupBudget)
	}
	if Count < 3 {
		t.Errorf("a count of %d gives benchstat no spread to report", Count)
	}
	if SuiteBudget > TotalBudget {
		t.Errorf("one suite may take %v and the whole campaign only %v", SuiteBudget, TotalBudget)
	}
	if TotalBudget >= time.Hour {
		t.Errorf("the total budget is %v, which is not well under an hour", TotalBudget)
	}
	if SuiteTimeout <= SuiteBudget {
		t.Errorf("the timeout %v would kill a suite that is within its %v budget", SuiteTimeout, SuiteBudget)
	}
	if per := Projected(1, 1, BenchTime); per > CellBudget {
		t.Errorf("one execution projects to %v, over the %v cell budget", per, CellBudget)
	}
}

// TestProjectedChargesEveryExecution pins the projection to the arithmetic the
// registry and the runner both rely on: every cell, count times, the bench
// time plus the allowance, and nothing for a suite with no cells.
func TestProjectedChargesEveryExecution(t *testing.T) {
	const cells = 10
	want := time.Duration(cells*Count) * (BenchTime + SetupAllowance)
	if got := Projected(cells, Count, BenchTime); got != want {
		t.Errorf("Projected(%d, %d, %v) = %v, want %v", cells, Count, BenchTime, got, want)
	}
	if got := Projected(0, Count, BenchTime); got != 0 {
		t.Errorf("a suite of no cells projects to %v", got)
	}
	// A suite registered at a shorter loop is charged for the shorter loop,
	// because the allowance is per execution and the loop is the suite's own.
	if long, short := Projected(cells, Count, BenchTime), Projected(cells, Count, BenchTime/2); short >= long {
		t.Errorf("halving the bench time projected %v against %v", short, long)
	}
}

// TestSetupReportsWhatItCost runs a cell through the guard and checks that the
// result carries the setup's cost. The cell has no loop, so the b.N ramp calls
// it several times, which is exactly the shape the report has to survive: the
// metric must come from the last call and not be wiped by the reset before it.
func TestSetupReportsWhatItCost(t *testing.T) {
	const slept = 2 * time.Millisecond
	calls := 0
	r := testing.Benchmark(func(b *testing.B) {
		Setup(b, func() {
			calls++
			time.Sleep(slept)
		})
	})
	if r.N == 0 {
		t.Fatal("the cell failed under a setup well inside the budget")
	}
	if calls == 0 {
		t.Fatal("the setup never ran")
	}
	ms, ok := r.Extra[SetupUnit]
	if !ok {
		t.Fatalf("the result carries no %s metric; it has %v", SetupUnit, r.Extra)
	}
	if ms < float64(slept)/float64(time.Millisecond) {
		t.Errorf("the guard reported %v ms for a setup that slept %v", ms, slept)
	}
}

// TestSetupIsOutsideTheTimedRegion checks that the guard resets the timer, so
// that a cell which loops with RunParallel rather than b.Loop does not have its
// setup inside the measurement.
func TestSetupIsOutsideTheTimedRegion(t *testing.T) {
	const slept = 5 * time.Millisecond
	var elapsed time.Duration
	r := testing.Benchmark(func(b *testing.B) {
		Setup(b, func() { time.Sleep(slept) })
		elapsed = b.Elapsed()
	})
	if r.N == 0 {
		t.Fatal("the cell failed under a setup well inside the budget")
	}
	if elapsed >= slept {
		t.Errorf("the timer held %v after a setup that slept %v, so the setup was inside the timed region", elapsed, slept)
	}
}

// TestSetupFailsASlowSetup drives the failure path with a budget of one
// millisecond, so that the test does not have to sleep for the real one to
// prove the guard fails at all.
func TestSetupFailsASlowSetup(t *testing.T) {
	r := testing.Benchmark(func(b *testing.B) {
		setup(b, b.Name(), func() { time.Sleep(5 * time.Millisecond) }, time.Millisecond)
	})
	if r.N != 0 {
		t.Fatalf("a setup five times over its budget passed with %+v", r)
	}
}

// TestTheGuardNamesACellTheFrameworkDidNot holds the name a guard's failure
// gives a cell that a test runs through testing.Benchmark.
//
// The framework names no such benchmark, so a guard that named the cell by the
// benchmark's name named nothing, and the failure read "the setup of  took":
// the tests that drive a cell against a slow server of their own are where it
// was read. The name the cell gives is what is left to name it by.
func TestTheGuardNamesACellTheFrameworkDidNot(t *testing.T) {
	const cell = "strategy=envelope/contention=0pc"
	var framework, named string
	testing.Benchmark(func(b *testing.B) {
		framework, named = b.Name(), guardName(b, cell)
	})
	if framework != "" {
		t.Skipf("the framework named a benchmark run through testing.Benchmark %q, so there is no unnamed cell to name", framework)
	}
	if named != cell {
		t.Errorf("the guard names a cell the framework did not name %q, and the cell said it was %q", named, cell)
	}
}

// TestSetupFailureNamesTheCellTheTimeAndTheBudget holds the message to what a
// person reading one line of a failed run needs: which cell, how long, and
// against what, because a bare "setup too slow" would send them to the source
// to find out which of six hundred cells it meant.
func TestSetupFailureNamesTheCellTheTimeAndTheBudget(t *testing.T) {
	const cell = "BenchmarkReadMostly/engine=readmostly/ratio=1e6:1"
	msg := setupOverBudget(cell, 1234*time.Millisecond, SetupBudget)
	for _, want := range []string{cell, "1.234s", SetupBudget.String(), CellBudget.String()} {
		if !strings.Contains(msg, want) {
			t.Errorf("the failure %q does not say %q", msg, want)
		}
	}
}
