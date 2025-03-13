package harness

import (
	"fmt"
	"testing"
	"time"
)

// Budget limits are policy, not retained measurements. Explicit execution
// models keep repeated preparation distinct from timed operations.

// CellBudget limits a complete cell execution, including preparation and teardown.
// The limit is policy, not a measured runtime.
const CellBudget = 3 * time.Second

// BenchTime leaves room inside CellBudget for setup, calibration and cleanup.
const BenchTime = 200 * time.Millisecond

// LoopBudget reserves headroom for calibration overshoot and a slow final iteration.
const LoopBudget = 500 * time.Millisecond

// RampRuns bounds repeated b.N invocations during calibration.
// Preparation outside the timed loop still costs wall-clock time on each invocation.
const RampRuns = 6

// CellMargin reserves time for correctness checks and teardown after the timed work.
const CellMargin = 100 * time.Millisecond

// SetupBudget divides preparation time across RampRuns invocations so repeated
// setup cannot spend the full execution budget on every calibration step.
const SetupBudget = (CellBudget - LoopBudget - CellMargin) / RampRuns

// SetupsBudget divides the preparation allowance by the stated invocation count.
// Clamping the count to one prevents a missing count from granting an unbounded allowance.
func SetupsBudget(setups int) time.Duration {
	return (CellBudget - LoopBudget - CellMargin) / time.Duration(max(setups, 1))
}

// Count supplies repeated samples while keeping the aggregate policy budget bounded.
const Count = 3

// SetupAllowance is a projection allowance for ordinary preparation, not a measurement.
// The setup guard enforces a separate hard limit.
const SetupAllowance = 200 * time.Millisecond

// PopulationAllowance reserves more projection time for expensive population work.
// It is a policy allowance and does not establish the cost of any engine.
const PopulationAllowance = 500 * time.Millisecond

// Execution keeps setup invocations, timed work and explicit waits separate.
// A caller must state repeated preparation rather than hiding it in a single loop estimate.
type Execution struct {
	// Setups counts preparation invocations per execution.
	Setups int
	// Setup is the allowance charged per preparation invocation.
	Setup time.Duration
	// Loop is the target duration of timed work.
	Loop time.Duration
	// Wait charges explicit untimed waiting to the execution.
	Wait time.Duration
}

// Guarded models the preparation invocations used by ordinary benchmark cells.
// Go 1.24's b.Loop calibrates inside one benchmark invocation, so its setup is charged once.
func Guarded(benchTime time.Duration) Execution {
	return Execution{Setups: 1, Setup: SetupAllowance, Loop: benchTime}
}

// Cost includes every stated setup and wait so untimed work is not free in the projection.
func (e Execution) Cost() time.Duration {
	return time.Duration(max(e.Setups, 1))*e.Setup + e.Loop + e.Wait
}

// OverCellBudget rejects a model that cannot fit the complete cell policy limit.
func (e Execution) OverCellBudget() bool { return e.Cost() > CellBudget }

// SuiteBudget bounds a group of cells without granting each one an independent long run.
const SuiteBudget = 15 * time.Minute

// TotalBudget bounds the sum of admitted suites so adding a suite has an explicit cost.
const TotalBudget = 40 * time.Minute

// SuiteTimeout provides execution headroom beyond the admission estimate while remaining bounded.
const SuiteTimeout = 2 * SuiteBudget

// SetupUnit keeps preparation cost visible beside the timed metrics.
const SetupUnit = "setup-ms"

// MaxProcs bounds parallel benchmark work rather than allowing it to consume the whole host.
const MaxProcs = 16

// Projected uses the default invocation model; workloads with different setup or wait costs
// must use ProjectedAt with an explicit Execution.
func Projected(cells, count int, benchTime time.Duration) time.Duration {
	return ProjectedAt(cells, count, Guarded(benchTime))
}

// ProjectedAt shares the cost arithmetic between callers so they cannot budget the same cell differently.
func ProjectedAt(cells, count int, e Execution) time.Duration {
	return time.Duration(cells*count) * e.Cost()
}

// Setup guards preparation that can repeat during b.N calibration.
// Resetting the timer keeps that preparation outside the operation being measured.
func Setup(b *testing.B, prepare func()) {
	b.Helper()
	setup(b, b.Name(), prepare, SetupBudget)
}

// SetupOnce guards preparation for a caller that performs it once per execution.
// It must not be used when calibration repeats the preparation.
// A b.Loop benchmark prepares once before entering its loop.
func SetupOnce(b *testing.B, prepare func()) {
	b.Helper()
	setup(b, b.Name(), prepare, SetupsBudget(1))
}

// SetupNamed preserves a useful cell identity when testing.Benchmark supplies no name.
func SetupNamed(b *testing.B, cell string, prepare func()) {
	b.Helper()
	setup(b, guardName(b, cell), prepare, SetupBudget)
}

// SetupOnceNamed combines the single-preparation allowance with an explicit diagnostic name.
func SetupOnceNamed(b *testing.B, cell string, prepare func()) {
	b.Helper()
	setup(b, guardName(b, cell), prepare, SetupsBudget(1))
}

// guardName prefers the framework identity while retaining a fallback for unnamed executions.
func guardName(b *testing.B, cell string) string {
	if name := b.Name(); name != "" {
		return name
	}
	return cell
}

// setup keeps budget refusal and metric recording on the same timed preparation interval.
func setup(b *testing.B, cell string, prepare func(), budget time.Duration) {
	b.Helper()
	start := time.Now()
	prepare()
	took := time.Since(start)
	if took > budget {
		b.Fatal(setupOverBudget(cell, took, budget))
	}
	b.Cleanup(func() {
		b.ReportMetric(float64(took)/float64(time.Millisecond), SetupUnit)
	})
	b.ResetTimer()
}

// setupOverBudget includes the cell and policy limits so the refusal is actionable.
func setupOverBudget(cell string, took, budget time.Duration) string {
	return fmt.Sprintf("the setup of %s took %v, over the %v this cell's setup may take; "+
		"populate fewer keys or populate them faster, because the %v cell budget holds every setup one "+
		"execution runs, the timed loop and the %v margin the verification and the teardown need, and "+
		"the ramp runs the setup of a b.N cell up to %d times",
		cell, took.Round(time.Millisecond), budget, CellBudget, CellMargin, RampRuns)
}
