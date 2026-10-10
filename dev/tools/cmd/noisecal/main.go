// Command noisecal measures how noisy a machine is, and derives the regression
// gate from the measurement.
//
// criterion 16 asked what percentage change should fail a pull request.
// Proposals ranged from three to ten percent, and any fixed number is wrong on
// some machine: too tight on a noisy shared runner and every change fails, too
// loose on a quiet one and real regressions pass unnoticed.
//
// So the number is measured rather than chosen. The sentinel suite is run
// against itself, interleaved, many times. Since both sides are identical code,
// every difference observed is noise. The gate is then twice the 95th
// percentile of that noise, floored at three percent.
//
// Usage:
//
//	go run ./dev/tools/cmd/noisecal -machine refbox-amd64 -runs 30
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// benchLine matches a Go benchmark result line.
var benchLine = regexp.MustCompile(`^(Benchmark\S*?)(?:-\d+)?\s+\d+\s+([0-9.]+)\s+ns/op`)

type gates struct {
	Schema  int    `json:"schema"`
	Machine string `json:"machine"`
	Date    string `json:"date"`
	Runs    int    `json:"runs"`
	Note    string `json:"note"`

	// UsableForGating is false when the derived gates are so wide that they
	// would let real regressions through. A machine can be too noisy to gate
	// on, and saying so is more useful than publishing a threshold nobody
	// should trust.
	UsableForGating bool   `json:"usable_for_gating"`
	Assessment      string `json:"assessment"`

	P95NoisePct map[string]float64 `json:"p95_noise_pct"`
	GatePct     map[string]float64 `json:"gate_pct"`
	Fixed       map[string]float64 `json:"fixed_gate_pct"`
	Allocations string             `json:"allocations"`
}

// usableGatePct is the widest gate that still catches a regression worth
// catching. A change smaller than this is not worth blocking a pull request
// over; a gate wider than this would let a real slowdown through unnoticed.
const usableGatePct = 10

const note = "Measured by running the sentinel suite against itself, interleaved. " +
	"Both sides are identical code, so every difference observed is noise. " +
	"Per-benchmark gates are twice the observed 95th percentile of that noise, floored at 3 percent (criterion 16, the benchmark policy). " +
	"Recalibrate when the machine changes, and at least every 90 days."

func main() {
	var (
		machineName string
		runs        int
		benchtime   string
		pkg         string
		out         string
	)
	flag.StringVar(&machineName, "machine", "", "machine name, matching a profile in dev/bench/machines (required)")
	flag.IntVar(&runs, "runs", 30, "interleaved A/A pairs to run")
	flag.StringVar(&benchtime, "benchtime", "200ms", "duration per benchmark")
	flag.StringVar(&pkg, "pkg", "./bench/sentinel/", "package holding the sentinel suite")
	flag.StringVar(&out, "out", "", "output file (default dev/bench/gates/<machine>.json)")
	flag.Parse()

	if machineName == "" {
		fmt.Fprintln(os.Stderr, "noisecal: -machine is required")
		os.Exit(2)
	}
	if out == "" {
		out = filepath.Join("dev", "bench", "gates", machineName+".json")
	}

	fmt.Printf("noisecal: %d interleaved pairs at %s per benchmark\n", runs, benchtime)
	deltas := map[string][]float64{}
	for i := range runs {
		a, err := measure(pkg, benchtime)
		if err != nil {
			fatal(err)
		}
		b, err := measure(pkg, benchtime)
		if err != nil {
			fatal(err)
		}
		for name, av := range a {
			bv, ok := b[name]
			if !ok || av == 0 {
				continue
			}
			deltas[name] = append(deltas[name], math.Abs(bv-av)/av*100)
		}
		fmt.Printf("\r  pair %d/%d", i+1, runs)
	}
	fmt.Println()

	if len(deltas) == 0 {
		fatal(fmt.Errorf("no benchmark results were parsed from %s", pkg))
	}

	g := gates{
		Schema:      1,
		Machine:     machineName,
		Date:        time.Now().UTC().Format("2006-01-02"),
		Runs:        runs,
		Note:        note,
		P95NoisePct: map[string]float64{},
		GatePct:     map[string]float64{},
		Fixed: map[string]float64{
			"critical_cell": 7,
			"tail_latency":  10,
			"live_memory":   5,
		},
		Allocations: "absolute: any new allocation, or any increase in bytes per operation on a " +
			"path designated zero-allocation, blocks unconditionally, with no noise threshold",
	}

	names := make([]string, 0, len(deltas))
	for name := range deltas {
		names = append(names, name)
	}
	sort.Strings(names)

	fmt.Println()
	fmt.Printf("  %-32s %10s %10s\n", "benchmark", "p95 noise", "gate")
	for _, name := range names {
		p95 := percentile(deltas[name], 95)
		gate := math.Max(2*p95, 3)
		g.P95NoisePct[name] = round(p95)
		g.GatePct[name] = round(gate)
		fmt.Printf("  %-32s %9.2f%% %9.2f%%\n", name, p95, gate)
	}

	g.UsableForGating, g.Assessment = assess(g.GatePct)
	fmt.Println()
	fmt.Println("  " + g.Assessment)

	b, err := json.MarshalIndent(g, "", "  ")
	if err != nil {
		fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		fatal(err)
	}
	if err := os.WriteFile(out, append(b, '\n'), 0o644); err != nil {
		fatal(err)
	}
	fmt.Printf("\nnoisecal: wrote %s\n", out)
}

// measure runs the sentinel suite once and returns nanoseconds per operation
// per benchmark.
func measure(pkg, benchtime string) (map[string]float64, error) {
	cmd := exec.Command("go", "test", "-run", "^$", "-bench", ".",
		"-benchtime", benchtime, "-count", "1", pkg)
	cmd.Dir = "dev"
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("running the sentinel suite: %w: %s", err, out)
	}

	results := map[string]float64{}
	for line := range strings.SplitSeq(string(out), "\n") {
		m := benchLine.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		v, perr := strconv.ParseFloat(m[2], 64)
		if perr != nil {
			continue
		}
		results[m[1]] = v
	}
	return results, nil
}

// percentile returns the pth percentile using nearest-rank, which needs no
// interpolation choices and is stable for the small samples used here.
func percentile(values []float64, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	s := append([]float64(nil), values...)
	sort.Float64s(s)
	rank := min(max(int(math.Ceil(p/100*float64(len(s)))), 1), len(s))
	return s[rank-1]
}

// assess decides whether gates this wide are worth having.
func assess(gate map[string]float64) (bool, string) {
	worst, worstName := 0.0, ""
	for name, v := range gate {
		if v > worst {
			worst, worstName = v, name
		}
	}
	if worst <= usableGatePct {
		return true, fmt.Sprintf(
			"Usable for regression gating: the widest gate is %.1f%% (%s), which still catches a regression worth catching.",
			worst, worstName)
	}
	return false, fmt.Sprintf(
		"NOT usable for regression gating: the widest gate is %.1f%% (%s), well above the %d%% "+
			"at which a gate stops catching regressions worth catching. This machine is too noisy to "+
			"decide whether a change is a regression. Use it to find gross problems and to compare "+
			"alternatives within a single interleaved run, and treat any smaller difference as unmeasured.",
		worst, worstName, usableGatePct)
}

func round(v float64) float64 {
	return math.Round(v*100) / 100
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "noisecal:", err)
	os.Exit(1)
}
