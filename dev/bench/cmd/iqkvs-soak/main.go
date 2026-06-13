// Command iqkvs-soak runs a store under sustained load for hours and asserts
// that its invariants still hold and that nothing grows without bound.
//
// Soak is where the failures that unit tests and short benchmarks miss show up:
// a sweeper that falls behind under continuous refresh, a superseded generation
// that stays pinned, a watcher ring that leaks, a file descriptor that is never
// closed. The check is not throughput but that live heap, resident memory,
// goroutine count and descriptor count are flat at the end, and that the
// workload's own invariants held throughout.
//
// A run samples the process at a fixed interval, after a collection, and
// compares the last quarter of the run with the second: the first quarter is
// warm-up, when caches and tables are still filling. It then stops the
// workload, lets it close everything it opened, and requires the goroutines
// and descriptors to be back where they were before it started. With -out it
// writes the whole record, samples included, as JSON; that file is what a soak
// record under dev/bench/results is.
//
// Nothing here is timed. The operation count is recorded so that a run that
// did nothing cannot pass for a quiet one, not as a throughput figure.
//
// Usage:
//
//	iqkvs-soak -duration 2h -workload memory-ttl-churn
//	iqkvs-soak -list
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

func main() {
	duration := flag.Duration("duration", time.Hour, "how long to run the workload")
	name := flag.String("workload", "", "the workload to run; -list names them")
	procs := flag.Int("procs", 4, "GOMAXPROCS for the run, at most 16")
	interval := flag.Duration("interval", 0, "how often to sample; zero takes a sixty-fourth of the duration, between a second and a minute")
	out := flag.String("out", "", "write the record, samples included, to this file as JSON")
	list := flag.Bool("list", false, "list the workloads and exit")
	flag.Parse()

	if *list {
		for _, w := range workloads() {
			fmt.Printf("%-20s %s\n", w.Name, w.About)
		}
		return
	}
	w, ok := findWorkload(*name)
	if !ok {
		fmt.Fprintf(os.Stderr, "iqkvs-soak: no workload named %q; -list names them\n", *name)
		os.Exit(2)
	}
	if *procs < 1 || *procs > 16 {
		fmt.Fprintln(os.Stderr, "iqkvs-soak: -procs is between 1 and 16, the repository's processor ceiling")
		os.Exit(2)
	}
	if *duration <= 0 {
		fmt.Fprintln(os.Stderr, "iqkvs-soak: -duration must be positive")
		os.Exit(2)
	}
	every := *interval
	if every <= 0 {
		every = min(max(*duration/64, time.Second), time.Minute)
	}

	os.Exit(run(w, *duration, every, *procs, *out))
}

// run soaks, reports and writes the record, and returns the exit code.
func run(w workload, d, every time.Duration, procs int, out string) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	rec := soak(ctx, w, d, every, procs)
	rec.print(os.Stdout)
	if out != "" {
		b, err := json.MarshalIndent(rec, "", "  ")
		if err == nil {
			err = os.WriteFile(out, append(b, '\n'), 0o644)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "iqkvs-soak:", err)
			return 1
		}
	}
	if rec.Outcome != "passed" {
		return 1
	}
	return 0
}

// Sample is the process, and the workload's gauge, at one moment.
type Sample struct {
	// Seconds is how far into the run the sample was taken.
	Seconds float64 `json:"seconds"`
	// HeapBytes is the live heap after a collection.
	HeapBytes uint64 `json:"heap_bytes"`
	// RSSBytes is resident memory as the kernel counts it, and zero where it
	// cannot be read.
	RSSBytes uint64 `json:"rss_bytes"`
	// Goroutines is the process's goroutine count.
	Goroutines int `json:"goroutines"`
	// FDs is the process's open descriptor count, and -1 where it cannot be
	// read.
	FDs int `json:"fds"`
	// Ops is how many operations the workload had completed.
	Ops uint64 `json:"ops"`
	// Gauge is the workload's own measure of how much it holds, which its
	// invariants bound; what it counts is in the record's GaugeMeans.
	Gauge int64 `json:"gauge"`
}

// Check is one assertion a run made, and what it found.
type Check struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail"`
}

// Record is a whole run.
type Record struct {
	Workload   string        `json:"workload"`
	About      string        `json:"about"`
	GaugeMeans string        `json:"gauge_means"`
	Requested  string        `json:"requested"`
	Elapsed    string        `json:"elapsed"`
	Interval   string        `json:"interval"`
	Procs      int           `json:"procs"`
	Go         string        `json:"go"`
	Platform   string        `json:"platform"`
	Commit     string        `json:"commit"`
	Started    string        `json:"started"`
	Ops        uint64        `json:"ops"`
	Outcome    string        `json:"outcome"`
	Checks     []Check       `json:"checks"`
	Baseline   Sample        `json:"baseline"`
	Final      Sample        `json:"final"`
	Samples    []Sample      `json:"samples"`
	start      time.Time     `json:"-"`
	requested  time.Duration `json:"-"`
}

// env is what a workload is given: the context that ends it, how many
// goroutines to drive it with, and where to count and complain.
type env struct {
	procs int
	ops   atomic.Uint64
	gauge atomic.Int64

	mu       sync.Mutex
	failures []string
}

// fail records a broken invariant. The run goes on, so that one failure does
// not hide the next, and the record carries every one.
func (e *env) fail(format string, args ...any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.failures) < 32 {
		e.failures = append(e.failures, fmt.Sprintf(format, args...))
	}
}

func (e *env) failed() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.failures)
}

// soak runs one workload and judges it.
func soak(ctx context.Context, w workload, d, every time.Duration, procs int) Record {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(procs))
	rec := Record{
		Workload:   w.Name,
		About:      w.About,
		GaugeMeans: w.Gauge,
		Requested:  d.String(),
		Interval:   every.String(),
		Procs:      procs,
		Go:         runtime.Version(),
		Platform:   runtime.GOOS + "/" + runtime.GOARCH,
		Commit:     commit(),
		requested:  d,
	}
	e := &env{procs: procs}
	rec.start = time.Now()
	rec.Started = rec.start.UTC().Format(time.RFC3339)
	rec.Baseline = rec.sample(e)

	runCtx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- w.Run(runCtx, e) }()

	tick := time.NewTicker(every)
	defer tick.Stop()
	var runErr error
loop:
	for {
		select {
		case <-tick.C:
			rec.Samples = append(rec.Samples, rec.sample(e))
		case runErr = <-done:
			break loop
		}
	}
	rec.Elapsed = time.Since(rec.start).Round(time.Second).String()
	rec.Ops = e.ops.Load()

	// The workload has returned and closed what it opened. Whatever it started
	// has to have stopped, and a stopping goroutine may take a moment to go,
	// so the final sample waits for the count to settle rather than taking the
	// first reading.
	rec.Final = rec.settle(e, rec.Baseline.Goroutines)
	rec.judge(e, runErr, ctx.Err() != nil)
	return rec
}

// sample reads the process after a collection.
func (r *Record) sample(e *env) Sample {
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return Sample{
		Seconds:    time.Since(r.start).Seconds(),
		HeapBytes:  ms.HeapAlloc,
		RSSBytes:   rss(),
		Goroutines: runtime.NumGoroutine(),
		FDs:        fds(),
		Ops:        e.ops.Load(),
		Gauge:      e.gauge.Load(),
	}
}

// settle samples until the goroutine count is back to want or ten seconds have
// passed, and returns the last sample.
func (r *Record) settle(e *env, want int) Sample {
	deadline := time.Now().Add(10 * time.Second)
	for {
		s := r.sample(e)
		if s.Goroutines <= want || time.Now().After(deadline) {
			return s
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// Growth allowances. A soak on a shared machine is not a measurement, and the
// runtime returns memory to the kernel when it likes, so the comparison is
// generous in both directions: what it exists to catch is growth that does not
// stop, which a run long enough to be called a soak turns into far more than
// these.
const (
	growthFraction = 0.25
	heapSlack      = 16 << 20
	rssSlack       = 64 << 20
	countSlack     = 4
)

// judge fills in the checks and the outcome.
func (r *Record) judge(e *env, runErr error, interrupted bool) {
	add := func(name string, ok bool, format string, args ...any) {
		r.Checks = append(r.Checks, Check{Name: name, Passed: ok, Detail: fmt.Sprintf(format, args...)})
	}

	add("ran to the end", !interrupted, "interrupted=%v after %s of %s", interrupted, r.Elapsed, r.Requested)
	add("the workload returned no error", runErr == nil, "%v", errText(runErr))
	failures := e.failed()
	add("the workload's invariants held", len(failures) == 0, "%s", joinOr(failures, "none broken"))
	add("operations were done", r.Ops > 0, "%d operations", r.Ops)

	n := len(r.Samples)
	switch {
	case n < 8:
		add("enough samples to compare", false, "%d samples; eight are the fewest that give a second and a last quarter", n)
	default:
		steady, late := r.Samples[n/4:n/2], r.Samples[3*n/4:]
		heapA, heapB := mean(steady, func(s Sample) float64 { return float64(s.HeapBytes) }), mean(late, func(s Sample) float64 { return float64(s.HeapBytes) })
		add("live heap flat", heapB <= heapA*(1+growthFraction)+heapSlack,
			"second quarter %s, last quarter %s", mib(heapA), mib(heapB))
		if r.Baseline.RSSBytes > 0 {
			rssA, rssB := mean(steady, func(s Sample) float64 { return float64(s.RSSBytes) }), mean(late, func(s Sample) float64 { return float64(s.RSSBytes) })
			add("resident memory flat", rssB <= rssA*(1+growthFraction)+rssSlack,
				"second quarter %s, last quarter %s", mib(rssA), mib(rssB))
		}
		gA, gB := peak(steady, func(s Sample) int { return s.Goroutines }), peak(late, func(s Sample) int { return s.Goroutines })
		add("goroutines flat", gB <= gA+countSlack, "second quarter at most %d, last quarter at most %d", gA, gB)
		if r.Baseline.FDs >= 0 {
			fA, fB := peak(steady, func(s Sample) int { return s.FDs }), peak(late, func(s Sample) int { return s.FDs })
			add("descriptors flat", fB <= fA+countSlack, "second quarter at most %d, last quarter at most %d", fA, fB)
		}
	}
	add("goroutines back to where they started", r.Final.Goroutines <= r.Baseline.Goroutines,
		"%d before, %d after", r.Baseline.Goroutines, r.Final.Goroutines)
	if r.Baseline.FDs >= 0 {
		add("descriptors back to where they started", r.Final.FDs <= r.Baseline.FDs,
			"%d before, %d after", r.Baseline.FDs, r.Final.FDs)
	}

	r.Outcome = "passed"
	for _, c := range r.Checks {
		if !c.Passed {
			r.Outcome = "failed"
		}
	}
}

// print writes the verdict a person reads.
func (r *Record) print(f *os.File) {
	fmt.Fprintf(f, "iqkvs-soak: %s for %s (asked %s), GOMAXPROCS %d, %d operations, %d samples: %s\n",
		r.Workload, r.Elapsed, r.Requested, r.Procs, r.Ops, len(r.Samples), r.Outcome)
	for _, c := range r.Checks {
		mark := "ok  "
		if !c.Passed {
			mark = "FAIL"
		}
		fmt.Fprintf(f, "  %s %s: %s\n", mark, c.Name, c.Detail)
	}
}

func mean(ss []Sample, f func(Sample) float64) float64 {
	var sum float64
	for _, s := range ss {
		sum += f(s)
	}
	return sum / float64(len(ss))
}

func peak(ss []Sample, f func(Sample) int) int {
	m := 0
	for _, s := range ss {
		m = max(m, f(s))
	}
	return m
}

func mib(b float64) string { return strconv.FormatFloat(b/(1<<20), 'f', 1, 64) + " MiB" }

func errText(err error) string {
	if err == nil {
		return "none"
	}
	return err.Error()
}

func joinOr(ss []string, none string) string {
	if len(ss) == 0 {
		return none
	}
	return strings.Join(ss, "; ")
}

// rss reads resident memory from /proc, and is zero where there is none.
func rss() uint64 {
	b, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0
	}
	f := strings.Fields(string(b))
	if len(f) < 2 {
		return 0
	}
	pages, err := strconv.ParseUint(f[1], 10, 64)
	if err != nil {
		return 0
	}
	return pages * uint64(os.Getpagesize())
}

// fds counts open descriptors from /proc, and is -1 where there is none.
func fds() int {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return -1
	}
	// ReadDir held one of its own open while it listed.
	return len(entries) - 1
}

// commit names the revision the run was built from, and says when the tree
// had changes in it, because a record that names a commit it did not run is
// worse than one that names none.
func commit() string {
	out, err := exec.Command("git", "rev-parse", "--short", "HEAD").Output()
	if err != nil {
		return "unknown"
	}
	c := strings.TrimSpace(string(out))
	if st, err := exec.Command("git", "status", "--porcelain").Output(); err == nil && len(st) > 0 {
		c += " (with uncommitted changes)"
	}
	return c
}
