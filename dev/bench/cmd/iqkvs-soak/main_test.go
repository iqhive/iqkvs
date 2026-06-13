package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A soak that could not fail would be a timer. These are the failures it
// exists to catch, each put there on purpose.

func checkNamed(t *testing.T, rec Record, name string) Check {
	t.Helper()
	for _, c := range rec.Checks {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("the record has no check named %q: %+v", name, rec.Checks)
	return Check{}
}

// A workload that leaves a goroutine behind fails, however well it did
// otherwise.
func TestALeakedGoroutineFails(t *testing.T) {
	block := make(chan struct{})
	defer close(block)
	w := workload{Name: "leaky", Run: func(ctx context.Context, e *env) error {
		go func() { <-block }()
		for ctx.Err() == nil {
			e.ops.Add(1)
			time.Sleep(time.Millisecond)
		}
		return nil
	}}
	rec := soak(context.Background(), w, 500*time.Millisecond, 50*time.Millisecond, 2)
	if c := checkNamed(t, rec, "goroutines back to where they started"); c.Passed {
		t.Errorf("a leaked goroutine passed: %s", c.Detail)
	}
	if rec.Outcome != "failed" {
		t.Errorf("the outcome is %q", rec.Outcome)
	}
}

// A workload that leaves a descriptor open fails.
func TestALeakedDescriptorFails(t *testing.T) {
	if fds() < 0 {
		t.Skip("this platform has no /proc/self/fd to count descriptors from")
	}
	path := filepath.Join(t.TempDir(), "leak")
	var leaked *os.File
	defer func() {
		if leaked != nil {
			_ = leaked.Close()
		}
	}()
	w := workload{Name: "leaky", Run: func(ctx context.Context, e *env) error {
		f, err := os.Create(path)
		if err != nil {
			return err
		}
		leaked = f
		for ctx.Err() == nil {
			e.ops.Add(1)
			time.Sleep(time.Millisecond)
		}
		return nil
	}}
	rec := soak(context.Background(), w, 500*time.Millisecond, 50*time.Millisecond, 2)
	if c := checkNamed(t, rec, "descriptors back to where they started"); c.Passed {
		t.Errorf("a leaked descriptor passed: %s", c.Detail)
	}
}

// A broken invariant fails the run and is carried into the record.
func TestABrokenInvariantFails(t *testing.T) {
	w := workload{Name: "broken", Run: func(ctx context.Context, e *env) error {
		e.fail("the gauge is %d over a bound of %d", 5, 4)
		<-ctx.Done()
		return nil
	}}
	rec := soak(context.Background(), w, 200*time.Millisecond, 20*time.Millisecond, 1)
	c := checkNamed(t, rec, "the workload's invariants held")
	if c.Passed || c.Detail != "the gauge is 5 over a bound of 4" {
		t.Errorf("a broken invariant was recorded as %+v", c)
	}
}

// Growth that does not stop fails, and growth within the allowance does not.
func TestGrowthInTheLastQuarterFails(t *testing.T) {
	samples := func(last uint64) []Sample {
		out := make([]Sample, 16)
		for i := range out {
			out[i] = Sample{HeapBytes: 100 << 20, Goroutines: 5, FDs: 5}
		}
		for i := 12; i < 16; i++ {
			out[i].HeapBytes = last
		}
		return out
	}
	for _, tc := range []struct {
		last uint64
		ok   bool
	}{{last: 110 << 20, ok: true}, {last: 400 << 20, ok: false}} {
		rec := Record{Samples: samples(tc.last), Ops: 1, Baseline: Sample{FDs: -1}, Final: Sample{FDs: -1}}
		rec.judge(&env{}, nil, false)
		if c := checkNamed(t, rec, "live heap flat"); c.Passed != tc.ok {
			t.Errorf("a last quarter at %s: passed=%v, want %v (%s)", mib(float64(tc.last)), c.Passed, tc.ok, c.Detail)
		}
	}
}

// Every workload the command lists can be found by its name, and runs briefly
// without failing on this machine.
func TestEveryWorkloadRuns(t *testing.T) {
	if testing.Short() {
		t.Skip("each workload runs for three seconds; -short skips them")
	}
	for _, w := range workloads() {
		t.Run(w.Name, func(t *testing.T) {
			if _, ok := findWorkload(w.Name); !ok {
				t.Fatal("listed and not found")
			}
			rec := soak(context.Background(), w, 3*time.Second, 200*time.Millisecond, 2)
			for _, c := range rec.Checks {
				if !c.Passed {
					t.Errorf("%s: %s", c.Name, c.Detail)
				}
			}
		})
	}
}
