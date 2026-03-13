package main

import (
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/machine"
	"github.com/iqhive/iqkvs/dev/bench/suites"
)

// TestProcsRaisesTheBoundAndNeverLowersIt holds -procs to what the release
// workflow uses it for: letting a suite take more of a machine than the
// default, on a machine whose owner allows it. The default is the floor,
// because a parallel remote cell pins the runtime to it whatever the run is
// given, and the machine's own count is the ceiling on a count raised above
// it.
func TestProcsRaisesTheBoundAndNeverLowersIt(t *testing.T) {
	for _, c := range []struct {
		procs, cpus int
		refused     string
	}{
		{procs: harness.MaxProcs, cpus: harness.MaxProcs},
		{procs: harness.MaxProcs, cpus: 64},
		// The default is what every run was given before -procs existed, and a
		// machine with fewer processors still runs it, contended, under -force;
		// the load gate says so rather than this check.
		{procs: harness.MaxProcs, cpus: 8},
		{procs: 44, cpus: 64},
		{procs: 48, cpus: 64},
		{procs: 64, cpus: 64},
		{procs: harness.MaxProcs - 1, cpus: 64, refused: "cannot lower"},
		{procs: 0, cpus: 64, refused: "cannot lower"},
		{procs: 97, cpus: 64, refused: "has 64 processors"},
		{procs: 76, cpus: 64, refused: "has 64 processors"},
	} {
		err := checkProcs(c.procs, c.cpus)
		switch {
		case c.refused == "" && err != nil:
			t.Errorf("%d of %d processors was refused: %v", c.procs, c.cpus, err)
		case c.refused != "" && err == nil:
			t.Errorf("%d of %d processors was accepted", c.procs, c.cpus)
		case c.refused != "" && !strings.Contains(err.Error(), c.refused):
			t.Errorf("%d of %d processors was refused with %q, which does not say %q", c.procs, c.cpus, err, c.refused)
		}
	}
}

// TestARunGivenMoreProcessorsRunsOnThemAndSaysSo holds the three places the
// count reaches to one number: what go test is told to fan out to, what the
// manifest records the run at, and what the summary does. A run that
// measured at seventy-six and recorded sixteen would be read as a default run
// by everyone who compared it with one.
func TestARunGivenMoreProcessorsRunsOnThemAndSaysSo(t *testing.T) {
	const procs = 76

	cpu := func(args []string) string {
		i := slices.Index(args, "-cpu")
		if i < 0 || i+1 >= len(args) {
			return ""
		}
		return args[i+1]
	}
	if got := cpu(benchArgsAt(probeSuite(3), procs)); got != strconv.Itoa(procs) {
		t.Errorf("a run given %d processors asks go test for -cpu %q", procs, got)
	}
	if got := cpu(benchArgs(probeSuite(3))); got != strconv.Itoa(harness.MaxProcs) {
		t.Errorf("a run given nothing asks go test for -cpu %q rather than the default %d", got, harness.MaxProcs)
	}

	dir := t.TempDir()
	out := measured("BenchmarkProbe/cell=a") + measured("BenchmarkProbe/cell=b") + measured("BenchmarkProbe/cell=c")
	err := runAt(probeSuite(3), dir, "refbox-amd64", true, procs, 0, func(suites.Suite) ([]byte, time.Duration, error) {
		return []byte(out), 2 * time.Second, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	runs := manifestOf(t, dir)
	if len(runs) != 1 {
		t.Fatalf("the manifest holds %d run(s)", len(runs))
	}
	if got := runs[0].Execution.GOMAXPROCS; got != procs {
		t.Errorf("the manifest records the run at %d processors, and it was given %d", got, procs)
	}
	sum, _ := readDir(t, dir)
	if sum.Go.GOMAXPROCS != procs {
		t.Errorf("the summary records the run at %d processors, and it was given %d", sum.Go.GOMAXPROCS, procs)
	}
	for _, r := range sum.Runs {
		if r.Go.GOMAXPROCS != procs {
			t.Errorf("the summary's run of %s records %d processors, and it was given %d", r.Suite, r.Go.GOMAXPROCS, procs)
		}
	}
}

// TestAWaitSamplesAgainUntilTheMachineHasTheProcessorsFree holds -wait to what
// the release workflow leans on it for: a machine whose other work has not
// yet made room for the run is sampled again once a minute, the run goes ahead
// on the first sample that admits it, and a machine that never makes room is
// refused once the wait is spent and not a minute sooner or later. A run given
// no wait is refused at the first sample, as every run was before -wait.
func TestAWaitSamplesAgainUntilTheMachineHasTheProcessorsFree(t *testing.T) {
	// The release workflow's shape on refbox-amd64: a runner that may use 64
	// processors, a run on 44 of them, so twenty left to the other work.
	const procs = 44
	busy := machine.Load{CPUs: 64, Average1: 19, Busy: 4, Other: 21}
	quiet := machine.Load{CPUs: 64, Average1: 12.5, Busy: 3, Other: 9}
	if !busy.ContendedAt(procs) || quiet.ContendedAt(procs) {
		t.Fatal("the samples do not say what this test needs them to")
	}

	// machineThat plays a machine that is busy for the given number of
	// samples and quiet after them, and counts the samples and the pauses.
	type played struct {
		samples int
		pauses  []time.Duration
	}
	machineThat := func(busyFor int) (*played, func() machine.Load, func(time.Duration)) {
		p := &played{}
		return p, func() machine.Load {
				p.samples++
				if p.samples <= busyFor {
					return busy
				}
				return quiet
			}, func(d time.Duration) {
				p.pauses = append(p.pauses, d)
			}
	}
	minutes := func(n int) []time.Duration {
		d := make([]time.Duration, n)
		for i := range d {
			d[i] = time.Minute
		}
		return d
	}

	t.Run("a machine that is free at once is not waited for", func(t *testing.T) {
		p, sample, pause := machineThat(0)
		l, err := admit(procs, 2*time.Hour, sample, pause, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		if p.samples != 1 || len(p.pauses) != 0 {
			t.Errorf("sampled %d time(s) with pauses %v", p.samples, p.pauses)
		}
		if l.Other != quiet.Other {
			t.Errorf("the run went ahead on a sample that found %.1f of other work", l.Other)
		}
	})

	t.Run("no wait refuses at the first sample", func(t *testing.T) {
		p, sample, pause := machineThat(1)
		_, err := admit(procs, 0, sample, pause, io.Discard)
		if err == nil {
			t.Fatal("a busy machine was admitted with no wait")
		}
		if p.samples != 1 || len(p.pauses) != 0 {
			t.Errorf("sampled %d time(s) with pauses %v", p.samples, p.pauses)
		}
		if !strings.Contains(err.Error(), "does not have 44 processors free") {
			t.Errorf("the refusal does not name the processors the run needs: %v", err)
		}
	})

	t.Run("a machine that frees up is admitted on the sample that finds it free", func(t *testing.T) {
		p, sample, pause := machineThat(3)
		l, err := admit(procs, 2*time.Hour, sample, pause, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		if p.samples != 4 || !slices.Equal(p.pauses, minutes(3)) {
			t.Errorf("sampled %d time(s) with pauses %v; want 4 samples a minute apart", p.samples, p.pauses)
		}
		if l.Other != quiet.Other {
			t.Errorf("the run went ahead on a sample that found %.1f of other work", l.Other)
		}
	})

	t.Run("a machine that never frees up is refused when the wait is spent", func(t *testing.T) {
		p, sample, pause := machineThat(1 << 30)
		l, err := admit(procs, 2*time.Hour, sample, pause, io.Discard)
		if err == nil {
			t.Fatal("a machine that was busy at every sample was admitted")
		}
		if p.samples != 121 || !slices.Equal(p.pauses, minutes(120)) {
			t.Errorf("sampled %d time(s) with %d pauses; want 121 samples a minute apart", p.samples, len(p.pauses))
		}
		if l.Other != busy.Other {
			t.Errorf("the refusal returned a sample that found %.1f of other work", l.Other)
		}
		if !strings.Contains(err.Error(), "at any sample in 2h0m0s of waiting") {
			t.Errorf("the refusal does not say how long it waited: %v", err)
		}
	})

	t.Run("the last pause is cut to what is left of the wait", func(t *testing.T) {
		p, sample, pause := machineThat(1 << 30)
		if _, err := admit(procs, 150*time.Second, sample, pause, io.Discard); err == nil {
			t.Fatal("a machine that was busy at every sample was admitted")
		}
		want := []time.Duration{time.Minute, time.Minute, 30 * time.Second}
		if p.samples != 4 || !slices.Equal(p.pauses, want) {
			t.Errorf("sampled %d time(s) with pauses %v; want 4 samples with pauses %v", p.samples, p.pauses, want)
		}
	})

	t.Run("the default run is judged at the default count", func(t *testing.T) {
		// Twenty-one of other work leaves the 16 a default run needs free on
		// 64 processors, and not the 44 above.
		p, sample, pause := machineThat(1 << 30)
		if _, err := admit(harness.MaxProcs, 0, sample, pause, io.Discard); err != nil {
			t.Errorf("a run of %d was refused on a machine with %d of 64 processors busy: %v", harness.MaxProcs, 21, err)
		}
		if p.samples != 1 {
			t.Errorf("sampled %d time(s)", p.samples)
		}
	})
}
