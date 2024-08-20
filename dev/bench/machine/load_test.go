package machine_test

import (
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/machine"
)

// The point of sampling the load is that a run on a busy machine is refused,
// so the rule that decides "busy" is worth pinning.
func TestContentionThreshold(t *testing.T) {
	for _, c := range []struct {
		name string
		load machine.Load
		want bool
	}{
		{
			name: "a quiet machine",
			load: machine.Load{CPUs: 64, Busy: 0.5},
		},
		{
			name: "a background editor",
			load: machine.Load{CPUs: 64, Busy: 2},
		},
		{
			// Half the machine is other work, and half a sixty-four core
			// machine still leaves the sixteen a run needs.
			name: "another benchmark on a machine with room to spare",
			load: machine.Load{CPUs: 64, Busy: 32},
		},
		{
			name: "other work leaving fewer than sixteen processors",
			load: machine.Load{CPUs: 64, Busy: 49},
			want: true,
		},
		{
			// The neighbour sample sees nothing and the one-minute average
			// says the machine is full: the average is believed, because it
			// sees work that is not one process.
			name: "a quiet sample under a loaded average",
			load: machine.Load{CPUs: 64, Busy: 1, Average1: 60},
			want: true,
		},
		{
			// The case the container stack puts on this machine every day.
			// Nothing this process can list is busy and the kernel's own
			// totals say the machine is full, which is what a backend in a
			// process namespace of its own looks like from here.
			name: "work this process cannot name",
			load: machine.Load{CPUs: 64, Busy: 0, Other: 50},
			want: true,
		},
		{
			// A machine with fewer processors than a run takes can never
			// have sixteen free, so any other work at all is contention.
			name: "a small machine with one competing process",
			load: machine.Load{CPUs: 4, Busy: 2},
			want: true,
		},
		{
			name: "no processor count, so no judgement",
			load: machine.Load{Busy: 100},
		},
	} {
		if got := c.load.Contended(); got != c.want {
			t.Errorf("%s: Contended = %v, want %v", c.name, got, c.want)
		}
	}
}

// A run given more processors than the default needs that many free, and no
// more. The case is the release workflow's on refbox-amd64: a runner that may
// use sixty-four processors, a run given forty-four, and other work allowed
// below twenty.
func TestARunGivenMoreProcessorsNeedsThatManyFree(t *testing.T) {
	under := machine.Load{CPUs: 64, Average1: 19.5, Busy: 12, Other: 18}
	over := machine.Load{CPUs: 64, Average1: 20.5, Busy: 12, Other: 18}

	if under.ContendedAt(44) {
		t.Error("a load average of 19.5 leaves the twenty processors a run of forty-four does not use, and was called contended")
	}
	if !over.ContendedAt(44) {
		t.Error("a load average of 20.5 takes a processor a run of forty-four needs, and was not called contended")
	}
	// The default is the same rule at sixteen, and forty-four is not what it
	// asks for.
	if over.Contended() {
		t.Error("the default run needs sixteen of sixty-four free, and was called contended with more than forty-three free")
	}
	if got, want := over.Contended(), over.ContendedAt(harness.MaxProcs); got != want {
		t.Errorf("Contended is %v and ContendedAt the default is %v", got, want)
	}

	// The window judges both ends at the count the run was given.
	if w := machine.NewWindowAt(under, over, 44); !w.Contended || !strings.Contains(w.Note, "started during this run") {
		t.Errorf("work arriving during a run of forty-four is not recorded as such: %v, %s", w.Contended, w.Note)
	}
	if w := machine.NewWindow(under, over); w.Contended {
		t.Errorf("the default window called a machine with more than forty-three processors free contended: %s", w.Note)
	}
}

// A run that was quiet at one end and busy at the other is the case a single
// sample misses, and it is worse than a run that was busy throughout: the
// cells are not comparable with each other.
func TestWindowDistinguishesWhenTheWorkArrived(t *testing.T) {
	quiet := machine.Load{CPUs: 64, Busy: 1}
	busy := machine.Load{CPUs: 64, Busy: 52}

	cases := map[string]struct {
		before, after machine.Load
		contended     bool
		says          string
	}{
		"quiet throughout": {quiet, quiet, false, "short of the processors"},
		"busy throughout":  {busy, busy, true, "throughout"},
		"work started":     {quiet, busy, true, "started during this run"},
		"work finished":    {busy, quiet, true, "had finished by the end"},
	}

	for name, c := range cases {
		w := machine.NewWindow(c.before, c.after)
		if w.Contended != c.contended {
			t.Errorf("%s: Contended = %v, want %v", name, w.Contended, c.contended)
		}
		if !strings.Contains(w.Note, c.says) {
			t.Errorf("%s: the note does not say %q: %s", name, c.says, w.Note)
		}
	}
}

// The description is what a reader sees when a run is refused, so it has to
// name what was running rather than only how much.
func TestDescribeNamesTheNeighbours(t *testing.T) {
	l := machine.Load{
		CPUs: 64, Average1: 10, Average5: 20, Average15: 30, Busy: 2.4,
		Neighbours: []machine.Neighbour{{Command: "someoneelse", CPU: 240}},
	}
	got := l.Describe()
	for _, want := range []string{"someoneelse", "240%", "64 processors", "10.00"} {
		if !strings.Contains(got, want) {
			t.Errorf("Describe() = %q, missing %q", got, want)
		}
	}

	quiet := machine.Load{CPUs: 64}
	if !strings.Contains(quiet.Describe(), "no other process") {
		t.Errorf("a quiet machine reads as %q", quiet.Describe())
	}

	// A runner in a container sees fewer processors than the kernel's figures
	// cover, and the description says both rather than dividing a host's load
	// by the container's count in the reader's head.
	held := machine.Load{CPUs: 8, Average1: 2, Counters: machine.Counters{Read: true, Processors: 12}}
	if got := held.Describe(); !strings.Contains(got, "over 12 processors, 8 of them this run's to use") {
		t.Errorf("a runner held to 8 of 12 processors reads as %q", got)
	}
}

// The kernel's totals cover at least every processor this process may run
// on, so a sample that read them and counted fewer processors than the
// runtime has would be dividing them by the wrong number.
func TestTheKernelsTotalsCoverEveryProcessorThisRunMayUse(t *testing.T) {
	l := machine.CaptureLoad()
	if !l.Counters.Read {
		t.Skip("this machine does not publish the kernel's processor counters")
	}
	if l.Counters.Processors < l.CPUs {
		t.Errorf("the kernel's totals were counted over %d processors, and this process may run on %d", l.Counters.Processors, l.CPUs)
	}
	t.Logf("the kernel counts %d processors and this process may use %d", l.Counters.Processors, l.CPUs)
}

// The sample has to exclude this process and its children, or a benchmark
// would refuse to run because it can see itself.
func TestCaptureExcludesThisProcess(t *testing.T) {
	l := machine.CaptureLoad()
	if l.CPUs == 0 {
		t.Fatal("no processor count was captured")
	}
	for _, n := range l.Neighbours {
		if strings.Contains(n.Command, "machine.test") {
			t.Errorf("the sample includes this test process: %+v", n)
		}
	}
	t.Logf("this machine right now: %s", l.Describe())
}

// TestASampleIsAShareOfTheMomentRatherThanOfALifetime is the defect the
// campaign's manifest showed and the reason this file samples twice.
//
// Every neighbour figure in the first campaign came from a process's average
// since it started, so one neighbour sat at the same share in all sixty-six
// samples of thirty-three runs while the machine's load average moved by a
// factor of several. A share over an interval cannot do that: a process that
// spends the interval asleep contributes nothing to it, whatever it did this
// morning. This test burns a processor for part of an interval and asks the
// sampler what this process's own share of it was, which is the same
// arithmetic the neighbour column is computed by and the only half of it a
// test can arrange.
func TestASampleIsAShareOfTheMomentRatherThanOfALifetime(t *testing.T) {
	idle := machine.CaptureLoad()
	if !idle.Counters.Read {
		t.Skip("this machine does not publish the kernel's processor counters, so no share can be taken from them")
	}
	before := machine.CaptureLoad()
	burn(150 * time.Millisecond)
	after := machine.CaptureLoad()

	w := machine.NewWindow(before, after)
	if !w.During.Measured {
		t.Fatal("the window says it measured nothing over a run this process spent burning a processor")
	}
	if w.During.Own <= 0 {
		t.Errorf("this process burned a processor between the two samples and the window credits it with %.3f", w.During.Own)
	}
	if w.During.Busy < w.During.Own {
		t.Errorf("the machine did %.3f processors of work and this run alone did %.3f of it", w.During.Busy, w.During.Own)
	}
	t.Logf("over %s: %.2f processors busy, %.2f of them this run's", w.During.Over, w.During.Busy, w.During.Own)
}

// TestAWindowOverNoInterval says nothing rather than reporting a quiet
// machine.
//
// Two samples whose counters could not be read, or that were taken at one
// instant, leave every share zero, and a zero share is exactly what an idle
// machine reports. The flag is what tells the two apart, and a reader of the
// manifest acts on it.
func TestAWindowOverNoInterval(t *testing.T) {
	w := machine.NewWindow(machine.Load{CPUs: 64}, machine.Load{CPUs: 64})
	if w.During.Measured {
		t.Error("a window over two unread samples claims to have measured the run")
	}
	if !strings.Contains(w.Note, "not measured") {
		t.Errorf("the note does not say the run itself was not sampled: %s", w.Note)
	}
}

// burn holds a processor for a while, which is how a test arranges for the
// kernel's counters to have something to report.
func burn(d time.Duration) {
	deadline := time.Now().Add(d)
	x := 0
	for time.Now().Before(deadline) {
		for range 1000 {
			x++
		}
	}
	_ = x
}
