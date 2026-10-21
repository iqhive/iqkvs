package machine

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	jobCPUs   = "16-27,48-59"
	hostCPUs  = 64
	jobToken  = "example-job"
	tickTotal = 20
)

// env plays the environment a managed allocation gives its command.
func env(vars map[string]string) func(string) string {
	return func(name string) string { return vars[name] }
}

// TestAJobIsReadFromTheToolsEnvironment holds what decides whether a run is
// judged on its job's processors: IQKVS_JOB_CPUS, which the tool sets for a
// job it pinned and for no other, and a process held to those processors.
func TestAJobIsReadFromTheToolsEnvironment(t *testing.T) {
	pinned := map[string]string{"IQKVS_JOB_CPUS": jobCPUs, "IQKVS_JOB_ID": jobToken}

	// A light job of the tool has a token and a width and names no
	// processors, and a host the tool does not cover sets none of them.
	light := map[string]string{"IQKVS_JOB_ID": jobToken}
	for name, vars := range map[string]map[string]string{"a light job": light, "no job": {}} {
		if j := policyJob(env(vars), "0-63"); j != nil {
			t.Errorf("%s was read as a job pinned to %q", name, j.cpus)
		}
	}

	j := policyJob(env(pinned), jobCPUs)
	if j == nil || j.unjudged != "" {
		t.Fatalf("a process held to its job's processors was not judged on them: %+v", j)
	}
	if j.id != jobToken || j.cpus != jobCPUs || len(j.list) != 24 || j.list[0] != 16 || j.list[12] != 48 {
		t.Errorf("the job was read as %+v", j)
	}
	// A process may narrow itself inside its job, and is still in it.
	if j := policyJob(env(pinned), "20-21"); j == nil || j.unjudged != "" {
		t.Errorf("a process held to two of its job's processors was not judged on them: %+v", j)
	}

	for allowed, why := range map[string]string{
		"0-63":    "processor 0, which IQKVS_JOB_CPUS does not name",
		"16-28":   "processor 28",
		"":        "the processors this process may use cannot be read",
		"lots-of": "the processors this process may use cannot be read",
	} {
		j := policyJob(env(pinned), allowed)
		if j == nil || !strings.Contains(j.unjudged, why) {
			t.Errorf("a process that may use %q was judged on its job's processors, or not for the reason %q: %+v", allowed, why, j)
		}
	}
	bad := maps.Clone(pinned)
	bad["IQKVS_JOB_CPUS"] = "16-x"
	if j := policyJob(env(bad), jobCPUs); j == nil || !strings.Contains(j.unjudged, "IQKVS_JOB_CPUS cannot be read") {
		t.Errorf("a list that does not parse was judged on: %+v", j)
	}
}

func TestParseCPUList(t *testing.T) {
	for s, want := range map[string][]int{
		"0-3,8,10-11": {0, 1, 2, 3, 8, 10, 11},
		"3,1,1-2":     {1, 2, 3},
		"5\n":         {5},
	} {
		got, err := parseCPUList(s)
		if err != nil || !slices.Equal(got, want) {
			t.Errorf("parseCPUList(%q) = %v, %v; want %v", s, got, err, want)
		}
	}
	for _, s := range []string{"", "a", "3-1", "-1", "1,,2", "1-"} {
		if got, err := parseCPUList(s); err == nil {
			t.Errorf("parseCPUList(%q) = %v, want an error", s, got)
		}
	}
}

// host plays the kernel's counters for a machine of hostCPUs processors and
// this process's own: every processor accounts for the same ticks as time
// passes, and the busy part of them is what a test puts there.
type host struct {
	at      time.Time
	elapsed uint64
	busy    map[int]uint64
	own     uint64
}

func newHost() *host { return &host{at: time.Unix(1_800_000_000, 0), busy: map[int]uint64{}} }

// pass lets ticks a processor go by, with other work busy for the whole of it
// on each processor in other, and this run busy for own ticks of it on each
// processor in mine.
func (h *host) pass(ticks uint64, other []int, mine map[int]uint64) {
	h.at = h.at.Add(time.Duration(ticks) * 10 * time.Millisecond)
	h.elapsed += ticks
	for _, c := range other {
		h.busy[c] += ticks
	}
	for c, n := range mine {
		h.busy[c] += n
		h.own += n
	}
}

// stat renders the host's /proc/stat now: each processor's busy ticks as user
// time, the rest of what it has accounted for as idle, and the sum of them on
// the first line, as the kernel writes it.
func (h *host) stat() string {
	var lines strings.Builder
	var user, idle uint64
	for c := range hostCPUs {
		u := h.busy[c]
		user += u
		idle += h.elapsed - u
		fmt.Fprintf(&lines, "cpu%d %d 0 0 %d 0 0 0 0 0 0\n", c, u, h.elapsed-u)
	}
	return fmt.Sprintf("cpu  %d 0 0 %d 0 0 0 0 0 0\n%sintr 1 0\nctxt 1\nbtime 1\n", user, idle, lines.String())
}

// self renders this process's /proc/self/stat now, with all of its own time
// as user time.
func (h *host) self() string {
	return fmt.Sprintf("4242 (iqkvs-bench) S 1 4242 4242 0 -1 4194304 0 0 0 0 %d 0 0 0 20 0 1 0 100 0 0\n", h.own)
}

// read is a reading of the host now, for a run in job j.
func (h *host) read(j *job) snapshot {
	var cpus []int
	if j != nil {
		cpus = j.list
	}
	return snapshot{counters: countersFrom(h.at, h.stat(), h.self(), cpus), processes: map[int]process{}}
}

// sample is what CaptureLoad builds from two readings of the host with
// tickTotal ticks a processor between them, for a run in job j that may use
// cpus processors, with other work and this run's own over the interval.
func (h *host) sample(j *job, cpus int, other []int, mine map[int]uint64) Load {
	first := h.read(j)
	h.pass(tickTotal, other, mine)
	return Load{CPUs: cpus}.between(j, first, h.read(j))
}

// near reports whether two shares are the same but for rounding.
func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

// cpus returns the processors from lo to hi.
func cpus(lo, hi int) []int {
	var c []int
	for i := lo; i <= hi; i++ {
		c = append(c, i)
	}
	return c
}

// spread is own ticks on each of the given processors.
func spread(own uint64, on []int) map[int]uint64 {
	m := map[int]uint64{}
	for _, c := range on {
		m[c] = own
	}
	return m
}

func TestARunInAJobIsJudgedOnItsOwnProcessors(t *testing.T) {
	j := policyJob(env(map[string]string{"IQKVS_JOB_CPUS": jobCPUs, "IQKVS_JOB_ID": jobToken}), jobCPUs)
	elsewhere := append(append(cpus(0, 15), cpus(28, 47)...), cpus(60, 63)...)
	mine := append(cpus(16, 27), cpus(48, 51)...)
	// spare is the eight processors of the job a run on mine leaves.
	spare := cpus(52, 59)

	t.Run("a busy host around a quiet job", func(t *testing.T) {
		h := newHost()
		l := h.sample(j, 24, elsewhere, spread(1, cpus(16, 17)))
		if !l.JudgedOnJob() {
			t.Fatalf("the sample did not judge the job's processors: %+v", l.Job)
		}
		if l.ContendedAt(16) {
			t.Errorf("a run whose processors nothing else used was called contended: %s", l.Describe())
		}
		if !near(l.Job.Other, 0) || !near(l.Job.Own, 0.1) || !near(l.Job.Busy, 0.1) {
			t.Errorf("the job's processors had %+v, want this run's tenth of a processor and nothing else", l.Job.Share)
		}
		// The machine-wide figures are still recorded, and by them the run
		// would have been refused.
		if !near(l.Other, 40) {
			t.Errorf("the whole machine had %.2f processors of other work, want 40", l.Other)
		}
		l.Job = nil
		if !l.ContendedAt(16) {
			t.Error("the machine-wide rule admitted a run of 16 on 24 processors beside forty of other work, which is what this test needs it to refuse")
		}
	})

	t.Run("the other work a shared host leaves on a job's processors", func(t *testing.T) {

		l := newHost().sample(j, 24, append(slices.Clone(elsewhere), cpus(57, 59)...), nil)
		if !near(l.Job.Other, 3) {
			t.Errorf("the job's processors had %.2f processors of other work, want 3", l.Job.Other)
		}
		if l.ContendedAt(16) {
			t.Errorf("a run whose processors had three of other work, leaving the 16 it uses, was refused: %s", l.Describe())
		}
	})

	t.Run("other work on the processors a run uses", func(t *testing.T) {
		for n, want := range map[int]bool{8: false, 9: true} {
			l := newHost().sample(j, 24, cpus(51, 51+n-1), nil)
			if got := l.ContendedAt(16); got != want {
				t.Errorf("%.1f processors of other work on a job of 24 for a run of 16: contended %v, want %v", l.Job.Other, got, want)
			}
		}
	})

	t.Run("the run's own work is not other work", func(t *testing.T) {
		l := newHost().sample(j, 24, nil, spread(tickTotal, mine))
		if !near(l.Job.Own, 16) || !near(l.Job.Other, 0) {
			t.Errorf("a run busy on 16 of its processors was read as %+v", l.Job.Share)
		}
		if l.ContendedAt(16) {
			t.Errorf("a run was called contended for its own work: %s", l.Describe())
		}
		// Beside other work on the eight it leaves, the job is full and the
		// run still has the processors it uses.
		l = newHost().sample(j, 24, spare, spread(tickTotal, mine))
		if !near(l.Job.Busy, 24) || !near(l.Job.Other, 8) || l.ContendedAt(16) {
			t.Errorf("a run on 16 of its processors beside other work on the other eight was read as %+v, contended %v", l.Job.Share, l.ContendedAt(16))
		}
	})

	t.Run("the allowance where a run uses every processor of its job", func(t *testing.T) {
		const exact = "16-23,48-55"
		full := policyJob(env(map[string]string{"IQKVS_JOB_CPUS": exact}), exact)
		// Other work of eight ticks and of twelve ticks over twenty, on one of
		// the job's processors: two fifths and three fifths of a processor.
		for ticks, want := range map[uint64]bool{8: false, 12: true} {
			h := newHost()
			first := h.read(full)
			h.pass(tickTotal, nil, nil)
			h.busy[20] += ticks
			l := Load{CPUs: 16}.between(full, first, h.read(full))
			if got := l.ContendedAt(16); got != want {
				t.Errorf("%.1f processors of other work on a job of 16 for a run of 16: contended %v, want %v", l.Job.Other, got, want)
			}
		}
	})

	t.Run("a job narrower than the run", func(t *testing.T) {
		narrow := policyJob(env(map[string]string{"IQKVS_JOB_CPUS": "16-27"}), "16-27")
		l := newHost().sample(narrow, 12, nil, nil)
		if !l.ContendedAt(16) {
			t.Error("a run of 16 in a job of twelve processors was admitted")
		}
		if l.ContendedAt(12) {
			t.Error("a run of twelve in a quiet job of twelve processors was refused")
		}
	})

	t.Run("processors the kernel does not list", func(t *testing.T) {
		missing := policyJob(env(map[string]string{"IQKVS_JOB_CPUS": "58-67"}), "58-67")
		l := newHost().sample(missing, 10, elsewhere, nil)
		if l.JudgedOnJob() || !strings.Contains(l.Job.Unjudged, "lists 6 of the 10") {
			t.Errorf("a job of processors the kernel does not list was judged on them: %+v", l.Job)
		}
		// It is judged on the whole machine instead, as outside a job.
		if !l.ContendedAt(10) {
			t.Error("a run that could not be judged on its job's processors was not judged on the whole machine")
		}
	})
}

// TestAWindowInAJobIsJudgedOnItsProcessorsOverTheRun holds the record of a run
// to its rule: other work on the job's processors that took any the run used,
// at either end or over the run between them, makes it contended, and so does
// other work over the run of more than the kernel's own housekeeping, wherever
// on the job's processors it ran. Work elsewhere on the machine is recorded
// and does not.
func TestAWindowInAJobIsJudgedOnItsProcessorsOverTheRun(t *testing.T) {
	j := policyJob(env(map[string]string{"IQKVS_JOB_CPUS": jobCPUs, "IQKVS_JOB_ID": jobToken}), jobCPUs)
	elsewhere := append(append(cpus(0, 15), cpus(28, 47)...), cpus(60, 63)...)

	// run plays a run of 16 between two samples, which spends ten thousand
	// ticks a processor of its own work on eight of the job's processors, 16
	// to 23, so that the other work in before, during and after can go on the
	// other sixteen, and extra ticks of other work on processor 59 besides.
	run := func(before, during, after []int, extra uint64) Window {
		h := newHost()
		b := h.sample(j, 24, append(slices.Clone(elsewhere), before...), nil)
		h.pass(10_000, append(slices.Clone(elsewhere), during...), spread(10_000, cpus(16, 23)))
		h.busy[59] += extra
		a := h.sample(j, 24, append(slices.Clone(elsewhere), after...), nil)
		return NewWindowAt(b, a, 16)
	}

	quiet := run(nil, nil, nil, 0)
	if quiet.Contended {
		t.Errorf("a run whose job's processors carried no other work, on a busy host, was recorded as contended: %s", quiet.Note)
	}
	if o := quiet.During.Job; o == nil || o.Own < 7.9 || o.Other > 0.01 {
		t.Errorf("over the run the job's processors had %+v, want eight of this run's own and nothing else", o)
	}
	if quiet.During.Other < 39 {
		t.Errorf("the whole machine's other work over the run was %.1f, and forty processors were busy with it", quiet.During.Other)
	}
	for _, says := range []string{
		"Judged on the 24 processors the launcher allocated to this run (" + jobCPUs + ") in job " + jobToken,
		"no more than the kernel's own", "against the 8.0 a run of 16 leaves and the 0.5 that is the kernel's own", "does not make it contended",
	} {
		if !strings.Contains(quiet.Note, says) {
			t.Errorf("the note does not say %q: %s", says, quiet.Note)
		}
	}

	// The kernel's own housekeeping is allowed, and more than it is not.
	for extra, want := range map[uint64]bool{4_000: false, 6_000: true} {
		if w := run(nil, nil, nil, extra); w.Contended != want {
			t.Errorf("%.1f processors of other work over a run of 16 on a job of 24: contended %v, want %v: %s", w.During.Job.Other, w.Contended, want, w.Note)
		}
	}

	three := cpus(57, 59)
	beside := run(three, three, three, 0)
	if beside.Before.ContendedAt(16) {
		t.Fatalf("a run beside three processors of other work on the eight its job leaves it was not admitted, which is what this case needs: %s", beside.Before.Describe())
	}
	if !beside.Contended || !strings.Contains(beside.Note, "left it the processors it used but was more than the kernel's own") || !strings.Contains(beside.Note, "shared its cores") {
		t.Errorf("a run beside three processors of other work on its job's processors was not recorded as sharing its cores: %v, %s", beside.Contended, beside.Note)
	}
	sixSpare := run(nil, cpus(48, 53), nil, 0)
	if !sixSpare.Contended || strings.Contains(sixSpare.Note, "took some of the processors it used") {
		t.Errorf("six processors of other work on the eight a run of 16 leaves were recorded as %v: %s", sixSpare.Contended, sixSpare.Note)
	}

	// Work that started on the run's processors after the first sample and
	// finished before the second is the case only the run's own counters see.
	midrun := run(nil, append(cpus(24, 27), cpus(48, 53)...), nil, 0)
	if !midrun.Contended || !strings.Contains(midrun.Note, "took some of the processors it used") {
		t.Errorf("ten processors of other work on a job of 24 throughout a run of 16 were not recorded as contention: %v, %s", midrun.Contended, midrun.Note)
	}
	nine := append(cpus(24, 27), cpus(48, 52)...)
	for name, w := range map[string]Window{"before": run(nine, nil, nil, 0), "after": run(nil, nil, nine, 0)} {
		if !w.Contended {
			t.Errorf("nine processors of other work on a job of 24 %s a run of 16 were not recorded as contention: %s", name, w.Note)
		}
	}

	// Where the run itself was not measured, the busier end is what the
	// record has to go on.
	end := func(other float64) Load {
		return Load{CPUs: 24, Job: &JobLoad{CPUs: jobCPUs, Count: 24, Share: Share{Busy: other, Other: other}, Measured: true}}
	}
	for other, want := range map[float64]bool{0.4: false, 1.2: true} {
		if w := NewWindowAt(end(0), end(other), 16); w.During.Job != nil || w.Contended != want {
			t.Errorf("a run not measured over its length, with %.1f processors of other work at its end, was recorded as contended %v, want %v: %s", other, w.Contended, want, w.Note)
		}
	}

	// The same counters read outside a job are judged as they always were:
	// sixty processors of other work at both ends of a run on 24 is a
	// machine that was busy throughout.
	h := newHost()
	b := h.sample(nil, 24, elsewhere, nil)
	h.pass(10_000, elsewhere, spread(10_000, cpus(16, 23)))
	outside := NewWindowAt(b, h.sample(nil, 24, elsewhere, nil), 16)
	if !outside.Contended || !strings.Contains(outside.Note, "throughout") || outside.During.Job != nil {
		t.Errorf("outside a job a busy machine was recorded as %v: %s", outside.Contended, outside.Note)
	}
}

// TestARecordOutsideAJobIsUnchanged holds the record a run writes outside a
// job to what it was before runs could be in one: nothing about a job in it at
// all, so that a reader of an older record and a newer one finds the same
// fields.
func TestARecordOutsideAJobIsUnchanged(t *testing.T) {
	h := newHost()
	b := h.sample(nil, 64, cpus(0, 3), nil)
	h.pass(1000, nil, spread(1000, cpus(4, 19)))
	w := NewWindow(b, h.sample(nil, 64, nil, nil))
	raw, err := json.Marshal(w)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"job"`, `"job_total"`, `"job_busy"`, `"job_processors"`} {
		if strings.Contains(string(raw), key) {
			t.Errorf("a window outside a job records %s: %s", key, raw)
		}
	}

	// Inside one the record names the job and its processors, and reads back.
	j := policyJob(env(map[string]string{"IQKVS_JOB_CPUS": jobCPUs, "IQKVS_JOB_ID": jobToken}), jobCPUs)
	h = newHost()
	b = h.sample(j, 24, nil, nil)
	h.pass(1000, nil, spread(1000, cpus(16, 27)))
	w = NewWindowAt(b, h.sample(j, 24, nil, nil), 16)
	if raw, err = json.Marshal(w); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"id":"` + jobToken + `"`, `"cpus":"` + jobCPUs + `"`, `"count":24`, `"job_processors":24`} {
		if !strings.Contains(string(raw), key) {
			t.Errorf("a window inside a job does not record %s: %s", key, raw)
		}
	}
	var back Window
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if back.Before.Job == nil || back.Before.Job.CPUs != jobCPUs || back.During.Job == nil || back.During.Job.Own != w.During.Job.Own {
		t.Errorf("the window read back as %+v, %+v", back.Before.Job, back.During.Job)
	}
}

// TestACaptureInAJobMeasuresItsProcessors runs the capture itself in a job
// whose processors are the ones this process may use, which is what
// managed-job gives a benchmark, and burns a processor between two samples:
// the window credits this run with work on the job's processors.
func TestACaptureInAJobMeasuresItsProcessors(t *testing.T) {
	allowed := allowedCPUs()
	if allowed == "" {
		t.Skip("this machine does not say which processors a process may use")
	}
	t.Setenv("IQKVS_JOB_CPUS", allowed)
	t.Setenv("IQKVS_JOB_ID", "test")
	before := CaptureLoad()
	if !before.JudgedOnJob() {
		// The processors this process may use can change under it, as a light
		// managed allocation's do when the tool's heavy jobs come and go.
		t.Skipf("the job's processors could not be judged: %+v", before.Job)
	}
	burn(150 * time.Millisecond)
	after := CaptureLoad()
	if !after.JudgedOnJob() {
		t.Skipf("the job's processors could not be judged: %+v", after.Job)
	}
	w := NewWindowAt(before, after, 1)
	if w.During.Job == nil || w.During.Job.Own <= 0 {
		t.Errorf("this process burned a processor in its job between two samples and the window credits it with %+v", w.During.Job)
	}
	t.Logf("%s", w.Note)
}

// burn holds a processor for a while.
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

// TestTheJobsProcessorsAreSummedFromTheirOwnLines reads the job's processors'
// time from their own lines of /proc/stat and from no other, and counts how
// many of them the text lists.
func TestTheJobsProcessorsAreSummedFromTheirOwnLines(t *testing.T) {
	raw := "cpu  300 0 60 900 20 0 0 0 0 0\n" +
		"cpu0 100 0 20 300 10 0 0 0 0 0\n" +
		"cpu1 100 0 20 300 10 0 0 0 0 0\n" +
		"cpu2 100 0 20 300 20 5 5 0 0 0\n" +
		"cpu12 7 0 0 0 0 0 0 0 0 0\n" +
		"intr 12345 0 0\n"
	total, busy, found := sumProcessors(raw, []int{1, 2, 3})
	if found != 2 {
		t.Errorf("found %d of processors 1 to 3, and the text lists 1 and 2", found)
	}
	// Processor 2's interrupt columns are busy time, and its idle and its
	// waiting are not.
	if total != 430+450 || busy != 120+130 {
		t.Errorf("summed a total of %d and a busy of %d, want 880 and 250", total, busy)
	}
	if _, _, found := sumProcessors(raw, []int{1}); found != 1 {
		t.Error("processor 1 was confused with processor 12")
	}
	c := countersFrom(time.Now(), raw, "", []int{0, 1, 2})
	if c.JobProcessors != 3 || c.JobTotal != 430+430+450 {
		t.Errorf("the counters for a job on processors 0 to 2 are %+v", c)
	}
	if outside := countersFrom(time.Now(), raw, "", nil); outside.JobProcessors != 0 || outside.JobTotal != 0 {
		t.Errorf("the counters outside a job count a job's processors: %+v", outside)
	}
}
