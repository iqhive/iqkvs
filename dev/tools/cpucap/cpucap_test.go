package cpucap_test

import (
	"bytes"
	"cmp"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// script returns the absolute path of cpucap.sh, skipping where it cannot run.
func script(t *testing.T) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("cpucap.sh is a bash script, run on Linux and macOS")
	}
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("no bash on this machine")
	}
	p, err := filepath.Abs("cpucap.sh")
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// pinnable skips unless this machine can pin, and returns the processors this
// test may use.
func pinnable(t *testing.T) []int {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("pinning is Linux only")
	}
	if _, err := exec.LookPath("taskset"); err != nil {
		t.Skip("no taskset on this machine")
	}
	return affinity(t, os.Getpid())
}

// run runs cpucap.sh with env added and args after it, and returns its
// standard output and error together.
func run(t *testing.T, env []string, args ...string) (string, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "bash", append([]string{script(t)}, args...)...)
	cmd.Env = append(os.Environ(), env...)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	return out.String(), err
}

// affinity returns the processors pid may use, as taskset reports them.
func affinity(t *testing.T, pid int) []int {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "taskset", "-cp", strconv.Itoa(pid)).Output()
	if err != nil {
		t.Fatalf("taskset -cp %d: %v", pid, err)
	}
	return parseList(t, string(out[bytes.LastIndexByte(out, ':')+1:]))
}

// parseList parses a processor list such as "0-3,8,10-11".
func parseList(t *testing.T, s string) []int {
	t.Helper()
	var cpus []int
	for part := range strings.SplitSeq(strings.TrimSpace(s), ",") {
		lo, hi, isRange := strings.Cut(part, "-")
		a, err := strconv.Atoi(lo)
		if err != nil {
			t.Fatalf("processor list %q: %v", s, err)
		}
		b := a
		if isRange {
			if b, err = strconv.Atoi(hi); err != nil {
				t.Fatalf("processor list %q: %v", s, err)
			}
		}
		for c := a; c <= b; c++ {
			cpus = append(cpus, c)
		}
	}
	return cpus
}

func format(cpus []int) string {
	s := make([]string, len(cpus))
	for i, c := range cpus {
		s[i] = strconv.Itoa(c)
	}
	return strings.Join(s, ",")
}

// shownAffinity is a command that prints the processors it may use.
var shownAffinity = []string{"bash", "-c", `taskset -cp $$`}

func TestACommandGetsNoMoreProcessorsThanTheCapAndOnlyItsOwn(t *testing.T) {
	mine := pinnable(t)
	if len(mine) < 3 {
		t.Skipf("this test may use %d processors, too few to show a cap of 2", len(mine))
	}
	out, err := run(t, []string{"IQKVS_MAXPROCS=2"}, shownAffinity...)
	if err != nil {
		t.Fatalf("cpucap.sh failed: %v\n%s", err, out)
	}
	got := parseList(t, out[strings.LastIndexByte(out, ':')+1:])
	if len(got) != 2 {
		t.Errorf("under a cap of 2 the command may use %v, want two processors", got)
	}
	for _, c := range got {
		if !slices.Contains(mine, c) {
			t.Errorf("the command was given processor %d, which its caller may not use (%v)", c, mine)
		}
	}
}

func TestACallerInsideTheCapKeepsItsProcessors(t *testing.T) {
	mine := pinnable(t)
	one := strconv.Itoa(mine[len(mine)-1])
	cmd := exec.CommandContext(t.Context(), "taskset", append([]string{"-c", one, "bash", script(t)}, shownAffinity...)...)
	cmd.Env = append(os.Environ(), "IQKVS_MAXPROCS=2")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("cpucap.sh failed: %v\n%s", err, out)
	}
	if got := strings.TrimSpace(string(out[bytes.LastIndexByte(out, ':')+1:])); got != one {
		t.Errorf("a caller confined to processor %s ran its command on %s", one, got)
	}
}

func TestZeroMeansNoLimit(t *testing.T) {
	mine := pinnable(t)
	out, err := run(t, []string{"IQKVS_MAXPROCS=0"}, shownAffinity...)
	if err != nil {
		t.Fatalf("cpucap.sh failed: %v\n%s", err, out)
	}
	if got := parseList(t, out[strings.LastIndexByte(out, ':')+1:]); !slices.Equal(got, mine) {
		t.Errorf("with no limit the command may use %v, want its caller's %v", got, mine)
	}
}

func TestPidPinsEveryThreadOfARunningProcess(t *testing.T) {
	mine := pinnable(t)
	if len(mine) < 3 {
		t.Skipf("this test may use %d processors, too few to show a cap of 2", len(mine))
	}
	// A Go program, so that the process has several threads to pin.
	sleeper := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestHelperSleep$")
	sleeper.Env = append(os.Environ(), "CPUCAP_HELPER_SLEEP=1")
	if err := sleeper.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sleeper.Process.Kill(); _ = sleeper.Wait() })
	pid := sleeper.Process.Pid

	out, err := run(t, []string{"IQKVS_MAXPROCS=2"}, "--pid", strconv.Itoa(pid))
	if err != nil {
		t.Fatalf("cpucap.sh --pid failed: %v\n%s", err, out)
	}
	list, ok := strings.CutPrefix(strings.TrimSpace(out), "pinned ")
	if !ok {
		t.Fatalf("cpucap.sh --pid printed %q, want \"pinned <processors>\"", out)
	}
	want := parseList(t, list)
	if len(want) != 2 {
		t.Errorf("--pid chose %v, want two processors", want)
	}
	tasks, err := os.ReadDir("/proc/" + strconv.Itoa(pid) + "/task")
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) < 2 {
		t.Logf("the helper has %d thread(s)", len(tasks))
	}
	for _, task := range tasks {
		tid, _ := strconv.Atoi(task.Name())
		if got := affinity(t, tid); !slices.Equal(got, want) {
			t.Errorf("thread %d may use %v after --pid chose %v", tid, got, want)
		}
	}

	out, err = run(t, []string{"IQKVS_MAXPROCS=2"}, "--pid", strconv.Itoa(pid))
	if err != nil || strings.TrimSpace(out) != "within 2" {
		t.Errorf("a second --pid on the pinned process printed %q (%v), want \"within 2\"", out, err)
	}
	out, err = run(t, []string{"IQKVS_MAXPROCS=0"}, "--pid", strconv.Itoa(pid))
	if err != nil || strings.TrimSpace(out) != "unlimited" {
		t.Errorf("--pid with no limit printed %q (%v), want \"unlimited\"", out, err)
	}
}

// TestHelperSleep is the process TestPidPinsEveryThreadOfARunningProcess pins.
func TestHelperSleep(t *testing.T) {
	if os.Getenv("CPUCAP_HELPER_SLEEP") == "" {
		t.Skip("run by TestPidPinsEveryThreadOfARunningProcess")
	}
	time.Sleep(time.Minute)
}

// load samples /proc/stat twice, interval apart, and returns how busy each
// processor was in between, from 0 to 1.
func load(t *testing.T, interval time.Duration) map[int]float64 {
	t.Helper()
	sample := func() map[int][2]int64 {
		b, err := os.ReadFile("/proc/stat")
		if err != nil {
			t.Skipf("cannot read /proc/stat: %v", err)
		}
		m := map[int][2]int64{}
		for line := range strings.Lines(string(b)) {
			f := strings.Fields(line)
			if len(f) < 6 || !strings.HasPrefix(f[0], "cpu") || f[0] == "cpu" {
				continue
			}
			c, err := strconv.Atoi(f[0][3:])
			if err != nil {
				continue
			}
			var total int64
			for _, v := range f[1:] {
				n, _ := strconv.ParseInt(v, 10, 64)
				total += n
			}
			idle, _ := strconv.ParseInt(f[4], 10, 64)
			wait, _ := strconv.ParseInt(f[5], 10, 64)
			m[c] = [2]int64{total, idle + wait}
		}
		return m
	}
	before := sample()
	time.Sleep(interval)
	after := sample()
	busy := map[int]float64{}
	for c, a := range after {
		b, ok := before[c]
		if dt := a[0] - b[0]; ok && dt > 0 {
			busy[c] = 1 - float64(a[1]-b[1])/float64(dt)
		}
	}
	return busy
}

func TestTheBusiestProcessorIsLeftOut(t *testing.T) {
	mine := pinnable(t)
	if len(mine) < 3 {
		t.Skipf("this test may use %d processors, too few to leave one out", len(mine))
	}
	// The machine may be shared, so the two processors that are to be chosen
	// over the busy one are the two with the most room, and the test is only
	// meaningful if they have some.
	busy := load(t, 250*time.Millisecond)
	byLoad := slices.Clone(mine)
	slices.SortStableFunc(byLoad, func(a, b int) int { return cmp.Compare(busy[a], busy[b]) })
	idle := byLoad[:2]
	if busy[idle[1]] > 0.5 {
		t.Skipf("no two of %v have room to show the choice: the least busy are %.0f%% and %.0f%% busy", mine, 100*busy[idle[0]], 100*busy[idle[1]])
	}
	// The spinner goes on the lowest-numbered of the others, so that a script
	// that took the first processors rather than the least busy would take it.
	hot := slices.Min(byLoad[2:])
	spin := exec.CommandContext(t.Context(), "taskset", "-c", strconv.Itoa(hot), "bash", "-c", "while :; do :; done")
	if err := spin.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = spin.Process.Kill(); _ = spin.Wait() })
	time.Sleep(100 * time.Millisecond)

	three := []int{hot, idle[0], idle[1]}
	slices.Sort(three)
	// Another program may still take one of the two for the length of a
	// sample; three samples that all chose the spinner's processor are not that.
	// The two chosen for their room may lose it to other work between the
	// sample above and the script's own, and on a machine busy everywhere all
	// three look alike, so a choice of the spinner's processor counts against
	// the script only when a sample taken straight after shows the processor
	// it left out with room and the spinner's busy. Otherwise the attempt says
	// nothing, and a run with no attempt that says anything is skipped.
	var chosen []string
	for range 6 {
		cmd := exec.CommandContext(t.Context(), "taskset", append([]string{"-c", format(three), "bash", script(t)}, shownAffinity...)...)
		cmd.Env = append(os.Environ(), "IQKVS_MAXPROCS=2")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("cpucap.sh failed: %v\n%s", err, out)
		}
		got := parseList(t, string(out[bytes.LastIndexByte(out, ':')+1:]))
		if !slices.Contains(got, hot) {
			return
		}
		after := load(t, 250*time.Millisecond)
		for _, c := range three {
			if !slices.Contains(got, c) && after[c] < 0.5 && after[hot] > 0.9 {
				chosen = append(chosen, format(got))
			}
		}
		if len(chosen) == 3 {
			t.Errorf("with processor %d kept busy and %v with room, a cap of 2 over %v chose the busy one every time: %v", hot, idle, three, chosen)
			return
		}
	}
	if len(chosen) == 0 {
		t.Skip("other work kept every one of the three processors busy through each attempt, so no attempt showed which the script prefers")
	}
}

func TestWithoutTasksetGOMAXPROCSIsCapped(t *testing.T) {
	sh := script(t)
	// A PATH with every tool the script uses but taskset.
	dir := t.TempDir()
	for _, tool := range []string{"bash", "env", "grep", "sleep", "awk", "sort", "head", "paste", "tr", "wc"} {
		p, err := exec.LookPath(tool)
		if err != nil {
			t.Skipf("no %s on this machine", tool)
		}
		if err := os.Symlink(p, filepath.Join(dir, tool)); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct{ caller, want string }{
		{"", "3"},
		{"GOMAXPROCS=2", "2"},
		{"GOMAXPROCS=9", "3"},
		{"GOMAXPROCS=0", "3"},
		{"GOMAXPROCS=lots", "3"},
	} {
		cmd := exec.CommandContext(t.Context(), filepath.Join(dir, "bash"), sh, "bash", "-c", `echo "$GOMAXPROCS"`)
		cmd.Env = []string{"PATH=" + dir, "IQKVS_MAXPROCS=3"}
		if c.caller != "" {
			cmd.Env = append(cmd.Env, c.caller)
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("cpucap.sh failed: %v\n%s", err, out)
		}
		if got := strings.TrimSpace(string(out)); got != c.want {
			t.Errorf("with %q and a cap of 3 and no taskset, the command saw GOMAXPROCS %q, want %s", c.caller, got, c.want)
		}
		cmd = exec.CommandContext(t.Context(), filepath.Join(dir, "bash"), sh, "--pid", strconv.Itoa(os.Getpid()))
		cmd.Env = []string{"PATH=" + dir, "IQKVS_MAXPROCS=3"}
		if out, err := cmd.CombinedOutput(); err != nil || strings.TrimSpace(string(out)) != "unpinned" {
			t.Errorf("--pid without taskset printed %q (%v), want \"unpinned\"", out, err)
		}
	}
}

func TestAMalformedCapIsRefused(t *testing.T) {
	for _, v := range []string{"lots", "-1", "1.5", " 4"} {
		out, err := run(t, []string{"IQKVS_MAXPROCS=" + v}, "true")
		if err == nil {
			t.Errorf("IQKVS_MAXPROCS=%q was accepted", v)
			continue
		}
		if !strings.Contains(out, "IQKVS_MAXPROCS") {
			t.Errorf("IQKVS_MAXPROCS=%q was refused without naming the variable: %s", v, out)
		}
	}
	if out, err := run(t, nil); err == nil || !strings.Contains(out, "usage") {
		t.Errorf("no command was accepted: %v %s", err, out)
	}
	if out, err := run(t, nil, "--pid", "x"); err == nil || !strings.Contains(out, "usage") {
		t.Errorf("--pid x was accepted: %v %s", err, out)
	}
}
