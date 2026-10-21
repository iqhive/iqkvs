package machine

import (
	"testing"
	"time"
)

// TestAProcessNameWithSpacesAndBracketsDoesNotShiftTheColumns holds the one
// parsing rule that decides whether a share belongs to the process it is
// recorded against.
//
// The kernel writes a process's name between brackets in the middle of the
// line, unescaped, and an editor or a shell wrapper puts spaces and brackets
// in its own name as a matter of course. Splitting the line on spaces would
// put the name's own words where the state and the parent belong and read two
// later columns as the processor times, so a busy neighbour would be recorded
// with somebody else's figures.
func TestAProcessNameWithSpacesAndBracketsDoesNotShiftTheColumns(t *testing.T) {
	fields := "R 1234 0 0 0 -1 4194304 0 0 0 0 700 300 11 13 20 0 1 0 100 0 0"
	for _, c := range []struct {
		name    string
		command string
	}{
		{"an ordinary name", "redis-server"},
		{"a name with a space", "my program"},
		{"a name with brackets in it", "my (program) (2)"},
	} {
		p, ok := parseProcessStat("42 (" + c.command + ") " + fields)
		if !ok {
			t.Errorf("%s: the line did not parse", c.name)
			continue
		}
		if p.command != c.command {
			t.Errorf("%s: read the command as %q", c.name, p.command)
		}
		if p.parent != 1234 {
			t.Errorf("%s: read the parent as %d", c.name, p.parent)
		}
		if p.ticks != 1000 {
			t.Errorf("%s: read the processor time as %d, and the two columns hold 700 and 300", c.name, p.ticks)
		}
	}

	if _, ok := parseProcessStat("42 (truncated"); ok {
		t.Error("a line with no closing bracket was read as a process")
	}
}

// TestAProcessWithNoEarlierReadingIsLeftOut is what keeps a share a share of
// the interval.
//
// A process that started during the sample has no reading to difference
// against, and crediting it with the whole of its counter would report a
// process that has run for an hour as having spent that hour inside a fifth of
// a second. It contributes nothing to this sample and is in the next one.
func TestAProcessWithNoEarlierReadingIsLeftOut(t *testing.T) {
	at := time.Now()
	// A machine of ten processors over an interval the counters say is a
	// hundred ticks long, so one processor's worth of work is ten ticks.
	first := snapshot{
		counters:  Counters{At: at, Total: 1000, Busy: 100, Own: 0, Read: true},
		processes: map[int]process{7: {parent: 1, command: "old", ticks: 500}},
	}
	second := snapshot{
		counters: Counters{At: at.Add(time.Second), Total: 1100, Busy: 180, Own: 20, Read: true},
		processes: map[int]process{
			7: {parent: 1, command: "old", ticks: 530},
			8: {parent: 1, command: "new", ticks: 900},
		},
	}

	neighbours, busy, other := share(first, second, 10)
	if len(neighbours) != 1 || neighbours[0].Command != "old" {
		t.Fatalf("the sample names %v, and only the process with two readings can have a share", neighbours)
	}
	if got, want := neighbours[0].CPU, 300.0; got != want {
		t.Errorf("the neighbour's share is %.0f%% and its thirty ticks of a hundred on ten processors are %.0f%%", got, want)
	}
	if got, want := busy, 3.0; got != want {
		t.Errorf("the named total is %.2f processors, want %.2f", got, want)
	}
	// Eighty of the hundred ticks were busy, which is eight processors, and
	// twenty of them were this run's own.
	if got, want := other, 6.0; got != want {
		t.Errorf("the work that is not this run's is %.2f processors, want %.2f", got, want)
	}
}

// TestASampleWithoutCountersSaysSoRatherThanReportingAnIdleMachine holds the
// difference between a machine that was doing nothing and a machine nothing
// could be read from, because the two produce the same zeroes.
func TestASampleWithoutCountersSaysSoRatherThanReportingAnIdleMachine(t *testing.T) {
	at := time.Now()
	unread := snapshot{counters: Counters{At: at}, processes: map[int]process{
		7: {parent: 1, command: "busy", ticks: 500},
	}}
	later := snapshot{counters: Counters{At: at.Add(time.Second)}, processes: map[int]process{
		7: {parent: 1, command: "busy", ticks: 5000},
	}}
	neighbours, busy, other := share(unread, later, 10)
	if len(neighbours) != 0 || busy != 0 || other != 0 {
		t.Errorf("a sample with no counters reported %v, %v and %v", neighbours, busy, other)
	}
}

// TestTheSharesAreInTheProcessorsTheKernelCounts holds the scale every share
// is taken at to the processors the kernel's totals are summed over.
//
// The case is refbox-amd64's: a container that may run on sixty-four of its
// host's ninety-six processors, so the runtime counts sixty-four while
// /proc/stat sums the ticks of all ninety-six. Over an interval of twenty ticks
// a processor, thirty processors busy are six hundred ticks of the 1,920 the
// kernel accounted for. Read against sixty-four processors that is twenty, and
// a run of forty-four that needs twenty free would start beside twenty-five
// processors of other work.
func TestTheSharesAreInTheProcessorsTheKernelCounts(t *testing.T) {
	const host, visible, ticks = 96, 64, 20
	at := time.Now()
	first := snapshot{
		counters:  Counters{At: at, Total: 0, Busy: 0, Own: 0, Processors: host, Read: true},
		processes: map[int]process{7: {parent: 1, command: "neighbour", ticks: 0}},
	}
	second := snapshot{
		counters:  Counters{At: at.Add(200 * time.Millisecond), Total: host * ticks, Busy: 30 * ticks, Own: 5 * ticks, Processors: host, Read: true},
		processes: map[int]process{7: {parent: 1, command: "neighbour", ticks: 10 * ticks}},
	}

	neighbours, busy, other := share(first, second, visible)
	if len(neighbours) != 1 || neighbours[0].CPU != 1000 {
		t.Errorf("a neighbour busy on ten processors is recorded as %v, want 1000%%", neighbours)
	}
	if busy != 10 {
		t.Errorf("the named work is %.2f processors, want 10", busy)
	}
	if other != 25 {
		t.Errorf("thirty processors busy, five of them this run's, is %.2f processors of other work, want 25", other)
	}
	l := Load{CPUs: visible, Busy: busy, Other: other}
	if !l.ContendedAt(44) {
		t.Error("a run of forty-four on sixty-four processors started beside twenty-five processors of other work")
	}

	w := occupancy(Load{CPUs: visible, Counters: first.counters}, Load{CPUs: visible, Counters: second.counters})
	if !w.Measured || w.Busy != 30 || w.Own != 5 || w.Other != 25 {
		t.Errorf("the run's window is %+v, want thirty processors busy, five of them its own", w)
	}
}

// TestTheKernelsTotalsAreCountedByTheirProcessorLines reads the processor
// count from the per-processor lines of /proc/stat, which are what the first
// line sums, and not from the first line itself or any other.
func TestTheKernelsTotalsAreCountedByTheirProcessorLines(t *testing.T) {
	raw := "cpu  100 0 50 800 50 0 0 0 0 0\n" +
		"cpu0 50 0 25 400 25 0 0 0 0 0\n" +
		"cpu1 50 0 25 400 25 0 0 0 0 0\n" +
		"cpu2 0 0 0 0 0 0 0 0 0 0\n" +
		"intr 12345 0 0\n" +
		"ctxt 999\n" +
		"btime 1\n" +
		"processes 5\n" +
		"procs_running 1\n" +
		"procs_blocked 0\n"
	total, busy, processors, ok := parseStat(raw)
	if !ok {
		t.Fatal("a well-formed /proc/stat did not parse")
	}
	if total != 1000 || busy != 150 {
		t.Errorf("read a total of %d and a busy of %d, want 1000 and 150", total, busy)
	}
	if processors != 3 {
		t.Errorf("counted %d processors, and the text lists cpu0 to cpu2", processors)
	}

	for _, bad := range []string{"", "intr 1\n", "cpu  1 2 x 4 5 6\n"} {
		if _, _, _, ok := parseStat(bad); ok {
			t.Errorf("%q parsed as the kernel's totals", bad)
		}
	}
}

func TestGuestTimeIsCountedOnce(t *testing.T) {
	// Each processor ran 100 ticks of user time, 70 of them a guest's, and 10
	// of nice, 4 of them a guest's, beside 25 of system time, 400 idle and 15
	// waiting: 550 ticks in all, 135 of them busy.
	raw := "cpu  200 20 50 800 30 0 0 0 140 8\n" +
		"cpu0 100 10 25 400 15 0 0 0 70 4\n" +
		"cpu1 100 10 25 400 15 0 0 0 70 4\n"
	total, busy, processors, ok := parseStat(raw)
	if !ok || processors != 2 {
		t.Fatalf("parseStat read %d processors, ok %v", processors, ok)
	}
	if total != 1100 || busy != 270 {
		t.Errorf("the machine's totals are %d and %d busy, want 1100 and 270", total, busy)
	}
	total, busy, found := sumProcessors(raw, []int{1})
	if found != 1 || total != 550 || busy != 135 {
		t.Errorf("processor 1's totals are %d and %d busy, over %d processors, want 550 and 135 over one", total, busy, found)
	}
}
