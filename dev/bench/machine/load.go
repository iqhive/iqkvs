package machine

import (
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// Load is what else the machine was doing.
//
// A benchmark on a shared machine measures the benchmark and its neighbours.
// This is not a detail that can be corrected for afterwards: a run that
// competed for cores produced numbers about a contended machine, and the only
// honest thing to do is record that and refuse to treat them as measurements
// of the code.
//
// Every share here is taken over an interval rather than read off a counter.
// The first version of this asked ps for pcpu, which is a process's average
// over its whole life: a neighbour that had been busy since the morning and a
// neighbour saturating a core right now were the same number, and across a
// campaign's samples the figures did not move at all. A share over an interval
// is a statement about the moment the sample was taken, which is the only kind
// of statement a sample can honestly make.
type Load struct {
	// Average1, Average5 and Average15 are the kernel's load averages.
	Average1  float64 `json:"average_1"`
	Average5  float64 `json:"average_5"`
	Average15 float64 `json:"average_15"`

	CPUs int `json:"cpus"`
	// Neighbours are the other processes using a processor's worth of time,
	// named so that a contended run says who it was contending with.
	Neighbours []Neighbour `json:"neighbours,omitempty"`
	// Busy is how much processor time the neighbours were using, as a fraction
	// of one processor. Its shares are taken over every processor the kernel's
	// totals count, so a listed process's work counts on whichever of them it
	// ran. Work in a namespace this process cannot list, such as the host's
	// outside a container, is in Other and the load averages and not here.
	Busy float64 `json:"busy_cpus"`
	// Other is every processor's worth of work the kernel was doing over the
	// sample that this run's own processes did not do.
	//
	// It is the same quantity as Busy without the names, and it is the larger
	// of the two wherever work is running that this process cannot see: a
	// backend in a container of its own is in a process namespace this one
	// does not list, so it appears in no neighbour above while its processor
	// time is still in the kernel's own totals. A run whose window says the
	// machine was quiet is saying nothing about such a backend unless it says
	// it with this field.
	Other float64 `json:"other_cpus"`
	// Sampled is how far apart the two readings the shares are computed from
	// were taken.
	Sampled string `json:"sampled_over,omitempty"`
	// Counters is the kernel's cumulative processor time as this sample found
	// it, which is what lets two samples describe the run between them rather
	// than the machine at either end.
	Counters Counters `json:"counters"`
}

// Neighbour is one other process.
type Neighbour struct {
	Command string  `json:"command"`
	CPU     float64 `json:"cpu"`
}

// Counters is the kernel's cumulative processor time at one instant, in the
// units /proc reports it in.
//
// The units are not converted here. Every figure derived from these is a ratio
// of two of them, so the tick length cancels and nothing has to assume what it
// is; a conversion would put a constant in the record that no reader could
// check.
type Counters struct {
	// At is when the counters were read, which is the only clock the shares
	// over a window are divided by.
	At time.Time `json:"at"`
	// Total is all the processor time the machine has accounted for, idle
	// included, and Busy is that less the idle and the waiting.
	Total uint64 `json:"total"`
	Busy  uint64 `json:"busy"`
	// Own is this process and every child it has waited for, which over a run
	// is the benchmark itself.
	Own uint64 `json:"own"`
	// Processors is how many processors Total and Busy are summed over, which
	// is the number of per-processor lines /proc/stat lists. A difference of
	// Total divided by it is one processor's ticks over the interval, so it is
	// what converts ticks to processors. It can be more than [Load.CPUs]: a
	// process confined to some of the machine's processors, as a container
	// given a processor set is, still reads the kernel's totals for all of
	// them. Zero means the lines could not be counted.
	Processors int `json:"processors,omitempty"`
	// Read is false when the kernel's counters could not be read at all, so
	// that a window over two such samples says it measured nothing rather than
	// reporting an idle machine.
	Read bool `json:"read"`
}

// sampleInterval is how far apart the two readings of a sample are taken.
//
// It is the shortest interval over which a process's tick counter says
// something: the counters advance in whole ticks, so a much shorter interval
// would round most neighbours to nothing and the rest to a figure the interval
// chose. It is spent twice per run, before and after, and a run costs minutes.
const sampleInterval = 200 * time.Millisecond

// CaptureLoad samples what else is running.
func CaptureLoad() Load {
	l := Load{CPUs: runtime.NumCPU()}

	if raw, err := os.ReadFile("/proc/loadavg"); err == nil {
		fields := strings.Fields(string(raw))
		if len(fields) >= 3 {
			l.Average1, _ = strconv.ParseFloat(fields[0], 64)
			l.Average5, _ = strconv.ParseFloat(fields[1], 64)
			l.Average15, _ = strconv.ParseFloat(fields[2], 64)
		}
	}

	first := readProcesses()
	time.Sleep(sampleInterval)
	second := readProcesses()
	return l.between(first, second)
}

func (l Load) between(first, second snapshot) Load {
	l.Counters = second.counters
	l.Sampled = second.counters.At.Sub(first.counters.At).Round(time.Millisecond).String()
	l.Neighbours, l.Busy, l.Other = share(first, second, l.CPUs)
	return l
}

// snapshot is one reading of every process this one can see, with the
// machine's own totals beside it so that a share can be taken without knowing
// how long a tick is.
type snapshot struct {
	counters  Counters
	processes map[int]process
}

// process is one entry of a snapshot.
type process struct {
	parent  int
	command string
	ticks   uint64
}

func readProcesses() snapshot {
	s := snapshot{processes: map[int]process{}}
	s.counters = readCounters()

	entries, err := os.ReadDir("/proc")
	if err != nil {
		return s
	}
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		raw, err := os.ReadFile("/proc/" + e.Name() + "/stat")
		if err != nil {
			// A process that exits between the listing and the read is the
			// ordinary case rather than an error, and one that has no entry in
			// the second reading simply contributes nothing to the sample.
			continue
		}
		if p, ok := parseProcessStat(string(raw)); ok {
			s.processes[pid] = p
		}
	}
	return s
}

// parseProcessStat reads one /proc/<pid>/stat line.
//
// The command is in brackets and may itself contain brackets and spaces, so
// the fields are counted from the last closing bracket rather than split on
// spaces from the start. A process called "(my program) (2)" would otherwise
// shift every field after it and the times read would belong to another
// column.
func parseProcessStat(raw string) (process, bool) {
	opened := strings.IndexByte(raw, '(')
	closed := strings.LastIndexByte(raw, ')')
	if opened < 0 || closed < opened {
		return process{}, false
	}
	command := raw[opened+1 : closed]
	fields := strings.Fields(raw[closed+1:])
	// The fields after the command are the state, the parent, and so on, so
	// the parent is the second of them and the two processor times are the
	// twelfth and thirteenth.
	if len(fields) < 13 {
		return process{}, false
	}
	parent, err := strconv.Atoi(fields[1])
	if err != nil {
		return process{}, false
	}
	user, err1 := strconv.ParseUint(fields[11], 10, 64)
	system, err2 := strconv.ParseUint(fields[12], 10, 64)
	if err1 != nil || err2 != nil {
		return process{}, false
	}
	return process{parent: parent, command: command, ticks: user + system}, true
}

// This run's own is this process plus every child it has waited for, which is
// where the benchmark's time lands: the subprocess that runs the cells is gone
// by the time the second sample is taken, so counting only live processes
// would attribute the whole of a run to its neighbours.
func readCounters() Counters {
	at := time.Now()
	raw, err := os.ReadFile("/proc/stat")
	if err != nil {
		return Counters{At: at}
	}
	self, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		self = nil
	}
	return countersFrom(at, string(raw), string(self))
}

func countersFrom(at time.Time, stat, self string) Counters {
	c := Counters{At: at}
	var ok bool
	if c.Total, c.Busy, c.Processors, ok = parseStat(stat); !ok {
		return c
	}

	closed := strings.LastIndexByte(self, ')')
	if closed < 0 {
		return c
	}
	selfFields := strings.Fields(self[closed+1:])
	// The two after this process's own times are the same times summed over
	// the children it has reaped.
	if len(selfFields) < 15 {
		return c
	}
	for _, i := range []int{11, 12, 13, 14} {
		v, perr := strconv.ParseUint(selfFields[i], 10, 64)
		if perr != nil {
			return c
		}
		c.Own += v
	}
	c.Read = true
	return c
}

// parseStat reads the machine's processor time from the text of /proc/stat:
// the total and the busy part of it from the first line, which sums every
// processor, and how many processors that is from the per-processor lines
// after it.
func parseStat(raw string) (total, busy uint64, processors int, ok bool) {
	first, rest, _ := strings.Cut(raw, "\n")
	fields := strings.Fields(first)
	if len(fields) < 6 || fields[0] != "cpu" {
		return 0, 0, 0, false
	}
	if total, busy, ok = statColumns(fields[1:]); !ok {
		return 0, 0, 0, false
	}
	for _, line := range strings.SplitAfter(rest, "\n") {
		if len(line) > 3 && strings.HasPrefix(line, "cpu") && line[3] >= '0' && line[3] <= '9' {
			processors++
		}
	}
	return total, busy, processors, true
}

// statColumns sums the columns of one processor line of /proc/stat, the
// fields after its name: all the time they account for, and the busy part of
// it.
func statColumns(fields []string) (total, busy uint64, ok bool) {
	const idle, iowait, guest, guestNice = 3, 4, 8, 9
	for i, f := range fields {
		v, err := strconv.ParseUint(f, 10, 64)
		if err != nil {
			return 0, 0, false
		}
		if i == guest || i == guestNice {
			continue
		}
		total += v
		if i != idle && i != iowait {
			busy += v
		}
	}
	return total, busy, true
}

// share turns two readings into the processors' worth of work each neighbour
// was doing, and the totals with and without the names.
func share(first, second snapshot, cpus int) ([]Neighbour, float64, float64) {
	total := second.counters.Total - first.counters.Total
	processors := countedOver(second.counters, cpus)
	if !first.counters.Read || !second.counters.Read || total == 0 || processors == 0 {
		return nil, 0, 0
	}
	scale := float64(processors) / float64(total)

	mine := ownProcesses(second.processes)
	// One tenth of a processor is the floor. Below that a process is idle
	// bookkeeping, and listing it would bury the one that matters.
	const floor = 0.1

	var others []Neighbour
	named := 0.0
	for pid, p := range second.processes {
		if mine[pid] {
			continue
		}
		was, seen := first.processes[pid]
		if !seen || p.ticks < was.ticks {
			// A process that started during the sample, or one whose identity
			// was reused, has no earlier reading to difference against and is
			// left out rather than credited with its whole life.
			continue
		}
		cpu := float64(p.ticks-was.ticks) * scale
		if cpu < floor {
			continue
		}
		others = append(others, Neighbour{Command: p.command, CPU: cpu * 100})
		named += cpu
	}
	sort.Slice(others, func(i, j int) bool { return others[i].CPU > others[j].CPU })
	if len(others) > 10 {
		others = others[:10]
	}

	busy := float64(second.counters.Busy-first.counters.Busy) * scale
	own := float64(second.counters.Own-first.counters.Own) * scale
	return others, named, max(busy-own, 0)
}

// countedOver is how many processors a difference of c's totals is summed
// over: the per-processor lines the kernel listed, or, where they could not be
// counted, cpus.
func countedOver(c Counters, cpus int) int {
	if c.Processors > 0 {
		return c.Processors
	}
	return cpus
}

// ownProcesses returns this process and everything descended from it.
//
// The parent is included as well, because a run started from make or from go
// run has a parent that is waiting on it and is not other work. The walk
// repeats until nothing new is found, because the process doing the measuring
// is a grandchild of this one and a deeper tree is not a special case.
func ownProcesses(processes map[int]process) map[int]bool {
	mine := map[int]bool{os.Getpid(): true, os.Getppid(): true}
	for {
		found := false
		for pid, p := range processes {
			if !mine[pid] && mine[p.parent] {
				mine[pid] = true
				found = true
			}
		}
		if !found {
			return mine
		}
	}
}

// Contended reports whether the machine was busy enough with other work that
// the run's numbers describe the contention rather than the code.
//
// A run needs [harness.MaxProcs] processors free of other work, which is what
// it will use, so that is the rule: a machine with fewer than that many
// processors to spare is contended however many it has in total. The doc
// comment here used to describe a threshold of a quarter of the processors,
// which is not what any version of this computed.
//
// Three readings are asked, because they miss different things. The neighbour
// sample misses work that is not one process and work in a namespace this
// process cannot list. The kernel's own totals see both of those and name
// neither. The one-minute average misses work that started in the last minute,
// and sees work that is waiting for a disk rather than for a processor. A run
// that starts on any one of them alone can find the processors it counted on
// already taken.
//
// The processors free are counted from CPUs, which is only those this process
// may use, and the load average and the kernel's totals count work wherever on
// the machine it ran, as the neighbour sample does for any process it can list.
// Where the two differ, as in a container given some of its host's
// processors, work on a processor the run may not use counts against the run
// as well, so the rule is stricter there than the run's own processors need,
// and never looser.
func (l Load) Contended() bool { return l.ContendedAt(harness.MaxProcs) }

// ContendedAt is [Load.Contended] for a run that uses procs processors rather
// than [harness.MaxProcs], which is a run the runner was told may take more
// of the machine than the default: the rule is the same, and only the number
// of processors a run needs free changes with it.
func (l Load) ContendedAt(procs int) bool {
	if l.CPUs == 0 {
		return false
	}
	free := float64(l.CPUs) - float64(procs)
	return l.Busy > free || l.Other > free || l.Average1 > free
}

// Describe renders the load for a person, naming what was running.
func (l Load) Describe() string {
	var b strings.Builder
	switch n := l.Counters.Processors; {
	case n > l.CPUs:
		fmt.Fprintf(&b, "load average %.2f, %.2f, %.2f over %d processors, %d of them this run's to use",
			l.Average1, l.Average5, l.Average15, n, l.CPUs)
	default:
		fmt.Fprintf(&b, "load average %.2f, %.2f, %.2f over %d processors",
			l.Average1, l.Average5, l.Average15, l.CPUs)
	}
	if l.Counters.Read {
		fmt.Fprintf(&b, "; %.1f processors' worth of work that is not this run's, over %s", l.Other, l.Sampled)
	}
	if len(l.Neighbours) == 0 {
		b.WriteString("; no other process on this one's own list was busy")
		return b.String()
	}
	fmt.Fprintf(&b, "; %.1f of it in processes this run can name:", l.Busy)
	for _, n := range l.Neighbours {
		fmt.Fprintf(&b, " %s (%.0f%%)", n.Command, n.CPU)
	}
	return b.String()
}

// Window is the load before and after a run.
//
// Both ends are recorded because work that starts during a run is exactly the
// case a single sample misses, and it is the case that produces a result
// nobody can explain later.
type Window struct {
	Before Load `json:"before"`
	After  Load `json:"after"`
	// During is what the machine spent between the two samples, which is the
	// run itself rather than the moments either side of it.
	During Occupancy `json:"during"`

	Contended bool `json:"contended"`
	// Note says in words what the reader should conclude.
	Note string `json:"note"`
}

// Occupancy is what the machine spent over a whole run.
//
// A sample at each end says what the machine was doing at two instants, and a
// run is what happened between them: work that started after the first sample
// and finished before the second is invisible to both, and the backend a
// remote suite is measuring is idle at both ends by construction. This is the
// mean over the interval, taken from counters that advance whether or not
// anything is looking, so it covers the whole of the run and includes work no
// process listing here can name.
type Occupancy struct {
	// Over is the wall clock between the two samples.
	Over string `json:"over"`
	// Busy, Own and Other are means over that interval, in processors: all the
	// work the machine did, the part of it this run did, and the rest.
	Busy  float64 `json:"busy_cpus"`
	Own   float64 `json:"own_cpus"`
	Other float64 `json:"other_cpus"`
	// Measured is false when either end's counters could not be read, so that
	// zeroes here are never read as a quiet machine.
	Measured bool `json:"measured"`
}

// NewWindow builds the record from two samples.
func NewWindow(before, after Load) Window { return NewWindowAt(before, after, harness.MaxProcs) }

// NewWindowAt is [NewWindow] for a run that used procs processors, which is
// what decides whether either end was contended; see [Load.ContendedAt].
func NewWindowAt(before, after Load, procs int) Window {
	w := Window{Before: before, After: after}
	w.During = occupancy(before, after)
	contendedBefore, contendedAfter := before.ContendedAt(procs), after.ContendedAt(procs)
	w.Contended = contendedBefore || contendedAfter

	switch {
	case contendedBefore && contendedAfter:
		w.Note = "Other work was running throughout. These numbers describe a contended machine, not this code."
	case contendedBefore:
		w.Note = "Other work was running when this started and had finished by the end, so the earlier cells are contended and the later ones are not. The run is not comparable with itself."
	case contendedAfter:
		w.Note = "Other work started during this run, so the later cells are contended and the earlier ones are not. The run is not comparable with itself."
	default:
		w.Note = "Neither end of this run found the machine short of the processors a run takes."
	}
	switch {
	case w.During.Measured:
		w.Note += fmt.Sprintf(" Over the run the machine averaged %.1f processors of work, %.1f of them this run's own.", w.During.Busy, w.During.Own)
	default:
		w.Note += " What the machine did between the two samples was not measured, so the ends are all this says."
	}
	return w
}

// readableInterval renders how long a window was.
//
// A run is minutes and its fractions of a second are noise, but a window of
// less than a second rounded to seconds would read as no window at all, and a
// test or a repair run takes exactly that long.
func readableInterval(d time.Duration) string {
	if d >= time.Second {
		return d.Round(time.Second).String()
	}
	return d.Round(time.Millisecond).String()
}

// occupancy differences the two samples' counters.
func occupancy(before, after Load) Occupancy {
	processors := countedOver(after.Counters, after.CPUs)
	if !before.Counters.Read || !after.Counters.Read || processors == 0 {
		return Occupancy{}
	}
	total := after.Counters.Total - before.Counters.Total
	if total == 0 || after.Counters.Busy < before.Counters.Busy || after.Counters.Own < before.Counters.Own {
		return Occupancy{}
	}
	scale := float64(processors) / float64(total)
	o := Occupancy{
		Over:     readableInterval(after.Counters.At.Sub(before.Counters.At)),
		Busy:     float64(after.Counters.Busy-before.Counters.Busy) * scale,
		Own:      float64(after.Counters.Own-before.Counters.Own) * scale,
		Measured: true,
	}
	o.Other = max(o.Busy-o.Own, 0)
	return o
}
