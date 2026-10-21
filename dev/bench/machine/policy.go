package machine

import (
	"bufio"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
)

// JobLoad separates competing work on an explicitly allocated CPU set from
// unrelated activity elsewhere on a shared machine.
//
// A launcher may declare its allocation through IQKVS_JOB_CPUS and an
// optional IQKVS_JOB_ID. This is a caller-provided contract, not evidence
// that the CPUs are exclusive. Admission still measures competing work.
// Machine-wide figures remain in the record as context.
type JobLoad struct {
	// ID is the job's token, IQKVS_JOB_ID, which the launcher and the
	// tool's own record of the run name the job by.
	ID string `json:"id,omitempty"`
	// CPUs is IQKVS_JOB_CPUS as the tool set it, and Count is how many
	// processors it names.
	CPUs  string `json:"cpus"`
	Count int    `json:"count"`
	// Share is the work on those processors over the sample.
	Share
	// Measured is false when the processors could not be judged, and
	// Unjudged then says why; the run is judged on the whole machine instead.
	Measured bool   `json:"measured"`
	Unjudged string `json:"unjudged,omitempty"`
}

// Share is the work the kernel accounted on some processors over an
// interval, in processors: all of it, the part this run's own processes did,
// and the rest.
type Share struct {
	Busy  float64 `json:"busy_cpus"`
	Own   float64 `json:"own_cpus"`
	Other float64 `json:"other_cpus"`
}

// jobSpare is how much other work the processors of a job of count may carry
// beside a run of procs before the run is short of the processors it uses:
// the ones it leaves, and never less than [jobAllowance].
func jobSpare(count, procs int) float64 { return max(float64(count-procs), jobAllowance) }

// jobAllowance is the least other work a job's processors may carry and
// still count as free, in processors summed over all of them, which decides
// admission for a run that uses every processor of its job. It is also the
// most a run's record allows over the run, whatever the run leaves spare,
// before it calls the run contended.
//
// It is not zero because the kernel accounts its interrupts and its
// per-processor threads as busy time on every processor without charging them
// to any process, so they are in no run's own time, and because a process's
// time and a processor's are counted in whole ticks that do not fall on the
// same instants.
const jobAllowance = 0.5

// job is the managed allocation this process runs in, as the tool's
// environment names it.
type job struct {
	id   string
	cpus string
	// list is the processors cpus names, in order and each once.
	list []int
	// unjudged says why the job's processors cannot be judged, or is empty.
	unjudged string
}

// policyJob reads the job this process runs in from getenv, and checks it
// against allowed, the processors this process may use as
// /proc/self/status's Cpus_allowed_list gives them. It returns nil outside a
// job, which is wherever IQKVS_JOB_CPUS is unset: on every host the tool
// does not cover, in a light job of the tool, which shares its processors
// with the other light jobs and names none, and under a CPU quota, where the
// tool pins nothing.
//
// A job whose processors do not include every processor this process may use
// is not judged on them. This process's own time, and its children's, is
// what is taken off the processors' busy time to leave other work, and time
// it spent on a processor outside the job would be taken off work on the job's
// processors that it did not do.
func policyJob(getenv func(string) string, allowed string) *job {
	cpus := getenv("IQKVS_JOB_CPUS")
	if cpus == "" {
		return nil
	}
	j := &job{id: getenv("IQKVS_JOB_ID"), cpus: cpus}
	list, err := parseCPUList(cpus)
	if err != nil {
		j.unjudged = "IQKVS_JOB_CPUS cannot be read: " + err.Error()
		return j
	}
	j.list = list
	mine, err := parseCPUList(allowed)
	if err != nil {
		j.unjudged = "the processors this process may use cannot be read: " + err.Error()
		return j
	}
	for _, c := range mine {
		if !slices.Contains(list, c) {
			j.unjudged = fmt.Sprintf("this process may run on processor %d, which IQKVS_JOB_CPUS does not name, "+
				"so its own work cannot be told apart from other work on the job's processors", c)
			return j
		}
	}
	return j
}

// currentJob is [policyJob] for this process.
func currentJob() *job { return policyJob(os.Getenv, allowedCPUs()) }

// allowedCPUs returns the processors this process may use, in the form
// /proc/self/status gives them, or nothing where it cannot be read.
func allowedCPUs() string {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return ""
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if list, ok := strings.CutPrefix(sc.Text(), "Cpus_allowed_list:"); ok {
			return strings.TrimSpace(list)
		}
	}
	return ""
}

// parseCPUList reads a processor list such as "16-27,48-59", the form the
// kernel and launchers both write, into the processors it names, in order and
// each once.
func parseCPUList(s string) ([]int, error) {
	if strings.TrimSpace(s) == "" {
		return nil, fmt.Errorf("the list %q is empty", s)
	}
	var list []int
	for part := range strings.SplitSeq(strings.TrimSpace(s), ",") {
		lo, hi, isRange := strings.Cut(part, "-")
		a, err := strconv.Atoi(lo)
		if err != nil || a < 0 {
			return nil, fmt.Errorf("%q in the list %q is not a processor", part, s)
		}
		b := a
		if isRange {
			if b, err = strconv.Atoi(hi); err != nil || b < a {
				return nil, fmt.Errorf("%q in the list %q is not a range of processors", part, s)
			}
		}
		for c := a; c <= b; c++ {
			list = append(list, c)
		}
	}
	slices.Sort(list)
	return slices.Compact(list), nil
}

// sumProcessors adds up the per-processor lines of /proc/stat, raw, for the
// processors in cpus alone: their total time, the busy part of it, as
// [statColumns] counts it for the machine, and how many of them the text
// lists.
func sumProcessors(raw string, cpus []int) (total, busy uint64, found int) {
	for line := range strings.Lines(raw) {
		fields := strings.Fields(line)
		if len(fields) < 6 || !strings.HasPrefix(fields[0], "cpu") {
			continue
		}
		c, err := strconv.Atoi(fields[0][len("cpu"):])
		if err != nil || !slices.Contains(cpus, c) {
			continue
		}
		t, b, ok := statColumns(fields[1:])
		if !ok {
			continue
		}
		total += t
		busy += b
		found++
	}
	return total, busy, found
}

// jobLoad judges the job's processors between two readings of the counters.
func jobLoad(j *job, first, second Counters) *JobLoad {
	if j == nil {
		return nil
	}
	l := &JobLoad{ID: j.id, CPUs: j.cpus, Count: len(j.list), Unjudged: j.unjudged}
	switch {
	case l.Unjudged != "":
	case !first.Read || !second.Read:
		l.Unjudged = "the kernel's processor counters could not be read"
	case first.JobProcessors != l.Count || second.JobProcessors != l.Count:
		l.Unjudged = fmt.Sprintf("/proc/stat lists %d of the %d processors IQKVS_JOB_CPUS names", min(first.JobProcessors, second.JobProcessors), l.Count)
	default:
		s, ok := jobShare(first, second)
		if !ok {
			l.Unjudged = "the counters of the job's processors did not advance between the two readings"
			break
		}
		l.Share, l.Measured = s, true
	}
	return l
}

// jobShare is the work on the job's processors between two readings, in
// processors, with this run's own time, the process and every child it has
// waited for, taken off the busy time to leave the rest. The run's own time is
// all on the job's processors, because the tool pinned it there and its
// children inherit the pin, which [policyJob] checks.
func jobShare(first, second Counters) (Share, bool) {
	if second.JobTotal <= first.JobTotal || second.JobBusy < first.JobBusy || second.Own < first.Own || second.JobProcessors == 0 {
		return Share{}, false
	}
	scale := float64(second.JobProcessors) / float64(second.JobTotal-first.JobTotal)
	s := Share{
		Busy: float64(second.JobBusy-first.JobBusy) * scale,
		Own:  float64(second.Own-first.Own) * scale,
	}
	s.Other = max(s.Busy-s.Own, 0)
	return s, true
}
