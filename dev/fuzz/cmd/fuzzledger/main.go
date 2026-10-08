// Command fuzzledger writes dev/fuzz/ledger.json.
//
// The pre-v1 exit criterion is an amount of fuzzing, so the total has to be
// recorded as it accrues rather than estimated at the end, and a total that is
// typed in by hand is a total nobody can check. Its usual mode reads the
// results file the runner wrote while it ran, one line per target that actually
// started, and records exactly those.
//
// It exists so that the ledger cannot say a target was clean when it did not
// run. A target that was skipped is recorded as skipped, a target that failed
// is recorded as failed with the corpus entries it produced, a target that
// passed without a second of mutation is recorded as unfuzzed and charged
// nothing, and a run in which no target fuzzed and none wrote a crasher is
// refused rather than written as an empty success. A run that wrote a crasher
// is always recorded, because the crasher is counted open until somebody
// closes it and a release is refused while one is.
//
// Two other modes are for the person rather than the runner, because a runner
// knows what it found and cannot know what anybody has made of it. The -open
// mode describes a crasher that is still open and changes no count; the -close
// mode records that some of them have been dealt with and is the only thing
// that lowers the open count.
//
//	go run ./dev/fuzz/cmd/fuzzledger -results out.tsv -kind smoke -note "..."
//	go run ./dev/fuzz/cmd/fuzzledger -open -corpus path/to/entry -note "..."
//	go run ./dev/fuzz/cmd/fuzzledger -close 2 -corpus a,b -note "..."
//
// # A run recorded somewhere else
//
// A runner that cannot write the ledger saves the run instead: -save names a
// directory, and the run is written there as results.tsv, the runner's results
// file as it was, and run.json, what the ledger needs besides the results and
// cannot learn afterwards, which is the date, the machine, the kind, the
// revision, the Go version, the note, the wall clock and the number of targets
// the runner set out to run. It is refused as a record would be, so a run that
// fuzzed nothing is not saved either. -from records a saved run later, from
// anywhere, as the runner would have recorded it: the charge is worked out
// again from the results, and the date, the revision and the Go version are
// the runner's rather than those of whoever records it. A run already in the
// ledger is refused, so recording one twice does not count its hours twice.
//
// Import an externally saved run with -from, then commit the ledger.
// The saved directory must contain the runner's results and metadata;
// having this tool in the tree establishes no completed campaign.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ledger is dev/fuzz/ledger.json.
//
// Every field of an existing record is named here so that rewriting the file
// preserves the records that are already in it. A field this program does not
// know about would be dropped, which is why adding one means adding it here.
type ledger struct {
	Schema        int     `json:"schema"`
	Note          string  `json:"note"`
	CPUHoursTotal float64 `json:"cpu_hours_total"`
	CrashersFound int     `json:"crashers_found"`
	CrashersOpen  int     `json:"crashers_open"`
	Runs          []run   `json:"runs"`
	// Closures are the crashers somebody has since fixed, each saying which
	// corpus entries it covers and what the defect turned out to be. A run
	// cannot write one: a runner knows what it found and cannot know whether
	// anybody has dealt with it, so an open crasher stays open until a person
	// says otherwise here.
	Closures []closure `json:"closures,omitempty"`
	// Open are the crashers nobody has dealt with yet, described. The count
	// alone says how many there are and not what they are, and a number with
	// nothing behind it is a number the next reader has to re-derive from the
	// corpus.
	Open []finding `json:"open_findings,omitempty"`
}

// finding is one open crasher, described by the person who looked at it.
type finding struct {
	Date   string   `json:"date"`
	Corpus []string `json:"corpus,omitempty"`
	Note   string   `json:"note"`
}

// closure is one report of crashers dealt with.
type closure struct {
	Date   string   `json:"date"`
	Count  int      `json:"count"`
	Corpus []string `json:"corpus,omitempty"`
	Note   string   `json:"note"`
}

// run is one session of fuzzing.
type run struct {
	Date    string `json:"date"`
	Machine string `json:"machine"`
	Kind    string `json:"kind"`
	// Revision and GoVersion are what makes a run reproducible. Go's fuzzing
	// engine takes no seed, so there is no number to record: what decides what
	// a run explores is the target, the corpus it started from and the engine
	// itself. The revision names the first two and the toolchain names the
	// third, and a crasher is traced back to the run through the corpus entry
	// it wrote, whose name is a digest of the input.
	Revision  string `json:"revision,omitempty"`
	GoVersion string `json:"go_version,omitempty"`
	// Targets names only what actually fuzzed, which means the coordinator's
	// clock showed it at least a whole second in the mutation phase. A target
	// the runner skipped is in Results with its status and is deliberately
	// not here, and so is one that failed before the clock showed a second of
	// mutation, and one that passed without the clock showing one: none of
	// them was charged any fuzzing time, and this is the field a reader skims,
	// where any of them listed among the rest reads as a target that came back
	// clean. Failed is where a target that failed before a second of mutation
	// is named, and Unfuzzed where one that passed without one is, so that
	// each is visible rather than absent. It is empty, and not missing, for a
	// run that is recorded only for the crashers it wrote.
	Targets      []string `json:"targets"`
	Failed       []string `json:"failed,omitempty"`
	Skipped      []string `json:"skipped,omitempty"`
	Unfuzzed     []string `json:"unfuzzed,omitempty"`
	Results      []result `json:"results,omitempty"`
	WallMinutes  float64  `json:"wall_minutes"`
	CPUHours     float64  `json:"cpu_hours"`
	CrashersRun  int      `json:"crashers_found"`
	CorpusOpen   int      `json:"crashers_open,omitempty"`
	Note         string   `json:"note"`
	TargetsTotal int      `json:"targets_total,omitempty"`
}

// result is one target's share of a run.
type result struct {
	Target  string `json:"target"`
	Package string `json:"package"`
	// Seconds is how long the target spent mutating inputs, by the fuzzing
	// coordinator's own clock, and it is what a run is charged for, once for
	// every processor of every worker. Building, replaying the seed corpus
	// and the cache, and stopping are not in it, and nor is starting the
	// workers, except that a worker still starting when the clock showed the
	// mutation begun is charged from then: the coordinator does not say when
	// each worker started. Results recorded before the runner read that
	// clock were recorded as wall time: those recorded before 2026-09-16
	// timed the whole go test -fuzz call, compile included, and any recorded
	// after that timed the binary, warm-up included.
	Seconds int `json:"seconds"`
	// RecordedSeconds, where it is set, is the wall time the run's own log
	// recorded for the result, kept beside the seconds of mutation the ledger
	// charges it. No runner writes it. It is named here so that rewriting the
	// ledger keeps it, since a field this program does not name is dropped,
	// and it is a pointer so that a result recorded with no seconds, as a
	// build that failed is, keeps its zero rather than losing it as empty.
	RecordedSeconds *int `json:"recorded_seconds,omitempty"`
	Workers         int  `json:"workers"`
	// Processors is how many processors each worker was given, and a worker
	// is charged for each of them: a target whose program runs goroutines
	// against each other is given more than one, so that they run at once.
	// Results recorded before the runner said are without it.
	Processors int `json:"processors,omitempty"`
	// Status is "ok", "failed", "skipped" or "unfuzzed", the last for a target
	// that did not fail and ran out of time before the coordinator's clock
	// showed a whole second of mutation. A target that did not fuzz is never
	// "ok", which is the whole reason this file is machine-written.
	Status string `json:"status"`
	// Crashers is the number of corpus entries the target wrote, which are the
	// inputs that reproduce whatever it found.
	Crashers int `json:"crashers,omitempty"`
}

func main() {
	if err := record(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "fuzzledger:", err)
		os.Exit(1)
	}
}

func record(args []string) error {
	flags := flag.NewFlagSet("fuzzledger", flag.ExitOnError)
	var (
		path     = flags.String("ledger", "dev/fuzz/ledger.json", "the ledger to append to")
		results  = flags.String("results", "", "the runner's results file, one target per line")
		kind     = flags.String("kind", "development", "development, smoke or campaign")
		machine  = flags.String("machine", "", "the machine the run happened on")
		note     = flags.String("note", "", "what the run was and what it found")
		wall     = flags.Float64("wall-seconds", 0, "the run's wall clock, in seconds")
		total    = flags.Int("targets-total", 0, "how many targets the runner set out to run")
		closeN   = flags.Int("close", 0, "record this many crashers as dealt with, instead of a run")
		describe = flags.Bool("open", false, "describe an open crasher, instead of recording a run")
		corpus   = flags.String("corpus", "", "the corpus entries a closure or a finding covers, comma separated")
		save     = flags.String("save", "", "save the run in this directory, to be recorded with -from, instead of recording it")
		from     = flags.String("from", "", "record the run a -save wrote to this directory")
	)
	if err := flags.Parse(args); err != nil {
		return err
	}

	if *closeN > 0 {
		return closeCrashers(*path, *closeN, *corpus, *note)
	}
	if *describe {
		return describeOpen(*path, *corpus, *note)
	}
	if *from != "" {
		// Everything but the ledger is the saved run's, and a flag that
		// seemed to change it would be ignored.
		var given []string
		flags.Visit(func(f *flag.Flag) {
			if f.Name != "from" && f.Name != "ledger" {
				given = append(given, "-"+f.Name)
			}
		})
		if len(given) > 0 {
			return fmt.Errorf("-from records the run as it was saved, and %s would change what the runner recorded; "+
				"give -from and -ledger alone", strings.Join(given, " "))
		}
		return recordSaved(*path, *from)
	}
	if *results == "" {
		return errors.New("no results file was given; a run with no record of what it ran is not recorded")
	}

	host := *machine
	if host == "" {
		if h, herr := os.Hostname(); herr == nil {
			host = h
		}
	}
	about := saved{
		Date:         time.Now().Format(time.DateOnly),
		Machine:      host,
		Kind:         *kind,
		Revision:     revision(),
		GoVersion:    runtime.Version(),
		Note:         *note,
		WallSeconds:  *wall,
		TargetsTotal: *total,
	}
	r, err := newRun(about, *results)
	if err != nil {
		return err
	}
	if *save != "" {
		return saveRun(*save, *results, about)
	}

	l, err := readLedger(*path)
	if err != nil {
		return err
	}
	appendRun(&l, r)
	return writeLedger(*path, l)
}

// saved is what -save writes to run.json beside a run's results, and what -from
// reads: everything the ledger's record of a run says that is not worked out
// from the results, and that whoever records the run later cannot know.
type saved struct {
	Date         string  `json:"date"`
	Machine      string  `json:"machine"`
	Kind         string  `json:"kind"`
	Revision     string  `json:"revision,omitempty"`
	GoVersion    string  `json:"go_version,omitempty"`
	Note         string  `json:"note"`
	WallSeconds  float64 `json:"wall_seconds"`
	TargetsTotal int     `json:"targets_total,omitempty"`
}

// The two files a saved run is, in the directory -save and -from are given.
const (
	savedResults = "results.tsv"
	savedRun     = "run.json"
)

// newRun reads a results file and returns the ledger's record of the run it
// describes, refusing a run that fuzzed nothing as a record does.
func newRun(about saved, results string) (run, error) {
	parsed, err := readResults(results)
	if err != nil {
		return run{}, err
	}
	if len(parsed) == 0 {
		return run{}, fmt.Errorf("%s names no target that started; nothing is recorded, because a run "+
			"that fuzzed nothing is not a clean run", results)
	}
	r := run{
		Date:         about.Date,
		Machine:      about.Machine,
		Kind:         about.Kind,
		Revision:     about.Revision,
		GoVersion:    about.GoVersion,
		Results:      parsed,
		WallMinutes:  round(about.WallSeconds/60, 2),
		Note:         about.Note,
		TargetsTotal: about.TargetsTotal,
	}
	if err := tally(&r, parsed); err != nil {
		return run{}, fmt.Errorf("%s: %w", results, err)
	}
	return r, nil
}

// appendRun adds a run to the ledger and to its totals.
func appendRun(l *ledger, r run) {
	l.Schema = 2
	l.Runs = append(l.Runs, r)
	l.CPUHoursTotal = round(l.CPUHoursTotal+r.CPUHours, 4)
	l.CrashersFound += r.CrashersRun
	// Every crasher a run produced is open until somebody closes it, because a
	// corpus entry that still reproduces is an open defect whatever anybody
	// intended. Closing one is an edit to this file made by the person who
	// fixed it, and that is deliberately not something a runner can do.
	l.CrashersOpen += r.CrashersRun
}

// saveRun writes a run that has been checked as a record would be to dir, as
// the results file it was read from and the description beside it.
func saveRun(dir, results string, about saved) error {
	raw, err := os.ReadFile(results)
	if err != nil {
		return err
	}
	desc, err := json.MarshalIndent(about, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, savedResults), raw, 0o644); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, savedRun), append(desc, '\n'), 0o644)
}

// recordSaved records the run saved in dir, as the runner that saved it would
// have recorded it, and refuses one the ledger already holds.
func recordSaved(path, dir string) error {
	raw, err := os.ReadFile(filepath.Join(dir, savedRun))
	if err != nil {
		return fmt.Errorf("%s holds no saved run: %w", dir, err)
	}
	var about saved
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&about); err != nil {
		return fmt.Errorf("%s: %w", filepath.Join(dir, savedRun), err)
	}
	if _, err := time.Parse(time.DateOnly, about.Date); err != nil {
		return fmt.Errorf("%s: the date %q is not a date the runner writes", filepath.Join(dir, savedRun), about.Date)
	}
	if about.Machine == "" || about.Kind == "" {
		return fmt.Errorf("%s names no machine or no kind, which every run the runner saves names",
			filepath.Join(dir, savedRun))
	}
	r, err := newRun(about, filepath.Join(dir, savedResults))
	if err != nil {
		return err
	}
	l, err := readLedger(path)
	if err != nil {
		return err
	}
	for _, have := range l.Runs {
		if reflect.DeepEqual(have, r) {
			return fmt.Errorf("the run saved in %s, on %s on %s at %s, is already in %s; recording it again "+
				"would count its hours twice", dir, about.Machine, about.Date, about.Revision, path)
		}
	}
	appendRun(&l, r)
	return writeLedger(path, l)
}

// tally fills in what a run's results add up to: the targets that fuzzed, the
// ones that failed or passed before a second of fuzzing and the ones that were
// skipped, the crashers found and the CPU-hours, which are each target's
// seconds charged once for every processor of every worker.
func tally(r *run, parsed []result) error {
	var cpuSeconds float64
	// Once per target, where a target is a package and a name rather than a
	// name: three packages here have a target called FuzzTableMatchesAMap and
	// they are three targets, so counting names would say fifty targets ran
	// when fifty-two did. A target run twice in one session is still one
	// target, and both runs are in Results, which is where the detail belongs.
	ran := make(map[string]bool, len(parsed))
	skipped := make(map[string]string, len(parsed))
	failedEarly := make(map[string]string, len(parsed))
	unfuzzed := make(map[string]string, len(parsed))
	for _, res := range parsed {
		r.CrashersRun += res.Crashers
		id := res.Package + "\t" + res.Target
		if res.Status == "skipped" {
			skipped[id] = res.Target
			continue
		}
		if res.Seconds == 0 {
			// A target that failed before the coordinator's clock showed a
			// second of mutation was charged nothing, whether it failed on a
			// seed, on a cached input during the warm-up, in the first seconds
			// of mutation, which the runner stops charging when the minimizing
			// starts, or without fuzzing at all, as a package that could not
			// be built does. That is a defect worth the ledger's attention and
			// is not a target that came back clean from a budget of mutations,
			// so it is named under Failed rather than among the ones that
			// fuzzed, and the crashers it wrote are counted with the rest
			// above.
			if res.Status == "failed" {
				failedEarly[id] = res.Target
				continue
			}
			// And one that passed without the clock showing a second of
			// mutation was charged nothing either, whatever the runner called
			// it: its share went on the warm-up, or on too little mutation for
			// the clock to show. It is named under Unfuzzed.
			unfuzzed[id] = res.Target
			continue
		}
		if res.Status == "unfuzzed" {
			return fmt.Errorf("%s %s is recorded as unfuzzed and as mutating for %d seconds; "+
				"a results file that contradicts itself is not recorded", res.Package, res.Target, res.Seconds)
		}
		if !ran[id] {
			r.Targets = append(r.Targets, res.Target)
		}
		ran[id] = true
		cpuSeconds += float64(res.Seconds * res.Workers * res.Processors)
	}
	for id, target := range failedEarly {
		// A target that failed early in one run and fuzzed in another did
		// fuzz, and belongs among the ones that did; the failure is in Results
		// either way.
		if !ran[id] {
			r.Failed = append(r.Failed, target)
		}
	}
	for id, target := range skipped {
		// A target that was skipped once and ran once did run, and belongs
		// among the ones that did.
		if !ran[id] {
			r.Skipped = append(r.Skipped, target)
		}
	}
	for id, target := range unfuzzed {
		if !ran[id] {
			r.Unfuzzed = append(r.Unfuzzed, target)
		}
	}
	// A run in which nothing fuzzed is refused, unless it wrote a crasher. The
	// crasher has to reach the counts of those found and open, which are what
	// a release is refused on, and a crash found in the first seconds of
	// mutation is charged none of them, so a run whose only target found one
	// has nothing in Targets.
	if len(r.Targets) == 0 && r.CrashersRun == 0 {
		return fmt.Errorf("the results name %d targets, not one of them fuzzed and none wrote a crasher; "+
			"nothing is recorded, because a run that fuzzed nothing is not a clean run", len(parsed))
	}
	if r.Targets == nil {
		r.Targets = []string{}
	}
	sort.Strings(r.Targets)
	sort.Strings(r.Failed)
	sort.Strings(r.Skipped)
	sort.Strings(r.Unfuzzed)
	r.CPUHours = round(cpuSeconds/3600, 4)
	return nil
}

// describeOpen records what an open crasher turned out to be.
//
// It changes no count. The run that produced the crasher has already counted
// it, and a description is not progress on it: what closes a crasher is a fix,
// which is what the closing mode is for.
func describeOpen(path, corpus, note string) error {
	if note == "" {
		return errors.New("a finding needs a note saying what it is")
	}
	l, err := readLedger(path)
	if err != nil {
		return err
	}
	f := finding{Date: time.Now().Format(time.DateOnly), Note: note}
	for entry := range strings.SplitSeq(corpus, ",") {
		if entry = strings.TrimSpace(entry); entry != "" {
			f.Corpus = append(f.Corpus, entry)
		}
	}
	l.Open = append(l.Open, f)
	return writeLedger(path, l)
}

// closeCrashers records that somebody has dealt with n of the open crashers.
//
// It is a separate mode rather than a flag on a run, because the two are done by
// different people at different times: a runner reports what it found and a
// person reports what they fixed, and a ledger that let one write the other
// would let a night of fuzzing close the defect it had just discovered.
func closeCrashers(path string, n int, corpus, note string) error {
	if note == "" {
		return errors.New("a closure needs a note saying what the defect turned out to be")
	}
	l, err := readLedger(path)
	if err != nil {
		return err
	}
	if n > l.CrashersOpen {
		return fmt.Errorf("%d crashers are open and %d were said to be closed", l.CrashersOpen, n)
	}
	c := closure{Date: time.Now().Format(time.DateOnly), Count: n, Note: note}
	for entry := range strings.SplitSeq(corpus, ",") {
		if entry = strings.TrimSpace(entry); entry != "" {
			c.Corpus = append(c.Corpus, entry)
		}
	}
	l.Closures = append(l.Closures, c)
	l.CrashersOpen -= n
	l.Open = stillOpen(l.Open, c.Corpus)
	return writeLedger(path, l)
}

// Reducing the crasher count is insufficient evidence that a particular
// finding is resolved. Require a closure to cover every named corpus entry,
// and retain findings without corpus entries because their resolution cannot
// be inferred from another finding's closure.
func stillOpen(open []finding, closed []string) []finding {
	done := make(map[string]bool, len(closed))
	for _, entry := range closed {
		done[entry] = true
	}
	var out []finding
	for _, f := range open {
		covered := len(f.Corpus) > 0
		for _, entry := range f.Corpus {
			if !done[entry] {
				covered = false
				break
			}
		}
		if !covered {
			out = append(out, f)
		}
	}
	return out
}

// readResults parses the runner's tab-separated lines:
//
//	<target> <package> <seconds> <workers> <status> <crashers> <processors>
//
// It is tab-separated rather than JSON because the runner is a shell script and
// a shell script that builds JSON gets it wrong on the day a package name has a
// quote in it.
func readResults(path string) ([]result, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []result
	for n, line := range strings.Split(string(raw), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 7 {
			return nil, fmt.Errorf("%s:%d: %d fields, want 7", path, n+1, len(f))
		}
		seconds, err := strconv.Atoi(f[2])
		if err != nil {
			return nil, fmt.Errorf("%s:%d: the duration %q is not a number", path, n+1, f[2])
		}
		workers, err := strconv.Atoi(f[3])
		if err != nil {
			return nil, fmt.Errorf("%s:%d: the worker count %q is not a number", path, n+1, f[3])
		}
		crashers, err := strconv.Atoi(f[5])
		if err != nil {
			return nil, fmt.Errorf("%s:%d: the crasher count %q is not a number", path, n+1, f[5])
		}
		processors, err := strconv.Atoi(f[6])
		if err != nil {
			return nil, fmt.Errorf("%s:%d: the processor count %q is not a number", path, n+1, f[6])
		}
		switch f[4] {
		case "ok", "failed", "skipped", "unfuzzed":
		default:
			return nil, fmt.Errorf("%s:%d: %q is not a status this ledger records", path, n+1, f[4])
		}
		// A line that charges seconds names at least one processor a worker.
		// Zero would charge those seconds as nothing, which is how a runner
		// that forgot to say would look, so it is refused rather than
		// recorded as free.
		if seconds > 0 && processors < 1 {
			return nil, fmt.Errorf("%s:%d: %d seconds on %d processors a worker", path, n+1, seconds, processors)
		}
		out = append(out, result{
			Target: f[0], Package: f[1], Seconds: seconds,
			Workers: workers, Processors: processors, Status: f[4], Crashers: crashers,
		})
	}
	return out, nil
}

func readLedger(path string) (ledger, error) {
	var l ledger
	raw, err := os.ReadFile(path)
	if err != nil {
		return l, err
	}
	if err := json.Unmarshal(raw, &l); err != nil {
		return l, fmt.Errorf("%s: %w", path, err)
	}
	return l, nil
}

func writeLedger(path string, l ledger) error {
	raw, err := json.MarshalIndent(l, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(raw, '\n'), 0o644)
}

// revision is the tree the run happened on, which together with the corpus is
// what makes it reproducible.
func revision() string {
	out, err := exec.Command("git", "rev-parse", "--short", "HEAD").Output()
	if err != nil {
		return ""
	}
	rev := strings.TrimSpace(string(out))
	if dirty, err := exec.Command("git", "status", "--porcelain").Output(); err == nil &&
		strings.TrimSpace(string(dirty)) != "" {
		// Said plainly, because a run on a tree with uncommitted changes cannot
		// be reproduced from the revision alone and a reader has to know that.
		rev += "+dirty"
	}
	return rev
}

func round(v float64, places int) float64 {
	f, err := strconv.ParseFloat(strconv.FormatFloat(v, 'f', places, 64), 64)
	if err != nil {
		return v
	}
	return f
}
