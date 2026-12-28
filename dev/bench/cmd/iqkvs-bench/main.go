// Command iqkvs-bench runs the benchmark suites and records their environment.
//
// The suites themselves arrive with the engines they measure. What exists now
// is the part that has to exist first: capturing the machine a result came
// from, so that no number can be recorded without one.
//
// Usage:
//
//	iqkvs-bench env -name refbox-amd64 -role "authoritative amd64"
//	iqkvs-bench suites
//	iqkvs-bench budget
//	iqkvs-bench run -suite <name> -out <dir> [-procs <n>] [-wait <duration>]
//	iqkvs-bench compare -baseline <dir> -out <dir>
//	iqkvs-bench ab -base <ref>
//
// A suite is run only when its projected cost is known and within the budget
// the harness package declares, and a suite that runs away is killed by this
// runner at a ceiling derived from that budget, because go test's own -timeout
// does not apply while a benchmark is running. The budget command prints every
// suite's projection and the campaign's total without running anything.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/machine"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	"github.com/iqhive/iqkvs/dev/bench/summary"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "env":
		envCmd(os.Args[2:])
	case "suites":
		suitesCmd()
	case "budget":
		budgetCmd()
	case "run":
		runCmd(os.Args[2:])
	case "compare":
		compareCmd(os.Args[2:])
	case "ab":
		abCmd(os.Args[2:])
	case "-h", "--help", "help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "iqkvs-bench: unknown command %q\n\n", os.Args[1])
		usage()
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `iqkvs-bench records and runs the benchmark suites.

Commands:
  env      write a public target; opt in to private host details
  suites   list the registered suites
  budget   project what every suite and the whole campaign would cost, without running anything
  run      run a suite and write its artifacts
  compare  write the two files section 28 asks for that compare this artifact with another
  ab       run one suite at a base commit and at this tree, interleaved, and report the comparison

`)
	os.Exit(2)
}

func envCmd(args []string) {
	fs := flag.NewFlagSet("env", flag.ExitOnError)
	name := fs.String("name", "", "machine name, for example refbox-amd64 (required)")
	role := fs.String("role", "", "what this machine is for")
	out := fs.String("out", "", "write the profile to this file instead of standard output")
	includeDetails := fs.Bool("include-machine-details", false, "include private host inventory in a local artifact")
	_ = fs.Parse(args)

	if *name == "" {
		fmt.Fprintln(os.Stderr, "iqkvs-bench env: -name is required")
		os.Exit(2)
	}

	p := machine.Profile{Name: *name, Role: *role, Provisional: true}
	b, err := publicProfile(*name, *role)
	if *includeDetails {
		p = machine.Capture(*name, *role)
		b, err = p.Marshal()
	}
	if err != nil {
		fatal(err)
	}
	if *out == "" {
		os.Stdout.Write(b)
		return
	}
	if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
		fatal(err)
	}
	if err := os.WriteFile(*out, b, 0o644); err != nil {
		fatal(err)
	}
	fmt.Printf("wrote %s\n", *out)
	if p.Provisional {
		fmt.Printf("\nThis machine is marked provisional.\n%s\n", p.Caveat)
	}
}

func suitesCmd() {
	all := suites.All()
	if len(all) == 0 {
		fmt.Println("no suites are registered yet; they arrive with the engines they measure")
		return
	}
	for _, s := range all {
		fmt.Printf("%-12s %s\n", s.Name, s.Description)
		// The identifiers are what a reader arrives with when a decision
		// record sent them here, and the tags are what tells them this suite
		// is a build of its own; both go on their own line so that the first
		// column stays a name and nothing else.
		if len(s.Provides) > 0 {
			fmt.Printf("%-12s implements %s\n", "", strings.Join(s.Provides, ", "))
		}
		if len(s.BuildTags) > 0 {
			fmt.Printf("%-12s built with -tags %s\n", "", strings.Join(s.BuildTags, ","))
		}
	}
}

// budgetCmd prints every suite's projection and the campaign's total.
//
// It exits with a failure when any suite cannot be projected or is over its
// budget, or when the campaign is, so that it can stand as a check as well as
// a report. Every suite is printed either way, because the owner reading it
// wants to see the whole set and not only the first thing wrong with it.
func budgetCmd() {
	all := suites.All()
	if len(all) == 0 {
		fmt.Println("no suites are registered yet; they arrive with the engines they measure")
		return
	}
	campaign := map[string]bool{}
	for _, s := range suites.CampaignSuites() {
		campaign[s.Name] = true
	}
	memberOf := map[string]string{}
	for _, s := range all {
		for _, m := range s.Members {
			memberOf[m] = s.Name
		}
	}

	failed := false
	fmt.Printf("%-12s %6s %6s %10s  %s\n", "suite", "cells", "runs", "projected", "against the "+harness.SuiteBudget.String()+" suite budget")
	for _, s := range all {
		p, err := suites.Project(s)
		if err != nil {
			failed = true
			fmt.Printf("%-12s %6s %6s %10s  cannot be projected: %v\n", s.Name, "?", "?", "?", err)
			continue
		}
		verdict := "within"
		if p.OverBudget() {
			failed = true
			verdict = "OVER"
		}
		switch composite, ok := memberOf[s.Name]; {
		case ok:
			verdict += ", run by " + composite
		case s.OnDemand:
			verdict += ", on demand"
		case s.Backend != "":
			verdict += ", needs " + s.Backend
		case len(s.Dials) > 0:
			// A suite with no backend that still dials one runs everywhere and
			// measures a different deployment where the stack is up, which is
			// the one thing about it a reader of this table would otherwise
			// have to read the registration to learn.
			verdict += ", dials " + strings.Join(s.Dials, ", ") + " where the stack is up"
		}
		fmt.Printf("%-12s %6d %6d %10s  %s\n", s.Name, p.Cells, p.Executions(), p.Duration.Round(time.Second), verdict)
	}

	c := suites.ProjectCampaign()
	names := make([]string, 0, len(c.Projected))
	for _, p := range c.Projected {
		names = append(names, p.Suite.Name)
	}
	fmt.Printf("\ncampaign: %s\n", strings.Join(names, ", "))
	switch {
	case !c.Complete():
		failed = true
		fmt.Printf("the campaign cannot be totalled until every suite has a count; what can be projected comes to %v of the %v total budget\n",
			c.Total.Round(time.Second), harness.TotalBudget)
	case c.OverBudget():
		failed = true
		fmt.Printf("the campaign projects to %v, OVER the %v total budget\n", c.Total.Round(time.Second), harness.TotalBudget)
	default:
		// The headroom is printed rather than left to be subtracted, because
		// the ceiling is a budget and not a pass mark: the suites still to
		// arrive are paid for out of what this line says is left, and a
		// campaign that reached four seconds of the ceiling did so with every
		// run of this command saying it was within budget.
		fmt.Printf("the campaign projects to %v, within the %v total budget, which leaves %v for the suites still to arrive\n",
			c.Total.Round(time.Second), harness.TotalBudget, (harness.TotalBudget - c.Total).Round(time.Second))
	}
	onDemand := make([]string, 0, len(all))
	onDemandTotal := time.Duration(0)
	for _, s := range all {
		if !s.OnDemand {
			continue
		}
		onDemand = append(onDemand, s.Name)
		if p, err := suites.Project(s); err == nil {
			onDemandTotal += p.Duration
		}
	}
	backed := make([]string, 0, len(all))
	backedTotal := time.Duration(0)
	for _, s := range all {
		if s.Backend == "" {
			continue
		}
		backed = append(backed, s.Name+" ("+strings.Join(s.Services(), ", ")+")")
		if p, err := suites.Project(s); err == nil {
			backedTotal += p.Duration
		}
	}
	if len(backed) > 0 {
		// Printed apart from the on-demand suites because the two are out of
		// the campaign for different reasons and are put back in different
		// ways. One is asked for; the other runs whenever the stack it names is
		// up, and the sum beside them is what a campaign with the containers
		// running costs on top of the line above.
		fmt.Printf("registered, needing a backend, and not run by a campaign without one: %s, %v in total\n",
			strings.Join(backed, ", "), backedTotal.Round(time.Second))
	}
	if len(onDemand) > 0 {
		// Named rather than left to be inferred from the campaign line, because
		// a suite nobody runs by accident is a measurement nobody has, and the
		// owner reading a total should see what the total leaves out. The sum
		// beside them is what a campaign would cost if it ran them, which is
		// the other half of the same question: the headroom above says what
		// the ceiling has left and this says what has already been set down to
		// make it.
		fmt.Printf("on demand, registered and not run by a campaign: %s, %v in total\n",
			strings.Join(onDemand, ", "), onDemandTotal.Round(time.Second))
	}
	fmt.Printf("each execution of a cell is budgeted at %v; the guard allows one setup %v where the iteration ramp repeats it and %v where it does not, "+
		"this runner refuses a run whose wall clock is past the cell budget averaged over the executions the registration declares, "+
		"it reports a run whose setups averaged past what the projection charged them and refuses such a run where the suite also ran long, "+
		"it refuses a run that produced neither a measurement nor a named skip for a cell the registration declares and one that produced rows for cells it does not, "+
		"it refuses a run that spent under an eighth of the time its projection reserves for the cells that ran, "+
		"and it kills a suite at %v\n",
		harness.CellBudget, harness.SetupBudget, harness.SetupsBudget(1), harness.SuiteTimeout)
	if failed {
		os.Exit(1)
	}
}

func runCmd(args []string) {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	name := fs.String("suite", "", "suite to run (required)")
	out := fs.String("out", "", "directory for artifacts (required)")
	machineName := fs.String("machine", "refbox-amd64", "machine name recorded with the results")
	force := fs.Bool("force", false, "run even when the machine is busy with other work")
	procs := fs.Int("procs", harness.MaxProcs, "GOMAXPROCS and -cpu for the suite, and the processors it needs free before it starts; more than the default only on a machine whose owner allows it, and a cell that pins the runtime still runs on the count it pins")
	wait := fs.Duration("wait", 0, "how long to go on sampling a machine that does not have the processors free, once a minute, before refusing the run; 0 refuses at the first sample")
	_ = fs.Parse(args)

	if *name == "" || *out == "" {
		fmt.Fprintln(os.Stderr, "iqkvs-bench run: -suite and -out are required")
		os.Exit(2)
	}
	if err := checkProcs(*procs, runtime.NumCPU()); err != nil {
		fmt.Fprintln(os.Stderr, "iqkvs-bench run:", err)
		os.Exit(2)
	}
	if *wait < 0 {
		fmt.Fprintf(os.Stderr, "iqkvs-bench run: -wait is %v, and a wait cannot be negative\n", *wait)
		os.Exit(2)
	}
	s, ok := suites.Lookup(*name)
	if !ok {
		fmt.Fprintf(os.Stderr, "iqkvs-bench run: no suite named %q; try 'iqkvs-bench suites'\n", *name)
		os.Exit(1)
	}
	if err := run(s, *out, *machineName, *force, *procs, *wait); err != nil {
		fatal(err)
	}
}

// checkProcs says what is wrong with running a suite on procs processors of a
// machine that has cpus, or nothing.
//
// [harness.MaxProcs] is the default and the floor. A run may be given more,
// which is how the release workflow lets a suite use what a machine has free
// on a machine whose owner allows it, but not fewer: a parallel remote cell,
// and the in-process parallel cells that pin, set the runtime to that many
// processors whatever the run was given, so a run held below it would still
// take that many. A run given more may not be given more processors than the
// machine has, because the load gate would then be asking for processors that
// do not exist and -cpu would name a width no cell could reach. The default is
// not held to the machine's count: it is what every run was given before
// -procs existed, and on a machine with fewer the load gate refuses it unless
// -force records the contention instead.
func checkProcs(procs, cpus int) error {
	switch {
	case procs < harness.MaxProcs:
		return fmt.Errorf("-procs is %d; it raises the %d processors a benchmark may take and cannot lower them, "+
			"because the parallel cells that pin the runtime hold it at %d whatever the run is given", procs, harness.MaxProcs, harness.MaxProcs)
	case procs > harness.MaxProcs && procs > cpus:
		return fmt.Errorf("-procs is %d and this machine has %d processors", procs, cpus)
	}
	return nil
}

// waitStep is how long the runner leaves between two samples of a machine
// that does not yet have the processors a run needs free.
const waitStep = time.Minute

// admit samples the machine until it has procs processors free of other work,
// and returns the sample that found them.
//
// A run given no wait is sampled once and refused if that sample is
// contended, which is what every run was before -wait existed. A run given a
// wait is sampled again every [waitStep], the last pause cut short to what is
// left, until a sample admits it or the pauses have added up to the wait, and
// it is refused then with the last sample: under a wait of two hours, a
// machine that never frees up is sampled a hundred and twenty-one times with a
// minute between each. The wait counts the pauses and not the sampling, which
// takes [machine.CaptureLoad] a fifth of a second each time, so that what a
// wait allows is a number a test can hold rather than one the machine's speed
// decides.
//
// The sample and the pause are the caller's so that a test can play a machine
// that frees up, or never does, without waiting for one, and each sample that
// is waited on is reported to report, so that a log shows why a run has not
// started.
//
// Inside a managed allocation that gave the run processors of its own, a
// sample is judged on those processors, as [machine.Load.ContendedAt] says,
// and the refusal says that is what it judged. A job with fewer processors
// than the run uses is refused at once, since waiting cannot give it more.
func admit(procs int, wait time.Duration, sample func() machine.Load, pause func(time.Duration), report io.Writer) (machine.Load, error) {
	var waited time.Duration
	for {
		l := sample()
		if !l.ContendedAt(procs) {
			return l, nil
		}
		// short says what the sample was short of, for the log of a wait and
		// for a refusal, and wasShort what every sample of a wait was short of.
		short, refused, wasShort := fmt.Sprintf("the machine does not have %d processors free of other work", procs),
			fmt.Sprintf("the machine does not have %d processors free of other work, which is what this run would use", procs),
			fmt.Sprintf("the machine did not have %d processors free of other work, which is what this run would use, at any sample", procs)
		if l.JudgedOnJob() {
			if procs > l.Job.Count {
				return l, fmt.Errorf("the launcher allocated to this run %d processors (%s), fewer than the %d it would use, and waiting will not give it more; "+
					"run it in a job of the tool's default width", l.Job.Count, l.Job.CPUs, procs)
			}
			short = fmt.Sprintf("the %d processors the launcher allocated to this run do not have %d free of other work", l.Job.Count, procs)
			refused = short + ", which is what this run would use"
			wasShort = fmt.Sprintf("the %d processors the launcher allocated to this run did not have %d free of other work, which is what this run would use, at any sample", l.Job.Count, procs)
		}
		if waited >= wait {
			if waited == 0 {
				return l, fmt.Errorf(
					"%s: %s\n"+
						"Wait for the other work to finish, or pass -force to record the numbers with the contention noted",
					refused, l.Describe())
			}
			return l, fmt.Errorf(
				"%s in %v of waiting: %s\n"+
					"Run it again once the other work has finished, give it longer with -wait, or pass -force to record the numbers with the contention noted",
				wasShort, waited, l.Describe())
		}
		step := min(waitStep, wait-waited)
		fmt.Fprintf(report, "iqkvs-bench: %s: %s; sampling it again in %v\n", short, l.Describe(), step)
		pause(step)
		waited += step
	}
}

// run executes a suite and merges its artifacts into the directory.
//
// The raw output is written before it is parsed, so that a run whose parse
// fails is not a run whose measurements are lost, and so that anybody can check
// the summary against the bytes the toolchain actually produced.
//
// What the directory already holds is kept. A campaign is twenty-odd suites
// written into one directory one after another, so a run that replaced the
// summary would leave the suite that ran last and nothing else; each suite
// replaces its own cells and leaves the others alone, which is also what makes
// re-running one suite a repair rather than a deletion.
func run(s suites.Suite, outDir, machineName string, force bool, procs int, wait time.Duration) error {
	return runAt(s, outDir, machineName, force, procs, wait, func(s suites.Suite) ([]byte, time.Duration, error) {
		return goTest(s, procs)
	})
}

// measurement is what a run spends: compiling the suite's package and running
// its cells.
//
// It is a parameter of [runWith] rather than a call inside it so that a test
// can put a refusal in front of it and show the refusal was reached without
// it. That ordering is the whole of the promise that a directory this run
// cannot merge into costs nothing to find out about, and a test that entered
// after the measurement could not tell the promise from its opposite.
type measurement func(s suites.Suite) (raw []byte, took time.Duration, err error)

// runWith is [run] with the measurement it spends supplied by the caller, at
// the default [harness.MaxProcs] processors and with no wait.
func runWith(s suites.Suite, outDir, machineName string, force bool, measure measurement) error {
	return runAt(s, outDir, machineName, force, harness.MaxProcs, 0, measure)
}

// runAt is [runWith] for a run given procs processors, which decides how many
// the machine must have free before the run starts, whether either end of it
// is recorded as contended, and the processor count the run records, and
// given wait to find them free in; see [admit]. The measurement is the
// caller's, and it is the caller that passes the same count to go test.
func runAt(s suites.Suite, outDir, machineName string, force bool, procs int, wait time.Duration, measure measurement) error {
	// The projection comes first, before a directory is made or the machine
	// is sampled, because a suite whose cost is unknown or over budget is not
	// run at all, and the refusal should cost nothing.
	projection, err := suites.Project(s)
	if err != nil {
		return fmt.Errorf("the suite cannot be projected, so it is not run: %w", err)
	}
	if projection.OverBudget() {
		return fmt.Errorf("the suite runs %d cells %d times and projects to %v, over the %v suite budget, so it is not run; "+
			"'iqkvs-bench budget' shows every suite against it",
			projection.Cells, s.Count, projection.Duration.Round(time.Second), harness.SuiteBudget)
	}
	fmt.Fprintf(os.Stderr, "iqkvs-bench: %s runs %d cells %d times, projected at %v within the %v suite budget; this runner kills go test at %v\n",
		s.Name, projection.Cells, s.Count, projection.Duration.Round(time.Second), harness.SuiteBudget, harness.SuiteTimeout)

	if err := os.MkdirAll(filepath.Join(outDir, "raw"), 0o755); err != nil {
		return err
	}

	profile := machine.Capture(machineName, "")
	digest, err := profileDigest(profile)
	if err != nil {
		return err
	}

	pinned, backends, err := preflight(s, outDir, profile.Name)
	if err != nil {
		return err
	}

	commit, dirty := revision()

	// What else the machine is doing, sampled before the run and again after.
	// A single sample misses work that starts halfway through, which is the
	// case that produces a result nobody can explain months later.
	var loadBefore machine.Load
	switch {
	case force:
		loadBefore = machine.CaptureLoad()
	default:
		if loadBefore, err = admit(procs, wait, machine.CaptureLoad, time.Sleep, os.Stderr); err != nil {
			return err
		}
	}
	fmt.Fprintf(os.Stderr, "iqkvs-bench: before: %s\n", loadBefore.Describe())

	raw, took, runErr := measure(s)

	loadAfter := machine.CaptureLoad()
	window := machine.NewWindowAt(loadBefore, loadAfter, procs)
	fmt.Fprintf(os.Stderr, "iqkvs-bench: after:  %s\n", loadAfter.Describe())

	rawPath := filepath.Join(outDir, "raw", s.Name+".txt")
	if werr := os.WriteFile(rawPath, withoutProcessorName(raw), 0o644); werr != nil {
		return werr
	}

	cells, parseErr := parse(raw)
	outcomes, outcomeErr := summary.ParseOutcomes(bytes.NewReader(raw))
	for i := range outcomes {
		outcomes[i].Suite = s.Name
	}
	acc := reconcile(s, projection, cells, outcomes, took, runErr != nil)
	if parseErr != nil {
		acc.Status = summary.Incomplete
		acc.Notes = append(acc.Notes, "the raw output could not be parsed, so this run recorded no cells: "+parseErr.Error())
	}
	if outcomeErr != nil {
		acc.Notes = append(acc.Notes, "the raw output's skips could not be read: "+outcomeErr.Error())
	}

	finished := time.Now().UTC().Format(time.RFC3339)
	incoming := summary.Summary{
		Schema: summary.Schema,
		Suite:  s.Name,
		Machine: summary.Machine{
			Name:        profile.Name,
			Provisional: profile.Provisional,
			Caveat:      profile.Caveat,
		},
		Commit:    commit,
		Dirty:     dirty,
		Go:        toolchainAt(procs),
		Timestamp: finished,
		Runs: []summary.Run{{
			Suite:     s.Name,
			Timestamp: finished,
			Commit:    commit,
			Dirty:     dirty,
			Go:        toolchainAt(procs),
			Cells:     len(cells),
			Declared:  projection.Cells,
			Skipped:   acc.Skipped,
			Status:    acc.Status,
		}},
		Cells: cells,
	}
	// The manifest entry is built after the run, because it records the load
	// at both ends and the second sample does not exist until the run is over.
	entry := manifestRun{
		Suite:         s.Name,
		Timestamp:     finished,
		Commit:        commit,
		Dirty:         dirty,
		Provides:      append([]string{}, s.Provides...),
		ProfileDigest: digest,
		Load:          window,
		Backends:      backends,
		Accounting:    acc,
		Execution: manifestExecution{
			Go:         runtime.Version(),
			GOARCH:     runtime.GOARCH,
			GOMAXPROCS: procs,
			BenchTime:  s.BenchTime.String(),
			Count:      s.Count,
			Match:      s.Match,
			Package:    s.Package,
			Tags:       append([]string{}, s.BuildTags...),
			// What the run was admitted on travels with what it produced, so
			// that a result can be read against the budget it was made under
			// and a budget changed later cannot make an old run look like a
			// breach. The elapsed time beside the projection is how the setup
			// allowance is checked against the world.
			Cells:     projection.Cells,
			Projected: projection.Duration.String(),
			Timeout:   harness.SuiteTimeout.String(),
			Elapsed:   took.Round(time.Second).String(),
		},
	}

	// A run that produced no row at all has nothing to merge, and merging an
	// empty summary would delete the cells the suite had from an earlier run.
	// Its manifest entry is written all the same, because the fact that the
	// suite was attempted and produced nothing is exactly what the artifact
	// has to carry.
	var written *summary.Summary
	if len(cells) > 0 {
		written = &incoming
	}
	merged, manifest, err := record(outDir, profile, written, entry, pinned)
	if err != nil {
		return fmt.Errorf("%w\nThis suite's measurements are in %s, and nothing in the directory has been changed", err, rawPath)
	}

	report(merged, manifest, s.Name, outDir, took, projection)
	for _, note := range acc.Notes {
		fmt.Fprintln(os.Stderr, "iqkvs-bench: "+note)
	}
	// Checked after the artifacts are written and reported, because a run that
	// went past its bound has still produced the measurements it produced and
	// refusing them would lose the evidence of the overrun along with them.
	setupLine, setupErr := outranItsSetupAllowance(s, cells, projection)
	fmt.Fprintln(os.Stderr, "iqkvs-bench: "+setupLine)
	timeErr := overran(s, took, projection)
	// The setup charge is an input to the projection and not a bound of its
	// own, so a run whose setups cost more than the charge while the suite
	// broke neither of the two bounds above has told the registration
	// something without having cost the campaign anything. It is reported
	// either way and refused only alongside a suite that also ran long, which
	// is the case where the charge is what let the suite in.
	if setupErr != nil {
		if timeErr != nil {
			return fmt.Errorf("%w; %w", timeErr, setupErr)
		}
		fmt.Fprintf(os.Stderr, "iqkvs-bench: the suite broke neither the suite budget nor the cell budget over the executions it declares, "+
			"so the setup charge is stale rather than what let this suite in; %v\n", setupErr)
	}
	// The run's own failure comes first, because everything below it is a
	// statement about a run that finished and a suite that stopped part way
	// through is short of cells for a reason it has already given.
	if runErr != nil {
		return fmt.Errorf("the suite did not complete after %v, with a projection of %v and a kill at %v; "+
			"the %d cell(s) it managed are recorded and its run is marked %s in the summary and the manifest, and its output is in %s: %w",
			took.Round(time.Second), projection.Duration.Round(time.Second), harness.SuiteTimeout,
			len(cells), summary.Incomplete, rawPath, runErr)
	}
	if parseErr != nil {
		return fmt.Errorf("the suite's output could not be parsed, so nothing was recorded from it; see %s: %w", rawPath, parseErr)
	}
	if len(cells) == 0 {
		return fmt.Errorf("the suite produced no benchmark lines; see %s", rawPath)
	}
	if timeErr != nil {
		return timeErr
	}
	// The two accounting checks the first campaign had neither of: cells the
	// registration declared and the run neither measured nor named, and a run
	// that spent a fraction of what its projection reserved.
	if err := unaccountedCells(s, acc); err != nil {
		return err
	}
	if err := underspentItsProjection(s, projection, acc, took); err != nil {
		return err
	}
	if profile.Provisional {
		fmt.Printf("\nThis machine is provisional, so these numbers may not freeze a default\nor support a public claim.\n%s\n", profile.Caveat)
	}
	if dirty {
		fmt.Println("\nThe working tree was dirty, so this run cannot be reproduced and the\nrelease gate will refuse it.")
	}
	if window.Contended {
		fmt.Printf("\n%s\n", window.Note)
	}
	return nil
}

// withoutProcessorName is a suite's output less the line in which go test names
// the machine's processor, for the reason [machine.Public] gives.
func withoutProcessorName(raw []byte) []byte {
	kept := make([]byte, 0, len(raw))
	for line := range bytes.Lines(raw) {
		if !bytes.HasPrefix(line, []byte("cpu:")) {
			kept = append(kept, line...)
		}
	}
	return kept
}

// parse turns a suite's raw output into the cells the summary records.
//
// It is a function of its own because a run that failed is parsed too, and the
// caller has to be able to tell a suite that produced nothing from a suite
// whose output could not be read: the first is recorded as a run with no
// cells, and the second is a defect in this program.
func parse(raw []byte) ([]summary.Cell, error) {
	samples, err := summary.Parse(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	return summary.Aggregate(samples), nil
}

// goTest compiles the suite's package and runs its cells on procs processors,
// which is the whole of what a run spends and the only part of a run that
// cannot be undone.
//
// The timeout is the budget's, not a generous constant: a suite is admitted on
// its projection, and one that runs to twice the suite budget is running away
// whatever its cells reported. Killed, whatever output it produced is returned
// anyway and the caller writes it, so nothing it managed is lost.
func goTest(s suites.Suite, procs int) ([]byte, time.Duration, error) {
	return goTestAt(devModuleRoot(), s, nil, procs)
}

// goTestIn is [goTestAt] at the default [harness.MaxProcs] processors, which
// is what every run is given unless it says otherwise, the A/B comparison
// included.
func goTestIn(dir string, s suites.Suite, env []string) ([]byte, time.Duration, error) {
	return goTestAt(dir, s, env, harness.MaxProcs)
}

// goTestAt is [goTest] in a named module directory, with the caller's
// environment on top of this process's, on procs processors.
//
// Both are parameters because of the A/B comparison, which runs one suite in
// two trees: this one, and one extracted from a commit. The directory is which
// tree. The environment is how the workspace is pinned, since the go command
// finds a workspace by walking up from the directory it runs in, and an
// extraction under a tree that has a go.work would otherwise be built against
// the tree it is meant to be compared with. ab.go says the rest of why.
func goTestAt(dir string, s suites.Suite, env []string, procs int) ([]byte, time.Duration, error) {
	// -timeout is passed and is not what does the killing. The toolchain
	// exempts benchmarks from it at both the levels that could enforce it:
	// testing's M.Run stops the alarm it started before it calls
	// runBenchmarks, so the test binary never times itself out during a
	// benchmark, and cmd/go sets its own backup kill timer only when neither
	// -bench nor -fuzz is given, on the stated ground that a benchmark should
	// be able to run indefinitely. A suite of this module is therefore bounded
	// by -timeout only during the test phase, which -run ^$ makes empty, and a
	// campaign that believed it had a half hour ceiling had none. The ceiling
	// is enforced below instead, by this process, which is the only party to
	// the run that wants one.
	args := benchArgsAt(s, procs)
	fmt.Fprintf(os.Stderr, "iqkvs-bench: go %s (in %s)\n", strings.Join(args, " "), dir)

	ctx, cancel := context.WithTimeout(context.Background(), harness.SuiteTimeout)
	defer cancel()
	cmd := goCommand(ctx, dir, append([]string{"GOMAXPROCS=" + strconv.Itoa(procs)}, env...), args...)
	cmd.Stderr = os.Stderr
	underCeiling(cmd, killGrace)
	started := time.Now()
	raw, runErr := cmd.Output()
	took := time.Since(started)
	if ctx.Err() != nil {
		runErr = fmt.Errorf("the suite was killed at the %v ceiling: %w", harness.SuiteTimeout, errors.Join(ctx.Err(), runErr))
	}
	return raw, took, runErr
}

// goCommand is the go command run in dir, with env on top of this process's
// environment.
//
// PWD is set to dir along with it. os/exec does that by itself only when it
// builds the environment, and a command given one of its own keeps this
// process's PWD. The go command takes the directory it runs in from PWD when
// PWD names that directory, and from the system otherwise, and the system names
// a directory reached through a symbolic link by where the link points. A go
// command started in a tree reached through one, with its workspace pinned by
// a path through the same link as the A/B pins both its sides, then found its
// own directory outside every module of the workspace and refused to build.
// That was the A/B's base on macOS, whose temporary directory is behind /var,
// a link to /private/var.
func goCommand(ctx context.Context, dir string, env []string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Dir = dir
	cmd.Env = append(cmd.Environ(), env...)
	return cmd
}

// benchArgs is what the toolchain is asked to run, at the default
// [harness.MaxProcs] processors.
//
// It is a function of its own so that a test can hold the flags that decide
// what reaches the artifact, which is not something a test can read off a
// process that has already run.
func benchArgs(s suites.Suite) []string { return benchArgsAt(s, harness.MaxProcs) }

// benchArgsAt is [benchArgs] for a run given procs processors.
func benchArgsAt(s suites.Suite, procs int) []string {
	args := []string{
		"test", "-run", "^$",
		"-bench", s.Match,
		"-benchtime", s.BenchTime.String(),
		"-count", strconv.Itoa(s.Count),
		"-benchmem",

		"-v",
		"-timeout", harness.SuiteTimeout.String(),
		// No cell runs on more processors than this, whatever the machine
		// has: -cpu is what a parallel cell fans out to, and GOMAXPROCS below
		// is what the runtime schedules on, so neither the cell nor the
		// collector behind it can take the rest of a machine other work
		// shares. It is harness.MaxProcs unless the run was given more with
		// -procs, and a cell that sets GOMAXPROCS itself runs on what it sets,
		// which under a raised count is fewer; see harness.MaxProcs.
		"-cpu", strconv.Itoa(procs),
	}
	// A suite that measures an alternative which exists only under a build
	// tag is compiled under it here, or it would measure the default build
	// under the tagged suite's name and the comparison the tag exists for
	// would be a comparison of one thing with itself.
	if len(s.BuildTags) > 0 {
		args = append(args, "-tags", strings.Join(s.BuildTags, ","))
	}
	return append(args, s.Package)
}

// overran says how a finished run stands against the two bounds it was
// admitted under, and returns an error naming the one it broke.
//
// Until now a run that went past its projection printed a line and exited
// zero, so the only thing that ever noticed was somebody reading the log
// afterwards, which is how the first campaign's overrun was found. A
// projection is an allowance and a run may legitimately go past it, so the
// projection is not what this checks. The two bounds are: the suite budget,
// which is what every suite is held to before it runs and which a run that
// takes longer has broken whatever its cells reported; and the cell budget
// over the executions the suite's registration declared, averaged, which is
// the owner's ceiling on one execution of one cell and the number the rest of
// the budget is derived from.
//
// The second is a mean and the message says so. The executions are the
// registration's count and not the rows the run produced, because a cell that
// skipped printed no row and a cell that failed printed none either, and
// dividing by the rows would make a suite look cheaper the more of it went
// missing; the release family skips eleven of its cells on the engine that
// cannot be populated at the larger keyspace, so the two counts differ. What
// this does not bound is one cell: a suite of a hundred cells at a fifth of a
// second and one at a minute passes here, because the mean of the two is
// inside the ceiling. What bounds one cell is the registration, which cannot
// declare an execution past [harness.CellBudget], and the guard, which fails a
// setup past what one may take; this is the bound on the whole, and the three
// together are what the ceiling rests on.
//
// The elapsed time includes compiling the suite's package, which is charged to
// the cells here because this runner cannot separate the two and because the
// bound has room for it many times over. The message says so, so that nobody
// reads a compile as a cell.
func overran(s suites.Suite, took time.Duration, p suites.Projection) error {
	if took > harness.SuiteBudget {
		return fmt.Errorf("the suite took %v, over the %v suite budget it was admitted under at a projection of %v; "+
			"its results are recorded, and the setup-ms metric in the raw output says which cells spent the time",
			took.Round(time.Second), harness.SuiteBudget, p.Duration.Round(time.Second))
	}
	if runs := p.Executions(); runs > 0 {
		if each := took / time.Duration(runs); each > harness.CellBudget {
			return fmt.Errorf("the suite took %v over the %d executions its registration declares, which is %v each on average against the %v budget for one execution of one cell, "+
				"compiling the package included; its results are recorded, and the %s metric in the raw output says which cells spent the time",
				took.Round(time.Second), runs, each.Round(time.Millisecond), harness.CellBudget, harness.SetupUnit)
		}
	}
	return nil
}

// setupUnitKey is the key the summary records the guard's metric under.
//
// The summary replaces a slash and a hyphen in a unit with an underscore, so
// the key is derived from [harness.SetupUnit] rather than written out, because
// a unit renamed in the harness and not here would be a check that quietly
// found no metric and passed.
func setupUnitKey() string {
	return strings.ReplaceAll(strings.ReplaceAll(harness.SetupUnit, "/", "_"), "-", "_")
}

// outranItsSetupAllowance compares what the guard reported over a run's cells
// with what the projection charged their setups, and returns an error when the
// run's setups averaged past the charge.
//
// This is the one term of the projection that is a claim about the world. The
// cell budget, the bench time, the margin and the count are constants chosen so
// that the arithmetic holds; what a preparation costs is a property of the
// engines and the machine, and a registration that charges too little is a
// suite admitted at a price no run of it can produce. Every registration that
// states an allowance said the guard's own figures were what held it true, and
// for a round nothing read one back: the guard reported the number into the raw
// output and every tool downstream carried it and nothing compared it with
// anything.
//
// It is the mean and not the worst cell, because the projection multiplies the
// charge by every execution the suite runs and so claims an average. One cell
// over the allowance is what the allowance is for; a suite whose cells average
// over it is a suite whose projection was wrong. What bounds one cell is the
// guard, which fails it where it runs.
//
// A suite whose cells report nothing under the guard's unit is not checked and
// says so, because a check that silently passed where it found no metric would
// read exactly like a check that passed.
func outranItsSetupAllowance(s suites.Suite, cells []summary.Cell, p suites.Projection) (string, error) {
	mean, n, worst, worstCell := setupOf(cells)
	if n == 0 {
		return fmt.Sprintf("no cell of %s reported %s, so what its setups cost was not checked against the %v the projection charged",
			s.Name, harness.SetupUnit, p.SetupCharge.Round(time.Millisecond)), nil
	}
	line := fmt.Sprintf("the setups of %s averaged %v over %d cell(s) against the %v the projection charged, the longest being %v in %s",
		s.Name, mean.Round(time.Millisecond), n, p.SetupCharge.Round(time.Millisecond),
		worst.Round(time.Millisecond), worstCell)
	if mean > p.SetupCharge {
		return line, fmt.Errorf("%s; the projection this suite was admitted on charges each setup %v and the run's averaged more, "+
			"so either the registration states what the setups now cost or the cells prepare less; "+
			"'iqkvs-bench budget' says what the change costs the campaign",
			line, p.SetupCharge.Round(time.Millisecond))
	}
	return line, nil
}

// preflight refuses a run that could not be recorded, before the measurement
// that would have nowhere to go, and returns what the recording needs.
//
// Both of the documents a run has to write are read here, and the machine the
// directory belongs to is compared with the machine about to be recorded. A
// refusal that arrived afterwards would have spent the suite to learn
// something the directory could have said at the start, and the operator would
// be left holding a result and a directory that will not take it.
//
// The backend a suite names is resolved here for the same reason. A driver
// suite's figures belong to a server, checkpoint 3.6a asks the manifest for
// the image digest of every backend a campaign touched, and a run that could
// not name the image is a run whose rows nobody can tie to a server
// afterwards. The pin is in the tree, so failing to find it means the suite
// names a service the compose file does not define, which is worth an hour of
// nobody's time to discover after the measurement.
//
// It is a function of its own so that the refusals can be put in front of a
// test without running a benchmark, and so that moving it back below the
// measurement is a change somebody has to make deliberately.
func preflight(s suites.Suite, outDir, machineName string) (map[string]backend, []backend, error) {
	held, err := readSummary(outDir)
	if err != nil {
		return nil, nil, err
	}
	if len(held.Runs) > 0 && held.Machine.Name != machineName {
		return nil, nil, fmt.Errorf("the directory holds results measured on %s and this run would record %s, and one directory holds one machine's results; "+
			"give -out a directory of its own for this machine",
			held.Machine.Name, machineName)
	}
	if _, err = readManifest(outDir); err != nil {
		return nil, nil, err
	}

	stackUp := stackIsUp()
	pinned, err := stack(filepath.Join(devModuleRoot(), composeFile))
	if err != nil {
		if s.Backend == "" && (!stackUp || len(s.Dials) == 0) {
			// A suite that needs no container is not stopped by a compose file
			// this process cannot read: there is nothing for it to record.
			// A suite that dials one with the stack up is a different case,
			// because it has rows to attribute and no pin to attribute them
			// with.
			return nil, nil, nil
		}
		return nil, nil, fmt.Errorf("the %s suite's cells open %s and the pins could not be read, "+
			"so this run could not record the backends its figures came from: %w",
			s.Name, strings.Join(s.Services(), ", "), err)
	}
	backends, err := backendsOf(s, pinned, stackUp)
	if err != nil {
		return nil, nil, err
	}
	return pinned, backends, nil
}

// record merges one suite's run into the directory and writes what the
// directory then holds.
//
// Both documents are built before either is written, so that a directory this
// run cannot merge into is left exactly as it was: the raw output of the suite
// is already on disk, so nothing measured is lost by refusing, while a
// half-merged pair of documents would be a directory nobody could repair.
//
// What that does not cover, and what a reader of a directory has to know: the
// two documents are written one after the other, each whole in itself, so a
// process killed between them leaves a merged summary beside a manifest that
// does not name the run, and nothing in the directory says which of the two
// happened. Re-running the same suite into the directory repairs it, because
// the merge replaces that suite in full. Two runners writing into one
// directory at once is not covered either: each reads the directory before it
// writes, so the one that finishes second records a merge that does not hold
// the first, and there is no lock to stop it. A campaign runs its suites one
// after another, which is why neither is a lock rather than a note.
func record(outDir string, profile machine.Profile, incoming *summary.Summary, entry manifestRun, pinned map[string]backend) (summary.Summary, []manifestRun, error) {
	existing, err := readSummary(outDir)
	if err != nil {
		return summary.Summary{}, nil, err
	}
	merged, sum := existing, []byte(nil)
	if incoming != nil {
		if merged, err = summary.Merge(existing, *incoming); err != nil {
			return summary.Summary{}, nil, err
		}
		if sum, err = merged.Marshal(); err != nil {
			return summary.Summary{}, nil, err
		}
	}

	manifest, err := readManifest(outDir)
	if err != nil {
		return summary.Summary{}, nil, err
	}
	manifest = mergeRuns(manifest, entry)
	// The lock file is copied before the manifest is rendered, so that the
	// manifest's account of what the directory holds is taken after everything
	// this run adds to it is there.
	if err := copyCompetitorLock(outDir); err != nil {
		return summary.Summary{}, nil, err
	}
	env, err := environmentFor(profile, manifest, outDir, pinned)
	if err != nil {
		return summary.Summary{}, nil, err
	}

	if sum != nil {
		if err := writeAtomic(filepath.Join(outDir, "summary.json"), sum); err != nil {
			return summary.Summary{}, nil, err
		}
	}
	if err := writeAtomic(filepath.Join(outDir, "environment.json"), env); err != nil {
		return summary.Summary{}, nil, err
	}
	// The checksums are written last and cover everything the directory holds,
	// including the raw output of every suite already in it.
	if err := writeChecksums(outDir); err != nil {
		return summary.Summary{}, nil, err
	}
	return merged, manifest, nil
}

// competitorLock is the pinned version of every library the published
// comparison names, relative to the development module.
const competitorLock = "bench/competitors.lock"

// copyCompetitorLock puts the versions that were measured in the directory
// beside the measurements.
func copyCompetitorLock(outDir string) error {
	raw, err := os.ReadFile(filepath.Join(devModuleRoot(), competitorLock))
	if errors.Is(err, fs.ErrNotExist) {
		fmt.Fprintf(os.Stderr, "iqkvs-bench: %s is not where this runner looks for it, so this directory records no competitor versions\n", competitorLock)
		return nil
	}
	if err != nil {
		return err
	}
	return writeAtomic(filepath.Join(outDir, "competitors.lock"), raw)
}

// toolchain is what the summary records about the build, which is the
// toolchain of the process running the suite rather than the profile's, so
// that a machine profile captured on another day cannot name a compiler that
// did not compile these cells.
//
// The processor count is the one the suite was run at rather than the one
// this process happens to have. A summary records it once for the run instead
// of repeating it in every identifier, so it is the number a reader takes the
// cells beside it to have used, and this process runs on whatever the machine
// has while the suite is held to [harness.MaxProcs], or to what -procs gave
// it. Recording this process's count would put a figure in the artifact that
// every cell's own parameters contradict, and it would be the larger of the
// two. Under a count raised with -procs a cell that sets GOMAXPROCS itself ran
// on fewer than this records, as its own gomaxprocs parameter does; see
// [harness.MaxProcs].
func toolchain() summary.GoEnv { return toolchainAt(harness.MaxProcs) }

// toolchainAt is [toolchain] for a run given procs processors.
func toolchainAt(procs int) summary.GoEnv {
	return summary.GoEnv{
		Version:    runtime.Version(),
		GOARCH:     runtime.GOARCH,
		GOMAXPROCS: procs,
	}
}

// report says what the directory holds now, rather than what this run put in
// it, because the thing a reader has to be able to tell from a directory is
// which suites are in it and which of the campaign's are still to come.
func report(merged summary.Summary, manifest []manifestRun, suite, outDir string, took time.Duration, projection suites.Projection) {
	ran := 0
	for _, c := range merged.Cells {
		if c.Suite == suite {
			ran++
		}
	}
	fmt.Printf("iqkvs-bench: %d cell(s) of %s written to %s, which now holds %d cell(s) from %d suite(s): %s\n",
		ran, suite, outDir, len(merged.Cells), len(merged.Runs), strings.Join(merged.Suites(), ", "))
	if missing := missingSuites(merged); len(missing) > 0 {
		fmt.Printf("iqkvs-bench: the campaign has %d suite(s) not in this directory: %s\n",
			len(missing), strings.Join(missing, ", "))
	}
	// A suite that ran and did not finish is in the directory and is not a
	// result, so it is named here rather than counted among the suites the
	// line above says the directory holds.
	if partial := incompleteSuites(manifest); len(partial) > 0 {
		fmt.Printf("iqkvs-bench: %d suite(s) in this directory did not finish, and hold what they managed: %s\n",
			len(partial), strings.Join(partial, ", "))
	}
	// The real duration beside the projection is how the setup allowance is
	// checked against the world: a suite that takes much longer than it
	// projected has cells whose setup outruns the allowance, and the setup
	// metric in the raw output says which.
	fmt.Printf("iqkvs-bench: the suite took %v against a projection of %v\n",
		took.Round(time.Second), projection.Duration.Round(time.Second))

	// A directory whose runs disagree about any of these is a directory whose
	// cells were not all measured against the same thing. The manifest records
	// each run's own, and saying so here is what stops the disagreement being
	// found months later by somebody comparing two numbers.
	if notice := revisionNotice(manifest); notice != "" {
		fmt.Print(notice)
	}
	if tools := distinct(manifest, func(r manifestRun) string { return r.Execution.Go }); len(tools) > 1 {
		fmt.Printf("\nThis directory now holds results built by %d toolchains: %s.\nThe manifest says which suite was built by which.\n",
			len(tools), readable(tools))
	}
	if digests := distinct(manifest, func(r manifestRun) string { return r.ProfileDigest }); len(digests) > 1 {
		fmt.Printf("\nThe machine profile is not the same for every suite in this directory: %d of them\nhave been recorded, counting a run that recorded none as one of them. The profile\nat the top of the manifest is the one this run saw, and each run carries the\ndigest of the profile it saw.\n", len(digests))
	}
}

// revisionNotice is what a reader is told about the revisions behind a
// directory, and it is the whole of what this run knows about them.
//
// The field a release gate reads is the revision the whole directory
// corresponds to, and there are two ways for a directory not to have one. Runs
// that disagree leave it holding [summary.SeveralRevisions], which is a value
// no commit can equal, so the gate's comparison fails and the directory is
// stopped. Runs that all recorded nothing leave it empty, and an empty field
// is not compared at all, so such a directory is not stopped by that check on
// any commit: the run said nothing about the tree it measured and the gate has
// nothing to disagree with. The second is the quieter of the two and is the
// reason this says anything at all in that case, because the directory itself
// looks the same as one whose runs agree.
//
// It returns the text rather than printing it, so that what a reader is told
// can be held to by a test without the test reading the process's output.
func revisionNotice(runs []manifestRun) string {
	commits := distinct(runs, func(r manifestRun) string { return r.Commit })
	switch {
	case len(commits) > 1:
		// What the gate does is compare the directory's commit with the one
		// being released, so what stops a mixed directory is the directory
		// having no commit of its own to offer. Saying more than that would be
		// crediting the gate with a check it does not make.
		return fmt.Sprintf("\nThis directory now holds results from %d revisions: %s.\nThe manifest says which suite came from which and records %s as the directory's\nown commit, because it has none, so a release gate comparing that field with the\ncommit being released cannot match it.\n",
			len(commits), readable(commits), summary.SeveralRevisions)
	case len(commits) == 1 && commits[0] == "":
		return "\nNo run in this directory recorded a revision, so the directory's own commit is\nempty and nothing here says which tree these cells were measured against. A\nrelease gate that compares that field with the commit being released has nothing\nto compare and does not stop this directory on any commit, so what these figures\ncorrespond to has to be established outside the artifact.\n"
	default:
		return ""
	}
}

// incompleteSuites names the suites whose runs did not finish, so that a
// directory of results is not read as a directory of complete results.
func incompleteSuites(runs []manifestRun) []string {
	var out []string
	for _, r := range runs {
		if r.Accounting.Status == summary.Incomplete {
			out = append(out, r.Suite)
		}
	}
	sort.Strings(out)
	return out
}

// missingSuites names the campaign's suites that a directory does not hold, so
// that a campaign stopped halfway through cannot be read as a finished one.
func missingSuites(merged summary.Summary) []string {
	held := make(map[string]bool, len(merged.Runs))
	for _, r := range merged.Runs {
		held[r.Suite] = true
	}
	var out []string
	for _, s := range suites.CampaignSuites() {
		if !held[s.Name] {
			out = append(out, s.Name)
		}
	}
	return out
}

// distinct lists the values one field takes across the runs, in the order the
// runs are in, so that a manifest can say how many of something it holds.
//
// A run that recorded nothing for the field counts as a value of its own,
// because a directory holding one run that knows its machine profile and one
// that does not is a directory whose runs disagree, and dropping the empty one
// would report agreement that is not there. The manifest adopted from a
// directory written before a directory could hold more than one suite is
// exactly that case: it records no profile digest, and a reader has to see
// that the profile behind those cells is unknown rather than shared.
func distinct(runs []manifestRun, field func(manifestRun) string) []string {
	seen := map[string]bool{}
	var out []string
	for _, r := range runs {
		v := field(r)
		if seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out
}

// unrecorded stands for a value a run did not record, in the messages a reader
// sees. The manifest keeps the empty value, which is the honest thing to
// write, and this is only so that a list does not read as a gap.
const unrecorded = "(none recorded)"

// readable renders a list of values for a message, naming the runs that
// recorded nothing rather than leaving a blank where a value should be.
func readable(values []string) string {
	out := make([]string, 0, len(values))
	for _, v := range values {
		if v == "" {
			v = unrecorded
		}
		out = append(out, v)
	}
	return strings.Join(out, ", ")
}

// manifestRun is one suite's run, as the machine manifest records it.
//
// A directory that holds a campaign holds one of these per suite: the load
// window it ran in, what it was admitted on, what it cost, and the revision
// and toolchain it was measured with. None of those is a property of the
// directory, so a manifest that held one of each would be a manifest of
// whichever suite ran last.
type manifestRun struct {
	// Suite names the suite, and is the key this run replaces on a re-run.
	Suite string `json:"suite"`
	// Timestamp is when the run finished, in RFC 3339.
	Timestamp string `json:"timestamp"`
	// Commit is the revision measured and Dirty whether the tree was clean.
	Commit string `json:"commit"`
	Dirty  bool   `json:"dirty"`
	// Provides travels with the result so that an artifact can be matched to
	// the decisions that cite it without the registry that produced it.
	Provides []string `json:"provides"`
	// ProfileDigest identifies the machine profile this run saw, so that a
	// machine whose governor or kernel changed between two suites is something
	// a reader can detect rather than something the manifest overwrites.
	ProfileDigest string `json:"profile_digest"`
	// Load is what else the machine was doing, sampled at both ends and
	// differenced over the run between them.
	Load machine.Window `json:"load"`
	// Backends are the containers this suite's cells could not run without,
	// with the image digest each is pinned at, so that a figure can be tied to
	// the server that produced it.
	Backends []backend `json:"backends,omitempty"`
	// Accounting is what the run produced set against what it was admitted on:
	// the cells declared, measured, skipped and failed, what each cell that
	// produced no measurement said, and whether the suite finished.
	Accounting accounting `json:"accounting"`
	// Execution is what was run and what it cost.
	Execution manifestExecution `json:"run"`
}

// manifestExecution is what one run executed, what it was admitted on, and
// what it took.
type manifestExecution struct {
	Go         string   `json:"go"`
	GOARCH     string   `json:"goarch"`
	GOMAXPROCS int      `json:"gomaxprocs"`
	BenchTime  string   `json:"benchtime"`
	Count      int      `json:"count"`
	Match      string   `json:"match"`
	Package    string   `json:"package"`
	Tags       []string `json:"tags"`
	Cells      int      `json:"cells"`
	Projected  string   `json:"projected"`
	Timeout    string   `json:"timeout"`
	Elapsed    string   `json:"elapsed"`
}

// mergeRuns replaces one suite's entry and leaves the others, ordered by suite
// so that two directories holding the same suites read the same way.
func mergeRuns(existing []manifestRun, incoming manifestRun) []manifestRun {
	out := make([]manifestRun, 0, len(existing)+1)
	for _, r := range existing {
		if r.Suite != incoming.Suite {
			out = append(out, r)
		}
	}
	out = append(out, incoming)
	sort.Slice(out, func(i, j int) bool { return out[i].Suite < out[j].Suite })
	return out
}

// readSummary returns the summary the directory already holds.
//
// A missing file is an empty summary, which is what a first run into a new
// directory finds. A file that cannot be read or parsed is refused rather than
// replaced: it is the only index of every suite already run into the
// directory, and a run that wrote over it would turn one unreadable file into
// a campaign's worth of measurements nobody can find. The raw output of every
// suite stays in raw/ either way, so a directory whose summary is moved aside
// is rebuilt by running its suites again.
func readSummary(dir string) (summary.Summary, error) {
	path := filepath.Join(dir, "summary.json")
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return summary.Summary{}, nil
	}
	if err != nil {
		return summary.Summary{}, err
	}
	defer f.Close()

	s, err := summary.Load(f)
	if err != nil {
		return summary.Summary{}, fmt.Errorf(
			"%s holds the cells of every suite already run into this directory and cannot be read, so this run will not write over it: %w\n"+
				"Move it aside or repair it, and run the suites whose cells it held again",
			path, err)
	}
	return s, nil
}

// readManifest returns the runs the machine manifest already records.
//
// A manifest written before a directory could hold more than one suite records
// one run, spread across the top level; it is read back as the single run it
// was, so that the suite it names keeps its load window and its projection
// when the next suite arrives.
func readManifest(dir string) ([]manifestRun, error) {
	path := filepath.Join(dir, "environment.json")
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	var doc struct {
		Runs  []manifestRun `json:"runs"`
		Suite string        `json:"suite"`
		manifestRun
		// Backends shadows the embedded run's field of the same name, and it
		// has to, because one key carries two shapes. A directory's manifest
		// records the whole stack under it as an object; a single run from
		// before this manifest had runs at all carries a list of what its own
		// cells needed. Go's decoder prefers the shallower field, so reading it
		// raw here accepts both, and the list is put back on the legacy run
		// below. Without this every suite after the first refused to merge,
		// which is how it was found.
		Backends json.RawMessage `json:"backends"`
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		return nil, fmt.Errorf(
			"%s records the load window and the projection of every suite already run into this directory and cannot be read, so this run will not write over it: %w\n"+
				"Move it aside or repair it, and run the suites it described again",
			path, err)
	}
	if len(doc.Runs) > 0 {
		return doc.Runs, nil
	}
	if doc.Suite == "" {
		return nil, nil
	}
	legacy := doc.manifestRun
	legacy.Suite = doc.Suite
	if len(doc.Backends) > 0 {
		// Only the list shape belongs to a run. The object shape is the
		// directory's own record and is rebuilt from the runs it describes, so
		// a document carrying it leaves this nil rather than failing.
		var list []backend
		if err := json.Unmarshal(doc.Backends, &list); err == nil {
			legacy.Backends = list
		}
	}
	return []manifestRun{legacy}, nil
}

// writeAtomic replaces a file in one step.
//
// The summary is the only index of every suite a directory holds, so a process
// killed halfway through writing it would leave a truncated file that the next
// run would refuse to merge into. Writing beside the target and renaming means
// a reader finds either the file that was there or the whole of the new one.
//
// The working file is removed on every path out of this function, but a
// process killed before the rename leaves it in the directory the checksums
// walk. It is a dot file named after its target, so what it is and which run
// left it are readable from the name, and deleting it is the whole of the
// repair.
func writeAtomic(path string, b []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	// Removing a name that has been renamed away fails harmlessly, so this
	// covers every path out of the function without a flag to say which.
	defer os.Remove(tmp)

	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	// The bytes reach the disk before the name does, so that a machine which
	// loses power during the rename cannot leave the new name on an empty file.
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmp, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// profileDigest identifies a machine profile by its content.
//
// The time of capture is left out, because it differs on every run and a
// digest that changed every run would say nothing about whether the machine
// did.
func profileDigest(p machine.Profile) (string, error) {
	raw, err := p.Marshal()
	if err != nil {
		return "", err
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", err
	}
	delete(doc, "collected")
	canonical, err := json.Marshal(doc)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(canonical)), nil
}

// environmentFor renders the machine profile with every run in the directory
// added.
//
// Only what [machine.Public] keeps of the profile is written. Two runs on two
// different machines still do not look identical, because each run's digest is
// of the whole profile.
//
// The fields a release gate reads stay at the top level, where it reads them,
// and they are derived from the runs rather than taken from the last one: the
// commit is the one every run shares and [summary.SeveralRevisions] when they
// share none, and the directory counts as dirty when any run measured a tree
// that was. Both are conservative in the same direction, which is the only way
// a field a gate reads is worth reading.
func environmentFor(p machine.Profile, runs []manifestRun, outDir string, pinned map[string]backend) ([]byte, error) {
	raw, err := machine.Public(p).Marshal()
	if err != nil {
		return nil, err
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}

	newest := manifestRun{}
	latest := time.Time{}
	dirty := false
	for _, r := range runs {
		if r.Dirty {
			dirty = true
		}
		t, err := time.Parse(time.RFC3339, r.Timestamp)
		if err == nil && !t.Before(latest) {
			newest, latest = r, t
		}
	}
	// A directory corresponds to a revision only while every run shares one.
	// The newest run's was what this field used to hold when they disagreed,
	// and that is the value a gate comparing the field with the commit being
	// released would accept: a directory measured across a rebase passed on
	// the strength of whichever suite happened to run last, and the cells of
	// every suite before it came from another tree.
	commits := distinct(runs, func(r manifestRun) string { return r.Commit })
	commit := ""
	switch {
	case len(commits) == 1:
		commit = commits[0]
	case len(commits) > 1:
		commit = summary.SeveralRevisions
	}

	doc["commit"] = commit
	doc["dirty"] = dirty
	doc["timestamp"] = newest.Timestamp
	// A directory is meant to hold one revision and one toolchain, and these
	// say whether it does. A reader who finds more than one entry here is
	// reading a directory whose cells were not all measured against the same
	// thing, and the runs say which was measured against what.
	doc["commits"] = commits
	doc["toolchains"] = distinct(runs, func(r manifestRun) string { return r.Execution.Go })
	doc["runs"] = runs
	doc["campaign"] = campaignCoverage(runs)
	// The servers the figures came from. the design lists the
	// backend image digests among an artifact's environment metadata, and
	// without them a driver's row cannot be tied to the server that answered
	// it, which is the whole reason the images are pinned by digest.
	if b := backendsFor(runs, pinned); b != nil {
		doc["backends"] = b
	}
	// What this directory holds of the artifact section 28 asks for, and
	// what it does not. A directory that is missing a file the design
	// lists looks exactly like one that is not, and a reader who has to
	// discover the difference by listing the directory is a reader who will
	// not.
	doc["artifact"] = artifactCoverage(outDir)
	// The gate reads machine.provisional; the profile records it at the top
	// level, so it is mirrored where the gate looks.
	doc["machine"] = map[string]any{
		"name":        p.Name,
		"provisional": p.Provisional,
		"status":      p.Status,
		"caveat":      p.Caveat,
	}

	out, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(out, '\n'), nil
}

// artifactCoverage says which of the files the design lists
// this directory holds.
//
// The three the runner writes are named as held whatever the directory looked
// like a moment ago, because this is rendered into one of them and the
// checksums are written after it. The rest are looked for, and the ones that
// are not there are named rather than left to be noticed: the paired table and
// the regression report are statements about this artifact against another
// one, which no run of one suite can make and which `iqkvs-bench compare`
// makes afterwards, and the profiles, the traces and the charts are produced
// by runs this command does not make. Saying so in the manifest is what stops
// a directory being read as the whole of what a release is meant to hold.
func artifactCoverage(outDir string) map[string]any {
	written := map[string]bool{"environment.json": true, "summary.json": true, "SHA256SUMS": true}
	held, missing := []string{}, []string{}
	for _, name := range []string{
		"environment.json", "raw", "benchstat.txt", "summary.json",
		"regressions.md", "competitors.lock", "perf", "profiles", "charts", "SHA256SUMS",
	} {
		if _, err := os.Stat(filepath.Join(outDir, name)); err == nil || written[name] {
			held = append(held, name)
			continue
		}
		missing = append(missing, name)
	}
	return map[string]any{
		// Existing artifact readers use this wire key for held backends.
		"listed_by_section_11_6": held,
		"missing":                missing,
		"note": "A run of one suite writes the manifest, the summary, its own raw output, the competitor lock and the checksums. " +
			"A comparison between two artifacts writes " + benchstatFile + " and " + regressionsFile + ", which is " +
			"'iqkvs-bench compare -baseline <a previous artifact> -out <this directory>' and is made after the campaign " +
			"rather than during it, because a run knows about one directory. Whatever is still missing above is what a " +
			"profiling or charting run produces, which this command does not make.",
	}
}

// campaignCoverage is what the directory would still need for a full campaign.
//
// A directory of three suites and a directory of all of them look alike from
// the outside, and the difference decides whether a table drawn from it is a
// bake-off or a fragment of one, so the manifest states it rather than leaving
// it to be counted.
func campaignCoverage(runs []manifestRun) map[string]any {
	held := make(map[string]bool, len(runs))
	for _, r := range runs {
		held[r.Suite] = true
	}
	campaign := suites.CampaignSuites()
	all := make([]string, 0, len(campaign))
	missing := []string{}
	for _, s := range campaign {
		all = append(all, s.Name)
		if !held[s.Name] {
			missing = append(missing, s.Name)
		}
	}
	// A suite that ran and did not finish is in the directory and is not a
	// result, and it is named here for the reason the missing ones are: a
	// reader counting suites against the campaign would otherwise count it as
	// one of them. Every suite is listed, not only the campaign's, because a
	// directory holds whatever was run into it and a driver suite is out of
	// the default campaign while still being a suite somebody is reading.
	incomplete := []string{}
	for _, r := range runs {
		if r.Accounting.Status == summary.Incomplete {
			incomplete = append(incomplete, r.Suite)
		}
	}
	return map[string]any{"suites": all, "missing": missing, "incomplete": incomplete}
}

// devModuleRoot returns the directory the development module lives in, so that
// the benchmark package paths resolve however the tool was invoked.
//
// It walks up rather than looking in the working directory and its child,
// because three things besides the package paths are now read relative to this
// module: the compose file that pins the backends, the lock file that pins the
// competitors, and nothing else may be invented if either is not found. A run
// started from inside the tree and one started from its root have to find the
// same files, and a test of this program runs in its own package directory,
// which is neither.
//
// The marker is the harness package rather than a go.mod, because a workspace
// has several and the one this wants is the module these suites live in.
func devModuleRoot() string {
	wd, err := os.Getwd()
	if err != nil {
		return "."
	}
	for dir := wd; ; {
		if _, err := os.Stat(filepath.Join(dir, "bench", "harness")); err == nil {
			return dir
		}
		if _, err := os.Stat(filepath.Join(dir, "dev", "bench", "harness")); err == nil {
			return filepath.Join(dir, "dev")
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "."
		}
		dir = parent
	}
}

// revision records what was measured. A dirty tree means the result cannot be
// reproduced, which the release gate treats as disqualifying rather than as a
// warning.
//
// The run's own artifacts are excluded from the judgement. They are written
// into the tree being measured, so counting them would make every run dirty
// and the check would mean nothing.
func revision() (string, bool) {
	commit, err := exec.Command("git", "rev-parse", "HEAD").Output()
	if err != nil {
		return "", true
	}
	status, err := exec.Command("git", "status", "--porcelain").Output()
	if err != nil {
		return strings.TrimSpace(string(commit)), true
	}

	dirty := false
	for line := range strings.SplitSeq(string(status), "\n") {
		if len(line) < 4 {
			continue
		}
		// A porcelain line is a two-character status, a space, then the path,
		// and the first of those two characters is a space for a change that
		// is not staged. The line is deliberately not trimmed before the path
		// is taken: trimming removed that space, the fixed offset then landed
		// one character inside the path, and the exemption below stopped
		// matching. Since a run of this command writes its own artifact and
		// nothing else, every run recorded itself as measured on a dirty tree,
		// which is what the release gate then refused the artifact for.
		if strings.HasPrefix(porcelainPath(line), resultsDir) {
			continue
		}
		dirty = true
		break
	}
	return strings.TrimSpace(string(commit)), dirty
}

// porcelainPath returns the path a line of git's porcelain status names.
//
// It is a function so that it can be driven by a test, which is what this was
// missing: the path used to be taken with a fixed offset from a trimmed line,
// and trimming removes the leading space a status carries when a change is not
// staged, so the path lost its first character for exactly the lines a run of
// this command produces.
func porcelainPath(line string) string {
	if len(line) < 4 {
		return ""
	}
	// A two-character status, a space, then the path.
	path := line[3:]
	// A rename reports where it came from and where it went; the path that
	// matters is the second.
	if i := strings.Index(path, " -> "); i >= 0 {
		path = path[i+len(" -> "):]
	}
	return strings.Trim(path, `"`)
}

// resultsDir is where a run writes, relative to the repository root.
const resultsDir = "dev/bench/results/"

// killGrace is how long a suite that has been asked to quit at the ceiling has
// to dump its stacks and close its output before it is killed outright.
//
// It is a grace period and not a second ceiling: a suite that has reached
// [harness.SuiteTimeout] is over already, and this is only the difference
// between a runner that reports what the suite was doing and one that reports
// that it stopped.
const killGrace = 30 * time.Second

// writeChecksums records what the run produced, so that an artifact edited
// after the fact is detectable.
func writeChecksums(dir string) error {
	var lines []string
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || d.Name() == "SHA256SUMS" {
			return err
		}
		b, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		rel, rerr := filepath.Rel(dir, path)
		if rerr != nil {
			return rerr
		}
		// Slashes whatever the platform, so that sha256sum -c reads the file
		// on the machine that checks it, not only on the one that wrote it.
		lines = append(lines, fmt.Sprintf("%x  %s", sha256.Sum256(b), filepath.ToSlash(rel)))
		return nil
	})
	if err != nil {
		return err
	}
	sort.Strings(lines)
	return os.WriteFile(filepath.Join(dir, "SHA256SUMS"),
		[]byte(strings.Join(lines, "\n")+"\n"), 0o644)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "iqkvs-bench:", err)
	os.Exit(1)
}

// Public target files identify a benchmark role without publishing host inventory.
func publicProfile(name, role string) ([]byte, error) {
	return json.MarshalIndent(struct {
		Name        string `json:"name"`
		Role        string `json:"role"`
		Provisional bool   `json:"provisional"`
		Caveat      string `json:"caveat"`
	}{name, role, true, "Not authoritative: no hardware inventory or measured qualification is committed."}, "", "  ")
}
