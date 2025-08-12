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
//	iqkvs-bench run -suite <name> -out <dir>
//
// A suite is run only when its projected cost is known and within the budget
// the harness package declares, and go test is given a timeout derived from
// that budget, so that a suite which runs away is killed rather than left.
// The budget command prints every suite's projection and the campaign's
// total without running anything.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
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
		if composite, ok := memberOf[s.Name]; ok {
			verdict += ", run by " + composite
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
		fmt.Printf("the campaign projects to %v, within the %v total budget\n", c.Total.Round(time.Second), harness.TotalBudget)
	}
	fmt.Printf("each execution of a cell is budgeted at %v, its setup at %v, and a suite is killed at %v\n",
		harness.CellBudget, harness.SetupBudget, harness.SuiteTimeout)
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
	_ = fs.Parse(args)

	if *name == "" || *out == "" {
		fmt.Fprintln(os.Stderr, "iqkvs-bench run: -suite and -out are required")
		os.Exit(2)
	}
	s, ok := suites.Lookup(*name)
	if !ok {
		fmt.Fprintf(os.Stderr, "iqkvs-bench run: no suite named %q; try 'iqkvs-bench suites'\n", *name)
		os.Exit(1)
	}
	if err := run(s, *out, *machineName, *force); err != nil {
		fatal(err)
	}
}

// run executes a suite and writes its artifacts.
//
// The raw output is written before it is parsed, so that a run whose parse
// fails is not a run whose measurements are lost, and so that anybody can check
// the summary against the bytes the toolchain actually produced.
func run(s suites.Suite, outDir, machineName string, force bool) error {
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
	fmt.Fprintf(os.Stderr, "iqkvs-bench: %s runs %d cells %d times, projected at %v within the %v suite budget; go test is killed at %v\n",
		s.Name, projection.Cells, s.Count, projection.Duration.Round(time.Second), harness.SuiteBudget, harness.SuiteTimeout)

	if err := os.MkdirAll(filepath.Join(outDir, "raw"), 0o755); err != nil {
		return err
	}

	profile := machine.Capture(machineName, "")
	commit, dirty := revision()

	// The environment manifest carries the machine and what was measured on
	// it. The release gate reads the commit and the dirtiness from here, so
	// writing them only into the summary would leave the gate checking fields
	// that are always absent and therefore always passing.

	// What else the machine is doing, sampled before the run and again after.
	// A single sample misses work that starts halfway through, which is the
	// case that produces a result nobody can explain months later.
	loadBefore := machine.CaptureLoad()
	if loadBefore.Contended() && !force {
		return fmt.Errorf(
			"the machine is busy with other work, so this run would measure the contention: %s\n"+
				"Wait for it to finish, or pass -force to record the numbers with the contention noted",
			loadBefore.Describe())
	}
	fmt.Fprintf(os.Stderr, "iqkvs-bench: before: %s\n", loadBefore.Describe())

	// The timeout is the budget's, not a generous constant: a suite is
	// admitted on its projection, and one that runs to twice the suite budget
	// is running away whatever its cells reported. Killed, its raw output is
	// still written below, so nothing it did manage is lost.
	args := []string{
		"test", "-run", "^$",
		"-bench", s.Match,
		"-benchtime", s.BenchTime.String(),
		"-count", strconv.Itoa(s.Count),
		"-benchmem",
		"-timeout", harness.SuiteTimeout.String(),
	}
	// A suite that measures an alternative which exists only under a build
	// tag is compiled under it here, or it would measure the default build
	// under the tagged suite's name and the comparison the tag exists for
	// would be a comparison of one thing with itself.
	if len(s.BuildTags) > 0 {
		args = append(args, "-tags", strings.Join(s.BuildTags, ","))
	}
	args = append(args, s.Package)
	fmt.Fprintf(os.Stderr, "iqkvs-bench: go %s\n", strings.Join(args, " "))

	cmd := exec.Command("go", args...)
	cmd.Dir = devModuleRoot()
	cmd.Stderr = os.Stderr
	started := time.Now()
	raw, runErr := cmd.Output()
	took := time.Since(started)

	loadAfter := machine.CaptureLoad()
	window := machine.NewWindow(loadBefore, loadAfter)
	fmt.Fprintf(os.Stderr, "iqkvs-bench: after:  %s\n", loadAfter.Describe())

	rawPath := filepath.Join(outDir, "raw", s.Name+".txt")
	if werr := os.WriteFile(rawPath, raw, 0o644); werr != nil {
		return werr
	}
	if runErr != nil {
		return fmt.Errorf("the suite did not complete after %v, with a projection of %v and a kill at %v; its output is in %s: %w",
			took.Round(time.Second), projection.Duration.Round(time.Second), harness.SuiteTimeout, rawPath, runErr)
	}

	// The environment manifest is written after the run, because it records
	// the load at both ends and the second sample does not exist until the run
	// is over.
	env, err := environmentFor(profile, s, projection, commit, dirty, window)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(outDir, "environment.json"), env, 0o644); err != nil {
		return err
	}

	samples, err := summary.Parse(bytes.NewReader(raw))
	if err != nil {
		return err
	}
	cells := summary.Aggregate(samples)
	if len(cells) == 0 {
		return fmt.Errorf("the suite produced no benchmark lines; see %s", rawPath)
	}

	sum := summary.Summary{
		Schema: summary.Schema,
		Suite:  s.Name,
		Machine: summary.Machine{
			Name:        profile.Name,
			Provisional: profile.Provisional,
			Caveat:      profile.Caveat,
		},
		Commit: commit,
		Dirty:  dirty,
		Go: summary.GoEnv{
			Version:    runtime.Version(),
			GOARCH:     runtime.GOARCH,
			GOMAXPROCS: runtime.GOMAXPROCS(0),
		},
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Cells:     cells,
	}
	b, err := sum.Marshal()
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(outDir, "summary.json"), b, 0o644); err != nil {
		return err
	}

	if err := writeChecksums(outDir); err != nil {
		return err
	}

	fmt.Printf("iqkvs-bench: %d cell(s) written to %s\n", len(cells), outDir)
	// The real duration beside the projection is how the setup allowance is
	// checked against the world: a suite that takes much longer than it
	// projected has cells whose setup outruns the allowance, and the setup
	// metric in the raw output says which.
	fmt.Printf("iqkvs-bench: the suite took %v against a projection of %v\n",
		took.Round(time.Second), projection.Duration.Round(time.Second))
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

// environmentFor renders the machine profile with the run's own context added.
//
// The profile is re-encoded through a map rather than a struct so that a field
// the capture package grows appears here without this function being edited:
// an environment manifest that quietly dropped a field would make two runs on
// two different machines look identical.
func environmentFor(p machine.Profile, s suites.Suite, projection suites.Projection, commit string, dirty bool, load machine.Window) ([]byte, error) {
	raw, err := p.Marshal()
	if err != nil {
		return nil, err
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}

	doc["commit"] = commit
	doc["dirty"] = dirty
	doc["load"] = load
	doc["suite"] = s.Name
	// The identifiers travel with the result so that an artifact can be
	// matched to the decisions that cite it without the registry that
	// produced it; the build tags travel with it because two results that
	// differ only by the tag are a comparison, not a regression. Both are
	// written as an empty list rather than null when absent, so a reader
	// parsing the manifest sees an answer rather than a missing field.
	doc["provides"] = append([]string{}, s.Provides...)
	doc["timestamp"] = time.Now().UTC().Format(time.RFC3339)
	doc["run"] = map[string]any{
		"go":         runtime.Version(),
		"goarch":     runtime.GOARCH,
		"gomaxprocs": runtime.GOMAXPROCS(0),
		"benchtime":  s.BenchTime.String(),
		"count":      s.Count,
		"match":      s.Match,
		"package":    s.Package,
		"tags":       append([]string{}, s.BuildTags...),
		// What the run was admitted on travels with what it produced, so that
		// a result can be read against the budget it was made under and a
		// budget changed later cannot make an old run look like a breach.
		"cells":     projection.Cells,
		"projected": projection.Duration.String(),
		"timeout":   harness.SuiteTimeout.String(),
	}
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

// devModuleRoot returns the directory the development module lives in, so that
// the benchmark package paths resolve however the tool was invoked.
func devModuleRoot() string {
	if wd, err := os.Getwd(); err == nil {
		if _, err := os.Stat(filepath.Join(wd, "bench")); err == nil {
			return wd
		}
		if _, err := os.Stat(filepath.Join(wd, "dev", "bench")); err == nil {
			return filepath.Join(wd, "dev")
		}
	}
	return "."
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
	for line := range strings.SplitSeq(strings.TrimSpace(string(status)), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		// A porcelain line is a two-character status, a space, then the path.
		path := strings.TrimSpace(line[min(3, len(line)):])
		if strings.HasPrefix(path, resultsDir) {
			continue
		}
		dirty = true
		break
	}
	return strings.TrimSpace(string(commit)), dirty
}

// resultsDir is where a run writes, relative to the repository root.
const resultsDir = "dev/bench/results/"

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
		lines = append(lines, fmt.Sprintf("%x  %s", sha256.Sum256(b), rel))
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
