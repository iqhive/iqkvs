package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/machine"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	"github.com/iqhive/iqkvs/dev/bench/summary"
)

// testProfile is a machine profile with nothing sampled from the machine the
// test happens to run on, so that the artifacts a test reads back are the ones
// it wrote.
func testProfile() machine.Profile {
	return machine.Profile{Name: "refbox-amd64", Role: "test"}
}

// suiteArtifacts is what the runner hands to record once a suite has run: the
// suite's summary and the manifest entry for the run that produced it.
func suiteArtifacts(suite, commit, timestamp string, ids ...string) (summary.Summary, manifestRun) {
	cells := make([]summary.Cell, 0, len(ids))
	for _, id := range ids {
		cells = append(cells, summary.Cell{
			Suite:     suite,
			ID:        id,
			Benchmark: strings.SplitN(id, "/", 2)[0],
			Metrics:   map[string]float64{"ns_op": 1},
		})
	}
	goEnv := summary.GoEnv{Version: "go1.26.0", GOARCH: "amd64", GOMAXPROCS: 16}
	sum := summary.Summary{
		Schema:    summary.Schema,
		Suite:     suite,
		Machine:   summary.Machine{Name: "refbox-amd64"},
		Commit:    commit,
		Go:        goEnv,
		Timestamp: timestamp,
		Runs: []summary.Run{{
			Suite:     suite,
			Timestamp: timestamp,
			Commit:    commit,
			Go:        goEnv,
			Cells:     len(ids),
		}},
		Cells: cells,
	}
	entry := manifestRun{
		Suite:         suite,
		Timestamp:     timestamp,
		Commit:        commit,
		Provides:      []string{},
		ProfileDigest: "digest-" + suite,
		Load:          machine.NewWindow(machine.Load{Average1: 1, CPUs: 64}, machine.Load{Average1: 2, CPUs: 64}),
		Execution: manifestExecution{
			Go:        "go1.26.0",
			Cells:     len(ids),
			Projected: "4s",
			Elapsed:   "3s",
			Package:   "./bench/" + suite,
		},
	}
	return sum, entry
}

// readDir returns the two documents a results directory holds.
func readDir(t *testing.T, dir string) (summary.Summary, map[string]any) {
	t.Helper()
	f, err := os.Open(filepath.Join(dir, "summary.json"))
	if err != nil {
		t.Fatalf("summary.json: %v", err)
	}
	defer f.Close()
	sum, err := summary.Load(f)
	if err != nil {
		t.Fatalf("summary.json: %v", err)
	}
	b, err := os.ReadFile(filepath.Join(dir, "environment.json"))
	if err != nil {
		t.Fatalf("environment.json: %v", err)
	}
	var env map[string]any
	if err := json.Unmarshal(b, &env); err != nil {
		t.Fatalf("environment.json: %v", err)
	}
	return sum, env
}

func suitesOf(sum summary.Summary, suite string) int {
	n := 0
	for _, c := range sum.Cells {
		if c.Suite == suite {
			n++
		}
	}
	return n
}

// TestRecordKeepsEverySuiteRunIntoOneDirectory is the behaviour a campaign
// depends on: it writes twenty-odd suites into one directory, and each one has
// to leave the others where they are.
func TestRecordKeepsEverySuiteRunIntoOneDirectory(t *testing.T) {
	dir := t.TempDir()

	sum, entry := suiteArtifacts("sentinel", "aaa", "2026-03-03T09:00:00Z", "BenchmarkMapGet", "BenchmarkSyncMapGet")
	if _, _, err := record(dir, testProfile(), &sum, entry, nil); err != nil {
		t.Fatalf("first suite: %v", err)
	}
	sum, entry = suiteArtifacts("balttl", "aaa", "2026-03-03T09:05:00Z", "BenchmarkTTL/engine=balanced")
	if _, _, err := record(dir, testProfile(), &sum, entry, nil); err != nil {
		t.Fatalf("second suite: %v", err)
	}

	held, env := readDir(t, dir)
	if got := held.Suites(); len(got) != 2 {
		t.Fatalf("the directory should hold both suites, got %v", got)
	}
	if suitesOf(held, "sentinel") != 2 || suitesOf(held, "balttl") != 1 {
		t.Fatalf("both suites' cells should be in the directory, got %d and %d",
			suitesOf(held, "sentinel"), suitesOf(held, "balttl"))
	}
	runs, ok := env["runs"].([]any)
	if !ok || len(runs) != 2 {
		t.Fatalf("the manifest should record both runs, got %v", env["runs"])
	}
	// Each suite ran in its own load window and cost its own time, and the
	// manifest is the only place either is recorded.
	for _, r := range runs {
		entry, _ := r.(map[string]any)
		if entry["load"] == nil || entry["run"] == nil {
			t.Fatalf("every run should carry its own load window and what it executed, got %v", entry)
		}
	}

	// A directory holding two suites of a longer campaign must not read as a
	// finished one.
	campaign, ok := env["campaign"].(map[string]any)
	if !ok {
		t.Fatalf("the manifest should say what a full campaign is, got %v", env["campaign"])
	}
	missing, ok := campaign["missing"].([]any)
	if !ok || len(missing) == 0 {
		t.Fatalf("the manifest should name the campaign's suites this directory does not hold, got %v", campaign["missing"])
	}
}

// TestRecordReplacesOnlyTheSuiteRerun holds the other half: re-running one
// suite repairs that suite and leaves the campaign around it alone.
func TestRecordReplacesOnlyTheSuiteRerun(t *testing.T) {
	dir := t.TempDir()

	sum, entry := suiteArtifacts("sentinel", "aaa", "2026-03-03T09:00:00Z", "BenchmarkMapGet", "BenchmarkSyncMapGet")
	if _, _, err := record(dir, testProfile(), &sum, entry, nil); err != nil {
		t.Fatalf("first suite: %v", err)
	}
	sum, entry = suiteArtifacts("balttl", "aaa", "2026-03-03T09:05:00Z", "BenchmarkTTL/engine=balanced")
	if _, _, err := record(dir, testProfile(), &sum, entry, nil); err != nil {
		t.Fatalf("second suite: %v", err)
	}
	sum, entry = suiteArtifacts("sentinel", "bbb", "2026-03-03T10:00:00Z", "BenchmarkMapGet")
	if _, _, err := record(dir, testProfile(), &sum, entry, nil); err != nil {
		t.Fatalf("re-run: %v", err)
	}

	held, env := readDir(t, dir)
	if suitesOf(held, "sentinel") != 1 {
		t.Fatalf("the re-run should have replaced its own cells, got %d", suitesOf(held, "sentinel"))
	}
	if suitesOf(held, "balttl") != 1 {
		t.Fatalf("the re-run should have left the other suite's cells alone, got %d", suitesOf(held, "balttl"))
	}
	if runs, _ := env["runs"].([]any); len(runs) != 2 {
		t.Fatalf("a re-run should replace its own record rather than add one, got %v", env["runs"])
	}
	// The suites were measured at different revisions, and the manifest says
	// so rather than reporting whichever ran last as the directory's.
	commits, ok := env["commits"].([]any)
	if !ok || len(commits) != 2 {
		t.Fatalf("the manifest should list every revision the directory holds, got %v", env["commits"])
	}
}

// TestRecordRefusesASummaryItCannotRead holds the promise that a directory is
// never made worse: a summary that cannot be parsed stops the merge and is
// left exactly as it was found.
func TestRecordRefusesASummaryItCannotRead(t *testing.T) {
	dir := t.TempDir()
	sum, entry := suiteArtifacts("sentinel", "aaa", "2026-03-03T09:00:00Z", "BenchmarkMapGet")
	if _, _, err := record(dir, testProfile(), &sum, entry, nil); err != nil {
		t.Fatalf("first suite: %v", err)
	}

	path := filepath.Join(dir, "summary.json")
	whole, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	truncated := whole[:len(whole)/2]
	if err := os.WriteFile(path, truncated, 0o644); err != nil {
		t.Fatal(err)
	}

	sum, entry = suiteArtifacts("balttl", "aaa", "2026-03-03T09:05:00Z", "BenchmarkTTL/engine=balanced")
	_, _, err = record(dir, testProfile(), &sum, entry, nil)
	if err == nil {
		t.Fatal("a summary that cannot be read should stop the merge rather than be written over")
	}
	if !strings.Contains(err.Error(), "summary.json") {
		t.Fatalf("the refusal should name the file that has to be dealt with, got %v", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(truncated) {
		t.Fatal("the file that could not be read should be left as it was, so that whatever survives in it can be recovered")
	}
}

// TestRecordChecksumsEverythingTheDirectoryHolds keeps the checksums covering
// the whole directory as it grows, rather than the last suite's files.
func TestRecordChecksumsEverythingTheDirectoryHolds(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "raw"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, suite := range []string{"sentinel", "balttl"} {
		if err := os.WriteFile(filepath.Join(dir, "raw", suite+".txt"), []byte("BenchmarkX 1 1 ns/op\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		sum, entry := suiteArtifacts(suite, "aaa", "2026-03-03T09:00:00Z", "BenchmarkX")
		if _, _, err := record(dir, testProfile(), &sum, entry, nil); err != nil {
			t.Fatalf("%s: %v", suite, err)
		}
	}

	b, err := os.ReadFile(filepath.Join(dir, "SHA256SUMS"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"summary.json", "environment.json", "raw/sentinel.txt", "raw/balttl.txt"} {
		if !strings.Contains(string(b), want) {
			t.Fatalf("the checksums should cover %s, got:\n%s", want, b)
		}
	}
}

// TestRecordAdoptsADirectoryWrittenBeforeTheMerge reads the shape the runner
// used to write, so that the artifacts already on disk are merged into rather
// than discarded.
func TestRecordAdoptsADirectoryWrittenBeforeTheMerge(t *testing.T) {
	dir := t.TempDir()
	legacySummary := `{"schema":1,"suite":"sentinel","machine":{"name":"refbox-amd64","provisional":false},` +
		`"commit":"aaa","dirty":false,"go":{"version":"go1.26.0","goarch":"amd64","gomaxprocs":16},` +
		`"timestamp":"2026-03-03T09:00:00Z","cells":[{"id":"BenchmarkMapGet","benchmark":"BenchmarkMapGet","params":{},"n":1,"samples":1,"metrics":{"ns_op":1}}]}`
	legacyEnv := `{"name":"refbox-amd64","suite":"sentinel","commit":"aaa","dirty":false,` +
		`"timestamp":"2026-03-03T09:00:00Z","load":{"before":{"average_1":1,"cpus":64},"after":{"average_1":2,"cpus":64}},` +
		`"run":{"go":"go1.26.0","cells":3,"projected":"4s"},"machine":{"name":"refbox-amd64"}}`
	if err := os.WriteFile(filepath.Join(dir, "summary.json"), []byte(legacySummary), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "environment.json"), []byte(legacyEnv), 0o644); err != nil {
		t.Fatal(err)
	}

	sum, entry := suiteArtifacts("balttl", "aaa", "2026-03-03T09:05:00Z", "BenchmarkTTL/engine=balanced")
	if _, _, err := record(dir, testProfile(), &sum, entry, nil); err != nil {
		t.Fatalf("merging into a directory written before the merge existed: %v", err)
	}

	held, env := readDir(t, dir)
	if suitesOf(held, "sentinel") != 1 || suitesOf(held, "balttl") != 1 {
		t.Fatalf("the older summary's cells should have survived, got %d and %d",
			suitesOf(held, "sentinel"), suitesOf(held, "balttl"))
	}
	runs, _ := env["runs"].([]any)
	if len(runs) != 2 {
		t.Fatalf("the older manifest's single run should have been kept beside the new one, got %v", env["runs"])
	}
	for _, r := range runs {
		entry, _ := r.(map[string]any)
		if entry["suite"] == "sentinel" && entry["load"] == nil {
			t.Fatal("the older run's load window should have been kept")
		}
	}
}

// refusedBefore runs a suite into a directory with a measurement that records
// being reached and produces nothing, which is how a test tells a refusal that
// cost nothing from one that cost a suite. The suite is a registered one, so
// the projection and the budget admit it exactly as they would on a real run.
func refusedBefore(t *testing.T, dir, machineName string) error {
	t.Helper()
	s, ok := suites.Lookup("sentinel")
	if !ok {
		t.Fatal("the sentinel suite should be registered")
	}
	spent := false
	err := runWith(s, dir, machineName, false, func(suites.Suite) ([]byte, time.Duration, error) {
		spent = true
		return nil, 0, nil
	})
	if err == nil {
		t.Fatal("a directory this run cannot merge into should be refused")
	}
	if spent {
		t.Fatalf("the refusal should have come before the suite ran: %v", err)
	}
	return err
}

// TestRunRefusesBeforeSpendingTheMeasurement is the promise the runner leans on
// hardest, and the one a test entering at record cannot see: a directory that
// cannot be merged into is refused while the measurement is still unspent.
// Moving the pre-flight below the run would leave every other test in this file
// passing and this one failing, which is the point of it.
func TestRunRefusesBeforeSpendingTheMeasurement(t *testing.T) {
	t.Run("a summary it cannot read", func(t *testing.T) {
		dir := t.TempDir()
		sum, entry := suiteArtifacts("balttl", "aaa", "2026-03-03T09:00:00Z", "BenchmarkTTL/engine=balanced")
		if _, _, err := record(dir, testProfile(), &sum, entry, nil); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "summary.json")
		whole, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		truncated := whole[:len(whole)/2]
		if err := os.WriteFile(path, truncated, 0o644); err != nil {
			t.Fatal(err)
		}

		if err := refusedBefore(t, dir, "refbox-amd64"); !strings.Contains(err.Error(), "summary.json") {
			t.Fatalf("the refusal should name the file that has to be dealt with, got %v", err)
		}
		// The file the run refused to merge into is the only index of the
		// cells already in the directory, so a refusal that damaged it would
		// be worse than the merge it declined to make.
		after, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if string(after) != string(truncated) {
			t.Fatal("the summary that could not be read should be left exactly as it was found")
		}
	})

	t.Run("a manifest it cannot read", func(t *testing.T) {
		dir := t.TempDir()
		sum, entry := suiteArtifacts("balttl", "aaa", "2026-03-03T09:00:00Z", "BenchmarkTTL/engine=balanced")
		if _, _, err := record(dir, testProfile(), &sum, entry, nil); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "environment.json"), []byte("{\"runs\":["), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := refusedBefore(t, dir, "refbox-amd64"); !strings.Contains(err.Error(), "environment.json") {
			t.Fatalf("the refusal should name the manifest, which holds every run's load window, got %v", err)
		}
	})

	t.Run("another machine's directory", func(t *testing.T) {
		dir := t.TempDir()
		sum, entry := suiteArtifacts("balttl", "aaa", "2026-03-03T09:00:00Z", "BenchmarkTTL/engine=balanced")
		if _, _, err := record(dir, testProfile(), &sum, entry, nil); err != nil {
			t.Fatal(err)
		}
		if err := refusedBefore(t, dir, "laptop"); !strings.Contains(err.Error(), "refbox-amd64") {
			t.Fatalf("the refusal should name the machine whose results the directory holds, got %v", err)
		}
	})
}

// TestRecordRefusesAManifestItCannotRead holds the second document to the same
// promise as the first. The manifest is read before either is written, so a
// manifest nobody can parse has to leave the summary beside it untouched.
func TestRecordRefusesAManifestItCannotRead(t *testing.T) {
	dir := t.TempDir()
	sum, entry := suiteArtifacts("sentinel", "aaa", "2026-03-03T09:00:00Z", "BenchmarkMapGet")
	if _, _, err := record(dir, testProfile(), &sum, entry, nil); err != nil {
		t.Fatal(err)
	}
	summaryBefore, err := os.ReadFile(filepath.Join(dir, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	broken := []byte("{\"runs\": [ {\"suite\": ")
	if err := os.WriteFile(filepath.Join(dir, "environment.json"), broken, 0o644); err != nil {
		t.Fatal(err)
	}

	sum, entry = suiteArtifacts("balttl", "aaa", "2026-03-03T09:05:00Z", "BenchmarkTTL/engine=balanced")
	_, _, err = record(dir, testProfile(), &sum, entry, nil)
	if err == nil {
		t.Fatal("a manifest that cannot be read should stop the merge rather than be written over")
	}
	if !strings.Contains(err.Error(), "environment.json") {
		t.Fatalf("the refusal should name the file that has to be dealt with, got %v", err)
	}
	after, err := os.ReadFile(filepath.Join(dir, "environment.json"))
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(broken) {
		t.Fatal("the manifest that could not be read should be left as it was")
	}
	summaryAfter, err := os.ReadFile(filepath.Join(dir, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	if string(summaryAfter) != string(summaryBefore) {
		t.Fatal("a refusal on the manifest should leave the summary as it was, or the directory is half merged")
	}
}

// TestEnvironmentCorrespondsToNoRevisionWhenTheRunsDisagree is what a release
// gate reads. The field means the revision the whole directory corresponds to,
// and a directory assembled across a rebase corresponds to none: reporting the
// newest run's would let such a directory pass a check against one commit on
// the strength of whichever suite ran last.
func TestEnvironmentCorrespondsToNoRevisionWhenTheRunsDisagree(t *testing.T) {
	dir := t.TempDir()
	sum, entry := suiteArtifacts("sentinel", "aaa", "2026-03-03T09:00:00Z", "BenchmarkMapGet")
	if _, _, err := record(dir, testProfile(), &sum, entry, nil); err != nil {
		t.Fatal(err)
	}
	held, env := readDir(t, dir)
	if env["commit"] != "aaa" || held.Commit != "aaa" {
		t.Fatalf("one run's revision is the directory's, got %v and %q", env["commit"], held.Commit)
	}

	sum, entry = suiteArtifacts("balttl", "bbb", "2026-03-03T09:05:00Z", "BenchmarkTTL/engine=balanced")
	if _, _, err := record(dir, testProfile(), &sum, entry, nil); err != nil {
		t.Fatal(err)
	}
	held, env = readDir(t, dir)
	if env["commit"] != summary.SeveralRevisions {
		t.Fatalf("a directory of two revisions corresponds to neither, got %v", env["commit"])
	}
	if held.Commit != summary.SeveralRevisions {
		t.Fatalf("the summary should say the same as the manifest, got %q", held.Commit)
	}
	if commits, _ := env["commits"].([]any); len(commits) != 2 {
		t.Fatalf("the manifest should still list both revisions, got %v", env["commits"])
	}
}

// TestDistinctCountsARunThatRecordedNothing keeps the warnings honest. A run
// that recorded no machine profile does not agree with one that did, and
// skipping it was what kept the warning quiet on the directory where a run
// adopted from the older shape sits beside a fresh one.
func TestDistinctCountsARunThatRecordedNothing(t *testing.T) {
	runs := []manifestRun{
		{Suite: "zerocopy", ProfileDigest: ""},
		{Suite: "sentinel", ProfileDigest: "d1"},
	}
	digests := distinct(runs, func(r manifestRun) string { return r.ProfileDigest })
	if len(digests) != 2 {
		t.Fatalf("a run that recorded no profile is not a run that recorded the same one, got %v", digests)
	}
	if got := readable(digests); !strings.Contains(got, unrecorded) {
		t.Fatalf("a message listing the values should say which run recorded none, got %q", got)
	}
}

// TestWriteAtomicLeavesNothingBehind holds the second of the two properties
// the summary depends on: the working file the replacement was built in is not
// left in the directory the checksums walk, and the target is left readable by
// everybody who reads the artifact. That the replacement is whole or has not
// happened is the other one, and it is held by
// [TestWriteAtomicIsWholeOrItHasNotHappened] rather than here, because writing
// two files in sequence and reading the second says nothing about what a
// reader would have found between them.
func TestWriteAtomicLeavesNothingBehind(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "summary.json")
	if err := writeAtomic(path, []byte("first\n")); err != nil {
		t.Fatal(err)
	}
	if err := writeAtomic(path, []byte("second\n")); err != nil {
		t.Fatal(err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "summary.json" {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("the replacement should leave the target and nothing else, got %v", names)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != "second\n" {
		t.Fatalf("the file should hold the whole of the new content, got %q", b)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	// Windows keeps no permission bits for a file beyond whether it is read
	// only, and reports every writable file as 0666, so there the bits say
	// nothing about what the runner set.
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o644 {
		t.Fatalf("an artifact everybody reads should be readable, got %v", info.Mode().Perm())
	}
}

// TestARunThatOutrunsTheCellBudgetFails holds the runner to the owner's
// ceiling on one execution of one cell, measured rather than projected.
//
// A projection is an allowance and a run may go past it, which is why the
// overrun is not what fails a run. What fails it is the cell budget over the
// executions the suite actually performed, and the suite budget over the whole
// of it. Before this the runner printed the elapsed time beside the projection
// and exited zero whatever the ratio, so the mechanism that caught the first
// campaign's overrun was a person reading the log after the campaign was over.
func TestARunThatOutrunsTheCellBudgetFails(t *testing.T) {
	s := suites.Suite{
		Name: "t", Package: "./bench/cells", Match: "^BenchmarkX$",
		BenchTime: harness.BenchTime, Count: harness.Count, Cells: 10,
	}
	p, err := suites.Project(s)
	if err != nil {
		t.Fatal(err)
	}
	runs := time.Duration(p.Executions())
	cases := []struct {
		name string
		took time.Duration
		want string
	}{
		{"inside both bounds", p.Duration, ""},
		{"past the projection and inside the cell budget", runs * harness.CellBudget, ""},
		{"past the cell budget", runs*harness.CellBudget + time.Second, "one execution of one cell"},
		{"past the suite budget", harness.SuiteBudget + time.Second, "suite budget"},
	}
	for _, c := range cases {
		err := overran(s, c.took, p)
		switch {
		case c.want == "" && err != nil:
			t.Errorf("%s: a run of %v was refused: %v", c.name, c.took, err)
		case c.want != "" && err == nil:
			t.Errorf("%s: a run of %v over %d executions was accepted", c.name, c.took, p.Executions())
		case c.want != "" && !strings.Contains(err.Error(), c.want):
			t.Errorf("%s: refused with %q, which does not say %q", c.name, err, c.want)
		}
	}
}

// TestARunWhoseSetupsOutranTheAllowanceFails drives the check that closes the
// only term of the projection that is a claim about the world.
//
// A registration says what a preparation costs and the projection multiplies
// that by every execution the suite runs, so a charge that is too low admits a
// suite at a price no run of it produces. Every registration that states an
// allowance said the guard's own figures held it true, and for a round nothing
// read one back: the guard reported the number into the raw output, the summary
// carried it, and nothing compared it with anything. The cases below are the
// mean under the charge, the mean over it, one cell over it while the mean is
// under, and a run whose cells reported the metric not at all.
func TestARunWhoseSetupsOutranTheAllowanceFails(t *testing.T) {
	s := suites.Suite{
		Name: "t", Package: "./bench/cells", Match: "^BenchmarkX$",
		BenchTime: harness.BenchTime, Count: harness.Count, Cells: 2,
	}
	p, err := suites.Project(s)
	if err != nil {
		t.Fatal(err)
	}
	charged := float64(p.SetupCharge) / float64(time.Millisecond)
	unit := setupUnitKey()
	cell := func(id string, setup float64) summary.Cell {
		return summary.Cell{Suite: s.Name, ID: id, Metrics: map[string]float64{unit: setup}}
	}
	cases := []struct {
		name  string
		cells []summary.Cell
		want  string
	}{
		{"both inside the charge", []summary.Cell{cell("a", charged/2), cell("b", charged/2)}, ""},
		{"one over and the mean inside", []summary.Cell{cell("a", charged*1.5), cell("b", charged/4)}, ""},
		{"the mean over the charge", []summary.Cell{cell("a", charged*2), cell("b", charged)}, "averaged more"},
		{"no cell reported the metric", []summary.Cell{{Suite: s.Name, ID: "a", Metrics: map[string]float64{}}}, ""},
	}
	for _, c := range cases {
		line, err := outranItsSetupAllowance(s, c.cells, p)
		if line == "" {
			t.Errorf("%s: the check said nothing, and a check nobody can read is a check nobody runs", c.name)
		}
		switch {
		case c.want == "" && err != nil:
			t.Errorf("%s: refused with %v", c.name, err)
		case c.want != "" && err == nil:
			t.Errorf("%s: accepted, and the line was %q", c.name, line)
		case c.want != "" && !strings.Contains(err.Error(), c.want):
			t.Errorf("%s: refused with %q, which does not say %q", c.name, err, c.want)
		}
	}
	quiet, err := outranItsSetupAllowance(s, []summary.Cell{{Suite: s.Name, ID: "a", Metrics: map[string]float64{}}}, p)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(quiet, "was not checked") {
		t.Errorf("a run whose cells reported no setup said %q, and a check that found nothing has to say so rather than read as one that passed", quiet)
	}
}

// TestTheSetupUnitKeyFollowsTheHarnessUnit holds the one string that joins the
// guard's metric to the check above.
//
// The summary rewrites a unit's punctuation when it keys a metric by it, so the
// key is derived rather than written out. A unit renamed in the harness and not
// here would leave the check finding no metric on every cell of every suite and
// reporting that it checked nothing, for ever, which is the failure mode this
// whole check exists to end.
func TestTheSetupUnitKeyFollowsTheHarnessUnit(t *testing.T) {
	cells, err := summary.Parse(strings.NewReader(
		"BenchmarkX/engine=a-16\t100\t12.0 ns/op\t7.5 " + harness.SetupUnit + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(cells) != 1 {
		t.Fatalf("one benchmark line parsed to %d cell(s)", len(cells))
	}
	if _, ok := cells[0].Metrics[setupUnitKey()]; !ok {
		t.Errorf("a row reporting %s parsed to metrics %v, and the check reads the key %q",
			harness.SetupUnit, cells[0].Metrics, setupUnitKey())
	}
}

// TestWriteAtomicIsWholeOrItHasNotHappened is the property the repair story
// rests on and the reason the function exists.
//
// The summary is the only index of every suite a directory holds, so a reader
// who found a truncated one would be holding a directory whose other suites
// had been deleted without anything saying so, and the next run would refuse
// to merge into it. Writing in place would leave exactly that window open, so
// the test opens the window as wide as it can and watches it: a reader loops
// over the file while a replacement runs, and every read has to return the
// whole of one version or the whole of the other. The payload is large enough
// that a write performed in place would be caught part way through rather than
// finishing between two reads.
func TestWriteAtomicIsWholeOrItHasNotHappened(t *testing.T) {
	if runnerRaceDetector {
		t.Skip("the reader has to get through several reads per replacement for any of them to have been watched, and the race detector instruments every one of them, so under it the test cannot reach its own precondition and would fail on the detector's cost rather than on a torn write")
	}
	const rounds = 10
	dir := t.TempDir()
	path := filepath.Join(dir, "summary.json")
	versions := [2][]byte{bytes.Repeat([]byte("a"), 2<<20), bytes.Repeat([]byte("b"), 2<<20)}
	if err := writeAtomic(path, versions[0]); err != nil {
		t.Fatal(err)
	}

	var reads atomic.Int64
	var stop atomic.Bool
	torn := make(chan string, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for !stop.Load() {
			b, err := os.ReadFile(path)
			if err != nil {
				// The name never stops existing, because the replacement
				// arrives by rename over it rather than by removing it first.
				torn <- fmt.Sprintf("reading the target failed while it was being replaced: %v", err)
				return
			}
			reads.Add(1)
			if bytes.Equal(b, versions[0]) || bytes.Equal(b, versions[1]) {
				continue
			}
			torn <- fmt.Sprintf("a reader saw %d byte(s) that are neither version of the file", len(b))
			return
		}
	}()

	// The reader is given the file before the first replacement, so that a
	// pass cannot come from a reader that never ran, and the replacements then
	// run back to back so that it is reading for as much of the time as the
	// scheduler allows.
	for reads.Load() == 0 {
		runtime.Gosched()
	}
	before := reads.Load()
	for i := range rounds {
		if err := writeAtomic(path, versions[i%2]); err != nil {
			t.Fatal(err)
		}
	}
	stop.Store(true)
	<-done

	select {
	case what := <-torn:
		t.Fatal(what)
	default:
	}
	if got := reads.Load() - before; got < rounds/2 {
		t.Fatalf("the reader got through %d read(s) across %d replacements, which is too few for any of them to have been watched", got, rounds)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b, versions[(rounds-1)%2]) {
		t.Fatal("the last replacement should have happened")
	}
}

// TestARunThatRecordedNoRevisionIsSaidSoRatherThanLeftEmpty holds the
// permissive end of the directory's revision.
//
// Runs that disagree leave the field holding a value no commit equals, which a
// release gate comparing it with the commit being released cannot match. Runs
// that all recorded nothing leave it empty, and an empty field is a field that
// gate does not compare at all, so such a directory is not stopped by that
// check on any commit. That is the quieter of the two, because the directory
// looks from the outside like one whose runs agree, so the runner says it.
func TestARunThatRecordedNoRevisionIsSaidSoRatherThanLeftEmpty(t *testing.T) {
	dir := t.TempDir()
	sum, entry := suiteArtifacts("sentinel", "", "2026-03-03T09:00:00Z", "BenchmarkMapGet")
	if _, _, err := record(dir, testProfile(), &sum, entry, nil); err != nil {
		t.Fatal(err)
	}
	sum, entry = suiteArtifacts("balttl", "", "2026-03-03T09:05:00Z", "BenchmarkTTL/engine=balanced")
	merged, manifest, err := record(dir, testProfile(), &sum, entry, nil)
	if err != nil {
		t.Fatal(err)
	}

	held, env := readDir(t, dir)
	if env["commit"] != "" {
		t.Fatalf("a run that recorded no revision gives the directory none to record, got %v", env["commit"])
	}
	if held.Commit != "" || merged.Commit != "" {
		t.Fatalf("the summary should say the same as the manifest, got %q and %q", held.Commit, merged.Commit)
	}

	notice := revisionNotice(manifest)
	if notice == "" {
		t.Fatal("a directory nothing says a revision for should not be reported as one whose runs agree")
	}
	for _, want := range []string{"recorded a revision", "release gate"} {
		if !strings.Contains(notice, want) {
			t.Fatalf("the notice should say what is missing and what does not stop it, got %q", notice)
		}
	}
	// The notice is for a directory with no revision at all, not for every
	// directory: one whose runs share a revision has nothing to report.
	agreed := []manifestRun{{Suite: "sentinel", Commit: "aaa"}, {Suite: "balttl", Commit: "aaa"}}
	if got := revisionNotice(agreed); got != "" {
		t.Fatalf("a directory whose runs agree corresponds to that revision and needs no notice, got %q", got)
	}
	mixed := []manifestRun{{Suite: "sentinel", Commit: "aaa"}, {Suite: "balttl", Commit: "bbb"}}
	if got := revisionNotice(mixed); !strings.Contains(got, summary.SeveralRevisions) {
		t.Fatalf("a directory of two revisions should still be reported as corresponding to neither, got %q", got)
	}
}

// TestTheSummaryRecordsTheProcessorCountTheCellsRanAt holds the artifact to
// one answer about how much of a machine a measurement was allowed.
//
// The cells carry the count in their own parameters, because the suffix the
// toolchain puts on a benchmark name is parsed out of it, and the run records
// it once beside them. The runner is given the whole machine while the suite
// it starts is held to the ceiling, so reading the count off this process
// would put a number in the run record that every cell under it contradicts,
// and a reader checking what the measurement was allowed would find the wrong
// one of the two first.
func TestTheSummaryRecordsTheProcessorCountTheCellsRanAt(t *testing.T) {
	got := toolchain()
	if got.GOMAXPROCS != harness.MaxProcs {
		t.Fatalf("the run records the count its cells ran at, got %d", got.GOMAXPROCS)
	}
	// The manifest's own record of the same fact is what a reader compares it
	// with, and the two saying different things is the state this holds shut.
	sum, entry := suiteArtifacts("sentinel", "aaa", "2026-03-03T09:00:00Z", "BenchmarkMapGet")
	sum.Go = toolchain()
	sum.Runs[0].Go = toolchain()
	entry.Execution.GOMAXPROCS = harness.MaxProcs
	dir := t.TempDir()
	merged, _, err := record(dir, testProfile(), &sum, entry, nil)
	if err != nil {
		t.Fatal(err)
	}
	if merged.Go.GOMAXPROCS != entry.Execution.GOMAXPROCS {
		t.Fatalf("the summary and the manifest should say the same thing, got %d and %d",
			merged.Go.GOMAXPROCS, entry.Execution.GOMAXPROCS)
	}
}

// TestThePathOfAPorcelainLineIsTakenWhole decides the one thing that made every
// artefact of this phase unreleasable.
//
// A porcelain line is a two-character status, a space, then the path, and the
// first of those characters is a space when a change is not staged. The reader
// trimmed the line before taking a fixed offset, so for exactly those lines the
// path lost its first character, the exemption for the directory a run writes
// into stopped matching, and every run recorded itself as measured on a dirty
// tree. The release gate then refused the artefact for it, which is how a
// defect in four characters of slicing became a release that could not be cut.
func TestThePathOfAPorcelainLineIsTakenWhole(t *testing.T) {
	for _, c := range []struct {
		name string
		line string
		want string
	}{
		{"an unstaged change", " M dev/bench/results/v0.3.0/refbox-amd64/summary.json", "dev/bench/results/v0.3.0/refbox-amd64/summary.json"},
		{"a staged change", "M  dev/bench/results/v0.3.0/refbox-amd64/summary.json", "dev/bench/results/v0.3.0/refbox-amd64/summary.json"},
		{"an untracked file", "?? dev/bench/results/v0.3.0/refbox-amd64/raw/redis.txt", "dev/bench/results/v0.3.0/refbox-amd64/raw/redis.txt"},
		{"a deletion", " D dev/bench/results/v0.2.0/refbox-amd64/summary.json", "dev/bench/results/v0.2.0/refbox-amd64/summary.json"},
		{"a rename", "R  dev/bench/results/old.json -> dev/bench/results/new.json", "dev/bench/results/new.json"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := porcelainPath(c.line); got != c.want {
				t.Errorf("the path read back as %q, want %q", got, c.want)
			}
			if !strings.HasPrefix(c.want, resultsDir) {
				t.Fatalf("this case is meant to be inside %s", resultsDir)
			}
		})
	}
}

// The bench-release workflow uploads a run's directory, which from a public
// repository publishes it, so nothing in it may describe the machine. The
// processor's name is in go test's own output, which is the one place it would
// be published without this program writing it.
func TestARunPublishesNoMachineInventory(t *testing.T) {
	dir := t.TempDir()
	out := "goos: linux\ngoarch: amd64\ncpu: Example processor\n" + measured("BenchmarkProbe/cell=a")
	err := runWith(probeSuite(1), dir, "example-target", true, func(suites.Suite) ([]byte, time.Duration, error) {
		return []byte(out), time.Second, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	sum, env := readDir(t, dir)
	if len(sum.Cells) != 1 {
		t.Errorf("the run recorded %d cell(s), want the one its output holds", len(sum.Cells))
	}
	for _, field := range []string{"cpu", "numa", "cache", "memory", "kernel", "governor", "turbo", "virtualization"} {
		if v, published := env[field]; published {
			t.Errorf("the manifest publishes the machine's %s: %v", field, v)
		}
	}
	runs := manifestOf(t, dir)
	if len(runs) != 1 || runs[0].ProfileDigest == "" {
		t.Errorf("the manifest does not say which machine profile the run saw: %+v", runs)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "raw", probeSuite(1).Name+".txt"))
	if err != nil {
		t.Fatal(err)
	}
	if want := strings.Replace(out, "cpu: Example processor\n", "", 1); string(raw) != want {
		t.Errorf("the raw output is %q, want %q", raw, want)
	}
}

// Public target definitions must not grow fields containing private host details.
func TestPublicProfileContainsNoMachineInventory(t *testing.T) {
	raw, err := publicProfile("example-target", "benchmark target")
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	allowed := map[string]bool{"name": true, "role": true, "provisional": true, "caveat": true}
	for key := range fields {
		if !allowed[key] {
			t.Errorf("private inventory field %q in public target", key)
		}
	}
	if fields["name"] != "example-target" || fields["provisional"] != true {
		t.Fatalf("target lost its identity or qualification state: %s", raw)
	}
}
