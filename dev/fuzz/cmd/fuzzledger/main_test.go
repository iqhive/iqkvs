package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// A closure must reconcile accounting with the findings it covers. Partial
// corpus coverage cannot justify removing the whole finding description.
func TestClosingAFindingRemovesItsDescription(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ledger.json")
	start := ledger{
		Schema:        1,
		CrashersFound: 3,
		CrashersOpen:  3,
		Open: []finding{
			{Date: "2026-09-13", Corpus: []string{"a/one", "a/two"}, Note: "two inputs, one defect"},
			{Date: "2026-09-13", Corpus: []string{"b/one"}, Note: "one input"},
		},
	}
	if err := writeLedger(path, start); err != nil {
		t.Fatal(err)
	}

	// Closing one of a finding's two inputs has not shown that finding gone.
	if err := closeCrashers(path, 1, "a/one", "only half of it"); err != nil {
		t.Fatal(err)
	}
	l := mustRead(t, path)
	if l.CrashersOpen != 2 || len(l.Open) != 2 {
		t.Fatalf("after a partial closure: %d open, %d described; want 2 and 2", l.CrashersOpen, len(l.Open))
	}

	// Closing the rest of it removes it, and leaves the other alone.
	if err := closeCrashers(path, 1, "a/two,a/one", "the whole of it"); err != nil {
		t.Fatal(err)
	}
	l = mustRead(t, path)
	if l.CrashersOpen != 1 || len(l.Open) != 1 || l.Open[0].Corpus[0] != "b/one" {
		t.Fatalf("after closing the first finding: %d open, %+v described; want 1 open, b/one described", l.CrashersOpen, l.Open)
	}

	if err := closeCrashers(path, 1, "b/one", "the last"); err != nil {
		t.Fatal(err)
	}
	l = mustRead(t, path)
	if l.CrashersOpen != 0 || len(l.Open) != 0 {
		t.Fatalf("with everything closed: %d open, %d described; want none", l.CrashersOpen, len(l.Open))
	}
	if len(l.Closures) != 3 {
		t.Errorf("%d closures recorded, want 3", len(l.Closures))
	}
}

// TestAFindingNamingNoInputIsNotClosedByAccident keeps a description nothing
// ties to a closure.
func TestAFindingNamingNoInputIsNotClosedByAccident(t *testing.T) {
	got := stillOpen([]finding{{Note: "no corpus"}}, []string{"x"})
	if len(got) != 1 {
		t.Fatalf("a finding with no corpus entries was dropped by an unrelated closure")
	}
}

// TestAWorkerIsChargedForEachOfItsProcessors holds the charge to the
// definition: a CPU-hour is one processor fuzzing for an hour, so a worker given
// three processors for ten minutes is half a CPU-hour, not a sixth of one.
func TestAWorkerIsChargedForEachOfItsProcessors(t *testing.T) {
	parsed := mustResults(t,
		"FuzzConcurrent\texample.com/a\t600\t2\tok\t0\t3",
		"FuzzPlain\texample.com/b\t600\t4\tok\t0\t1",
	)
	var r run
	if err := tally(&r, parsed); err != nil {
		t.Fatal(err)
	}
	// 600 s x 2 workers x 3 processors, and 600 s x 4 workers x 1.
	if want := round((600*2*3+600*4*1)/3600.0, 4); r.CPUHours != want {
		t.Errorf("charged %v CPU-hours, want %v", r.CPUHours, want)
	}
}

// TestATargetThatRanNamesItsProcessors refuses a line that would make a run
// free: zero processors a worker charges nothing whatever the seconds say.
// A line with no seconds to charge, such as a package that could not be
// listed, may say zero.
func TestATargetThatRanNamesItsProcessors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "results.tsv")
	if err := os.WriteFile(path, []byte("FuzzA\texample.com/a\t600\t2\tok\t0\t0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readResults(path); err == nil {
		t.Fatal("a target that ran with no processors was accepted")
	}
	mustResults(t, "FuzzA\texample.com/a\t0\t0\tfailed\t0\t0")
}

// TestARunThatNeverMutatedIsNotCountedAsFuzzed keeps a target that spent no
// second mutating out of Targets and out of the CPU-hours, whatever its status
// says. Targets is the list a reader skims for what came back clean, and a
// target whose share went on replaying its cache fuzzed nothing.
func TestARunThatNeverMutatedIsNotCountedAsFuzzed(t *testing.T) {
	t.Run("passed", func(t *testing.T) {
		parsed := mustResults(t,
			"FuzzWarmUpOnly\texample.com/a\t0\t8\tok\t0\t1",
			"FuzzMutated\texample.com/b\t30\t8\tok\t0\t1",
		)
		var r run
		if err := tally(&r, parsed); err != nil {
			t.Fatal(err)
		}
		if len(r.Targets) != 1 || r.Targets[0] != "FuzzMutated" {
			t.Errorf("Targets is %q, want only the target that mutated", r.Targets)
		}
		if len(r.Unfuzzed) != 1 || r.Unfuzzed[0] != "FuzzWarmUpOnly" {
			t.Errorf("Unfuzzed is %q, want the target that never mutated", r.Unfuzzed)
		}
		if want := round(30*8/3600.0, 4); r.CPUHours != want {
			t.Errorf("charged %v CPU-hours, want %v", r.CPUHours, want)
		}
	})

	t.Run("recorded as unfuzzed", func(t *testing.T) {
		parsed := mustResults(t,
			"FuzzWarmUpOnly\texample.com/a\t0\t8\tunfuzzed\t0\t1",
			"FuzzMutated\texample.com/b\t30\t8\tok\t0\t1",
		)
		var r run
		if err := tally(&r, parsed); err != nil {
			t.Fatal(err)
		}
		if len(r.Targets) != 1 || len(r.Unfuzzed) != 1 || r.Unfuzzed[0] != "FuzzWarmUpOnly" {
			t.Errorf("Targets %q and Unfuzzed %q, want one each", r.Targets, r.Unfuzzed)
		}
	})

	t.Run("nothing mutated", func(t *testing.T) {
		parsed := mustResults(t, "FuzzWarmUpOnly\texample.com/a\t0\t8\tunfuzzed\t0\t1")
		var r run
		if err := tally(&r, parsed); err == nil {
			t.Error("a run in which nothing mutated was recorded")
		}
	})

	t.Run("failed and found nothing", func(t *testing.T) {
		parsed := mustResults(t,
			"FuzzBroken\texample.com/a\t0\t8\tfailed\t0\t1",
			"FuzzOther\texample.com/b\t0\t0\tskipped\t0\t0",
		)
		var r run
		if err := tally(&r, parsed); err == nil {
			t.Error("a run in which nothing mutated and nothing was found was recorded")
		}
	})

	t.Run("contradicting itself", func(t *testing.T) {
		parsed := mustResults(t, "FuzzA\texample.com/a\t30\t8\tunfuzzed\t0\t1")
		var r run
		if err := tally(&r, parsed); err == nil {
			t.Error("a target recorded as unfuzzed and as mutating for thirty seconds was accepted")
		}
	})
}

// TestACrasherIsRecordedWhateverItsSeconds records a run whose only target
// wrote a crasher before the coordinator's clock showed a whole second of
// mutation. It is what a crash found at once gives: the runner stops charging
// when the minimizing starts, so the line says no seconds. The ledger once
// refused the whole run because no target had fuzzed, and so never counted the
// crasher among those found and open, which is the count a release is refused
// on.
func TestACrasherIsRecordedWhateverItsSeconds(t *testing.T) {
	parsed := mustResults(t,
		"FuzzBuggy\texample.com/a\t0\t8\tfailed\t1\t1",
		"FuzzOther\texample.com/b\t0\t0\tskipped\t0\t0",
	)
	var r run
	if err := tally(&r, parsed); err != nil {
		t.Fatalf("a run that wrote a crasher was refused: %v", err)
	}
	if r.CrashersRun != 1 {
		t.Errorf("the run counts %d crashers, want 1", r.CrashersRun)
	}
	// It is named among the failures, not among the targets that fuzzed: a
	// crasher written with no second of mutation can as well have been a cached
	// input that failed during the warm-up.
	if len(r.Failed) != 1 || r.Failed[0] != "FuzzBuggy" {
		t.Errorf("Failed is %q, want the target that wrote the crasher", r.Failed)
	}
	if r.Targets == nil || len(r.Targets) != 0 || r.CPUHours != 0 {
		t.Errorf("Targets %q and %v CPU-hours, want an empty list and none", r.Targets, r.CPUHours)
	}
}

// Round-trip cases include zero-valued accounting, findings, closures
// and corrected results. Dropping an unmodelled field must fail here
// without requiring a completed campaign in the repository.
func TestRewritingTheLedgerKeepsEverythingInIt(t *testing.T) {
	record := []byte(`{"schema":2,"note":"round-trip fixture","cpu_hours_total":0,
"crashers_found":2,"crashers_open":1,"runs":[],
"closures":[{"date":"2000-01-01","count":1,"corpus":["FuzzX/closed"],"note":"closure"}],
"open_findings":[{"date":"2000-01-02","corpus":["FuzzX/open"],"note":"open"}]}`)
	corrected := []byte(`{"schema": 2, "note": "a ledger", "cpu_hours_total": 0.0028,
 "crashers_found": 0, "crashers_open": 0, "runs": [{
  "date": "2026-09-16", "machine": "m", "kind": "campaign", "targets": ["FuzzA"],
  "failed": ["FuzzB"],
  "results": [{"target": "FuzzA", "package": "example.com/a", "seconds": 5,
   "recorded_seconds": 9, "workers": 2, "status": "ok"},
   {"target": "FuzzB", "package": "example.com/b", "seconds": 0,
   "recorded_seconds": 0, "workers": 2, "status": "failed"}],
  "wall_minutes": 0.2, "cpu_hours": 0.0028, "crashers_found": 0,
  "note": "seconds corrected from the run's log"}]}`)

	for _, c := range []struct {
		name string
		raw  []byte
	}{{"findings and closures", record}, {"a corrected result", corrected}} {
		t.Run(c.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "ledger.json")
			if err := os.WriteFile(path, c.raw, 0o600); err != nil {
				t.Fatal(err)
			}
			l, err := readLedger(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := writeLedger(path, l); err != nil {
				t.Fatal(err)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if diff := firstDifference("", decoded(t, c.raw), decoded(t, after)); diff != "" {
				t.Errorf("rewriting the ledger changed it at %s; every field it holds has to be named in main.go's types, "+
					"and kept when it is zero", diff)
			}
		})
	}
}

// decoded is a JSON document as plain values.
func decoded(t *testing.T, raw []byte) any {
	t.Helper()
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

// firstDifference names the first place two decoded JSON documents differ, or
// returns nothing if they do not.
func firstDifference(at string, before, after any) string {
	switch b := before.(type) {
	case map[string]any:
		a, ok := after.(map[string]any)
		if !ok {
			return at + ", where an object became something else"
		}
		for _, k := range slices.Sorted(maps.Keys(b)) {
			if _, ok := a[k]; !ok {
				return at + "." + k + ", which was dropped"
			}
			if d := firstDifference(at+"."+k, b[k], a[k]); d != "" {
				return d
			}
		}
		for _, k := range slices.Sorted(maps.Keys(a)) {
			if _, ok := b[k]; !ok {
				return at + "." + k + ", which was added"
			}
		}
	case []any:
		a, ok := after.([]any)
		if !ok || len(a) != len(b) {
			return at + ", where a list changed its length or became something else"
		}
		for i := range b {
			if d := firstDifference(fmt.Sprintf("%s[%d]", at, i), b[i], a[i]); d != "" {
				return d
			}
		}
	default:
		if !reflect.DeepEqual(before, after) {
			return fmt.Sprintf("%s, where %v became %v", at, before, after)
		}
	}
	return ""
}

// mustResults parses results lines as the runner writes them.
func mustResults(t *testing.T, lines ...string) []result {
	t.Helper()
	path := filepath.Join(t.TempDir(), "results.tsv")
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	parsed, err := readResults(path)
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}

func mustRead(t *testing.T, path string) ledger {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var l ledger
	if err := json.Unmarshal(raw, &l); err != nil {
		t.Fatal(err)
	}
	return l
}

// Importing a saved run must preserve the runner's accounting and source
// metadata. The importing machine cannot reconstruct those values reliably,
// and importing the same record twice must not charge its processor time twice.
func TestASavedRunIsRecordedAsTheRunnerWouldHaveRecordedIt(t *testing.T) {
	scratch := t.TempDir()
	results := filepath.Join(scratch, "results.tsv")
	if err := os.WriteFile(results, []byte(strings.Join([]string{
		"FuzzA\texample.com/a\t600\t2\tok\t0\t1",
		"FuzzB\texample.com/b\t0\t0\tskipped\t0\t0",
		"FuzzC\texample.com/c\t300\t1\tfailed\t1\t3",
	}, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	about := saved{
		Date: "2026-09-01", Machine: "github-hosted ubuntu-latest", Kind: "campaign",
		Revision: "0123abc", GoVersion: "go1.99.9", Note: "a hosted run",
		WallSeconds: 1234, TargetsTotal: 3,
	}
	start := ledger{Schema: 2, Note: "a ledger", CPUHoursTotal: 1.5, CrashersFound: 2, CrashersOpen: 1}

	// What the runner would have written, had it recorded the run itself.
	want := start
	r, err := newRun(about, results)
	if err != nil {
		t.Fatal(err)
	}
	appendRun(&want, r)

	dir := filepath.Join(scratch, "saved")
	if err := saveRun(dir, results, about); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(scratch, "ledger.json")
	if err := writeLedger(path, start); err != nil {
		t.Fatal(err)
	}
	if err := record([]string{"-from", dir, "-ledger", path}); err != nil {
		t.Fatalf("recording the saved run: %v", err)
	}
	got := mustRead(t, path)
	if !reflect.DeepEqual(got, mustRoundTrip(t, want)) {
		t.Errorf("the saved run was recorded as\n%+v\nwant what the runner would have recorded,\n%+v", got, want)
	}
	if run := got.Runs[len(got.Runs)-1]; run.Revision != about.Revision || run.GoVersion != about.GoVersion ||
		run.Date != about.Date || run.Machine != about.Machine {
		t.Errorf("the run was recorded at %s with %s on %s on %s; want the runner's %s, %s, %s and %s",
			run.Revision, run.GoVersion, run.Machine, run.Date,
			about.Revision, about.GoVersion, about.Machine, about.Date)
	}
	if got.CPUHoursTotal != round(1.5+float64(600*2*1+300*1*3)/3600, 4) || got.CrashersOpen != 2 {
		t.Errorf("the totals are %v CPU-hours and %d open crashers, want the run's added to the ledger's",
			got.CPUHoursTotal, got.CrashersOpen)
	}

	if err := record([]string{"-from", dir, "-ledger", path}); err == nil ||
		!strings.Contains(err.Error(), "already in") {
		t.Errorf("recording the same saved run a second time gave %v, want a refusal", err)
	}
	if again := mustRead(t, path); len(again.Runs) != len(got.Runs) || again.CPUHoursTotal != got.CPUHoursTotal {
		t.Errorf("recording the run twice changed the ledger")
	}

	// A flag that would change what the runner recorded is refused rather
	// than ignored.
	if err := record([]string{"-from", dir, "-ledger", path, "-note", "a better note"}); err == nil {
		t.Errorf("-from with -note succeeded; the note is the runner's")
	}
}

// TestSavingIsRefusedAsRecordingIs holds -save to the refusals a record makes:
// a run in which nothing fuzzed and nothing crashed is neither recorded nor
// saved, so the artifact a maintainer records from cannot hold what the ledger
// would have refused.
func TestSavingIsRefusedAsRecordingIs(t *testing.T) {
	scratch := t.TempDir()
	results := filepath.Join(scratch, "results.tsv")
	if err := os.WriteFile(results, []byte("FuzzA\texample.com/a\t0\t0\tskipped\t0\t0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(scratch, "saved")
	err := record([]string{"-save", dir, "-results", results, "-kind", "campaign", "-machine", "m"})
	if err == nil {
		t.Fatalf("a run that fuzzed nothing was saved")
	}
	if _, serr := os.Stat(dir); serr == nil {
		t.Errorf("the refused run left %s behind", dir)
	}

	// And a run that did fuzz is saved with the runner's description of it.
	if err := os.WriteFile(results, []byte("FuzzA\texample.com/a\t60\t2\tok\t0\t1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := record([]string{
		"-save", dir, "-results", results, "-kind", "campaign", "-machine", "m",
		"-note", "n", "-wall-seconds", "90", "-targets-total", "4",
	}); err != nil {
		t.Fatalf("saving a run that fuzzed: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, savedRun))
	if err != nil {
		t.Fatal(err)
	}
	var about saved
	if err := json.Unmarshal(raw, &about); err != nil {
		t.Fatal(err)
	}
	if about.Machine != "m" || about.Kind != "campaign" || about.Note != "n" || about.WallSeconds != 90 ||
		about.TargetsTotal != 4 || about.GoVersion != runtime.Version() || about.Date == "" {
		t.Errorf("the run was saved as %+v", about)
	}
	if kept, err := os.ReadFile(filepath.Join(dir, savedResults)); err != nil || string(kept) != "FuzzA\texample.com/a\t60\t2\tok\t0\t1\n" {
		t.Errorf("the results were saved as %q (%v), want the runner's file as it was", kept, err)
	}
}

// mustRoundTrip is a ledger as reading it back from the file gives it.
func mustRoundTrip(t *testing.T, l ledger) ledger {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ledger.json")
	if err := writeLedger(path, l); err != nil {
		t.Fatal(err)
	}
	return mustRead(t, path)
}
