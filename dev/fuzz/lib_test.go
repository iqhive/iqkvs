package fuzz_test

import (
	"bytes"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// These tests hold dev/fuzz/lib.sh, and the campaign that sources it, to what
// they record about a run. The ledger is only as honest as the line the runner
// writes, and the runner is a shell script that nothing else tests: a wrong
// line is a wrong CPU-hour total, and the total is an exit criterion.
//
// The tests that run a target replace the fuzz binary with a stand-in that
// records how it was started and prints what a real one prints, so that each
// of them says exactly which lines the coordinator printed and what the runner
// made of them. The tests that take fuzz_one past its listing, to the build,
// or that run a whole runner, put the stand-in go command goStandIn writes
// first on the runner's PATH:
// TestFuzzOneHandsTheRunWhatItListedAndPlanned has it build the stand-in fuzz
// binary, and TestABuildThatFailsIsNamedByImportPath has it fail the build.
// TestASkippedTargetIsNamedByImportPath runs campaign.sh with it, and
// TestTheSmokeRunRecordsInTheLedgerItIsGiven runs smoke.sh with it; each reads
// what the runner asked the ledger program to record, and where. The stand-in
// never starts the ledger program, so no test here adds a run to a ledger.
// The two listing tests, of a package that can be listed and of one that
// cannot, ask the real go command to list it and go no further.

// lib runs a bash script with dev/fuzz/lib.sh sourced, the script's arguments
// as $1 onwards, and env added to the environment. It returns what the script
// printed and whether it succeeded.
func lib(t *testing.T, env []string, script string, args ...string) (string, error) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the fuzz runners are bash scripts and are run on Linux and macOS")
	}
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("no bash on this machine, so there is no runner to test")
	}
	libPath, err := filepath.Abs("lib.sh")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), bash, append([]string{"-c", `. "$0" && ` + script, libPath}, args...)...)
	cmd.Env = append(os.Environ(), env...)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err = cmd.Run()
	return out.String(), err
}

// standIn is a fuzz binary that prints a coordinator's output and records the
// environment, arguments and directory it was started with.
type standIn struct {
	path    string // the executable
	started string // where it records GOMAXPROCS and its arguments, one a line
	cwd     string // where it records the directory it was started in
}

// newStandIn writes a stand-in that prints log to its standard error, as a
// fuzzing coordinator does, and exits with the given status.
func newStandIn(t *testing.T, log string, exit int) standIn {
	t.Helper()
	return newSlowStandIn(t, log, exit, "0")
}

// newSlowStandIn is newStandIn taking the given number of seconds to run, as a
// real binary spends time warming up and stopping that is not fuzzing.
func newSlowStandIn(t *testing.T, log string, exit int, sleep string) standIn {
	t.Helper()
	dir := t.TempDir()
	s := standIn{path: filepath.Join(dir, "fuzz.test"), started: filepath.Join(dir, "started"), cwd: filepath.Join(dir, "cwd")}
	logPath := filepath.Join(dir, "log")
	if err := os.WriteFile(logPath, []byte(log), 0o600); err != nil {
		t.Fatal(err)
	}
	script := "#!/usr/bin/env bash\n" +
		"{ printf 'GOMAXPROCS=%s\\n' \"$GOMAXPROCS\"; printf '%s\\n' \"$@\"; } > '" + s.started + "'\n" +
		"pwd -P > '" + s.cwd + "'\n" +
		"sleep " + sleep + "\n" +
		"cat '" + logPath + "' >&2\n" +
		"exit " + strconv.Itoa(exit) + "\n"
	if err := os.WriteFile(s.path, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return s
}

// startedWith returns what the stand-in recorded: its GOMAXPROCS, and the
// value that followed each flag it was given.
func (s standIn) startedWith(t *testing.T) (procs string, flags map[string]string) {
	t.Helper()
	raw, err := os.ReadFile(s.started)
	if err != nil {
		t.Fatalf("the stand-in fuzz binary was never started: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	procs = strings.TrimPrefix(lines[0], "GOMAXPROCS=")
	flags = map[string]string{}
	for i := 1; i+1 < len(lines); i += 2 {
		flags[lines[i]] = lines[i+1]
	}
	return procs, flags
}

// ranIn returns the directory the stand-in was started in, with every symbolic
// link resolved.
func (s standIn) ranIn(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(s.cwd)
	if err != nil {
		t.Fatalf("the stand-in fuzz binary was never started: %v", err)
	}
	return strings.TrimSpace(string(raw))
}

// goStandIn writes a stand-in for the go command and returns the environment
// that puts it first on a runner's PATH. What it answers is set by the
// environment the runner is started with:
//
//   - `go test -c -o <path>` copies STANDIN_BINARY to <path>, or, when
//     STANDIN_BINARY is not set, fails as a package that does not compile
//     does.
//   - `go run`, which is how both runners start the ledger program, keeps a
//     copy of the file after -results at STANDIN_KEEP, writes the directory it
//     was started in and the value after -ledger to STANDIN_LEDGER, one a line,
//     and the directory and the value after -save to STANDIN_SAVE, and records
//     nothing. It is never handed to the real go command, so no test that uses
//     this stand-in can add a run to a ledger or save one.
//   - When STANDIN_TARGET is set, `go list ./...` and `go test -list`, which
//     are how the smoke run finds its targets, find the one target
//     STANDIN_TARGET in the one package STANDIN_PACKAGE, and find it only in
//     the module whose directory is STANDIN_ROOT.
//   - When STANDIN_LIST_ERROR is set, `go test -list` fails as it does for a
//     package whose tests do not compile: it prints STANDIN_LIST_ERROR to its
//     standard error, says the build failed on its standard output, and exits
//     with a failure.
//   - Every other go command, the listing of one package and `go env GOCACHE`
//     among them, goes to the real go command.
func goStandIn(t *testing.T) []string {
	t.Helper()
	realGo, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go command on this machine, so there is nothing to list the packages with")
	}
	bin := t.TempDir()
	const script = `#!/usr/bin/env bash
# value <flag> <argument>... prints the argument that follows <flag>.
value() {
  local flag="$1"
  shift
  while [ "$#" -gt 1 ]; do
    if [ "$1" = "$flag" ]; then printf '%s\n' "$2"; return 0; fi
    shift
  done
  return 1
}
case "$1 $2" in
"test -c")
  if [ -z "${STANDIN_BINARY:-}" ]; then
    echo "stand-in go: the package does not compile" >&2
    exit 1
  fi
  if out="$(value -o "$@")"; then exec cp "$STANDIN_BINARY" "$out"; fi
  ;;
"test -list")
  if [ -n "${STANDIN_LIST_ERROR:-}" ]; then
    printf '%s\n' "$STANDIN_LIST_ERROR" >&2
    printf 'FAIL\t%s [build failed]\n' "${!#}"
    exit 1
  fi
  if [ -n "${STANDIN_TARGET:-}" ]; then printf '%s\n' "$STANDIN_TARGET"; exit 0; fi
  ;;
"list ./...")
  if [ -n "${STANDIN_TARGET:-}" ]; then
    if [ "$(pwd -P)" = "$STANDIN_ROOT" ]; then printf '%s\n' "$STANDIN_PACKAGE"; fi
    exit 0
  fi
  ;;
run\ *)
  if [ -n "${STANDIN_KEEP:-}" ] && results="$(value -results "$@")"; then
    cp "$results" "$STANDIN_KEEP"
  fi
  if [ -n "${STANDIN_LEDGER:-}" ] && ledger="$(value -ledger "$@")"; then
    { pwd -P; printf '%s\n' "$ledger"; } > "$STANDIN_LEDGER"
  fi
  if [ -n "${STANDIN_SAVE:-}" ] && save="$(value -save "$@")"; then
    { pwd -P; printf '%s\n' "$save"; } > "$STANDIN_SAVE"
  fi
  exit 0
  ;;
esac
exec "$STANDIN_GO" "$@"
`
	if err := os.WriteFile(filepath.Join(bin, "go"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return []string{
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"STANDIN_GO=" + realGo,
	}
}

// listableModule writes a module outside the workspace whose root package the
// go command can list with GOWORK=off, and returns its directory.
func listableModule(t *testing.T, path, name string) string {
	t.Helper()
	dir := t.TempDir()
	for file, content := range map[string]string{
		"go.mod": "module " + path + "\n\ngo 1.24\n",
		"dsn.go": "package " + name + "\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, file), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// runRunner runs dev/fuzz/<name> from dir, with every FUZZ_ variable taken out
// of the environment and env added to it, and returns what it printed and
// whether it succeeded. Taking the FUZZ_ variables out keeps a developer's
// FUZZ_LEDGER or FUZZ_WORKERS from changing what a test sees.
func runRunner(t *testing.T, name, dir string, env []string, args ...string) (string, error) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the fuzz runners are bash scripts and are run on Linux and macOS")
	}
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("no bash on this machine, so there is no runner to test")
	}
	script, err := filepath.Abs(name)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), bash, append([]string{script}, args...)...)
	cmd.Dir = dir
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "FUZZ_") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	// PWD is the directory the runner is started in, as a shell started there
	// sets it.
	cmd.Env = append(cmd.Env, "PWD="+dir)
	cmd.Env = append(cmd.Env, env...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// runStandIn runs fuzz_run against a stand-in and returns the results line it
// wrote, split into its fields, and what the runner printed.
func runStandIn(t *testing.T, s standIn, env []string, importPath, target, duration, workers, procs string) ([]string, string) {
	t.Helper()
	pkgDir := t.TempDir()
	results := filepath.Join(t.TempDir(), "results.tsv")
	out, _ := lib(t, env, `fuzz_run "$@"`, s.path, pkgDir, importPath, target, duration, workers, procs, results)
	raw, err := os.ReadFile(results)
	if err != nil {
		t.Fatalf("fuzz_run wrote no results line: %v\n%s", err, out)
	}
	lines := strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
	if len(lines) != 1 {
		t.Fatalf("fuzz_run wrote %d results lines for one target, want 1:\n%s", len(lines), raw)
	}
	return strings.Split(lines[0], "\t"), out
}

// TestTheFuzzingCacheIsTheOneGoTestUses holds the runner to the cache layout
// the go command uses: GOCACHE/fuzz/<import path>, to which the testing package
// adds the target's name. The runner once handed the binary GOCACHE/fuzz, so
// every target's cache was GOCACHE/fuzz/<name>, which go test never reads and
// which every target of that name shared.
func TestTheFuzzingCacheIsTheOneGoTestUses(t *testing.T) {
	cache := t.TempDir()
	env := []string{"GOCACHE=" + cache}
	s := newStandIn(t, "", 0)
	fields, out := runStandIn(t, s, env, "example.com/some/pkg", "FuzzThing", "5s", "2", "1")

	_, flags := s.startedWith(t)
	want := filepath.Join(cache, "fuzz", "example.com", "some", "pkg")
	if got := flags["-test.fuzzcachedir"]; got != want {
		t.Errorf("the binary was given the fuzzing cache %q, want %q, the directory go test gives it\n%s", got, want, out)
	}
	if got := fields[1]; got != "example.com/some/pkg" {
		t.Errorf("the results line names the package %q, want its import path", got)
	}
}

// TestASkippedTargetIsNamedByImportPath runs dev/fuzz/campaign.sh with a target
// regexp that selects nothing, so that it skips every target in
// dev/fuzz/targets.txt, and holds the results it hands the ledger to the import
// path the go command gives each target's package, which is what the line for a
// target that ran says. The campaign named a skipped target's package as
// targets.txt does, so one target was recorded under two names, depending on
// whether it ran. No two listed targets may be recorded as one either.
//
// The go command the campaign finds is goStandIn's. It keeps a copy of the
// results file the campaign hands the ledger program, because the campaign
// removes the file when it ends, and it records nothing, because the ledger
// would refuse a run in which nothing fuzzed.
//
// The campaign is started from a scratch directory with FUZZ_LEDGER naming a
// file there by a relative path, and the test also holds it to asking the
// ledger program to record in that file, which is what keeps a trial of the
// runner out of dev/fuzz/ledger.json. It is done here, rather than in
// TestTheSmokeRunRecordsInTheLedgerItIsGiven, because this test runs the
// campaign already, and a campaign that skips every target takes more than a
// second.
func TestASkippedTargetIsNamedByImportPath(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	listed := targetLines(t, filepath.Join(root, "dev", "fuzz", "targets.txt"))

	scratch, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	results := filepath.Join(scratch, "results.tsv")
	asked := filepath.Join(scratch, "asked")
	// The regexp matches only an empty name, which no target has.
	out, err := runRunner(t, "campaign.sh", scratch, append(goStandIn(t),
		"STANDIN_KEEP="+results,
		"STANDIN_LEDGER="+asked,
		"FUZZ_LEDGER=trial.json"),
		"1", "^$")
	if err != nil {
		t.Fatalf("a campaign that skipped every listed target failed: %v\n%s", err, out)
	}
	if got, want := askedLedger(t, asked, out), filepath.Join(scratch, "trial.json"); got != want {
		t.Errorf("the campaign, started in %s with FUZZ_LEDGER trial.json, asked the ledger program to record in %s, want %s", scratch, got, want)
	}
	if _, err := os.Stat(results); err != nil {
		t.Fatalf("the campaign handed the ledger no results file: %v\n%s", err, out)
	}
	lines := resultLines(t, results)
	if len(lines) != len(listed) {
		t.Fatalf("%d targets are listed and %d lines were written", len(listed), len(lines))
	}

	want := importPaths(t, root, listed)
	seen := map[string]bool{}
	for i, l := range listed {
		f := lines[i]
		if f[0] != l.target || f[4] != "skipped" {
			t.Errorf("line %d is %q, want %s skipped", i+1, f, l.target)
			continue
		}
		if f[1] != want[l.dir] {
			t.Errorf("%s in %s was recorded as skipped in package %q, want its import path %q", l.target, l.dir, f[1], want[l.dir])
		}
		id := f[1] + " " + f[0]
		if seen[id] {
			t.Errorf("two listed targets were recorded as %s, and the ledger counts them as one", id)
		}
		seen[id] = true
	}
}

// TestACampaignSavesItsRunWhereItIsTold holds dev/fuzz/campaign.sh to handing
// the ledger program the directory FUZZ_SAVE names, taken from the directory
// the campaign was started in when it is relative, and to handing it no ledger
// at all. The fuzz-campaign workflow runs on a runner that cannot commit, so
// its hours reached no ledger anybody kept: it now saves the run and uploads the
// directory, and a campaign that recorded as well would write a ledger nobody
// reads and could leave a maintainer believing the run had been recorded.
//
// The go command the campaign finds is goStandIn's, as in
// TestASkippedTargetIsNamedByImportPath, whose regexp this borrows, so that
// every target is skipped.
func TestACampaignSavesItsRunWhereItIsTold(t *testing.T) {
	scratch, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	asked, saveAsked := filepath.Join(scratch, "asked"), filepath.Join(scratch, "save-asked")
	out, err := runRunner(t, "campaign.sh", scratch, append(goStandIn(t),
		"STANDIN_LEDGER="+asked,
		"STANDIN_SAVE="+saveAsked,
		"FUZZ_SAVE=saved"),
		"1", "^$")
	if err != nil {
		t.Fatalf("a campaign that skipped every listed target failed: %v\n%s", err, out)
	}
	if got, want := askedLedger(t, saveAsked, out), filepath.Join(scratch, "saved"); got != want {
		t.Errorf("the campaign, started in %s with FUZZ_SAVE saved, asked the ledger program to save in %s, want %s", scratch, got, want)
	}
	if _, err := os.Stat(asked); err == nil {
		t.Errorf("the campaign told to save its run also named a ledger to record it in\n%s", out)
	}
	if !strings.Contains(out, "fuzzledger -from") {
		t.Errorf("the campaign did not say how the saved run is recorded\n%s", out)
	}
}

// TestACampaignGivesATargetTheTimeItWasAskedFor holds dev/fuzz/campaign.sh to
// the two ways it is told how long a target fuzzes: an hours argument divided
// in the proportions targets.txt gives, and -each, which gives every selected
// target the same minutes whatever its share. The fuzz-campaign workflow's
// minutes input promised minutes per target and the workflow ran the hour
// whatever it was given, so a release candidate's hour per critical target
// could not be asked for at all.
//
// The go command the campaign finds is goStandIn's, which builds a stand-in
// fuzz binary that records the -test.fuzztime it is given. One target is
// selected and every other is skipped.
func TestACampaignGivesATargetTheTimeItWasAskedFor(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	const pkg, target = "./internal/hash", "FuzzMix64"
	// The share targets.txt gives the target, and the minutes it gives all of
	// them, from which the hours form works the target's seconds out.
	raw, err := os.ReadFile(filepath.Join(root, "dev", "fuzz", "targets.txt"))
	if err != nil {
		t.Fatal(err)
	}
	var mine, total float64
	for line := range strings.SplitSeq(string(raw), "\n") {
		f := strings.Fields(line)
		if len(f) < 3 || strings.HasPrefix(f[0], "#") {
			continue
		}
		m, err := strconv.ParseFloat(f[2], 64)
		if err != nil {
			t.Fatalf("targets.txt: %q has minutes %q", line, f[2])
		}
		total += m
		if f[0] == pkg && f[1] == target {
			mine = m
		}
	}
	if mine == 0 {
		t.Fatalf("targets.txt does not list %s %s, which this test runs", pkg, target)
	}
	// As the campaign works it out: the share to six places, then whole
	// seconds, and never fewer than five.
	share := math.Round(3600/(total*60)*1e6) / 1e6
	oneHour := max(int(mine*60*share), 5)

	const log = `fuzz: elapsed: 0s, gathering baseline coverage: 0/1 completed
fuzz: elapsed: 0s, gathering baseline coverage: 1/1 completed, now fuzzing with 2 workers
fuzz: elapsed: 3s, execs: 10000 (3333/sec), new interesting: 0 (total: 1)
PASS
`
	for _, c := range []struct {
		name string
		args []string
		want string
	}{
		{"an hour divided by the shares", []string{"1", "^" + target + "$"}, strconv.Itoa(oneHour) + "s"},
		{"seven minutes each", []string{"-each", "7", "^" + target + "$"}, "420s"},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newStandIn(t, log, 0)
			scratch := t.TempDir()
			results := filepath.Join(scratch, "results.tsv")
			env := append(goStandIn(t), "STANDIN_BINARY="+s.path, "STANDIN_KEEP="+results,
				"FUZZ_WORKERS=2", "FUZZ_LEDGER="+filepath.Join(scratch, "trial.json"))
			out, err := runRunner(t, "campaign.sh", scratch, env, c.args...)
			if err != nil {
				t.Fatalf("the campaign failed: %v\n%s", err, out)
			}
			_, flags := s.startedWith(t)
			if got := flags["-test.fuzztime"]; got != c.want {
				t.Errorf("campaign.sh %s ran %s for %s, want %s\n%s", strings.Join(c.args, " "), target, got, c.want, out)
			}
			ran := 0
			for _, f := range resultLines(t, results) {
				if f[4] != "skipped" {
					ran++
					if f[0] != target {
						t.Errorf("%s ran, and the regexp selects only %s", f[0], target)
					}
				}
			}
			if ran != 1 {
				t.Errorf("%d targets ran, want only %s\n%s", ran, target, out)
			}
		})
	}

	// A number of minutes that is not a whole number above zero is refused
	// before anything runs.
	for _, bad := range []string{"0", "1.5", "x", ""} {
		scratch := t.TempDir()
		env := append(goStandIn(t), "FUZZ_LEDGER="+filepath.Join(scratch, "trial.json"))
		out, err := runRunner(t, "campaign.sh", scratch, env, "-each", bad, "^"+target+"$")
		if err == nil {
			t.Errorf("campaign.sh -each %q succeeded\n%s", bad, out)
		}
	}
}

// TestTheSmokeRunRecordsInTheLedgerItIsGiven holds dev/fuzz/smoke.sh to
// recording in the ledger FUZZ_LEDGER names, which is what keeps a trial of
// the runner out of dev/fuzz/ledger.json, the ledger the exit criterion is
// read from. A relative FUZZ_LEDGER is taken from the directory the run was
// started in, although the runner then moves to the repository's root, an
// absolute one is taken as it is, and with no FUZZ_LEDGER the run records in
// dev/fuzz/ledger.json. TestASkippedTargetIsNamedByImportPath holds the
// campaign to a relative FUZZ_LEDGER. The campaign is not run again here for
// the other two, because a campaign that skips every target takes more than a
// second.
//
// The go command the run finds is goStandIn's, so the ledger program is never
// started and no ledger is written: the test reads which ledger it was asked
// to record in. The run is shown one target, FuzzEngineBatchMeetsSweep, whose
// build the stand-in fails, and is told to record. Its one results line is
// held to the target's import path and to the workers and processors
// fuzz_plan gives.
func TestTheSmokeRunRecordsInTheLedgerItIsGiven(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	standIn := goStandIn(t)
	const pkg, target = "github.com/iqhive/iqkvs/memory/internal/engine", "FuzzEngineBatchMeetsSweep"
	for _, ledger := range []string{"relative", "absolute", "none"} {
		started, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		scratch := t.TempDir()
		asked := filepath.Join(scratch, "asked")
		results := filepath.Join(scratch, "results.tsv")
		env := append(slices.Clone(standIn),
			"FUZZ_RECORD=1", "FUZZ_WORKERS=8",
			"STANDIN_ROOT="+root, "STANDIN_PACKAGE="+pkg, "STANDIN_TARGET="+target,
			"STANDIN_LEDGER="+asked, "STANDIN_KEEP="+results)
		var want string
		switch ledger {
		case "relative":
			env = append(env, "FUZZ_LEDGER=trial.json")
			want = filepath.Join(started, "trial.json")
		case "absolute":
			want = filepath.Join(scratch, "elsewhere", "trial.json")
			env = append(env, "FUZZ_LEDGER="+want)
		case "none":
			want = filepath.Join(root, "dev", "fuzz", "ledger.json")
		}
		out, err := runRunner(t, "smoke.sh", started, env, "1s")
		if err == nil {
			t.Fatalf("the smoke run with %s FUZZ_LEDGER succeeded, although the one target it was shown did not build\n%s", ledger, out)
		}
		if got := askedLedger(t, asked, out); got != want {
			t.Errorf("the smoke run, started in %s with %s FUZZ_LEDGER, asked the ledger program to record in %s, want %s", started, ledger, got, want)
		}
		wantLine := []string{target, pkg, "0", "2", "failed", "0", "3"}
		if lines := resultLines(t, results); len(lines) != 1 || strings.Join(lines[0], "\t") != strings.Join(wantLine, "\t") {
			t.Errorf("the smoke run recorded %q, want only %q\n%s", lines, wantLine, out)
		}
	}
}

// TestTheSmokeRunShowsWhyTheGoCommandCouldNotList holds dev/fuzz/smoke.sh to
// failing, with the go command's own words, when the go command cannot list
// the modules it looks for targets in. The hosted smoke run on the pull
// request that raised the development module's go directive to 1.26.7, above
// the go 1.26.0 go.work declares, found no package in any module, because every
// go command in the workspace refused to start; the runner threw the refusal
// away, printed "no fuzz targets matched" and passed, having fuzzed nothing.
//
// The workspace here is that one in miniature: a go.work at go 1.26.0 using a
// module at go 1.26.7, named by GOWORK so that every go command the run starts,
// in every module it walks, reads it and refuses as that pull request's did.
// The go command is the real one, behind goStandIn, which only keeps the
// ledger program from being started.
func TestTheSmokeRunShowsWhyTheGoCommandCouldNotList(t *testing.T) {
	work := t.TempDir()
	for file, content := range map[string]string{
		"go.work":  "go 1.26.0\n\nuse ./m\n",
		"m/go.mod": "module example.com/m\n\ngo 1.26.7\n",
	} {
		path := filepath.Join(work, filepath.FromSlash(file))
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	env := append(goStandIn(t), "GOWORK="+filepath.Join(work, "go.work"), "GOTOOLCHAIN=local")
	out, err := runRunner(t, "smoke.sh", t.TempDir(), env, "1s")
	if err == nil {
		t.Fatalf("the smoke run succeeded although no go command could list a package\n%s", out)
	}
	if !strings.Contains(out, "requires go >= 1.26.7") {
		t.Errorf("the smoke run failed without showing what the go command said, which was that the module requires go 1.26.7\n%s", out)
	}
	if !strings.Contains(out, "go list ./... failed") {
		t.Errorf("the smoke run did not say which listing failed\n%s", out)
	}
}

// TestTheSmokeRunFailsWhenItFindsNothingToRun holds dev/fuzz/smoke.sh to
// failing, and saying why, whenever it would otherwise fuzz nothing: when no
// module has a target, when the target regexp selects none of the targets
// found, and when a package's tests cannot be listed, whose error it has to
// show. Each of them passed once, the last by leaving the package out.
//
// The go command the run finds is goStandIn's, which answers the listing.
func TestTheSmokeRunFailsWhenItFindsNothingToRun(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	standIn := goStandIn(t)
	const pkg, target = "github.com/iqhive/iqkvs/internal/envelope", "FuzzEnvelope"
	const compileError = "internal/envelope/envelope_test.go:12:3: undefined: somethingRenamed"
	for _, c := range []struct {
		name   string
		env    []string
		args   []string
		saying string
	}{
		{
			name:   "no module has a target",
			env:    []string{"STANDIN_ROOT=" + t.TempDir(), "STANDIN_PACKAGE=" + pkg, "STANDIN_TARGET=" + target},
			args:   []string{"1s"},
			saying: "no fuzz target was found in any module",
		},
		{
			name:   "the regexp selects none of the targets",
			env:    []string{"STANDIN_ROOT=" + root, "STANDIN_PACKAGE=" + pkg, "STANDIN_TARGET=" + target},
			args:   []string{"1s", "^FuzzNoSuchTarget$"},
			saying: `the regexp "^FuzzNoSuchTarget$" selects none of them`,
		},
		{
			name: "a package's tests cannot be listed",
			env: []string{
				"STANDIN_ROOT=" + root, "STANDIN_PACKAGE=" + pkg, "STANDIN_TARGET=" + target,
				"STANDIN_LIST_ERROR=" + compileError,
			},
			args:   []string{"1s"},
			saying: compileError,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			scratch := t.TempDir()
			results := filepath.Join(scratch, "results.tsv")
			env := append(slices.Clone(standIn), "FUZZ_RECORD=1", "STANDIN_KEEP="+results,
				"FUZZ_LEDGER="+filepath.Join(scratch, "trial.json"))
			out, err := runRunner(t, "smoke.sh", scratch, append(env, c.env...), c.args...)
			if err == nil {
				t.Fatalf("the smoke run succeeded having fuzzed nothing\n%s", out)
			}
			if !strings.Contains(out, c.saying) {
				t.Errorf("the smoke run failed without saying %q\n%s", c.saying, out)
			}
			if _, err := os.Stat(results); err == nil {
				t.Errorf("the smoke run asked the ledger program to record a run that fuzzed nothing\n%s", out)
			}
		})
	}
}

// askedLedger reads what goStandIn's `go run` wrote to STANDIN_LEDGER and
// returns the ledger the ledger program was asked to record in: the path it
// was given, taken from the directory it was started in when it is relative.
func askedLedger(t *testing.T, asked, out string) string {
	t.Helper()
	raw, err := os.ReadFile(asked)
	if err != nil {
		t.Fatalf("the runner never asked the ledger program to record: %v\n%s", err, out)
	}
	dir, ledger, _ := strings.Cut(strings.TrimSuffix(string(raw), "\n"), "\n")
	if filepath.IsAbs(ledger) {
		return ledger
	}
	return filepath.Join(dir, ledger)
}

// TestAPackageThatCannotBeListedIsNamedByImportPath holds fuzz_one's line for a
// package the go command cannot list to the import path the package's module
// gives it. The line named the package as the runner did, which in the
// campaign is relative to its module: two such modules' root packages were both
// ".", and a target of one name in each was counted as one failure.
func TestAPackageThatCannotBeListedIsNamedByImportPath(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	// A module with no Go files, which the go command cannot list a package of.
	module := func(line string) string {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(line+"\n\ngo 1.24\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	for _, c := range []struct{ moddir, pkg, want string }{
		{module("module example.com/first"), ".", "example.com/first"},
		{module("module example.com/second"), ".", "example.com/second"},
		{module(`module "example.com/quoted" // a comment`), ".", "example.com/quoted"},
		// A directory a rename took away, in the root module and in another.
		{root, "./driver/renamed-away", "github.com/iqhive/iqkvs/driver/renamed-away"},
		{filepath.Join(root, "driver", "redis"), "./renamed-away", "github.com/iqhive/iqkvs/driver/redis/renamed-away"},
		// The smoke run names a package by its import path already.
		{root, "github.com/iqhive/iqkvs/renamed-away", "github.com/iqhive/iqkvs/renamed-away"},
	} {
		results := filepath.Join(t.TempDir(), "results.tsv")
		out, err := lib(t, nil, `fuzz_one "$1" "$2" FuzzGone 5s 8 "" "$3"`, c.moddir, c.pkg, results)
		if err == nil {
			t.Errorf("fuzz_one succeeded for %s, which cannot be listed\n%s", c.want, out)
		}
		lines := resultLines(t, results)
		if len(lines) != 1 {
			t.Fatalf("fuzz_one wrote %d lines for %s, want 1\n%s", len(lines), c.want, out)
		}
		if f := lines[0]; f[1] != c.want || f[4] != "failed" {
			t.Errorf("%s in %s was recorded as %q, want package %q and failed\n%s", c.pkg, c.moddir, f, c.want, out)
		}
	}
}

// TestFuzzOneHandsTheRunWhatItListedAndPlanned holds fuzz_one, which both
// runners call for every target, to running the binary with what the go
// command lists and fuzz_plan gives: the package's import path, for the
// results line and the fuzzing cache, its directory, and the workers and the
// processors each is given. The tests of fuzz_run and fuzz_plan call each with
// values they choose, so without this one fuzz_one could hand the run the name
// the campaign gives a package, which is "." for the root package of every
// module, or run FuzzEngineBatchMeetsSweep at one processor a worker, and every
// other test here would pass. Two modules, each asked for a FuzzDSN in its root
// package, stand for the two Redis drivers: handed ".", the run records the two
// as one target and gives them one cache.
//
// The go command the runner finds is goStandIn's. It answers `go test -c -o`
// by copying a stand-in fuzz binary there, and passes the listing and `go env
// GOCACHE` to the real go command. The stand-in binary does not care which
// target it is asked for.
func TestFuzzOneHandsTheRunWhatItListedAndPlanned(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	standIn := goStandIn(t)
	first, second := listableModule(t, "example.com/first", "first"), listableModule(t, "example.com/second", "second")

	cache := t.TempDir()
	const log = `fuzz: elapsed: 0s, gathering baseline coverage: 0/1 completed
fuzz: elapsed: 0s, gathering baseline coverage: 1/1 completed, now fuzzing with 2 workers
fuzz: elapsed: 5s, execs: 10000 (2000/sec), new interesting: 0 (total: 1)
PASS
`
	cachesSeen := map[string]string{}
	for _, c := range []struct {
		moddir, pkg, target, importPath, dir, workers, procs, gowork string
	}{
		{
			root, "./memory/internal/engine", "FuzzEngineBatchMeetsSweep",
			"github.com/iqhive/iqkvs/memory/internal/engine", filepath.Join(root, "memory", "internal", "engine"), "2", "3", "",
		},
		{
			root, "./internal/envelope", "FuzzEnvelope",
			"github.com/iqhive/iqkvs/internal/envelope", filepath.Join(root, "internal", "envelope"), "8", "1", "",
		},
		{first, ".", "FuzzDSN", "example.com/first", first, "8", "1", "off"},
		{second, ".", "FuzzDSN", "example.com/second", second, "8", "1", "off"},
	} {
		s := newStandIn(t, log, 0)
		env := append(slices.Clone(standIn), "STANDIN_BINARY="+s.path, "GOCACHE="+cache)
		if c.gowork != "" {
			env = append(env, "GOWORK="+c.gowork)
		}
		results := filepath.Join(t.TempDir(), "results.tsv")
		out, err := lib(t, env, `fuzz_one "$1" "$2" "$3" 5s 8 "" "$4"`, c.moddir, c.pkg, c.target, results)
		if err != nil {
			t.Fatalf("fuzz_one failed for %s %s: %v\n%s", c.importPath, c.target, err, out)
		}
		lines := resultLines(t, results)
		if len(lines) != 1 {
			t.Fatalf("fuzz_one wrote %d lines for %s %s, want 1\n%s", len(lines), c.importPath, c.target, out)
		}
		want := []string{c.target, c.importPath, "5", c.workers, "ok", "0", c.procs}
		if f := lines[0]; strings.Join(f, "\t") != strings.Join(want, "\t") {
			t.Errorf("%s in %s was recorded as %q, want %q\n%s", c.pkg, c.moddir, f, want, out)
		}

		procs, flags := s.startedWith(t)
		if procs != c.procs || flags["-test.parallel"] != c.workers {
			t.Errorf("%s %s was started at GOMAXPROCS=%s with %s workers, want %s and %s\n%s",
				c.importPath, c.target, procs, flags["-test.parallel"], c.procs, c.workers, out)
		}
		wantCache := filepath.Join(cache, "fuzz", filepath.FromSlash(c.importPath))
		if got := flags["-test.fuzzcachedir"]; got != wantCache {
			t.Errorf("%s %s was given the fuzzing cache %q, want %q\n%s", c.importPath, c.target, got, wantCache, out)
		}
		if other, ok := cachesSeen[flags["-test.fuzzcachedir"]]; ok {
			t.Errorf("%s %s was given the fuzzing cache %s was given", c.importPath, c.target, other)
		}
		cachesSeen[flags["-test.fuzzcachedir"]] = c.importPath + " " + c.target
		wantDir, err := filepath.EvalSymlinks(c.dir)
		if err != nil {
			t.Fatal(err)
		}
		if got := s.ranIn(t); got != wantDir {
			t.Errorf("%s %s was run in %q, want the package's directory %q\n%s", c.importPath, c.target, got, wantDir, out)
		}
	}
}

// TestABuildThatFailsIsNamedByImportPath holds the line fuzz_one writes for a
// target whose package does not build to what the line for a target that ran
// records: the import path the go command lists, the workers fuzz_plan gives,
// and the processors it gives each of them. Two modules, each asked for a
// FuzzDSN in its root package, stand for the two Redis drivers: the campaign
// names both packages ".", and a line that named the package as the runner
// did would record their two failures as one.
//
// The go command the runner finds is goStandIn's. It fails `go test -c` and
// passes the listing to the real go command.
func TestABuildThatFailsIsNamedByImportPath(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	standIn := goStandIn(t)
	first, second := listableModule(t, "example.com/first", "first"), listableModule(t, "example.com/second", "second")
	for _, c := range []struct {
		moddir, pkg, target, gowork string
		want                        []string
	}{
		{
			root, "./memory/internal/engine", "FuzzEngineBatchMeetsSweep", "",
			[]string{"FuzzEngineBatchMeetsSweep", "github.com/iqhive/iqkvs/memory/internal/engine", "0", "2", "failed", "0", "3"},
		},
		{first, ".", "FuzzDSN", "off", []string{"FuzzDSN", "example.com/first", "0", "8", "failed", "0", "1"}},
		{second, ".", "FuzzDSN", "off", []string{"FuzzDSN", "example.com/second", "0", "8", "failed", "0", "1"}},
	} {
		env := slices.Clone(standIn)
		if c.gowork != "" {
			env = append(env, "GOWORK="+c.gowork)
		}
		results := filepath.Join(t.TempDir(), "results.tsv")
		out, err := lib(t, env, `fuzz_one "$1" "$2" "$3" 5s 8 "" "$4"`, c.moddir, c.pkg, c.target, results)
		if err == nil {
			t.Errorf("fuzz_one succeeded for %s %s, whose build failed\n%s", c.want[1], c.target, out)
		}
		lines := resultLines(t, results)
		if len(lines) != 1 || strings.Join(lines[0], "\t") != strings.Join(c.want, "\t") {
			t.Errorf("%s in %s was recorded as %q, want only %q\n%s", c.pkg, c.moddir, lines, c.want, out)
		}
	}
}

// targetLine is one target in targets.txt.
type targetLine struct{ dir, target string }

// targetLines reads targets.txt's targets in the order they are listed, each
// with its directory as the line gives it.
func targetLines(t *testing.T, path string) []targetLine {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []targetLine
	for line := range strings.SplitSeq(string(raw), "\n") {
		f := strings.Fields(line)
		if len(f) < 2 || strings.HasPrefix(f[0], "#") {
			continue
		}
		out = append(out, targetLine{dir: f[0], target: f[1]})
	}
	if len(out) == 0 {
		t.Fatalf("%s lists no target", path)
	}
	return out
}

// importPaths asks the go command, once, for the import path of each listed
// directory. -find names the packages without loading what they import.
func importPaths(t *testing.T, root string, listed []targetLine) map[string]string {
	t.Helper()
	var dirs []string
	byDir := map[string]string{}
	for _, l := range listed {
		abs := filepath.Join(root, l.dir)
		if _, ok := byDir[abs]; !ok {
			byDir[abs] = l.dir
			dirs = append(dirs, l.dir)
		}
	}
	cmd := exec.CommandContext(t.Context(), "go", append([]string{"list", "-find", "-f", `{{.Dir}}{{"\t"}}{{.ImportPath}}`}, dirs...)...)
	cmd.Dir = root
	raw, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list of the listed packages failed: %v", err)
	}
	out := map[string]string{}
	for line := range strings.SplitSeq(strings.TrimSpace(string(raw)), "\n") {
		dir, importPath, _ := strings.Cut(line, "\t")
		if l, ok := byDir[dir]; ok {
			out[l] = importPath
		}
	}
	for _, d := range dirs {
		if out[d] == "" {
			t.Fatalf("go list named no import path for %s", d)
		}
	}
	return out
}

// resultLines reads a results file into its lines' fields.
func resultLines(t *testing.T, path string) [][]string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("no results were written: %v", err)
	}
	var out [][]string
	for line := range strings.SplitSeq(strings.TrimRight(string(raw), "\n"), "\n") {
		f := strings.Split(line, "\t")
		if len(f) != 7 {
			t.Fatalf("the results line %q has %d fields, want 7", line, len(f))
		}
		out = append(out, f)
	}
	return out
}

// TestAPackageIsListedByImportPathAndDirectory is the listing fuzz_one takes
// both from, asked of the module the package is in, as the campaign asks it.
func TestAPackageIsListedByImportPathAndDirectory(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	out, err := lib(t, nil, `fuzz_package "$1" "$2"`, root, "./internal/envelope")
	if err != nil {
		t.Fatalf("fuzz_package failed: %v\n%s", err, out)
	}
	importPath, dir, ok := strings.Cut(strings.TrimSpace(out), "\t")
	if !ok {
		t.Fatalf("fuzz_package printed %q, want an import path and a directory separated by a tab", out)
	}
	if importPath != "github.com/iqhive/iqkvs/internal/envelope" {
		t.Errorf("the import path is %q", importPath)
	}
	if want := filepath.Join(root, "internal", "envelope"); dir != want {
		t.Errorf("the directory is %q, want %q", dir, want)
	}
}

// TestAConcurrentTargetsWorkersAreGivenItsProcessors holds the runner to
// running FuzzEngineBatchMeetsSweep's workers on more than one processor each.
// At one, the batch, the sweep and the reader its programs start ran one after
// another, and the target almost never reached the interleaving it is for.
// Fewer workers run instead, so that the processors the runner was allowed are
// not exceeded.
func TestAConcurrentTargetsWorkersAreGivenItsProcessors(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	engine := filepath.Join(root, "memory", "internal", "engine")
	for _, c := range []struct {
		dir, target, budget, want string
	}{
		{engine, "FuzzEngineBatchMeetsSweep", "16", "5 3"},
		{engine, "FuzzEngineBatchMeetsSweep", "8", "2 3"},
		// Never more processors a worker than the run was allowed.
		{engine, "FuzzEngineBatchMeetsSweep", "2", "1 2"},
		{engine, "FuzzCOWAgainstModel", "16", "16 1"},
		// A target is its directory and its name; the flag is not the name's.
		{filepath.Join(root, "memory"), "FuzzEngineBatchMeetsSweep", "16", "16 1"},
		{root, "FuzzTyped", "8", "8 1"},
	} {
		out, err := lib(t, nil, `fuzz_plan "$@"`, c.dir, c.target, c.budget)
		if err != nil {
			t.Fatalf("fuzz_plan failed: %v\n%s", err, out)
		}
		if got := strings.TrimSpace(out); got != c.want {
			rel, _ := filepath.Rel(root, c.dir)
			t.Errorf("%s %s with %s processors: %q workers and processors a worker, want %q",
				rel, c.target, c.budget, got, c.want)
		}
	}

	// And what the plan says is what the binary is started with and what the
	// results line says, which is what the ledger charges.
	s := newStandIn(t, "", 0)
	fields, out := runStandIn(t, s, nil, "example.com/engine", "FuzzEngineBatchMeetsSweep", "5s", "2", "3")
	procs, flags := s.startedWith(t)
	if procs != "3" || flags["-test.parallel"] != "2" {
		t.Errorf("the binary was started at GOMAXPROCS=%s with %s workers, want 3 and 2\n%s", procs, flags["-test.parallel"], out)
	}
	if len(fields) != 7 || fields[3] != "2" || fields[6] != "3" {
		t.Errorf("the results line is %q, want 2 workers and 3 processors a worker", fields)
	}
}

// TestOnlyMutationIsCharged holds the seconds a run records to the time the
// coordinator's own clock shows its target mutating inputs. The runner once
// recorded the binary's wall clock, which charged the warm-up and the stopping
// as fuzzing, and recorded a target whose share ran out during the warm-up as
// a clean run of every second of it. The clock does not say when each worker
// started, so a worker still starting when it shows the mutation begun is
// charged from there.
func TestOnlyMutationIsCharged(t *testing.T) {
	for _, c := range []struct {
		name, log string
		exit      int
		sleep     string
		duration  string
		seconds   string
		status    string
	}{{
		name: "a run that fuzzed to its deadline is charged from the end of the warm-up to the deadline",
		log: `fuzz: elapsed: 0s, gathering baseline coverage: 0/419 completed
fuzz: elapsed: 3s, gathering baseline coverage: 200/419 completed
fuzz: elapsed: 4s, gathering baseline coverage: 419/419 completed, now fuzzing with 8 workers
fuzz: elapsed: 7s, execs: 21000 (7000/sec), new interesting: 3 (total: 422)
fuzz: elapsed: 58s, execs: 378000 (7000/sec), new interesting: 9 (total: 428)
fuzz: elapsed: 60s, execs: 392000 (7000/sec), new interesting: 9 (total: 428)
fuzz: elapsed: 61s, execs: 392000 (0/sec), new interesting: 9 (total: 428)
PASS
`,
		duration: "60s", seconds: "56", status: "ok",
	}, {
		name: "a run whose share ran out during the warm-up is unfuzzed and charged nothing",
		log: `fuzz: elapsed: 0s, gathering baseline coverage: 0/419 completed
fuzz: elapsed: 3s, gathering baseline coverage: 380/419 completed
fuzz: elapsed: 5s, gathering baseline coverage: 400/419 completed
PASS
`,
		sleep: "1.2", duration: "5s", seconds: "0", status: "unfuzzed",
	}, {
		name: "a run that mutated for less than a second is unfuzzed too",
		log: `fuzz: elapsed: 0s, gathering baseline coverage: 0/419 completed
fuzz: elapsed: 5s, gathering baseline coverage: 419/419 completed, now fuzzing with 8 workers
fuzz: elapsed: 5s, execs: 900 (1800/sec), new interesting: 0 (total: 419)
PASS
`,
		duration: "5s", seconds: "0", status: "unfuzzed",
	}, {
		name: "a binary built without coverage says it is testing the seed corpus and is charged the same way",
		log: `warning: the test binary was not built with coverage instrumentation, so fuzzing will run without coverage guidance and may be inefficient
fuzz: elapsed: 0s, testing seed corpus: 0/3 completed
fuzz: elapsed: 1s, testing seed corpus: 3/3 completed, now fuzzing with 2 workers
fuzz: elapsed: 3s, execs: 9000 (4500/sec)
fuzz: elapsed: 10s, execs: 30000 (3000/sec)
PASS
`,
		duration: "10s", seconds: "9", status: "ok",
	}, {
		name: "a run that found a failure stops being charged when the minimizing starts",
		log: `fuzz: elapsed: 0s, gathering baseline coverage: 0/10 completed
fuzz: elapsed: 2s, gathering baseline coverage: 10/10 completed, now fuzzing with 4 workers
fuzz: elapsed: 5s, execs: 12000 (4000/sec), new interesting: 1 (total: 11)
fuzz: elapsed: 8s, execs: 24000 (4000/sec), new interesting: 2 (total: 12)
fuzz: minimizing 34-byte failing input file
fuzz: elapsed: 11s, minimizing
fuzz: elapsed: 14s, minimizing
fuzz: elapsed: 15s, minimizing
--- FAIL: FuzzThing (15.02s)
    fuzzing process hung or terminated unexpectedly: exit status 2
FAIL
`,
		exit: 1, duration: "60s", seconds: "6", status: "failed",
	}, {
		name: "a run that failed on a seed mutated nothing",
		log: `fuzz: elapsed: 0s, gathering baseline coverage: 0/3 completed
failure while testing seed corpus entry: FuzzThing/seed#1
fuzz: elapsed: 0s, gathering baseline coverage: 0/3 completed
--- FAIL: FuzzThing (0.01s)
FAIL
`,
		exit: 1, duration: "60s", seconds: "0", status: "failed",
	}, {
		// What a real binary printed for a target with no seeds, run with an
		// empty cache. There is no warm-up, so no line says "now fuzzing", and
		// the first line already counts executions, printed while the workers
		// are still starting, so the mutation is taken to begin at the first
		// line that counts one.
		name: "a run with an empty corpus has no warm-up and is charged from its first execution the clock shows",
		log: `warning: starting with empty corpus
fuzz: elapsed: 0s, execs: 0 (0/sec), new interesting: 0 (total: 0)
fuzz: elapsed: 3s, execs: 369609 (123164/sec), new interesting: 1 (total: 1)
fuzz: elapsed: 6s, execs: 725518 (118657/sec), new interesting: 1 (total: 1)
fuzz: elapsed: 6s, execs: 725518 (0/sec), new interesting: 1 (total: 1)
PASS
`,
		duration: "6s", seconds: "3", status: "ok",
	}, {
		name: "a run with an empty corpus is not charged for the seconds before the clock showed an execution",
		log: `warning: the test binary was not built with coverage instrumentation, so fuzzing will run without coverage guidance and may be inefficient
warning: starting with empty corpus
fuzz: elapsed: 0s, execs: 0 (0/sec)
fuzz: elapsed: 3s, execs: 0 (0/sec)
fuzz: elapsed: 6s, execs: 4000 (1333/sec)
fuzz: elapsed: 30s, execs: 36000 (1333/sec)
fuzz: elapsed: 30s, execs: 36000 (0/sec)
PASS
`,
		duration: "30s", seconds: "24", status: "ok",
	}, {
		name: "a run with an empty corpus that failed before the clock showed an execution mutated for no second it can show",
		log: `warning: starting with empty corpus
fuzz: elapsed: 0s, execs: 0 (0/sec), new interesting: 0 (total: 0)
fuzz: minimizing 3-byte failing input file
fuzz: elapsed: 0s, minimizing
--- FAIL: FuzzThing (0.02s)
FAIL
`,
		exit: 1, duration: "60s", seconds: "0", status: "failed",
	}, {
		name: "the coordinator's durations are read in hours and minutes as well as seconds",
		log: `fuzz: elapsed: 0s, gathering baseline coverage: 0/21781 completed
fuzz: elapsed: 1m3s, gathering baseline coverage: 21781/21781 completed, now fuzzing with 16 workers
fuzz: elapsed: 59m58s, execs: 90000000 (25000/sec), new interesting: 40 (total: 21821)
fuzz: elapsed: 1h0m0s, execs: 90050000 (25000/sec), new interesting: 40 (total: 21821)
fuzz: elapsed: 1h0m1s, execs: 90050000 (0/sec), new interesting: 40 (total: 21821)
PASS
`,
		duration: "3600s", seconds: "3537", status: "ok",
	}} {
		t.Run(c.name, func(t *testing.T) {
			sleep := c.sleep
			if sleep == "" {
				sleep = "0"
			}
			s := newSlowStandIn(t, c.log, c.exit, sleep)
			fields, out := runStandIn(t, s, nil, "example.com/pkg", "FuzzThing", c.duration, "8", "1")
			if fields[2] != c.seconds || fields[4] != c.status {
				t.Errorf("recorded %s seconds and status %s, want %s and %s\n%s",
					fields[2], fields[4], c.seconds, c.status, out)
			}
		})
	}
}

// TestATargetTheBinaryDoesNotHaveIsAFailure holds the runner to recording a
// name the package has no fuzz target by as failed. The binary says so and
// exits cleanly, and a line left in targets.txt by a rename was recorded as a
// clean target.
func TestATargetTheBinaryDoesNotHaveIsAFailure(t *testing.T) {
	s := newStandIn(t, "testing: warning: no fuzz tests to fuzz\nPASS\n", 0)
	fields, out := runStandIn(t, s, nil, "example.com/pkg", "FuzzRenamedAway", "5s", "8", "1")
	if fields[2] != "0" || fields[4] != "failed" {
		t.Errorf("recorded %s seconds and status %s, want 0 and failed\n%s", fields[2], fields[4], out)
	}
}

// TestTheRaceFlagIsReadWordByWord holds fuzz_race, which campaign.sh asks
// whether a targets.txt line wants the race detector, to reading the line's
// flags as awk and targets_test.go do: a tab between two flags separates them
// as a space does, and nothing but the word race turns the detector on.
func TestTheRaceFlagIsReadWordByWord(t *testing.T) {
	for _, c := range []struct{ flags, want string }{
		{"race", "-race"},
		{"race procs=3", "-race"},
		{"procs=3 race", "-race"},
		{"race\tprocs=3", "-race"},
		{"procs=3\trace", "-race"},
		{"\trace\t", "-race"},
		{"procs=3", ""},
		{"", ""},
		{"racer", ""},
		{"Race", ""},
		{"*", ""},
	} {
		out, err := lib(t, nil, `fuzz_race "$1"`, c.flags)
		if err != nil {
			t.Fatalf("fuzz_race %q failed: %v\n%s", c.flags, err, out)
		}
		if got := strings.TrimSpace(out); got != c.want {
			t.Errorf("fuzz_race %q printed %q, want %q", c.flags, got, c.want)
		}
	}
}

// TestADeadWorkersLastWordsAreKept holds fuzz_run to keeping what a fuzz
// worker writes to its standard error, which Go's fuzzing coordinator throws
// away: it starts each worker as os.Args[0] with no standard error, so a
// worker whose fuzz function panics in a goroutine of its own dies without a
// word, and the coordinator reports only "fuzzing process hung or terminated
// unexpectedly: exit status 2". A campaign on 2026-09-16 lost two workers so,
// one of them FuzzEnvelope's, and nothing it kept said why.
//
// A scratch module has two targets: one whose function panics in a goroutine
// for every input but its seed, which the coordinator only ever hands a
// worker once mutation starts, and one that does nothing. Each is built with
// the real go command and run through fuzz_run. The first run's panic has to
// be in a worker's file and in what the runner printed; the second has to
// leave nothing behind, so a worker that has nothing to say adds nothing.
func TestADeadWorkersLastWordsAreKept(t *testing.T) {
	goCmd, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go command to build the scratch fuzz targets with")
	}
	mod := t.TempDir()
	for file, content := range map[string]string{
		"go.mod":   "module example.com/lastwords\n\ngo 1.26\n",
		"words.go": "// Package lastwords has fuzz targets whose workers die, or do not.\npackage lastwords\n",
		"words_test.go": `package lastwords

import (
	"sync"
	"testing"
)

func FuzzPanicsInAGoroutine(f *testing.F) {
	f.Add([]byte("seed"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == len("seed") {
			return
		}
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			panic("the worker's last words")
		}()
		wg.Wait()
	})
}

func FuzzSaysNothing(f *testing.F) {
	f.Add([]byte("seed"))
	f.Fuzz(func(t *testing.T, data []byte) {})
}
`,
	} {
		if err := os.WriteFile(filepath.Join(mod, file), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	for _, c := range []struct {
		target   string
		duration string
		fails    bool
	}{
		{"FuzzPanicsInAGoroutine", "30s", true},
		{"FuzzSaysNothing", "2s", false},
	} {
		t.Run(c.target, func(t *testing.T) {
			bin := filepath.Join(t.TempDir(), "fuzz.test")
			build := exec.CommandContext(t.Context(), goCmd, "test", "-c", "-o", bin, "-fuzz", "^"+c.target+"$", ".")
			build.Dir = mod
			build.Env = append(os.Environ(), "GOWORK=off")
			if out, err := build.CombinedOutput(); err != nil {
				t.Fatalf("building the scratch fuzz target: %v\n%s", err, out)
			}

			said := t.TempDir()
			results := filepath.Join(t.TempDir(), "results.tsv")
			printed, err := lib(t, []string{"FUZZ_WORKER_OUTPUT=" + said}, `fuzz_run "$@"`,
				bin, mod, "example.com/lastwords", c.target, c.duration, "2", "1", results)
			if (err != nil) != c.fails {
				t.Fatalf("fuzz_run returned %v for %s, want failure %v\n%s", err, c.target, c.fails, printed)
			}

			var kept []string
			if err := filepath.WalkDir(said, func(path string, d os.DirEntry, err error) error {
				if err == nil && !d.IsDir() {
					kept = append(kept, path)
				}
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if !c.fails {
				if len(kept) > 0 {
					t.Errorf("workers with nothing to say left %v", kept)
				}
				if entries, _ := os.ReadDir(said); len(entries) > 0 {
					t.Errorf("workers with nothing to say left directories in %s", said)
				}
				return
			}
			const words = "panic: the worker's last words"
			found := false
			for _, path := range kept {
				if !strings.HasPrefix(path, filepath.Join(said, "example.com", "lastwords", c.target)+string(filepath.Separator)) {
					t.Errorf("a worker's words were kept at %s, outside the target's directory", path)
				}
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if len(raw) == 0 {
					t.Errorf("%s was kept although the worker wrote nothing to it", path)
				}
				found = found || strings.Contains(string(raw), words)
			}
			if !found {
				t.Errorf("no worker's words were kept with %q in them; kept: %v\n%s", words, kept, printed)
			}
			if !strings.Contains(printed, words) || !strings.Contains(printed, "goroutine") {
				t.Errorf("the runner did not print the worker's panic and its goroutine\n%s", printed)
			}
		})
	}
}
