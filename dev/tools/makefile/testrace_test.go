package makefile

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// The variables that make this test binary the stand-in for the go command,
// which the Makefile's recipe runs with the environment the test gave make.
const (
	// fakeGoLog names the file each run of the stand-in appends a line to.
	fakeGoLog = "IQKVS_MAKEFILE_FAKE_GO_LOG"
	// fakeGoRoot is the repository's root, which a run names its module
	// against, as the Makefile's MODULES does.
	fakeGoRoot = "IQKVS_MAKEFILE_FAKE_GO_ROOT"
	// fakeGoFail, set, makes the runs failures names fail.
	fakeGoFail = "IQKVS_MAKEFILE_FAKE_GO_FAIL"
)

// TestMain lets this test binary stand in for the go command, so that what
// make test-race does around go test can be tested without the race pass,
// which takes an hour.
func TestMain(m *testing.M) {
	if path := os.Getenv(fakeGoLog); path != "" {
		os.Exit(fakeGo(path))
	}
	os.Exit(m.Run())
}

// The tag sets and modules the tests run test-race over, given to make on its
// command line so that what is tested does not move with the repository's
// modules. The modules are real ones, since the recipe changes into each, and
// the tag sets are the ones the Makefile has today.
var (
	tagSets = []string{"", "iqkvs_safe", "iqkvs_unsafe"}
	modules = []string{".", "./codec/cbor", "./dev"}
)

// output is what the stand-in prints for one run.
type output struct{ stdout, stderr string }

// failures are the runs that fail, by tag set and module, and what each
// prints: a package that fails a test, a package that does not build beside
// one that fails a test, and a module whose go command fails before it names
// any package, as one whose go.mod does not parse does. Every other run
// prints an ok line and exits zero.
var failures = map[[2]string]output{
	{"", "./codec/cbor"}: {stdout: "--- FAIL: TestSomething (0.00s)\n    cbor_test.go:10: the failure\nFAIL\n" +
		"FAIL\tgithub.com/iqhive/iqkvs/codec/cbor\t0.010s\nFAIL\n"},
	{"iqkvs_safe", "."}: {
		stderr: "# github.com/iqhive/iqkvs/memory [github.com/iqhive/iqkvs/memory.test]\n" +
			"memory/x_test.go:1:1: undefined: y\n",
		stdout: "ok  \tgithub.com/iqhive/iqkvs\t0.010s\nFAIL\tgithub.com/iqhive/iqkvs/memory [build failed]\n" +
			"--- FAIL: TestOther (0.00s)\nFAIL\nFAIL\tgithub.com/iqhive/iqkvs/kvtest\t0.020s\nFAIL\n",
	},
	{"iqkvs_unsafe", "./dev"}: {stderr: "go: errors parsing go.mod:\ngo.mod:5: usage: require module/path v1.2.3\n"},
}

// fakeGo records the tag set, the module it was run in, its arguments and the
// GOMAXPROCS it was given, and prints and exits as failures says, or prints an
// ok line.
func fakeGo(logPath string) int {
	args := os.Args[1:]
	tags := ""
	if i := slices.Index(args, "-tags"); i >= 0 && i+1 < len(args) {
		tags = args[i+1]
	}
	wd, err := os.Getwd()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	rel, err := filepath.Rel(os.Getenv(fakeGoRoot), wd)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	module := "."
	if rel != "." {
		module = "./" + filepath.ToSlash(rel)
	}
	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	gomaxprocs, ok := os.LookupEnv("GOMAXPROCS")
	if !ok {
		gomaxprocs = "unset"
	}
	_, err = fmt.Fprintf(f, "%s\t%s\t%s\t%s\n", tags, module, strings.Join(args, " "), gomaxprocs)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if out, ok := failures[[2]string{tags, module}]; ok && os.Getenv(fakeGoFail) != "" {
		fmt.Fprint(os.Stderr, out.stderr)
		fmt.Fprint(os.Stdout, out.stdout)
		return 1
	}
	fmt.Printf("ok  \t%s\t0.010s\n", importPath(module))
	return 0
}

// importPath is the root package of a module named as MODULES names it.
func importPath(module string) string {
	return "github.com/iqhive/iqkvs" + strings.TrimPrefix(module, ".")
}

// gnuMake returns a GNU make the Makefile accepts, skipping where there is
// none. make comes first, as the one CI and a person run; gmake is what a
// newer GNU make is called beside an older make, as on macOS.
func gnuMake(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("no bash on this machine, which the Makefile's recipes run under")
	}
	version := regexp.MustCompile(`^GNU Make (\d+)\.(\d+)`)
	for _, name := range []string{"make", "gmake"} {
		path, err := exec.LookPath(name)
		if err != nil {
			continue
		}
		out, err := exec.CommandContext(t.Context(), path, "--version").Output()
		if err != nil {
			continue
		}
		m := version.FindSubmatch(out)
		if m == nil {
			continue
		}
		major, _ := strconv.Atoi(string(m[1]))
		minor, _ := strconv.Atoi(string(m[2]))
		if major > 3 || major == 3 && minor >= 82 {
			return path
		}
	}
	t.Skip("no GNU make 3.82 or later on this machine, which the Makefile refuses to run under; on macOS it is brew install make")
	return ""
}

// run is one run of the stand-in: the tag set, the module and the arguments.
type run struct{ tags, module, args string }

// testRace runs make test-race over modules and tagSets with this test binary
// as the go command, with the runs failures names failing when fail is set,
// and returns what make printed, the runs it made and how it ended.
func testRace(t *testing.T, fail bool) (string, []run, error) {
	t.Helper()
	quoted := make([]string, len(tagSets))
	for i, s := range tagSets {
		quoted[i] = s
		if s == "" {
			quoted[i] = `""`
		}
	}
	out, runs, _, err := makeTestRace(t, fail, nil, "MODULES="+strings.Join(modules, " "), "TAGSETS="+strings.Join(quoted, " "), "RACEP=3")
	return out, runs, err
}

// makeTestRace is testRace with make's arguments the caller's, and with env in
// place of this process's environment when it is not nil, and it also returns
// the GOMAXPROCS each run of the stand-in was given, or "unset".
func makeTestRace(t *testing.T, fail bool, env []string, args ...string) (string, []run, []string, error) {
	t.Helper()
	mk := gnuMake(t)
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// The recipe runs $(GO) unquoted, as a command name, and bash on Windows
	// takes a path with forward slashes.
	self = filepath.ToSlash(self)
	if strings.ContainsAny(self, " \t") {
		t.Skipf("this test binary's path %q has a blank in it, and the Makefile runs the go command by an unquoted name", self)
	}
	logPath := filepath.Join(t.TempDir(), "runs")

	cmd := exec.CommandContext(t.Context(), mk, append([]string{"test-race", "GO=" + self, "TESTFLAGS=-shuffle=on -count=1"}, args...)...)
	cmd.Dir = root
	// This test may itself be running under make, as make verify runs it, and
	// a make hands what it was asked for to the makes below it through these.
	if env == nil {
		env = os.Environ()
	}
	cmd.Env = slices.DeleteFunc(slices.Clone(env), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		return slices.Contains([]string{"MAKEFLAGS", "MFLAGS", "GNUMAKEFLAGS", "MAKELEVEL", "MAKEFILES"}, name)
	})
	cmd.Env = append(cmd.Env, fakeGoLog+"="+logPath, fakeGoRoot+"="+root)
	// Under the race detector a program sleeps for a second as it exits, in
	// case another goroutine has a race to report, and the stand-in has none.
	cmd.Env = append(cmd.Env, "GORACE="+strings.TrimSpace(os.Getenv("GORACE")+" atexit_sleep_ms=0"))
	if fail {
		cmd.Env = append(cmd.Env, fakeGoFail+"=1")
	}
	out, runErr := cmd.CombinedOutput()

	var runs []run
	var gomaxprocs []string
	b, err := os.ReadFile(logPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(strings.TrimSuffix(string(b), "\n"), "\n") {
		if line == "" {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 4 {
			t.Fatalf("the stand-in for the go command logged %q", line)
		}
		runs = append(runs, run{f[0], f[1], f[2]})
		gomaxprocs = append(gomaxprocs, f[3])
	}
	return string(out), runs, gomaxprocs, runErr
}

// everyRun is every module under every tag set, in the order the recipe
// takes them, with the arguments each is given: the race detector, the
// package parallelism, the test flags and the tag set.
func everyRun() []run {
	want := make([]run, 0, len(tagSets)*len(modules))
	for _, tags := range tagSets {
		for _, m := range modules {
			args := "test -race -p 3 -shuffle=on -count=1 ./..."
			if tags != "" {
				args = "test -race -p 3 -shuffle=on -count=1 -tags " + tags + " ./..."
			}
			want = append(want, run{tags, m, args})
		}
	}
	return want
}

func TestTestRaceRunsEveryModuleUnderEveryTagSetAndListsEveryFailure(t *testing.T) {
	t.Parallel()
	out, runs, err := testRace(t, true)

	if !errors.As(err, new(*exec.ExitError)) {
		t.Errorf("make test-race with three of its runs failing ended with %v, want a non-zero exit:\n%s", err, out)
	}
	if want := everyRun(); !slices.Equal(runs, want) {
		t.Errorf("make test-race ran go as\n%s\nwant\n%s\nmake printed:\n%s", runsText(runs), runsText(want), out)
	}

	for key, o := range failures {
		for _, s := range []string{o.stdout, o.stderr} {
			if !strings.Contains(out, s) {
				t.Errorf("make test-race did not print what tags %q, module %s printed, %q:\n%s", key[0], key[1], s, out)
			}
		}
	}
	for _, tags := range tagSets {
		heading := "  tags: " + tags + "\n"
		if tags == "" {
			heading = "  tags: (none)\n"
		}
		if strings.Count(out, heading) != 1 {
			t.Errorf("make test-race printed the heading %q %d times, want once:\n%s", heading, strings.Count(out, heading), out)
		}
	}

	const list = "==> test-race: what failed\n" +
		"  tags (none), module ./codec/cbor: github.com/iqhive/iqkvs/codec/cbor\n" +
		"  tags iqkvs_safe, module .: github.com/iqhive/iqkvs/memory [build failed]\n" +
		"  tags iqkvs_safe, module .: github.com/iqhive/iqkvs/kvtest\n" +
		"  tags iqkvs_unsafe, module ./dev: go test failed and named no package; the last lines it printed:\n" +
		"      go: errors parsing go.mod:\n" +
		"      go.mod:5: usage: require module/path v1.2.3\n"
	i := strings.Index(out, list)
	if i < 0 || strings.Count(out, "what failed") != 1 {
		t.Fatalf("make test-race did not end with the list, once,\n%s\nIt printed:\n%s", list, out)
	}
	// The list comes once, after the last module's output, and nothing runs
	// after it: what follows is make's own line saying the target failed.
	last := failures[[2]string{"iqkvs_unsafe", "./dev"}].stderr
	if j := strings.LastIndex(out, last); j > i {
		t.Errorf("make test-race printed the list before the last module's output:\n%s", out)
	}
	if after := out[i+len(list):]; strings.Contains(after, "ok  \t") || strings.Contains(after, "tags:") || strings.Contains(after, "what failed") {
		t.Errorf("make test-race printed more than make's own error after the list:\n%s", after)
	}
}

// With every module passing, make test-race runs them all, lists nothing and
// succeeds.
func TestTestRacePassesWhenEveryModulePasses(t *testing.T) {
	t.Parallel()
	out, runs, err := testRace(t, false)
	if err != nil {
		t.Errorf("make test-race with every module passing ended with %v:\n%s", err, out)
	}
	if want := everyRun(); !slices.Equal(runs, want) {
		t.Errorf("make test-race ran go as\n%s\nwant\n%s", runsText(runs), runsText(want))
	}
	if strings.Contains(out, "what failed") {
		t.Errorf("make test-race listed failures with every module passing:\n%s", out)
	}
	if n, want := strings.Count(out, "ok  \t"), len(everyRun()); n != want {
		t.Errorf("make test-race printed %d ok lines, want %d, one for each run:\n%s", n, want, out)
	}
}

// runsText is runs as a message lists them, one to a line.
func runsText(runs []run) string {
	var b strings.Builder
	for _, r := range runs {
		fmt.Fprintf(&b, "  tags %q, module %s: go %s\n", r.tags, r.module, r.args)
	}
	return b.String()
}
