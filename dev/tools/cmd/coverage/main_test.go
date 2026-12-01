package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// fakeGoArgs names the file the test binary, standing in for the go command,
// writes its arguments to. Set, it is what makes the binary the stand-in.
const fakeGoArgs = "IQKVS_COVERAGE_FAKE_GO_ARGS"

// fakeGoPass and fakeGoUnloadable name, by the last element of their
// directories, the modules whose tests the stand-in passes, writing a profile,
// and the modules it fails before naming any package, as the go command does
// for a module whose go.mod does not parse. It fails every other module's
// tests as fakeGo says.
const (
	fakeGoPass       = "IQKVS_COVERAGE_FAKE_GO_PASS"
	fakeGoUnloadable = "IQKVS_COVERAGE_FAKE_GO_UNLOADABLE"
)

// TestMain lets this test binary stand in for the go command, so that what
// the tool asks of go test and does with its output can be tested without a
// test that runs for three quarters of an hour.
func TestMain(m *testing.M) {
	if path := os.Getenv(fakeGoArgs); path != "" {
		os.Exit(fakeGo(path))
	}
	os.Exit(m.Run())
}

// fakeGo records its arguments and prints what go test prints for a run in
// which one package fails a test and another times out, whose goroutine dump
// is longer than the tail an error keeps.
func fakeGo(argsPath string) int {
	if err := os.WriteFile(argsPath, []byte(strings.Join(os.Args[1:], "\n")), 0o600); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	wd, err := os.Getwd()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	here := filepath.Base(wd)
	if slices.Contains(strings.Split(os.Getenv(fakeGoPass), ","), here) {
		for _, arg := range os.Args[1:] {
			if path, ok := strings.CutPrefix(arg, "-coverprofile="); ok {
				profile := "mode: set\n" + root + "/" + here + "/x.go:1.1,2.2 3 1\n"
				if err := os.WriteFile(path, []byte(profile), 0o600); err != nil {
					fmt.Fprintln(os.Stderr, err)
					return 2
				}
			}
		}
		fmt.Printf("ok  \t%s/%s\t0.100s\tcoverage: 100.0%% of statements in %s/memory\n", root, here, root)
		return 0
	}
	if slices.Contains(strings.Split(os.Getenv(fakeGoUnloadable), ","), here) {
		fmt.Fprint(os.Stderr, "go: errors parsing go.mod:\ngo.mod:5: usage: require module/path v1.2.3\n")
		return 1
	}
	var b strings.Builder
	b.WriteString("ok  \tgithub.com/iqhive/iqkvs/codec\t0.412s\tcoverage: 12.0% of statements in ./...\n")
	b.WriteString("--- FAIL: TestSomethingElse (0.01s)\n")
	b.WriteString("    other_test.go:12: the other failure\n")
	b.WriteString("FAIL\n")
	b.WriteString("FAIL\tgithub.com/iqhive/iqkvs/internal/other\t0.100s\n")
	b.WriteString("panic: test timed out after 45m0s\n")
	b.WriteString("\trunning tests:\n")
	b.WriteString("\t\tTestSlowUnderCoverage (45m0s)\n")
	b.WriteString("\t\tTestSlowUnderCoverage/Clear (44m59s)\n")
	b.WriteString("\n")
	for g := range 60 {
		fmt.Fprintf(&b, "goroutine %d [runnable]:\n", g+1)
		b.WriteString("github.com/iqhive/iqkvs/memory.(*store).Clear(...)\n")
		b.WriteString("\t/src/memory/store.go:100 +0x1f\n\n")
	}
	b.WriteString("FAIL\tgithub.com/iqhive/iqkvs/memory\t2700.123s\n")
	b.WriteString("FAIL\n")
	fmt.Print(b.String())
	return 1
}

// Each test binary is given the tool's limit rather than go test's ten
// minutes, which the memory package overran under coverage on four
// processors; and a run that fails says which test timed out and which
// failed, although a timeout's output ends in goroutine stacks.
func TestAFailedRunNamesWhatFailedAndGoTestIsGivenTheLimit(t *testing.T) {
	argsPath := filepath.Join(t.TempDir(), "args")
	t.Setenv(fakeGoArgs, argsPath)
	goTool = os.Args[0]
	t.Cleanup(func() { goTool = "go" })

	_, err := profileModule(t.TempDir(), []string{root + "/memory"}, defaultTimeout)
	if err == nil {
		t.Fatal("a run whose tests failed was taken as a profile")
	}

	args, rerr := os.ReadFile(argsPath)
	if rerr != nil {
		t.Fatalf("the stand-in for the go command did not run: %v", rerr)
	}
	if got := strings.Split(string(args), "\n"); len(got) == 0 || got[0] != "test" || !slices.Contains(got, "-timeout=45m0s") {
		t.Errorf("go was run as %q, which does not give each test binary 45 minutes", got)
	}

	msg := err.Error()
	var missing []string
	for _, want := range []string{
		"panic: test timed out after 45m0s",
		"running tests:",
		"TestSlowUnderCoverage/Clear (44m59s)",
		"--- FAIL: TestSomethingElse (0.01s)",
		"other_test.go:12: the other failure",
		"FAIL\tgithub.com/iqhive/iqkvs/internal/other",
		"FAIL\tgithub.com/iqhive/iqkvs/memory",
	} {
		if !strings.Contains(msg, want) {
			missing = append(missing, want)
		}
	}
	if len(missing) > 0 {
		t.Errorf("the error does not say %q:\n%s", missing, msg)
	}
	if strings.Contains(msg, "coverage: 12.0%") {
		t.Errorf("the error repeats a package that passed:\n%s", msg)
	}
}

func TestAFailedModuleDoesNotStopTheRunAndEveryFailureIsNamed(t *testing.T) {
	t.Setenv(fakeGoArgs, filepath.Join(t.TempDir(), "args"))
	goTool = os.Args[0]
	t.Cleanup(func() { goTool = "go" })

	dir := t.TempDir()
	names := []string{"first", "fails", "between", "unloadable", "last"}
	mods := make([]string, len(names))
	for i, name := range names {
		mods[i] = filepath.Join(dir, name)
		if err := os.Mkdir(mods[i], 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv(fakeGoPass, "first,between,last")
	t.Setenv(fakeGoUnloadable, "unloadable")
	// Under the race detector a program sleeps for a second as it exits, in
	// case another goroutine has a race to report, and the stand-in has none.
	t.Setenv("GORACE", strings.TrimSpace(os.Getenv("GORACE")+" atexit_sleep_ms=0"))

	var log strings.Builder
	blocks, err := profileModules(mods, []string{root + "/memory"}, defaultTimeout, &log)
	if err == nil {
		t.Fatalf("a run in which two modules' tests failed succeeded, with %d blocks:\n%s", len(blocks), log.String())
	}
	at := func(s string) int { return strings.Index(log.String(), s) }
	started := make([]int, len(mods))
	for i, mod := range mods {
		started[i] = at("coverage: " + mod + "\n")
		if started[i] < 0 || i > 0 && started[i] < started[i-1] {
			t.Errorf("the run did not test %s after the module before it:\n%s", mod, log.String())
		}
	}
	for _, failed := range []struct {
		i    int
		says string
	}{
		{1, "FAIL\t" + root + "/memory"},
		{3, "go: errors parsing go.mod:"},
	} {
		report := "coverage: " + mods[failed.i] + ": the tests failed, so no coverage is recorded for them"
		if i, says := at(report), at(failed.says); i < 0 || i < started[failed.i] || i > started[failed.i+1] ||
			says < i || says > started[failed.i+1] {
			t.Errorf("the run did not report %s's failure, saying %q, between its start and the next module's:\n%s",
				names[failed.i], failed.says, log.String())
		}
	}
	want := "the tests of 2 of the 5 modules failed, so neither the data nor the page is written; what failed:\n" +
		"  " + mods[1] + ": " + root + "/internal/other\n" +
		"  " + mods[1] + ": " + root + "/memory\n" +
		"  " + mods[3] + ": the go command failed without naming a package; its report is above"
	if err.Error() != want {
		t.Errorf("the run ended with\n%s\nwant\n%s", err, want)
	}

	t.Setenv(fakeGoPass, strings.Join(names, ","))
	log.Reset()
	blocks, err = profileModules(mods, []string{root + "/memory"}, defaultTimeout, &log)
	if err != nil {
		t.Fatalf("a run in which every module passed failed: %v", err)
	}
	if len(blocks) != len(names) {
		t.Errorf("a run in which every module passed merged %d blocks, want one from each of the %d modules", len(blocks), len(names))
	}
}

// A run with more failed tests than the report keeps still names every
// package that failed and the test a timeout found running, although go test
// prints them after the failures of the packages before them, and it says how
// much of the rest it left out rather than repeating the whole output.
func TestTheReportOfWhatFailedIsBoundedAndKeepsWhatNamesTheCause(t *testing.T) {
	const failed = maxTestLines + 50
	var b strings.Builder
	b.WriteString("--- FAIL: TestConformance (0.00s)\n")
	for i := range failed {
		fmt.Fprintf(&b, "    --- FAIL: TestConformance/Case%d (0.00s)\n", i)
		fmt.Fprintf(&b, "        conformance.go:%d: the case failed\n", i+1)
	}
	b.WriteString("FAIL\n")
	b.WriteString("FAIL\tgithub.com/iqhive/iqkvs/kvtest\t1.234s\n")
	b.WriteString("panic: test timed out after 45m0s\n")
	b.WriteString("\trunning tests:\n")
	b.WriteString("\t\tTestSlowUnderCoverage (45m0s)\n")
	b.WriteString("\n")
	for g := range 60 {
		fmt.Fprintf(&b, "goroutine %d [runnable]:\n", g+1)
		b.WriteString("github.com/iqhive/iqkvs/memory.(*store).Clear(...)\n")
		b.WriteString("\t/src/memory/store.go:100 +0x1f\n\n")
	}
	b.WriteString("FAIL\tgithub.com/iqhive/iqkvs/memory\t2700.123s\n")
	b.WriteString("FAIL\n")

	report := failureReport(b.String())
	picked, _, ok := strings.Cut(report, fmt.Sprintf("\nthe last %d lines of the output:\n", tailLines))
	if !ok {
		t.Fatalf("the report does not end with the output's last lines:\n%s", report)
	}
	var missing []string
	for _, want := range []string{
		"panic: test timed out after 45m0s",
		"running tests:",
		"TestSlowUnderCoverage (45m0s)",
		"FAIL\tgithub.com/iqhive/iqkvs/kvtest\t1.234s",
		"FAIL\tgithub.com/iqhive/iqkvs/memory\t2700.123s",
		"--- FAIL: TestConformance/Case0 (0.00s)",
	} {
		if !strings.Contains(picked, want) {
			missing = append(missing, want)
		}
	}
	if len(missing) > 0 {
		t.Errorf("what the report picked does not say %q:\n%s", missing, picked)
	}
	if first := strings.Index(picked, "--- FAIL"); first >= 0 &&
		(strings.Index(picked, "panic: ") > first || strings.Index(picked, "FAIL\tgithub.com/iqhive/iqkvs/kvtest") > first) {
		t.Errorf("the report puts the failed tests before the panic and the packages that failed:\n%s", picked)
	}
	if kept := strings.Count(picked, "TestConformance") + strings.Count(picked, "conformance.go:"); kept > maxTestLines {
		t.Errorf("the report keeps %d lines of the failed tests' reports, more than %d", kept, maxTestLines)
	}
	if left := fmt.Sprintf("... and %d more lines", 1+2*failed-maxTestLines); !strings.Contains(picked, left) {
		t.Errorf("the report does not say %q:\n%s", left, picked)
	}
}

// A test binary that ends without a panic still has what ended it named
// ahead of the output's last lines. A runtime fatal error prints no --- FAIL
// line and is followed by goroutine stacks longer than the tail; a binary go
// test killed for running too long, or that a signal ended, is explained by
// one line of go test's own, which the packages after it push out of the
// tail.
func TestTheReportNamesWhatEndedATestBinaryWithoutAPanic(t *testing.T) {
	stacks := func(b *strings.Builder) {
		for g := range 60 {
			fmt.Fprintf(b, "goroutine %d [running]:\n", g+1)
			b.WriteString("github.com/iqhive/iqkvs/memory.(*store).Set(...)\n")
			b.WriteString("\t/src/memory/store.go:100 +0x1f\n\n")
		}
	}
	var b strings.Builder
	b.WriteString("ok  \tgithub.com/iqhive/iqkvs/codec\t0.412s\n")
	b.WriteString("fatal error: concurrent map writes\n\n")
	stacks(&b)
	b.WriteString("FAIL\tgithub.com/iqhive/iqkvs/memory\t3.200s\n")
	b.WriteString("signal: killed\n")
	b.WriteString("FAIL\tgithub.com/iqhive/iqkvs/memory/internal/shard\t40.000s\n")
	b.WriteString("SIGQUIT: quit\nPC=0x47a1c1 m=0 sigcode=0\n\n")
	stacks(&b)
	b.WriteString("*** Test killed with quit: ran too long (46m0s).\n")
	b.WriteString("FAIL\tgithub.com/iqhive/iqkvs/namespace\t2760.005s\n")
	b.WriteString("runtime: goroutine stack exceeds 1000000000-byte limit\n")
	b.WriteString("fatal error: stack overflow\n\n")
	stacks(&b)
	b.WriteString("FAIL\tgithub.com/iqhive/iqkvs/memory/internal/dir\t5.459s\n")
	b.WriteString("FAIL\n")

	report := failureReport(b.String())
	picked, _, ok := strings.Cut(report, fmt.Sprintf("\nthe last %d lines of the output:\n", tailLines))
	if !ok {
		t.Fatalf("the report does not end with the output's last lines:\n%s", report)
	}
	// In the order go test printed them, so that each package's FAIL line
	// follows what ended its binary.
	wants := []string{
		"fatal error: concurrent map writes",
		"FAIL\tgithub.com/iqhive/iqkvs/memory\t3.200s",
		"signal: killed",
		"FAIL\tgithub.com/iqhive/iqkvs/memory/internal/shard\t40.000s",
		"*** Test killed with quit: ran too long (46m0s).",
		"FAIL\tgithub.com/iqhive/iqkvs/namespace\t2760.005s",
		"fatal error: stack overflow",
		"FAIL\tgithub.com/iqhive/iqkvs/memory/internal/dir\t5.459s",
	}
	at := 0
	for _, want := range wants {
		i := strings.Index(picked[at:], want)
		if i < 0 {
			t.Fatalf("what the report picked does not say %q after what it said before it:\n%s", want, picked)
		}
		at += i + len(want)
	}
	if strings.Contains(picked, "goroutine ") {
		t.Errorf("what the report picked repeats goroutine stacks:\n%s", picked)
	}
}

// A package that fails to build, or that go test's vet step refuses, prints
// its errors under a "# package" header, and its FAIL line says only that the
// build failed. The packages that pass after it push the errors out of the
// tail, so the report keeps each header with the lines under it. The output
// is go 1.27's for a test file with a type error, a test file vet refuses, a
// package whose own code does not compile and one whose import no module
// provides, in the order go test printed them, with the coverage line of a
// package without tests printed straight after one of the errors.
func TestTheReportNamesTheErrorThatFailedABuild(t *testing.T) {
	var b strings.Builder
	b.WriteString("# github.com/iqhive/iqkvs/codec [github.com/iqhive/iqkvs/codec.test]\n")
	b.WriteString("codec/codec_test.go:5:40: cannot use \"s\" (untyped string constant) as int value in variable declaration\n")
	b.WriteString("FAIL\tgithub.com/iqhive/iqkvs/codec [build failed]\n")
	b.WriteString("# github.com/iqhive/iqkvs/kvtest\n")
	b.WriteString("# [github.com/iqhive/iqkvs/kvtest]\n")
	b.WriteString("kvtest/kvtest_test.go:5:40: fmt.Printf format %d has arg \"s\" of wrong type string\n")
	b.WriteString("FAIL\tgithub.com/iqhive/iqkvs/kvtest [build failed]\n")
	b.WriteString("# github.com/iqhive/iqkvs/memory\n")
	b.WriteString("memory/store.go:8:11: cannot use T{} (value of struct type T) as I value in variable declaration: T does not implement I (missing method M)\n")
	b.WriteString("\t\thave m()\n")
	b.WriteString("\t\twant M()\n")
	b.WriteString("\tgithub.com/iqhive/iqkvs/internal/untested\t\tcoverage: 0.0% of statements\n")
	b.WriteString("FAIL\tgithub.com/iqhive/iqkvs/memory [build failed]\n")
	b.WriteString("# github.com/iqhive/iqkvs/namespace\n")
	b.WriteString("namespace/namespace.go:3:8: no required module provides package example.com/absent; to add it:\n")
	b.WriteString("\tgo get example.com/absent\n")
	b.WriteString("FAIL\tgithub.com/iqhive/iqkvs/namespace [setup failed]\n")
	for i := range 60 {
		fmt.Fprintf(&b, "ok  \tgithub.com/iqhive/iqkvs/p%02d\t0.006s\tcoverage: 1.6%% of statements in ./...\n", i)
	}
	b.WriteString("FAIL\n")

	report := failureReport(b.String())
	picked, _, ok := strings.Cut(report, fmt.Sprintf("\nthe last %d lines of the output:\n", tailLines))
	if !ok {
		t.Fatalf("the report does not end with the output's last lines:\n%s", report)
	}
	wants := []string{
		"# github.com/iqhive/iqkvs/codec [github.com/iqhive/iqkvs/codec.test]",
		"codec/codec_test.go:5:40: cannot use \"s\"",
		"FAIL\tgithub.com/iqhive/iqkvs/codec [build failed]",
		"# [github.com/iqhive/iqkvs/kvtest]",
		"kvtest/kvtest_test.go:5:40: fmt.Printf format %d has arg \"s\" of wrong type string",
		"FAIL\tgithub.com/iqhive/iqkvs/kvtest [build failed]",
		"memory/store.go:8:11: cannot use T{}",
		"\t\thave m()\n\t\twant M()",
		"FAIL\tgithub.com/iqhive/iqkvs/memory [build failed]",
		"namespace/namespace.go:3:8: no required module provides package example.com/absent",
		"\tgo get example.com/absent",
		"FAIL\tgithub.com/iqhive/iqkvs/namespace [setup failed]",
	}
	at := 0
	for _, want := range wants {
		i := strings.Index(picked[at:], want)
		if i < 0 {
			t.Fatalf("what the report picked does not say %q after what it said before it:\n%s", want, picked)
		}
		at += i + len(want)
	}
	if strings.Contains(picked, "coverage: ") {
		t.Errorf("what the report picked repeats a package that has no tests or passed:\n%s", picked)
	}
}

// A header's lines are bounded, with a count of the rest, since vet reports
// every call it refuses; and a heading a test prints of its own that has none
// of a header's shapes, as "# Rendered page" has not, or that has one with a
// path with neither a '/' nor a '.' in it, as "# Coverage" has, is not taken
// for a package's build output.
func TestABuildErrorIsBoundedAndATestsOwnHeadingIsNotOne(t *testing.T) {
	const refused = maxBuildLines + 10
	var b strings.Builder
	b.WriteString("# [github.com/iqhive/iqkvs/kvtest]\n")
	for i := range refused {
		fmt.Fprintf(&b, "kvtest/kvtest_test.go:%d:2: fmt.Printf format %%d has arg \"s\" of wrong type string\n", i+1)
	}
	b.WriteString("FAIL\tgithub.com/iqhive/iqkvs/kvtest [build failed]\n")
	b.WriteString("# Rendered page\n")
	b.WriteString("a line the test printed\n")
	b.WriteString("# Coverage\n")
	b.WriteString("| Group | Floor |\n")
	b.WriteString("--- FAIL: TestRender (0.00s)\n")
	b.WriteString("    render_test.go:9: the page differs\n")
	b.WriteString("FAIL\n")
	b.WriteString("FAIL\tgithub.com/iqhive/iqkvs/dev/tools/cmd/render\t0.010s\n")
	for i := range 60 {
		fmt.Fprintf(&b, "ok  \tgithub.com/iqhive/iqkvs/p%02d\t0.006s\n", i)
	}

	causes, _ := whatFailed(b.String())
	got := strings.Join(causes, "\n")
	if kept := strings.Count(got, "kvtest_test.go:"); kept != maxBuildLines {
		t.Errorf("the report keeps %d of vet's %d lines, want %d:\n%s", kept, refused, maxBuildLines, got)
	}
	if left := fmt.Sprintf("... and %d more lines", refused-maxBuildLines); !strings.Contains(got, left) {
		t.Errorf("the report does not say %q:\n%s", left, got)
	}
	if !strings.Contains(got, "FAIL\tgithub.com/iqhive/iqkvs/kvtest [build failed]") {
		t.Errorf("the report lost the FAIL line after the bounded lines:\n%s", got)
	}
	for _, printed := range []string{"Rendered page", "a line the test printed", "# Coverage", "| Group | Floor |"} {
		if strings.Contains(got, printed) {
			t.Errorf("the report takes a test's own heading for a package's build output, and says %q:\n%s", printed, got)
		}
	}
}

// A block two test binaries both report counts once, and counts as covered if
// either covered it; a package the group does not match is not counted.
func TestCountingIsByBlockAndByGroup(t *testing.T) {
	profile := filepath.Join(t.TempDir(), "p.out")
	if err := os.WriteFile(profile, []byte(`mode: set
github.com/iqhive/iqkvs/memory/a.go:1.1,2.2 3 0
github.com/iqhive/iqkvs/memory/a.go:1.1,2.2 3 1
github.com/iqhive/iqkvs/memory/a.go:3.1,4.2 2 0
github.com/iqhive/iqkvs/codec/c.go:1.1,2.2 5 1
`), 0o600); err != nil {
		t.Fatal(err)
	}
	blocks := map[string]*block{}
	if err := merge(profile, blocks); err != nil {
		t.Fatal(err)
	}
	got := tally(blocks, func(p string) bool { return strings.HasSuffix(p, "/memory") })
	if len(got) != 1 || got[0].Path != "github.com/iqhive/iqkvs/memory" || got[0].Covered != 3 || got[0].Total != 5 {
		t.Fatalf("memory counted as %+v, want 3 of 5 and nothing else", got)
	}
}

// Every module's tests produce a profile of their own, and a block two modules
// both report is still one block: counting per profile charged the same
// statements once for every module that instruments them.
func TestABlockSeveralModulesReportCountsOnce(t *testing.T) {
	dir := t.TempDir()
	first, second := filepath.Join(dir, "a.out"), filepath.Join(dir, "b.out")
	if err := os.WriteFile(first, []byte("mode: set\ngithub.com/iqhive/iqkvs/kvtest/k.go:1.1,2.2 4 0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(second, []byte("mode: set\ngithub.com/iqhive/iqkvs/kvtest/k.go:1.1,2.2 4 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	blocks := map[string]*block{}
	for _, p := range []string{first, second} {
		if err := merge(p, blocks); err != nil {
			t.Fatal(err)
		}
	}
	got := tally(blocks, func(string) bool { return true })
	if len(got) != 1 || got[0].Covered != 4 || got[0].Total != 4 {
		t.Fatalf("kvtest counted as %+v, want 4 of 4: the second module ran what the first did not", got)
	}
}

// A nested module's packages are not the root module's, however their import
// paths begin, so the core and memory groups do not count them.
func TestTheCoreCountsTheRootModuleAlone(t *testing.T) {
	nested := []string{"middleware/otel", "driver/redis", "codec/cbor"}
	core := groups(nested, false, nil)[0]
	for path, want := range map[string]bool{
		root:                                  true,
		root + "/kvtest":                      true,
		root + "/internal/observe":            true,
		root + "/codec":                       true,
		root + "/codec/cbor":                  false,
		root + "/middleware/otel":             false,
		root + "/middleware/otel/internal/x":  false,
		root + "/memory":                      false,
		root + "/driver/file":                 false,
		root + "/dev/tools/cmd/coverage":      false,
		"github.com/iqhive/iqkvsother/kvtest": false,
	} {
		if got := core.Match(path); got != want {
			t.Errorf("the core counts %s: %v, want %v", path, got, want)
		}
	}
}

// The drivers group says whether the stack was up, because the same figure
// means something different either way.
func TestTheDriversNoteSaysWhetherTheStackWasUp(t *testing.T) {
	without, with := groups(nil, false, nil)[2].Note, groups(nil, true, nil)[2].Note
	if !strings.Contains(without, "without the container stack") {
		t.Errorf("without the stack the note is %q", without)
	}
	if !strings.Contains(with, "with the container stack up") {
		t.Errorf("with the stack the note is %q", with)
	}
}

func TestADriverWhoseAddressWasEmptyIsNotSaidToHaveRunAgainstItsBackend(t *testing.T) {
	t.Setenv("IQKVS_IT", "1")
	for _, b := range backends {
		t.Setenv(b.Var, "127.0.0.1:1")
	}
	t.Setenv("IQKVS_DYNAMODB_ADDR", "")
	t.Setenv("IQKVS_CONSUL_ADDR", "")
	t.Setenv("IQKVS_FIRESTORE_ADDR", "")

	integration, unreached := stack(os.Getenv)
	if !integration {
		t.Fatal("IQKVS_IT is set and the run is not taken to use the stack")
	}
	note := groups(nil, integration, unreached)[2].Note
	claimed, _, _ := strings.Cut(note, "ran against")
	for _, driver := range []string{"DynamoDB", "Consul", "Firestore"} {
		if strings.Contains(claimed, driver) {
			t.Errorf("with its address empty, the note says the %s driver ran against its backend: %q", driver, note)
		}
	}
	for _, want := range []string{
		"the Redis, memcached and etcd drivers' conformance suites ran against their backends;",
		"; IQKVS_DYNAMODB_ADDR was empty, so the DynamoDB driver module's own conformance suite, the driver report " +
			"and other tests against DynamoDB Local did not run;",
		"; IQKVS_CONSUL_ADDR was empty, so the Consul driver module's own conformance suite, the driver report " +
			"and other tests against an agent did not run;",
		"; IQKVS_FIRESTORE_ADDR was empty, so the Firestore driver module's own conformance suite, the driver report " +
			"and other tests against the Firestore emulator did not run",
	} {
		if !strings.Contains(note, want) {
			t.Errorf("the note does not say %q: %q", want, note)
		}
	}
	if strings.Contains(note, "what runs without one") {
		t.Errorf("with the stack up the note says the figure is what runs without a backend: %q", note)
	}

	t.Setenv("IQKVS_DYNAMODB_ADDR", "127.0.0.1:1")
	t.Setenv("IQKVS_FIRESTORE_ADDR", "127.0.0.1:1")
	_, unreached = stack(os.Getenv)
	note = groups(nil, true, unreached)[2].Note
	if !strings.HasSuffix(note, "; IQKVS_CONSUL_ADDR was empty, so the Consul driver module's own conformance "+
		"suite, the driver report and other tests against an agent did not run") ||
		!strings.Contains(note, "the Redis, memcached, etcd, DynamoDB and Firestore drivers' conformance suites ran") ||
		strings.Contains(note, "DynamoDB Local") {
		t.Errorf("with only Consul's address empty the note is %q", note)
	}
}

// With every address set the note names every driver as run against its
// backend, and without IQKVS_IT none is taken to be unreached, whatever the
// addresses.
func TestEveryAddressSetReachesEveryBackend(t *testing.T) {
	for _, b := range backends {
		t.Setenv(b.Var, "127.0.0.1:1")
	}
	t.Setenv("IQKVS_IT", "1")
	integration, unreached := stack(os.Getenv)
	if !integration || len(unreached) != 0 {
		t.Errorf("every address set reads as integration %v, unreached %v", integration, unreached)
	}
	note := groups(nil, integration, unreached)[2].Note
	if !strings.HasSuffix(note, ", so the Redis, memcached, etcd, DynamoDB, Consul and Firestore drivers' conformance suites ran against their backends") {
		t.Errorf("with every address set the note is %q", note)
	}
	t.Setenv("IQKVS_IT", "")
	t.Setenv("IQKVS_CONSUL_ADDR", "")
	if integration, unreached = stack(os.Getenv); integration || len(unreached) != 0 {
		t.Errorf("without IQKVS_IT the run reads as integration %v, unreached %v", integration, unreached)
	}
}

// An address that no conformance suite of the six reads still has driver
// module tests that skip without it, the two Redis driver modules'
// conformance suites against the cluster IQKVS_REDIS_CLUSTER names among
// them, so with it empty the note names it and what did not run, and still
// says the six suites ran; addresses that are for the same tests are named
// together.
func TestAnEmptyAddressOutsideTheSixSuitesIsNamedWithWhatItIsFor(t *testing.T) {
	t.Setenv("IQKVS_IT", "1")
	for _, b := range backends {
		t.Setenv(b.Var, "127.0.0.1:1")
	}
	t.Setenv("IQKVS_REDIS_CLUSTER", "")
	t.Setenv("IQKVS_IT_TOXIPROXY_ADDR", "")
	t.Setenv("IQKVS_IT_TOXIPROXY_PROXY_LISTEN", "")

	integration, unreached := stack(os.Getenv)
	note := groups(nil, integration, unreached)[2].Note
	for _, want := range []string{
		", so the Redis, memcached, etcd, DynamoDB, Consul and Firestore drivers' conformance suites ran against their backends;",
		"; IQKVS_REDIS_CLUSTER was empty, so the two Redis driver modules' own conformance suites and other tests " +
			"against the cluster it names did not run;",
		"; IQKVS_IT_TOXIPROXY_ADDR and IQKVS_IT_TOXIPROXY_PROXY_LISTEN were empty, so the memcached driver " +
			"module's own tests through a toxiproxy fault injector did not run",
	} {
		if !strings.Contains(note, want) {
			t.Errorf("the note does not say %q: %q", want, note)
		}
	}
	if n := strings.Count(note, "fault injector"); n != 1 {
		t.Errorf("the note names the fault injector's tests %d times rather than once: %q", n, note)
	}
}

// The placement comparison takes its second server from IQKVS_MEMCACHED_ADDR
// when that names two, so an empty IQKVS_MEMCACHED_ADDR_SECOND is named only
// when the comparison had no second server.
func TestTheSecondMemcachedIsNamedOnlyWhenTheComparisonHadNone(t *testing.T) {
	t.Setenv("IQKVS_IT", "1")
	for _, b := range backends {
		t.Setenv(b.Var, "127.0.0.1:1")
	}
	t.Setenv("IQKVS_MEMCACHED_ADDR_SECOND", "")
	const named = "IQKVS_MEMCACHED_ADDR_SECOND was empty, so the memcached driver module's own placement " +
		"comparison that takes its second server from it did not run"

	integration, unreached := stack(os.Getenv)
	if note := groups(nil, integration, unreached)[2].Note; !strings.Contains(note, named) {
		t.Errorf("with one memcached server and no second the note is %q", note)
	}
	t.Setenv("IQKVS_MEMCACHED_ADDR", "127.0.0.1:1,127.0.0.1:2")
	integration, unreached = stack(os.Getenv)
	if note := groups(nil, integration, unreached)[2].Note; strings.Contains(note, "IQKVS_MEMCACHED_ADDR_SECOND") {
		t.Errorf("with two memcached servers in IQKVS_MEMCACHED_ADDR the note is %q", note)
	}
}

// A run with the stack up and addresses empty says so in three places: on
// stderr before any test runs, a line for each variable describing the tests
// it keeps off a backend; in the data's unreached list; and in the drivers
// group's note. Two are empty here, one of the six conformance suites'
// addresses and one of the others, so that neither is dropped. With
// every address set it says so in none of them and the data has no unreached
// key, and without IQKVS_IT an empty address is not named. measure takes all
// three from plan, which is given the environment rather than reading the
// process's, so this reads what a run would.
func TestARunNamesAnEmptyAddressOnStderrInTheDataAndInTheNote(t *testing.T) {
	env := map[string]string{"IQKVS_IT": "1"}
	for _, b := range backends {
		env[b.Var] = "127.0.0.1:1"
	}
	env["IQKVS_DYNAMODB_ADDR"] = ""
	env["IQKVS_REDIS_CLUSTER"] = ""
	getenv := func(name string) string { return env[name] }
	data := func(res Result, gs []group) string {
		t.Helper()
		res.Groups = []GroupResult{{Name: gs[2].Name, Note: gs[2].Note}}
		b, err := json.MarshalIndent(res, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}

	var stderr strings.Builder
	res, gs := plan(getenv, &stderr, []string{"middleware/otel"})
	if !res.Integration {
		t.Error("IQKVS_IT is set and the data does not record the run as made with the stack up")
	}
	const said = "coverage: IQKVS_IT is set and IQKVS_DYNAMODB_ADDR is empty, so the DynamoDB driver module's " +
		"own conformance suite, the driver report and other tests against DynamoDB Local will not run\n" +
		"coverage: IQKVS_IT is set and IQKVS_REDIS_CLUSTER is empty, so the two Redis driver modules' own " +
		"conformance suites and other tests against the cluster it names will not run\n"
	if stderr.String() != said {
		t.Errorf("before the tests the run wrote %q, want %q", stderr.String(), said)
	}
	if !slices.Equal(res.Unreached, []string{"IQKVS_DYNAMODB_ADDR", "IQKVS_REDIS_CLUSTER"}) {
		t.Errorf("the data's unreached list is %q, want IQKVS_DYNAMODB_ADDR and IQKVS_REDIS_CLUSTER", res.Unreached)
	}
	if got := data(res, gs); !strings.Contains(got,
		"\"unreached\": [\n    \"IQKVS_DYNAMODB_ADDR\",\n    \"IQKVS_REDIS_CLUSTER\"\n  ]") {
		t.Errorf("the data does not list IQKVS_DYNAMODB_ADDR and IQKVS_REDIS_CLUSTER as unreached:\n%s", got)
	}
	note := gs[2].Note
	for _, want := range []string{
		"; IQKVS_DYNAMODB_ADDR was empty, so the DynamoDB driver module's own conformance suite, the driver report " +
			"and other tests against DynamoDB Local did not run;",
		"; IQKVS_REDIS_CLUSTER was empty, so the two Redis driver modules' own conformance suites and other tests " +
			"against the cluster it names did not run",
	} {
		if !strings.Contains(note, want) {
			t.Errorf("the drivers note does not say %q: %q", want, note)
		}
	}
	if gs[0].Match(root + "/middleware/otel") {
		t.Error("the core counts a nested module the run was given")
	}

	env["IQKVS_DYNAMODB_ADDR"] = "127.0.0.1:1"
	env["IQKVS_REDIS_CLUSTER"] = "127.0.0.1:1"
	stderr.Reset()
	res, gs = plan(getenv, &stderr, nil)
	if stderr.Len() != 0 {
		t.Errorf("with every address set the run wrote %q before the tests", stderr.String())
	}
	if !res.Integration || res.Unreached != nil {
		t.Errorf("with every address set the data records integration %v and unreached %q", res.Integration, res.Unreached)
	}
	if got := data(res, gs); strings.Contains(got, "unreached") {
		t.Errorf("with every address set the data has an unreached key:\n%s", got)
	}
	if note := gs[2].Note; strings.Contains(note, "empty") {
		t.Errorf("with every address set the drivers note names an empty address: %q", note)
	}

	env["IQKVS_IT"] = ""
	env["IQKVS_CONSUL_ADDR"] = ""
	stderr.Reset()
	res, gs = plan(getenv, &stderr, nil)
	if stderr.Len() != 0 || res.Integration || res.Unreached != nil {
		t.Errorf("without IQKVS_IT the run wrote %q and records integration %v and unreached %q",
			stderr.String(), res.Integration, res.Unreached)
	}
	if note := gs[2].Note; !strings.Contains(note, "without the container stack") || strings.Contains(note, "empty") {
		t.Errorf("without IQKVS_IT the drivers note is %q", note)
	}
}

func TestAnEmptyAddressOfTheSixIsNamedWithEverythingItKeepsOffABackend(t *testing.T) {
	const fails = " fail without it"
	for _, tc := range []struct{ name, said string }{
		{"IQKVS_REDIS_SERVERS", "the run will fail: the two Redis driver modules' own conformance suites and other " +
			"tests against the servers it names" + fails},
		{"IQKVS_MEMCACHED_ADDR", "the run will fail: the memcached driver module's own conformance suite and other " +
			"tests against the servers it names" + fails},
		{"IQKVS_ETCD_ENDPOINTS", "the run will fail: the etcd driver module's own conformance suite and other tests " +
			"against the deployment it names" + fails},
		{"IQKVS_DYNAMODB_ADDR", "the DynamoDB driver module's own conformance suite, the driver report and other " +
			"tests against DynamoDB Local will not run"},
		{"IQKVS_CONSUL_ADDR", "the Consul driver module's own conformance suite, the driver report and other tests " +
			"against an agent will not run"},
		{"IQKVS_FIRESTORE_ADDR", "the Firestore driver module's own conformance suite, the driver report and other " +
			"tests against the Firestore emulator will not run"},
	} {
		env := map[string]string{"IQKVS_IT": "1"}
		for _, b := range backends {
			env[b.Var] = "127.0.0.1:1"
		}
		env[tc.name] = ""
		var stderr strings.Builder
		res, _ := plan(func(name string) string { return env[name] }, &stderr, nil)
		want := "coverage: IQKVS_IT is set and " + tc.name + " is empty, so " + tc.said + "\n"
		if stderr.String() != want {
			t.Errorf("with %s empty the run wrote %q, want %q", tc.name, stderr.String(), want)
		}
		if !slices.Equal(res.Unreached, []string{tc.name}) {
			t.Errorf("with %s empty the data's unreached list is %q", tc.name, res.Unreached)
		}
	}
	for _, b := range backends {
		if b.Tests == "" {
			t.Errorf("%s has no description of the tests it is for", b.Var)
		}
	}
}

// Every other address is named with the tests that take their backend from
// it. The same driver modules run tests against servers inside the test
// process that read none of these variables and still run with them empty,
// among them driver/redis's conformance suite in cluster mode and its probe
// of a server whose access control list refuses CONFIG, the memcached driver
// module's placement comparison across two servers and its fault
// classification, and the etcd driver module's tests against a three-member
// cluster. So a description names its backend as the one the variable names,
// or as a kind that none of those servers is, such as the etcd driver
// module's other pinned version. The second memcached is emptied with
// IQKVS_MEMCACHED_ADDR naming one server, since with two it is not named at
// all.
func TestAnEmptyAddressOutsideTheSixIsNamedWithTheTestsThatReadIt(t *testing.T) {
	for _, tc := range []struct{ name, said string }{
		{"IQKVS_REDIS_CLUSTER", "the two Redis driver modules' own conformance suites and other tests against " +
			"the cluster it names"},
		{"IQKVS_REDIS_ACL_ADDR", "the two Redis driver modules' own access control tests against the server it names"},
		{"IQKVS_MEMCACHED_ADDR_SECOND", "the memcached driver module's own placement comparison that takes its " +
			"second server from it"},
		{"IQKVS_ETCD_ENDPOINTS_ALT", "the etcd driver module's own conformance suite and other tests against its " +
			"other pinned version"},
		{"IQKVS_ETCD_CLUSTER", "the etcd driver module's own tests against the three-member cluster it names"},
		{"IQKVS_IT_TOXIPROXY_ADDR", "the memcached driver module's own tests through a toxiproxy fault injector"},
		{"IQKVS_IT_MEMCACHED_UPSTREAM", "the memcached driver module's own tests through a toxiproxy fault injector"},
		{"IQKVS_IT_TOXIPROXY_PROXY_ADDR", "the memcached driver module's own tests through a toxiproxy fault injector"},
		{"IQKVS_IT_TOXIPROXY_PROXY_LISTEN", "the memcached driver module's own tests through a toxiproxy fault injector"},
	} {
		env := map[string]string{"IQKVS_IT": "1"}
		for _, b := range backends {
			env[b.Var] = "127.0.0.1:1"
		}
		env[tc.name] = ""
		var stderr strings.Builder
		res, gs := plan(func(name string) string { return env[name] }, &stderr, nil)
		want := "coverage: IQKVS_IT is set and " + tc.name + " is empty, so " + tc.said + " will not run\n"
		if stderr.String() != want {
			t.Errorf("with %s empty the run wrote %q, want %q", tc.name, stderr.String(), want)
		}
		if !slices.Equal(res.Unreached, []string{tc.name}) {
			t.Errorf("with %s empty the data's unreached list is %q", tc.name, res.Unreached)
		}
		if note, said := gs[2].Note, "; "+tc.name+" was empty, so "+tc.said+" did not run"; !strings.HasSuffix(note, said) {
			t.Errorf("with %s empty the drivers note is %q, want it to end %q", tc.name, note, said)
		}
	}
}

// The tool reads every address make coverage-integration exports, so an
// address added to the makefile's shared list and not here is a failure
// rather than tests that skipped without the page saying so.
// dev/integration's makefile test requires the list to export every address
// the makefile defaults, and holds the backends' defaults to the ports the
// stack publishes.
func TestTheToolReadsEveryAddressTheStackRunExports(t *testing.T) {
	content, err := os.ReadFile("../../../../Makefile")
	if err != nil {
		t.Fatalf("reading the makefile: %v", err)
	}
	var shared string
	for line := range strings.SplitSeq(strings.ReplaceAll(string(content), "\\\n", " "), "\n") {
		if rest, ok := strings.CutPrefix(line, "it_exports ="); ok {
			shared = rest
		}
	}
	exported := map[string]bool{}
	for _, m := range regexp.MustCompile(`export ([A-Z0-9_]+)=`).FindAllStringSubmatch(shared, -1) {
		exported[m[1]] = true
	}
	if len(exported) == 0 {
		t.Fatal("the makefile's it_exports list exports nothing, so this comparison would pass on nothing")
	}
	read := map[string]bool{}
	for _, b := range backends {
		read[b.Var] = true
	}
	for name := range exported {
		if !read[name] {
			t.Errorf("make coverage-integration exports %s and the tool does not read it, so an empty %s is not named", name, name)
		}
	}
	for name := range read {
		if !exported[name] {
			t.Errorf("the tool reads %s and make coverage-integration does not export it", name)
		}
	}
}

// A group under its floor is said to be, with the packages under it, and one
// above it is not given a list.
func TestAGroupUnderItsFloorNamesItsPackages(t *testing.T) {
	out := render(Result{Date: "d", Commit: "c", Go: "go", Groups: []GroupResult{
		{Name: "core", Floor: 90, Note: "n", Covered: 95, Total: 100},
		{Name: "drivers", Floor: 80, Note: "n", Covered: 50, Total: 100, Packages: []PackageResult{
			{Path: "x/low", Covered: 10, Total: 50}, {Path: "x/high", Covered: 40, Total: 50},
		}},
	}})
	if !strings.Contains(out, "| drivers | 80 % `[target]` | 50.0 % `[measured]` | 50 of 100 | **under its floor** |") {
		t.Errorf("the drivers row does not say it is under its floor:\n%s", out)
	}
	if !strings.Contains(out, "`x/low`") || strings.Contains(out, "`x/high`") {
		t.Errorf("the list under the floor is wrong:\n%s", out)
	}
	if strings.Count(out, "| Package |") != 1 {
		t.Errorf("a group above its floor was given a list:\n%s", out)
	}
}

func TestSpliceReplacesOnlyTheRegion(t *testing.T) {
	page := "a\n" + begin + "\nold\n" + end + "\nb\n"
	got, err := splice(page, "new\n")
	if err != nil {
		t.Fatal(err)
	}
	if got != "a\n"+begin+"\nnew\n"+end+"\nb\n" {
		t.Errorf("splice gave %q", got)
	}
	if _, err := splice("no region", "x"); err == nil {
		t.Error("a page with no region was accepted")
	}
}

// Before the first run there is no data, and the page says so rather than
// failing the check that holds it to the data.
func TestNoDataIsSaidToBeNoData(t *testing.T) {
	got, _, err := renderData(filepath.Join(t.TempDir(), "latest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if got != notMeasured {
		t.Errorf("with no data the region is %q", got)
	}
}

// The union written as one profile says of each block what the figures say:
// covered once any module covered it, and once however many reported it.
func TestTheUnionProfileIsWhatWasCounted(t *testing.T) {
	blocks := map[string]*block{
		"github.com/iqhive/iqkvs/kvtest/k.go:3.1,4.2": {stmts: 2, covered: false},
		"github.com/iqhive/iqkvs/kvtest/k.go:1.1,2.2": {stmts: 4, covered: true},
	}
	out := filepath.Join(t.TempDir(), "merged.out")
	if err := writeProfile(out, blocks); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	want := "mode: set\n" +
		"github.com/iqhive/iqkvs/kvtest/k.go:1.1,2.2 4 1\n" +
		"github.com/iqhive/iqkvs/kvtest/k.go:3.1,4.2 2 0\n"
	if string(got) != want {
		t.Errorf("the union profile is\n%s\nwant\n%s", got, want)
	}
	again := map[string]*block{}
	if err := merge(out, again); err != nil {
		t.Fatal(err)
	}
	if p := tally(again, func(string) bool { return true }); len(p) != 1 || p[0].Covered != 4 || p[0].Total != 6 {
		t.Errorf("reading the union back counts %+v, want 4 of 6", p)
	}
}

// A page rendered from data measured against other floors judges each group
// by a floor the design no longer sets, so the tool refuses such data
// until the groups are measured again, and accepts data measured against its
// own floors.
func TestDataMeasuredAgainstOtherFloorsIsRefused(t *testing.T) {
	current := groups(nil, false, nil)
	fresh := make([]GroupResult, 0, len(current))
	for _, g := range current {
		fresh = append(fresh, GroupResult{Name: g.Name, Floor: g.Floor, Covered: 1, Total: 1})
	}
	if err := sameFloors(fresh); err != nil {
		t.Fatalf("data measured against this tool's floors was refused: %v", err)
	}
	for i := range fresh {
		stale := slices.Clone(fresh)
		stale[i].Floor--
		err := sameFloors(stale)
		if err == nil {
			t.Errorf("data that measured %s against %.0f %%, not %.0f %%, was accepted", stale[i].Name, stale[i].Floor, fresh[i].Floor)
			continue
		}
		if !strings.Contains(err.Error(), stale[i].Name) || !strings.Contains(err.Error(), "measure again") {
			t.Errorf("the refusal does not name %s and say to measure again: %v", stale[i].Name, err)
		}
	}
	floors := map[string]float64{}
	for _, g := range current {
		floors[g.Name] = g.Floor
	}
	if want := map[string]float64{"core": 90, "memory": 95, "drivers": 85}; !maps.Equal(floors, want) {
		t.Errorf("the floors are %v, and section 3 sets %v", floors, want)
	}
}
