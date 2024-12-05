package kvtest_test

import (
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/stringutil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// [TestTheSuiteFailsABrokenStore] requires the suite to fail each broken store
// with the message the check for its defect gives, anywhere in the output.
// That shows the check can fail. It does not show which case failed, and it
// does not show that the suite reports a defect where it happens rather than
// where it is later noticed: a case that dropped the error a write returned
// would still fail a store whose writes fail, one line later, because the
// value it wrote is not there, and "the value was not found" is not what the
// driver's author needs to read.
//
// So each case here names the cases of the suite that must fail over its
// store and what each must say, and the child's output is read case by case.
// Where a check reports an error the store returned, the case requires that
// error's own text, which is how the suite is held to reporting the cause.
//
// The child runs only the groups a case names, in one era, because that is
// what is under test and every other group over a broken store costs time and
// decides nothing.
func TestTheSuiteFailsEachDefectWhereItIsChecked(t *testing.T) {
	if os.Getenv(namedTeethEnv) != "" {
		t.Skip("running as the child")
	}
	for _, c := range namedTeethCases() {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			run := "^TestNamedTeethChild$/^" + namedTeethEra + "$/^(" + strings.Join(c.groups, "|") + ")$"
			requireFailures(t, namedTeethEnv, c.name, run, "the suite", "a store that "+c.defect,
				"TestNamedTeethChild/"+namedTeethEra+"/", c.fails)
		})
	}
}

// TestNamedTeethChild is the child: the suite over one of the stores below.
func TestNamedTeethChild(t *testing.T) {
	name := os.Getenv(namedTeethEnv)
	if name == "" {
		t.Skip("run by TestTheSuiteFailsEachDefectWhereItIsChecked")
	}
	cases := namedTeethCases()
	i := slices.IndexFunc(cases, func(c namedTeethCase) bool { return c.name == name })
	if i < 0 {
		t.Fatalf("no broken store is called %q", name)
	}
	c := cases[i]
	clock := kvtest.NewClock()
	opts := []kvtest.Option{kvtest.WithClock(clock)}
	if c.options != nil {
		opts = append(opts, c.options(clock)...)
	}
	kvtest.Conformance(t, func(testing.TB) iqkvs.Store {
		return c.build(kvtest.NewModel(clock))
	}, opts...)
}

const (
	namedTeethEnv = "IQKVS_KVTEST_NAMED_TEETH"
	// namedTeethEra is the one era a child runs. Every case here is about what
	// a check says rather than about the instant the clock starts at.
	namedTeethEra = "AfterTheEpoch"
)

// namedTeethCase is one broken store and the failures the suite must report
// over it.
type namedTeethCase struct {
	name   string
	defect string
	// groups are the suite's top-level groups the child runs, by name.
	groups []string
	build  func(*kvtest.Model) iqkvs.Store
	// options are any the run needs beyond the clock.
	options func(*kvtest.Clock) []kvtest.Option
	fails   []failure
}

// failure is a test that must fail, named below the prefix it is read under,
// or empty for the test the prefix names, and text its failure must contain.
type failure struct {
	test string
	says string
}

// requireFailures runs this binary as a child selecting run, with env naming
// the case, and requires every failure in fails to be reported under prefix,
// which ends in a slash. who is what the child runs, the suite or the report,
// and what is what it runs over, for the messages. It returns what each
// failed test said, by the test's full name.
func requireFailures(t *testing.T, env, name, run, who, what, prefix string, fails []failure) map[string]string {
	t.Helper()
	// Later than the selection teethChildArgs gives, so these are the ones the
	// flag package keeps. The child is never verbose, because the failures are
	// read from the summary a quiet run prints, where each failure's messages
	// sit indented under its name.
	args := append(teethChildArgs(os.Args[1:]), "-test.run="+run, "-test.v=false")
	cmd := exec.CommandContext(testutil.CleanupContext(t), os.Args[0], args...)
	cmd.Env = append(os.Environ(), env+"="+name)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("%s passed %s", who, what)
	}
	failed := failuresIn(string(out))
	for _, f := range fails {
		said, ok := failed[strings.TrimSuffix(prefix+f.test, "/")]
		switch {
		case !ok:
			t.Errorf("%s did not fail %s over %s:\n%s", who, f.test, what, tail(string(out), 40))
		case !strings.Contains(said, f.says):
			t.Errorf("%s failed %s over %s, but not with %q; it said:\n%s", who, f.test, what, f.says, said)
		}
	}
	return failed
}

// failuresIn reads a quiet test run's output into what each failed test said,
// by the test's full name.
//
// A quiet run prints each failed test as a "--- FAIL: name (time)" line, and
// under it, indented further, what the test itself logged, a multi-line
// message continuing further indented still. A failed subtest is another such
// line, which ends its parent's messages. A message the parent logs after a
// failed subtest is printed back at the parent's indent, after the subtest's
// messages; it is read as no test's, neither the subtest's nor the parent's.
func failuresIn(out string) map[string]string {
	said := map[string]string{}
	current, depth := "", 0
	for line := range stringutil.SplitSeq(out, "\n") {
		trimmed := strings.TrimLeft(line, " \t")
		indent := len(line) - len(trimmed)
		if rest, ok := strings.CutPrefix(trimmed, "--- FAIL: "); ok {
			current, _, _ = strings.Cut(rest, " ")
			depth = indent
			said[current] += ""
			continue
		}
		if current == "" || indent <= depth || strings.HasPrefix(trimmed, "--- ") {
			current = ""
			continue
		}
		said[current] += trimmed + "\n"
	}
	return said
}

// TestFailuresInReadsAQuietRun holds the reader above to the shape a quiet
// run prints, which the cases above cannot check for themselves: a reader
// that attributed nothing would fail them all, and one that attributed a
// subtest's message to its parent would pass a case whose named test said
// nothing. So would one that read a message its parent logged after the
// subtest failed as the subtest's, which is the shape DriverReport prints when it
// logs the report after its items have failed. After a failed direct subtest
// that message sits at the indent of the subtest's own "--- FAIL" line, so the
// run below has one there as well as one after a deeper subtest.
func TestFailuresInReadsAQuietRun(t *testing.T) {
	out := strings.Join([]string{
		"--- FAIL: TestX (0.01s)",
		"    x_test.go:10: the parent's own message",
		"    --- FAIL: TestX/Era (0.00s)",
		"        --- FAIL: TestX/Era/Group (0.00s)",
		"            --- FAIL: TestX/Era/Group/Case (0.00s)",
		"                case.go:12: the first line",
		"                    and its continuation",
		"                case.go:14: a second message",
		"            --- FAIL: TestX/Era/Group/Other (0.00s)",
		"                case.go:20: another",
		"    x_test.go:30: the parent's message after its subtests",
		"    --- FAIL: TestX/Direct (0.00s)",
		"        direct.go:5: a direct subtest's message",
		"    x_test.go:40: the parent's message after a direct subtest",
		"FAIL",
		"exit status 1",
	}, "\n")
	got := failuresIn(out)
	want := map[string]string{
		"TestX":                 "x_test.go:10: the parent's own message\n",
		"TestX/Era":             "",
		"TestX/Era/Group":       "",
		"TestX/Era/Group/Case":  "case.go:12: the first line\nand its continuation\ncase.go:14: a second message\n",
		"TestX/Era/Group/Other": "case.go:20: another\n",
		"TestX/Direct":          "direct.go:5: a direct subtest's message\n",
	}
	if len(got) != len(want) {
		t.Errorf("read %d failed tests, want %d: %q", len(got), len(want), got)
	}
	for name, w := range want {
		if g, ok := got[name]; !ok || g != w {
			t.Errorf("%s said %q (read: %v), want %q", name, g, ok, w)
		}
	}
}
