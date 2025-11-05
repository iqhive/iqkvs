package memcached

import (
	"bufio"
	"bytes"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// The lists a conformance run is held to, beside this file.
const (
	// skipListPath is the list of conformance cases this driver is allowed to
	// skip.
	skipListPath = "testdata/conformance-skips.txt"
	// familyListPath is the list of capability families each variant's run is
	// expected to contain.
	familyListPath = "testdata/conformance-families.txt"
	// containerSkipListPath is the same list for the run against a memcached,
	// which is a different list for a reason a comment in the file states: a
	// server has no clock a test can move.
	containerSkipListPath = "testdata/conformance-skips-container.txt"
)

// TestTheConformanceRunIsTheOneCheckedIn decides that a conformance run of this
// driver contains what the lists beside it say and nothing else.
//
// The conformance suite is silent about both of the ways it can shrink, which is
// why there are two lists. It gates each capability family on what the store
// advertises, so a capability that quietly stopped being advertised takes its
// whole family out of the run with no line printed anywhere: the run passes with
// fewer cases in it and the report says nothing. Inside a family that does run,
// a case the store cannot be driven through skips, and a skip is printed but is
// nobody's failure. The families list decides the first and the skip list the
// second.
//
// The plan puts this in this driver's green condition rather than in another's
// because the expiry here is the server's own and is rounded to a second, so
// section 7's rounding rule is decided by cases that are exactly the ones a
// store with an awkward clock skips.
//
// What neither list decides is a case added inside a family that goes on
// running: the counts are deliberately not compared, because kvtest is shared
// and a case added there would fail this driver for a change it did not make.
// A case added and then skipped everywhere is caught, because it appears in the
// skips.
//
// Both are read from a run of the suite rather than from the suite's source,
// because the only thing that knows what a store ran is the run. Go's testing
// package hands a parent no list of what its children did, so the run is a child
// of this binary and both lists are read from its output. That costs one more
// run of a suite that takes a fraction of a second in process.
func TestTheConformanceRunIsTheOneCheckedIn(t *testing.T) {
	// The command is this test binary, named by the runtime, and the arguments
	// are constants: there is no input anywhere in it.
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestConformance$", "-test.v")
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("the conformance run this reads failed, so what it contains says nothing: %v\n%s", err, output)
	}

	run := parseConformanceRun(t, "TestConformance", output)
	if len(run.protocols) != len(testProtocols()) {
		t.Fatalf("the run produced results for %d protocols and this driver has %d, so the output was not read as intended",
			len(run.protocols), len(testProtocols()))
	}

	t.Run("SkippedCases", func(t *testing.T) {
		allowed := readCheckedInList(t, skipListPath)
		for _, protocol := range run.protocols {
			cases := run.skipped[protocol]
			slices.Sort(cases)
			// Printed whether or not they differ, because the plan asks the run
			// to print what it skipped and a reader of a passing run is
			// entitled to see that the answer was none.
			t.Logf("the %s protocol skipped %d cases: %v", protocol, len(cases), cases)

			for _, name := range cases {
				if !slices.Contains(allowed, name) {
					t.Errorf("the %s protocol skipped %q, which %s does not list; a case nobody decided is a case nobody may assume",
						protocol, name, skipListPath)
				}
			}
			for _, name := range allowed {
				if !slices.Contains(cases, name) {
					t.Errorf("%s lists %q and the %s protocol ran it; a list that names cases nobody skips stops being a list anybody maintains",
						skipListPath, name, protocol)
				}
			}
		}
	})

	t.Run("CapabilityFamilies", func(t *testing.T) {
		// The list is per protocol rather than shared, because the four
		// descriptors differ by design: only the meta protocol can ask whether
		// a key exists without fetching it, and only two of the four carry a
		// compare-and-swap token both ways. A family moving between the columns
		// is a capability moving, which is the change this exists to catch.
		expected := readCheckedInList(t, familyListPath)
		for _, protocol := range run.protocols {
			families := run.families[protocol]
			slices.Sort(families)
			t.Logf("the %s protocol ran %d capability families: %v", protocol, len(families), families)

			for _, name := range families {
				line := string(protocol) + " " + name
				if !slices.Contains(expected, line) {
					t.Errorf("the %s protocol ran the %s family and %s does not list it; a family that appeared is a capability this variant did not advertise before",
						protocol, name, familyListPath)
				}
			}
			for _, line := range expected {
				want, name, ok := strings.Cut(line, " ")
				if !ok {
					t.Fatalf("%s carries the line %q, which is not a protocol and a family", familyListPath, line)
				}
				if Protocol(want) != protocol {
					continue
				}
				if !slices.Contains(families, name) {
					t.Errorf("%s lists the %s family for the %s protocol and the run does not contain it; a capability that stops being advertised takes its whole family out of the suite without printing a line",
						familyListPath, name, protocol)
				}
			}
		}
	})
}

// readCheckedInList reads one of the lists beside this file.
func readCheckedInList(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	var out []string
	for line := range strings.Lines(string(data)) {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		out = append(out, line)
	}
	return out
}

// conformanceRun is what one verbose run of the suite contained.
type conformanceRun struct {
	// skipped is the cases each protocol's run skipped, by protocol.
	skipped map[Protocol][]string
	// families is the capability families each protocol's run contained.
	families map[Protocol][]string
	// protocols is the protocols the run reached, in the order they appeared.
	protocols []Protocol
}

// parseConformanceRun reads a verbose run's output for what each protocol ran
// and what it skipped.
//
// The protocol is stripped from each case name, because the plan's condition is
// that the four runs report the same skip list: a case that skips on one variant
// and not on another is a difference the four columns of MAPPING.md have to
// explain, and this is where it shows up. The families keep their protocol,
// because there the four are expected to differ.
func parseConformanceRun(t *testing.T, parent string, output []byte) conformanceRun {
	t.Helper()
	const prefix = "--- SKIP: "
	const run = "=== RUN   "

	out := conformanceRun{skipped: map[Protocol][]string{}, families: map[Protocol][]string{}}
	seen := func(p Protocol) {
		if _, ok := out.skipped[p]; !ok {
			out.skipped[p] = nil
			out.protocols = append(out.protocols, p)
		}
	}

	scanner := bufio.NewScanner(bytes.NewReader(output))
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		switch {
		case strings.HasPrefix(line, run):
			// Every protocol's own subtest, which is how the run is known to
			// have reached all four rather than to have skipped one whole.
			name := strings.TrimSpace(strings.TrimPrefix(line, run))
			protocol, rest, ok := splitCaseName(parent, name)
			if !ok || protocol == "" {
				continue
			}
			seen(protocol)
			if family, ok := familyOf(rest); ok && !slices.Contains(out.families[protocol], family) {
				out.families[protocol] = append(out.families[protocol], family)
			}
		case strings.HasPrefix(line, prefix):
			name, _, _ := strings.Cut(strings.TrimPrefix(line, prefix), " ")
			protocol, rest, ok := splitCaseName(parent, name)
			if !ok || rest == "" {
				t.Fatalf("a skipped case is named %q, which this check cannot attribute to a protocol", name)
			}
			seen(protocol)
			out.skipped[protocol] = append(out.skipped[protocol], rest)
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("reading the run's output: %v", err)
	}
	return out
}

// splitCaseName separates a subtest's protocol from the rest of its name.
//
// The parent is a parameter because two runs are read this way: the one against
// the in-process server and the one against the container, which are two
// different tests and two different lists.
func splitCaseName(parent, name string) (protocol Protocol, rest string, ok bool) {
	parent += "/"
	if !strings.HasPrefix(name, parent) {
		return "", "", false
	}
	head, tail, _ := strings.Cut(strings.TrimPrefix(name, parent), "/")
	return Protocol(head), tail, true
}

// familyOf returns the capability family a case belongs to.
//
// The suite names a case era, family and then the case itself, and the family is
// the part the suite gates on a capability: it runs the family or it does not,
// and there is no line in the output for one it did not run. So the family is
// the second part of what is left once the protocol is removed, and a name with
// no second part is the era's own subtest rather than a family.
func familyOf(name string) (string, bool) {
	era, rest, ok := strings.Cut(name, "/")
	if !ok || era == "" {
		return "", false
	}
	family, _, _ := strings.Cut(rest, "/")
	if family == "" {
		return "", false
	}
	return era + "/" + family, true
}

// TestIntegrationTheContainerRunIsTheOneCheckedIn is the same check for the run
// against a memcached, which skips a different set for a reason no list can be
// guessed from.
//
// The list beside the in-process run is empty, because that server's clock is
// the test's to move and every expiry case can be driven. A real server has one
// clock and it is its own, so a case that waits out an expiry longer than
// Contract.MaxTTLWait skips instead. Which cases those are is a property of the
// suite's own waits and of the contract, and the number was predicted here
// before a container existed; this is what holds the prediction to the run
// rather than to the prose that records it.
//
// It is the same machinery as the check above, and it reads a child of this
// binary for the same reason: the only thing that knows what a run contained is
// the run. The child inherits this process's environment, which is what makes
// its integration table run rather than skip.
func TestIntegrationTheContainerRunIsTheOneCheckedIn(t *testing.T) {
	// The skip lives here rather than below, so that the child is never started
	// when there is no server for it to reach.
	_ = integrationAddresses(t)

	// The command is this test binary, named by the runtime, and the arguments
	// are constants: there is no input anywhere in it.
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestIntegrationConformance$", "-test.v")
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("the container run this reads failed, so what it contains says nothing: %v\n%s", err, output)
	}

	run := parseConformanceRun(t, "TestIntegrationConformance", output)
	if len(run.protocols) != len(testProtocols()) {
		t.Fatalf("the run produced results for %d protocols and this driver has %d, so the output was not read as intended",
			len(run.protocols), len(testProtocols()))
	}

	allowed := readCheckedInList(t, containerSkipListPath)
	for _, protocol := range run.protocols {
		cases := run.skipped[protocol]
		slices.Sort(cases)
		t.Logf("against the container the %s protocol skipped %d cases: %v", protocol, len(cases), cases)

		for _, name := range cases {
			if !slices.Contains(allowed, name) {
				t.Errorf("against the container the %s protocol skipped %q, which %s does not list; a case nobody decided is a case nobody may assume",
					protocol, name, containerSkipListPath)
			}
		}
		for _, name := range allowed {
			if !slices.Contains(cases, name) {
				t.Errorf("%s lists %q and the %s protocol ran it against the container; a list that names cases nobody skips stops being a list anybody maintains",
					containerSkipListPath, name, protocol)
			}
		}
	}
}
