package kvtest

import (
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/internal/stringutil"
)

// The report's whole value is that it distinguishes an item nobody checked
// from an item that passed, so that is what is checked first.
func TestAnUncheckedItemIsNotAPass(t *testing.T) {
	report := Report{
		Driver: "example",
		Tier:   Tier1,
		Items: []Item{
			{Number: 1, Title: "checked and held", Status: ItemPassed, DecidedBy: []string{"Item01/Something"}},
			{Number: 2, Title: "nobody mechanised it", Status: ItemUnchecked, Undecided: []string{"a person judges it"}},
		},
	}

	rendered := report.String()
	for line := range stringutil.SplitSeq(rendered, "\n") {
		if strings.Contains(line, "nobody mechanised it") && strings.Contains(line, "pass") {
			t.Errorf("an unchecked item rendered as a pass: %q", line)
		}
	}
	if !strings.Contains(rendered, "unchecked") {
		t.Error("the rendering does not say that an item was unchecked")
	}
	if report.Failed() {
		t.Error("a report with an unchecked item reported a failure, which would make people mechanise checks badly to silence it")
	}

	passed, inPart, failed, unchecked := report.Counts()
	if passed != 1 || inPart != 0 || failed != 0 || unchecked != 1 {
		t.Errorf("the counts are %d passed, %d in part, %d failed, %d unchecked", passed, inPart, failed, unchecked)
	}
}

// The other half of the same rule: a mechanised item that failed must fail the
// report, which is the one line of the runner that fails a build.
func TestAFailedItemFailsTheReport(t *testing.T) {
	report := Report{Items: []Item{{Number: 4, Status: ItemFailed}}}
	if !report.Failed() {
		t.Error("a report with a failed item did not report a failure")
	}
	if !strings.Contains(report.String(), "FAIL") {
		t.Error("a failed item does not render as a failure")
	}
}
