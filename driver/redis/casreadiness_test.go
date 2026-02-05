package redis

import (
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/alicebob/miniredis/v2/server"

	"github.com/iqhive/iqkvs"
)

// casDenies answers this checkpoint's two diagnostics the way an access control
// list that does not grant them does.
//
// It is the third answer a probe can get, and the one this driver had folded
// into the second: a server that refuses to say is not a server nobody asked.
func casDenies(tb testing.TB, h *harness) {
	tb.Helper()
	h.server.Server().SetPreHook(func(peer *server.Peer, cmd string, _ ...string) bool {
		switch cmd {
		case "FUNCTION":
			peer.WriteError("NOPERM this user has no permissions to run the 'function|list' command")
			return true
		case "COMMAND":
			peer.WriteError("NOPERM this user has no permissions to run the 'command|docs' command")
			return true
		}
		return false
	})
	tb.Cleanup(func() { h.server.Server().SetPreHook(nil) })
}

// TestADeniedDiagnosticIsReportedAsOneRatherThanAsAnUnprobedStore is the
// difference between two facts this driver used to report as one.
//
// A store that did not probe is told to probe, which is advice that fixes it. A
// store whose probe was refused is already probing, so the same advice changes
// nothing: what an operator has to do is grant the command or choose another
// mode, and only an error that says which case it is can tell them so.
func TestADeniedDiagnosticIsReportedAsOneRatherThanAsAnUnprobedStore(t *testing.T) {
	for _, mode := range []struct {
		mode    CASMode
		command string
	}{
		{CASFunction, "FUNCTION LIST"},
		{CASNative, "COMMAND DOCS"},
	} {
		t.Run(mode.mode.String(), func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			casDenies(t, h)

			_, err := OpenCAS(t.Context(), h.config(), WithCAS(mode.mode))
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Fatalf("opening against a server that refused the diagnostic gave %v", err)
			}
			text := err.Error()
			if !strings.Contains(text, "refused it") {
				t.Errorf("the refusal does not say that the server refused the diagnostic: %v", text)
			}
			if !strings.Contains(text, mode.command) {
				t.Errorf("the refusal does not name the command an operator has to grant: %v", text)
			}
			if strings.Contains(text, "did not probe") || strings.Contains(text, "WithProbe") {
				t.Errorf("the refusal advises probing, which this store already did: %v", text)
			}
		})
	}
}

// TestAnUnprobedStoreIsStillToldToProbe is the other half of the same pair.
//
// The advice that does fix the unprobed case has to survive the new one, so the
// store that really did not ask still gets it.
func TestAnUnprobedStoreIsStillToldToProbe(t *testing.T) {
	for _, mode := range []CASMode{CASFunction, CASNative} {
		t.Run(mode.String(), func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			_, err := OpenCAS(t.Context(), h.config(), WithCAS(mode), WithProbe(false))
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Fatalf("opening without a probe gave %v", err)
			}
			if !strings.Contains(err.Error(), "WithProbe") {
				t.Errorf("the refusal does not name the option that would fix it: %v", err)
			}
		})
	}
}

// TestTheProbeReportNamesTheDeniedDiagnostic holds the report to the same fact
// the refusal states.
//
// The report is what an operator reads when a capability is missing, so a
// denial that reached the error and not the report would be half an answer.
func TestTheProbeReportNamesTheDeniedDiagnostic(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	casDenies(t, h)

	store := h.open(t, WithCAS(CASFunction))
	report := store.ProbeReport()
	if len(report.Denied) == 0 {
		t.Fatalf("the probe was refused and the report denies nothing: %+v", report)
	}
	named := false
	for _, denied := range report.Denied {
		if strings.Contains(denied, "FUNCTION LIST") {
			named = true
		}
	}
	if !named {
		t.Errorf("the report does not name the refused diagnostic: %v", report.Denied)
	}
}

// TestReprobingIsSafeFromTwoGoroutines is the race two operators can lose.
//
// Reprobe re-issues the same diagnostics on a live store, and the answers to
// this checkpoint's two are fields on the store. A second caller writing them
// while the first reads is a data race whatever the values turn out to be,
// which is why they are atomic and why this test exists rather than a comment
// saying they are written once.
func TestReprobingIsSafeFromTwoGoroutines(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	h.double(t)
	store := h.open(t, WithCAS(CASFunction))

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			report := store.Reprobe(t.Context())
			if !report.Ran || len(report.Answered) == 0 {
				t.Errorf("a re-probe against a server that answers reports %+v", report)
			}
		})
	}
	wg.Wait()

	if answer := store.casProbe.functionAnswer(); answer != casAnswerYes {
		t.Errorf("the library was loaded throughout and the store reports answer %d", answer)
	}
}

// TestAReprobeThatIsRefusedChangesTheAnswerRatherThanTheDescriptor is what a
// running store does when the server's rules change underneath it.
//
// The descriptor is constant for the store's lifetime, which section 4
// requires, so what a later refusal changes is the report and the answer behind
// it rather than what a caller has already read.
func TestAReprobeThatIsRefusedChangesTheAnswerRatherThanTheDescriptor(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	h.double(t)
	store := h.open(t, WithCAS(CASFunction))
	before := store.Descriptor()

	casDenies(t, h)
	report := store.Reprobe(t.Context())
	if len(report.Denied) == 0 {
		t.Errorf("the server started refusing the diagnostic and the report denies nothing: %+v", report)
	}
	if answer := store.casProbe.functionAnswer(); answer != casAnswerDenied {
		t.Errorf("the answer after a refused re-probe is %d, want the denied one", answer)
	}
	if got := store.Descriptor(); got.Capabilities != before.Capabilities || len(got.Notes) != len(before.Notes) {
		t.Error("a re-probe changed the descriptor, which a caller may rely on for the store's lifetime")
	}
}
