package redis

import (
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// TestCASConformance is the fairness clause: one conformance run drives all
// five candidates, for the capabilities each of them claims.
//
// One run rather than five suites is the whole point. The capabilities differ
// between the candidates, and the suite already tests exactly what a store
// advertises, so a candidate that keeps no version runs the value comparison
// and not the version cases, and a candidate that keeps a version runs both and
// does not run the counter. A defect in the code above the seam fails every
// row, which is what makes a difference between two rows a difference between
// the strategies.
func TestCASConformance(t *testing.T) {
	for _, subject := range casSubjects() {
		t.Run(subject.name(), func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			subject.drive(t, h)
			if owed := subject.owed(); owed != "" {
				// The candidate runs, and what this run is not evidence about
				// is said here rather than being left for a reader of the
				// summary line to assume.
				t.Log("driven against a double: " + owed)
			}
			kvtest.Conformance(t, subject.factory(h), kvtest.WithClock(clock{server: h.server}))
		})
	}
}

// TestCASCapabilitiesAreWhatTheStrategyCanHonour holds each candidate's
// descriptor to the shape of the store it produced.
//
// It is the check the three rounds of review on this driver's first half asked
// for: a capability advertised that the store cannot honour is the defect, and
// the only way to be sure is to compare what the descriptor says with what the
// method set does, both ways round, for every candidate.
func TestCASCapabilitiesAreWhatTheStrategyCanHonour(t *testing.T) {
	for _, subject := range casSubjects() {
		t.Run(subject.name(), func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			subject.drive(t, h)
			store := subject.openCAS(t, h)

			if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
				t.Errorf("the descriptor and the method set disagree: %v", err)
			}
			desc := store.Descriptor()
			if !desc.Capabilities.Has(iqkvs.CapValueCAS) {
				t.Error("a compare-and-swap store does not advertise the value comparison")
			}
			if got := desc.Capabilities.Has(iqkvs.CapVersion); got != subject.versioning {
				t.Errorf("the version capability is %v and versioning is %v", got, subject.versioning)
			}
			if subject.versioning && desc.Capabilities.Has(iqkvs.CapCounter) {
				t.Error("a versioned store advertises the counter, which no version can be moved on by")
			}
			if !subject.versioning && !desc.Capabilities.Has(iqkvs.CapCounter) {
				t.Error("a store that keeps no version has dropped the counter, which nothing about it prevents")
			}
		})
	}
}

// TestNativeModeRefusesVersioning decides the first of the two things the
// design left open here.
//
// The native comparison exposes no version, so a store that offered one would
// be inventing it. The refusal is at construction and names the field, rather
// than being a method that fails later.
func TestNativeModeRefusesVersioning(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	_, err := OpenCAS(t.Context(), h.config(), WithCAS(CASNative), WithVersioning())
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("opening the native mode with versioning gave %v, want a refusal naming the combination", err)
	}
}

// TestOpenCASWithoutAStrategyRefuses holds the constructor to naming what is
// missing rather than choosing a default.
//
// No default is promoted here: criterion 34 is not settled, and a driver that chose
// one quietly would settle it for every caller who did not read this.
func TestOpenCASWithoutAStrategyRefuses(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	_, err := OpenCAS(t.Context(), h.config())
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("opening with no strategy gave %v, want a refusal naming WithCAS", err)
	}
}

// TestNestedCASConformance runs the suite over a versioned candidate under the
// wrappers.
//
// A store with a compare-and-swap is the first in this repository to reach the
// wrappers with a version, and a wrapper that dropped the capability, or kept
// the method and lost the descriptor bit, would be found here rather than by a
// caller. The three nestings are the ones that need no option: the typed
// wrapper's is in the driver report, where the reason it needs one is
// written down.
func TestNestedCASConformance(t *testing.T) {
	subject := casSubject{mode: CASEnvelope, versioning: true}
	h := newHarness(t, configAnswers, defaultSettings())
	clocked := kvtest.WithClock(clock{server: h.server})
	factory := subject.factory(h)

	t.Run("Prefix", func(t *testing.T) {
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return namespace.Prefix(factory(tb), "nested")
		}, clocked)
	})

	t.Run("Emulate", func(t *testing.T) {
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return emulate.Wrap(factory(tb))
		}, clocked)
	})

	t.Run("Faulty", func(t *testing.T) {
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return kvtest.NewFaulty(factory(tb), kvtest.FaultConfig{Seed: 1})
		}, clocked)
	})
}
