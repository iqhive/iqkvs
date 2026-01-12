package goredis

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// TestConformance runs the portable contract against this driver.
//
// It runs against an in-process Redis rather than a container, which decides
// everything about this driver that is not the server's own behaviour: the
// command mapping, the validation, the error classification, the enumeration
// and the descriptor's agreement with the method set. What it cannot decide is
// in the report beside it, and a run against the pinned containers is what
// settles those.
//
// The cross-driver suite in the development module runs this same table over
// both Redis drivers, so a case that passes here and fails there is a
// difference between the drivers rather than a defect in one of them.
func TestConformance(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	kvtest.Conformance(t, h.factory(), kvtest.WithClock(clock{server: h.server}))
}

// TestConformanceWithEmptyKey runs the suite again over a store that accepts
// the empty key, because the capability changes what the suite asks.
//
// The empty key is refused by default and claimed only when a caller says
// otherwise, so the store the suite runs over above never exercises it. This is
// the other configuration, and the descriptor it produces is a different
// descriptor rather than the same one with a flag.
func TestConformanceWithEmptyKey(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	kvtest.Conformance(t, h.factory(WithAllowEmptyKey()), kvtest.WithClock(clock{server: h.server}))
}

// TestNestedConformance runs the suite under the wrappers, strictly.
//
// the driver report's fourth item runs the same four nestings, and it runs them with
// the option that permits a store to implement a method and not advertise it,
// because the toolkit's typed wrapper needs it over a driver that claims no
// version. That option also switches off the check that the descriptor and the
// method set agree, which is worth keeping for the three nestings that do not
// need it. This is those three, without the option.
func TestNestedConformance(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	clocked := kvtest.WithClock(clock{server: h.server})

	t.Run("Prefix", func(t *testing.T) {
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return namespace.Prefix(h.factory()(tb), "nested")
		}, clocked)
	})

	t.Run("Emulate", func(t *testing.T) {
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return emulate.Wrap(h.factory()(tb))
		}, clocked)
	})

	t.Run("Faulty", func(t *testing.T) {
		// No faults are injected here: the question is whether the store keeps
		// the contract through a wrapper that could fail it.
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return kvtest.NewFaulty(h.factory()(tb), kvtest.FaultConfig{Seed: 1})
		}, clocked)
	})
}
