package memcached

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// TestConformance runs the portable contract against every protocol.
//
// Every value of Config.Protocol, because the four are four descriptors and the
// suite tests exactly what a store advertises: a run over one of them decides
// nothing about the other three. It runs against the in-process server rather
// than a container, which decides everything about this driver that is not a
// real server's own behaviour, and what it cannot decide is in MAPPING.md.
func TestConformance(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			kvtest.Conformance(t, h.factory(), kvtest.WithClock(clock{server: h.server}))
		})
	}
}

// TestConformanceWithEncodedKeys runs the suite again over a store that accepts
// any bytes as a key.
//
// The key encoder changes what the suite asks: a store claiming binary keys is
// driven with keys memcached itself would refuse, which is the whole reason the
// encoder exists. It runs on the default protocol alone, because the encoding
// is above the seam and is the same code for all four.
func TestConformanceWithEncodedKeys(t *testing.T) {
	for _, encoding := range []KeyEncoding{KeyEncodingBase64URL, KeyEncodingSHA256} {
		t.Run(string(encoding), func(t *testing.T) {
			h := newHarness(t, ProtocolMeta)
			kvtest.Conformance(t, h.factory(WithKeyEncoding(encoding)),
				kvtest.WithClock(clock{server: h.server}))
		})
	}
}

// TestNestedConformance runs the suite under the wrappers, strictly.
//
// the driver report's fourth item runs the same four nestings and runs them with the
// option that permits a store to implement a method and not advertise it,
// because the toolkit's typed wrapper needs it over a store that claims no
// version. That option also switches off the check that the descriptor and the
// method set agree, which is worth keeping for the three nestings that do not
// need it. This is those three, without the option, on the protocol that claims
// the most.
func TestNestedConformance(t *testing.T) {
	h := newHarness(t, ProtocolMeta)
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
