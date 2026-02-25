package tiered_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/tiered"
)

// A capability a store publishes at Unknown is weaker than the EmulatedWeak
// this wrapper weakens what it spreads to, so it keeps its level. Weakening it
// anyway is a raise, which the rebuild refuses with a panic, so building the
// wrapper over a Redis or etcd store panicked.
func TestAnUnknownLevelKeepsItsLevel(t *testing.T) {
	const unknown = iqkvs.CapBytes | iqkvs.CapScan | iqkvs.CapWatch | iqkvs.CapClear | iqkvs.CapFlush
	member := func() unknownLevels {
		return unknownLevels{Fake: kvtest.NewFake(kvtest.FakeOptions{}), unknown: unknown}
	}
	s := tiered.Wrap(member(), member())
	t.Cleanup(func() { _ = iqkvs.Close(s) })
	d := s.Descriptor()
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if unknown&bit != 0 && d.Capabilities.Has(bit) {
			if got := d.SupportFor(bit); got != iqkvs.Unknown {
				t.Errorf("%v is published at %v over members that publish it at unknown", bit, got)
			}
		}
	}
}
