package namespace_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// unknownLevels is a fake whose descriptor publishes the capabilities it
// names at Unknown, as the Redis and etcd drivers publish Bytes: present, and
// promising nothing about how well.
type unknownLevels struct {
	*kvtest.Fake
	unknown iqkvs.Capability
}

func (u unknownLevels) Descriptor() iqkvs.Descriptor {
	d := u.Fake.Descriptor().Clone()
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if u.unknown&bit != 0 && d.Capabilities.Has(bit) {
			d.Support[bit] = iqkvs.Unknown
		}
	}
	return d
}

// A capability a store publishes at Unknown is weaker than the EmulatedWeak
// this wrapper weakens what it spreads to, so it keeps its level. Weakening it
// anyway is a raise, which the rebuild refuses with a panic, so building the
// wrapper over a Redis or etcd store panicked.
func TestAnUnknownLevelKeepsItsLevel(t *testing.T) {
	const unknown = iqkvs.CapBytes | iqkvs.CapScan | iqkvs.CapWatch | iqkvs.CapClear | iqkvs.CapFlush
	member := func() unknownLevels {
		// Without a prefix delete the namespace composes its Clear from an
		// enumeration and a batch delete, and weakens the inner store's Clear.
		return unknownLevels{Fake: kvtest.NewFake(kvtest.FakeOptions{Withhold: iqkvs.CapPrefixDelete}), unknown: unknown}
	}
	s := namespace.Prefix(member(), "p:")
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
