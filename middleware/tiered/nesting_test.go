package tiered_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/tiered"
)

// TestNestings runs the conformance suite over this wrapper under each of the
// four wrappers the driver report item 4 names.
//
// It is here rather than in kvtest because kvtest is a root package that
// imports namespace and emulate, and a reverse import would put this module in
// the root's module graph.
func TestNestings(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Nestings(t, kvtest.Subject{
		Name: "tiered",
		Factory: func(tb testing.TB) iqkvs.Store {
			return strict(clock)
		},
		Conformance: []kvtest.Option{kvtest.WithClock(clock)},
	})
}

// TestNestingsWritingBack asks the same of the experiment, because a policy no
// nesting ever ran is a policy whose descriptor nobody held to its methods.
func TestNestingsWritingBack(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Nestings(t, kvtest.Subject{
		Name: "tiered-write-back",
		Factory: func(tb testing.TB) iqkvs.Store {
			return strict(clock, tiered.WithWriteBack(8))
		},
		Conformance: []kvtest.Option{kvtest.WithClock(clock)},
	})
}
