package sharded_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/sharded"
)

// TestNestings runs the conformance suite over this wrapper under each of the
// four wrappers the driver report item 4 names.
//
// It is here rather than in kvtest because kvtest is a root package that
// imports namespace and emulate, and a reverse import would put this module in
// the root's module graph. So each composite runs the nestings from its own
// tests, which is the same suite reached from the other side.
func TestNestings(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Nestings(t, kvtest.Subject{
		Name: "sharded",
		Factory: func(tb testing.TB) iqkvs.Store {
			return sharded.New(members(clock, 3))
		},
		Conformance: []kvtest.Option{kvtest.WithClock(clock)},
	})
}
