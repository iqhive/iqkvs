package mirror_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/mirror"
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
		Name: "mirror",
		Factory: func(tb testing.TB) iqkvs.Store {
			return mirror.New(
				kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
				kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
			)
		},
		Conformance: []kvtest.Option{kvtest.WithClock(clock)},
	})
}
