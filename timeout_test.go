package iqkvs_test

import (
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// A timeout wrapper has to be transparent. Its descriptor keeps every
// capability the store underneath has, because bounding an operation does not
// remove it, and the suite fails a store that advertises one with no method
// behind it. The first version of this wrapper forwarded ten of the thirty
// optional interfaces and advertised all thirty: adding a timeout silently took
// away compare-and-swap, conditional writes, sizes and the rest.
func TestConformanceThroughTimeout(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return iqkvs.WithTimeout(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), time.Minute)
	}, kvtest.WithClock(clock))
}
