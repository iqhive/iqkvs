package sqlite_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/sqlite"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestConformance runs the portable suite over a file store at the default
// configuration, on the suite's clock.
func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return open(tb, func(c *sqlite.Config) { c.Clock = clock })
	}, kvtest.WithClock(clock))
}

// TestTheMappingAgreesWithTheStore holds MAPPING.md to a running store.
func TestTheMappingAgreesWithTheStore(t *testing.T) {
	kvtest.CheckMapping(t, open(t, nil), "MAPPING.md")
}
