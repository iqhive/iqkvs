package kvtest

import (
	"testing"

	"github.com/iqhive/iqkvs"
)

// The rules are run over the fake as well, which is the only store in the
// repository that can be made to lack a capability on purpose: a rule that says
// a transformation costs counters decides nothing over a store that has none,
// and this is what proves the skip rather than the pass.
func TestTypedCapabilityRulesOverTheFake(t *testing.T) {
	t.Run("Everything", func(t *testing.T) {
		TypedCapabilityRules(t, func(tb testing.TB) iqkvs.Store {
			return NewFake(FakeOptions{})
		})
	})
}
