package memory

import (
	"strings"
	"testing"
)

// The table constructor stops the process rather than building something
// other than what it was asked for: the evicting table asked for with nothing
// to tell about its evictions would evict in silence, the default kind has to
// have been resolved to a role's own table before it gets here, and a kind with
// no case is a candidate somebody did not finish wiring. Each refusal names
// what is wrong, because the stack alone does not say which of them it was.
func TestNewTableRefusesWhatItCannotBuild(t *testing.T) {
	cfg := Config{}.defaults()
	for _, c := range []struct {
		name  string
		kind  EngineKind
		names string
	}{
		{"the evicting table with no eviction callback", EngineBounded, "eviction callback"},
		{"the unresolved default", EngineDefault, "default engine was not resolved"},
		{"a kind nothing wires", EngineKind(250), "engine(250)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatalf("newTable built a table for %s", c.name)
				}
				if msg, _ := r.(string); !strings.Contains(msg, c.names) {
					t.Errorf("newTable's refusal of %s does not say %q: %v", c.name, c.names, r)
				}
			}()
			newTable(c.kind, cfg, nil)
		})
	}
}
