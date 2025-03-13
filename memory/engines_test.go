package memory_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// configFor returns a configuration a given kind can actually be built from.
//
// Only a table that discards entries needs more than the defaults, and it needs
// it because a store that discards must be told what to discard and when. Which
// kind that is comes from [memory.Config.Validate] rather than from a name
// written here, so a second evicting candidate is covered on the day it is
// registered. The bound is far larger than any conformance run, so nothing is
// evicted or rejected and what is exercised is the table rather than the policy.
func configFor(kind memory.EngineKind, clock *kvtest.Clock) memory.Config {
	cfg := memory.Config{
		Engine: kind,
		Clock:  clockAdapter{clock},
		// An exact clock, so that an expiry set at the test's instant is
		// honoured at exactly that instant rather than at the next tick.
		Expiration: memory.ExpirationConfig{ClockResolution: -1},
	}
	if cfg.Validate(memory.EngineStriped) != nil {
		cfg.MaxEntries = 1 << 20
		cfg.Eviction = memory.EvictionPolicies()[0]
	}
	return cfg
}

// A kind that is registered but broken should fail here, where the failure
// names the kind and the expectation it broke, rather than in a benchmark that
// reports a number for a table that does not keep the contract.
//
// Every kind is run in every role it can serve, because the front ends differ:
// a read-mostly store advertises a snapshot and a consistent scan, and the
// conformance suite tests what the descriptor claims.
func TestEveryEngineKindConforms(t *testing.T) {
	for _, kind := range memory.EngineKinds() {
		t.Run(kind.String(), func(t *testing.T) {
			ran := false
			if configFor(kind, kvtest.NewClock()).Validate(memory.EngineCOW) == nil {
				ran = true
				t.Run("read-mostly", func(t *testing.T) {
					clock := kvtest.NewClock()
					kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
						return memory.NewReadMostly(configFor(kind, clock))
					}, kvtest.WithClock(clock))
				})
			}
			if configFor(kind, kvtest.NewClock()).Validate(memory.EngineStriped) == nil {
				ran = true
				t.Run("balanced", func(t *testing.T) {
					clock := kvtest.NewClock()
					kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
						return memory.NewBalanced(configFor(kind, clock))
					}, kvtest.WithClock(clock))
				})
			}
			if !ran {
				t.Fatal("this kind is registered but can serve neither front end, so nothing can ever select it")
			}
		})
	}
}

// The snapshot rule is what decides which kinds may serve a read-mostly store,
// so it must be the tables' own answer and not a second opinion kept beside
// them. The store is built through the balanced front end, which every kind can
// serve, and its descriptor reports the table's traits.
func TestEngineSnapshotClaimsMatchTheTables(t *testing.T) {
	for _, kind := range memory.EngineKinds() {
		if kind == memory.EngineDefault {
			// The default names a different table in each role, so there is no
			// one table here to compare the rule against. Every table it can
			// resolve to is covered under its own kind.
			continue
		}
		t.Run(kind.String(), func(t *testing.T) {
			cfg := configFor(kind, kvtest.NewClock())
			s := memory.NewBalanced(cfg)
			t.Cleanup(func() { _ = s.Close() })

			hasSnapshot := s.Descriptor().Capabilities&iqkvs.CapSnapshot != 0
			allowed := cfg.Validate(memory.EngineCOW) == nil
			if hasSnapshot != allowed {
				t.Errorf("the table can snapshot: %t, but a read-mostly store accepts it: %t; "+
					"one of EngineKind.snapshots and the table's traits is wrong", hasSnapshot, allowed)
			}
		})
	}
}

// A configuration that cannot work is a programming error, and the house rule
// is that it fails at construction rather than at the first read. The message
// has to name both halves of the pair, because a caller who is told only that
// something is wrong has to guess which of the two to change.
func TestAnInvalidEngineAndRolePairPanics(t *testing.T) {
	for _, kind := range memory.EngineKinds() {
		if (memory.Config{Engine: kind}).Validate(memory.EngineCOW) == nil {
			continue
		}
		t.Run(kind.String(), func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatal("a read-mostly store was built from an engine that cannot serve one")
				}
				msg, ok := r.(string)
				if !ok {
					t.Fatalf("the panic value was %T, not the error text", r)
				}
				if !strings.Contains(msg, kind.String()) {
					t.Errorf("the panic does not name the engine: %s", msg)
				}
				if !strings.Contains(msg, "read-mostly") {
					t.Errorf("the panic does not name the role: %s", msg)
				}
			}()
			memory.NewReadMostly(memory.Config{Engine: kind})
		})
	}
}

// A kind with no name reaches a descriptor, a benchmark table and a log line as
// a number, so the list is what drives this rather than a written-out set of
// names that would be updated in the same commit that forgot the name.
func TestEveryEngineKindHasADistinctName(t *testing.T) {
	kinds := memory.EngineKinds()
	seen := make(map[string]memory.EngineKind, len(kinds))
	for _, kind := range kinds {
		name := kind.String()
		if name == "" || strings.HasPrefix(name, "engine(") {
			t.Errorf("kind %d has no name of its own, only %q", uint8(kind), name)
			continue
		}
		if other, dup := seen[name]; dup {
			t.Errorf("kinds %d and %d are both called %q", uint8(other), uint8(kind), name)
		}
		seen[name] = kind
	}

	// The kinds are consecutive from zero, so the first value past the end of
	// the list must be nameless. If it is not, a constant was added and left
	// out of EngineKinds, and every test driven from that list would silently
	// stop covering it.
	past := memory.EngineKind(len(kinds))
	if name := past.String(); !strings.HasPrefix(name, "engine(") {
		t.Errorf("kind %d is named %q but is not in EngineKinds", uint8(past), name)
	}
}

// The fields the rest of bounded mode and the managed writer are built against.
// Each of these is a configuration that cannot do what it appears to say, and
// the point of validating them is that the caller finds out now rather than
// wondering later why nothing was evicted or why writes were never queued.
func TestTheNewConfigFieldsRefuseWhatCannotWork(t *testing.T) {
	cases := map[string]memory.Config{
		"a policy that does not exist":                    {MaxEntries: 10, Eviction: "no-such-policy"},
		"a policy with nothing to bound":                  {Eviction: "lru"},
		"a bound with no writer to fill":                  {Writer: memory.WriterConfig{WhenFull: memory.QueueReject}},
		"a negative queue depth":                          {Writer: memory.WriterConfig{QueueDepth: -1}},
		"a full-queue behaviour that is neither":          {Writer: memory.WriterConfig{QueueDepth: 1, WhenFull: 9}},
		"an engine that discards with nothing to discard": {Engine: memory.EngineBounded},
	}
	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			switch err := cfg.Validate(memory.EngineStriped); {
			case err != nil:
				if !errors.Is(err, iqkvs.ErrInvalidArgument) {
					t.Errorf("the error was %v, which does not unwrap to ErrInvalidArgument", err)
				}
			default:
				t.Error("the configuration was accepted")
			}
		})
	}

	// And the defaults are the ones documented: unbounded, no eviction, no
	// writer. A store built from nothing at all must still work.
	if err := (memory.Config{}).Validate(memory.EngineStriped); err != nil {
		t.Errorf("the zero configuration was refused: %v", err)
	}
	if err := (memory.Config{}).Validate(memory.EngineCOW); err != nil {
		t.Errorf("the zero configuration was refused for a read-mostly store: %v", err)
	}
}
