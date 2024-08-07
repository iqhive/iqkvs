package breaker_test

import (
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/breaker"
	"github.com/iqhive/iqkvs/namespace"
)

func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return breaker.Wrap(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}))
	}, kvtest.WithClock(clock))
}

func TestConformanceNested(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return breaker.Wrap(
			namespace.Prefix(
				emulate.Wrap(
					kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), kvtest.FaultConfig{Seed: 1}),
				),
				"gate",
			),
		)
	}, kvtest.WithClock(clock))
}

// TestItIsBuiltOverStoresWithDifferentCapabilities is the trap both wrappers in
// this checkpoint share, pointed at deliberately.
//
// RebuildDescriptor and validateDescriptor panic at construction: on a
// downgrade of a capability the inner store does not have, on a downgrade to
// unsupported where a drop was meant, on a strengthening, and on an advertised
// capability with no support level. Those panics fire in a caller's main, so a
// rebuild written against one inner store and constructed over another is a
// crash rather than a test failure. A wrapper is therefore built over stores
// that differ, not over one.
func TestItIsBuiltOverStoresWithDifferentCapabilities(t *testing.T) {
	for name, withhold := range map[string]iqkvs.Capability{
		"everything the fake has": 0,
		"no expiry":               iqkvs.CapTTL,
		"no versions":             iqkvs.CapVersion | iqkvs.CapValueCAS,
		"no enumeration":          iqkvs.CapScan | iqkvs.CapOrderedScan | iqkvs.CapConsistentScan,
		"no watching":             iqkvs.CapWatch | iqkvs.CapWatchValues | iqkvs.CapWatchPrev,
		"no batches":              iqkvs.CapBatch | iqkvs.CapAtomicBatch,
		"no whole-store answers":  iqkvs.CapLen | iqkvs.CapExactLen | iqkvs.CapBytes | iqkvs.CapExactBytes | iqkvs.CapClear,
		"almost nothing": iqkvs.CapTTL | iqkvs.CapScan | iqkvs.CapWatch | iqkvs.CapBatch |
			iqkvs.CapCounter | iqkvs.CapConditional | iqkvs.CapVersion,
	} {
		t.Run(name, func(t *testing.T) {
			inner := kvtest.NewFake(kvtest.FakeOptions{Withhold: withhold})
			store := breaker.Wrap(inner)
			defer func() {
				if err := store.Close(); err != nil {
					t.Error(err)
				}
			}()

			under, over := inner.Descriptor(), store.Descriptor()
			if under.Capabilities != over.Capabilities {
				t.Errorf("the capabilities changed from %v to %v", under.Capabilities, over.Capabilities)
			}

			// And the feature set agrees with the descriptor, which is the
			// other half of what 4.1a's gate holds every wrapper to.
			features := store.Features().Capabilities()
			if missing := over.Capabilities &^ features &^ notInAFeatureSet(); missing != 0 {
				t.Errorf("the descriptor advertises %v with no method behind it", missing)
			}
		})
	}
}

// notInAFeatureSet are the capabilities a feature set does not express, because
// they are properties of the store rather than interfaces on it.
func notInAFeatureSet() iqkvs.Capability {
	return iqkvs.CapPersistent | iqkvs.CapDistributed | iqkvs.CapEmptyKey | iqkvs.CapBinaryKey |
		iqkvs.CapExactLen | iqkvs.CapExactBytes | iqkvs.CapOrderedScan | iqkvs.CapConsistentScan |
		iqkvs.CapWatchValues | iqkvs.CapWatchPrev | iqkvs.CapSnapshot
}

// TestTheDescriptorGainsANoteAndNothingElse holds the reasoning the checkpoint
// recorded: an open breaker changes whether the store answers, not what the
// answer means when it comes.
func TestTheDescriptorGainsANoteAndNothingElse(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	store := breaker.Wrap(inner, breaker.Failures(7), breaker.Window(time.Minute), breaker.Cooldown(time.Hour))
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()

	under, over := inner.Descriptor(), store.Descriptor()
	if under.Consistency != over.Consistency {
		t.Errorf("consistency changed from %v to %v", under.Consistency, over.Consistency)
	}
	if under.Durability != over.Durability {
		t.Errorf("durability changed from %v to %v", under.Durability, over.Durability)
	}
	if under.Retention != over.Retention {
		t.Errorf("retention changed from %v to %v", under.Retention, over.Retention)
	}
	if under.Limits != over.Limits {
		t.Errorf("the limits changed from %+v to %+v", under.Limits, over.Limits)
	}
	if len(over.Notes) != len(under.Notes)+1 {
		t.Errorf("the descriptor gained %d notes", len(over.Notes)-len(under.Notes))
	}

	note := strings.Join(over.Notes, "\n")
	for _, want := range []string{
		"7 failures", "1m0s", "1h0m0s", "one call is let through",
		// A refused call is not reported as unavailable in these three cases.
		"unless the call was made with a nil context, after Close or with a context that has ended",
	} {
		if !strings.Contains(note, want) {
			t.Errorf("the note does not mention %q:\n%s", want, note)
		}
	}
}

// TestNoErrorNamesACredential is the credential rule pointed at this wrapper.
//
// A breaker's own refusal names an operation and a driver and nothing else, and
// the failures it passes through are the store's, redacted where that store
// redacts. Both are checked here against a password nothing should ever print.
func TestNoErrorNamesACredential(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	const password = "hunter2-and-then-some"
	const address = "redis://app:" + password + "@cache.internal:6379/0"

	fake := kvtest.NewClock()
	faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{Clock: fake}), kvtest.FaultConfig{
		DefaultErrorRate: 1,
		Classify: func(op iqkvs.Operation, _ bool) error {
			// A driver that did redact, which is the only kind this repository
			// ships: the address is in the error with the password removed.
			return &iqkvs.OpError{
				Operation: op, Driver: "redis",
				Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff,
				Err: iqkvs.ErrUnavailable,
			}
		},
	})
	store := breaker.Wrap(faulty, breaker.Failures(2))
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()

	// Every error this wrapper can produce: the store's own, and its refusal.
	for range 4 {
		_, _, err := store.Get(ctx, "k")
		kvtest.AssertNoSecret(t, err, password, address)
	}
	for _, err := range []error{
		func() error { _, _, e := store.Get(ctx, "k"); return e }(),
		store.Set(ctx, "k", []byte("v")),
		store.Delete(ctx, "k"),
		func() error { _, e := store.Len(ctx); return e }(),
		store.Ping(ctx),
	} {
		kvtest.AssertNoSecret(t, err, password, address)
	}
}

// TestWrapRefusesAConfigurationItCannotHonour holds the panics to construction.
func TestWrapRefusesAConfigurationItCannotHonour(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	for name, build := range map[string]func(){
		"no store":        func() { breaker.Wrap(nil) },
		"no failures":     func() { breaker.Wrap(inner, breaker.Failures(0-1)) },
		"negative window": func() { breaker.Wrap(inner, breaker.Window(-time.Second)) },
		"negative cooldown": func() {
			breaker.Wrap(inner, breaker.Cooldown(-time.Second))
		},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("it was accepted")
				}
			}()
			build()
		})
	}
}

// TestTheStatesHaveNames is what a metric label is made of.
func TestTheStatesHaveNames(t *testing.T) {
	for state, want := range map[breaker.State]string{
		breaker.Closed:   "closed",
		breaker.HalfOpen: "half-open",
		breaker.Open:     "open",
	} {
		if got := state.String(); got != want {
			t.Errorf("state %d is named %q", state, got)
		}
	}
	if got := breaker.State(9).String(); !strings.Contains(got, "9") {
		t.Errorf("an unknown state is named %q", got)
	}
}

// TestUnwrapReachesTheStoreUnderneath is what a caller uses to get past the
// breaker deliberately.
func TestUnwrapReachesTheStoreUnderneath(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	store := breaker.Wrap(inner)
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()
	if got := store.Unwrap(); got != iqkvs.Store(inner) {
		t.Errorf("Unwrap returned %T", got)
	}
}
