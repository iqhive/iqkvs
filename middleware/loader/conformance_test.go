package loader_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/loader"
	"github.com/iqhive/iqkvs/namespace"
)

// nothing is the load function the conformance runs use: a key this loader is
// asked for has no value.
//
// It is not a stub for the sake of the suite. A loader whose function reports a
// miss is the honest way to ask whether the wrapper keeps the store's contract
// when it is not filling anything, and a function that invented values would
// make every miss in the suite a hit and test a different store.
func nothing(context.Context, string) ([]byte, bool, error) { return nil, false, nil }

func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return loader.Wrap(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), nothing,
			loader.WithClock(clock))
	}, kvtest.WithClock(clock))
}

// TestConformanceNested is the stack a wrapper has to survive: each layer
// forwards what the one beneath offers, and no allowance is given for a
// capability declared and then refused.
func TestConformanceNested(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return loader.Wrap(
			namespace.Prefix(
				emulate.Wrap(
					kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), kvtest.FaultConfig{Seed: 1}),
				),
				"gate",
			),
			nothing,
			loader.WithClock(clock),
		)
	}, kvtest.WithClock(clock))
}

// TestTheDescriptorSaysWhatALoaderCosts holds the rebuild to the two things a
// loader can only say in a descriptor, because neither is a capability.
func TestTheDescriptorSaysWhatALoaderCosts(t *testing.T) {
	clock := kvtest.NewClock()
	inner := kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
	store := loader.Wrap(inner, nothing,
		loader.WithFresh(30*time.Second),
		loader.WithStale(10*time.Second),
		loader.WithNegativeCache(2*time.Second),
		loader.WithEarlyRefresh(1),
		loader.WithClock(clock))
	defer closeStore(t, store)

	under, over := inner.Descriptor(), store.Descriptor()

	// Nothing is added or taken away: a loader gives the store underneath no
	// operation it did not have.
	if under.Capabilities != over.Capabilities {
		t.Errorf("the capabilities changed from %v to %v", under.Capabilities, over.Capabilities)
	}

	// Consistency is weakened, because a stale read may observe a value older
	// than the last write whatever the store underneath promises.
	if under.Consistency <= iqkvs.Eventual {
		t.Fatalf("the store underneath is already %v, so this case cannot show the weakening", under.Consistency)
	}
	if over.Consistency > iqkvs.Eventual {
		t.Errorf("a loader over a %v store publishes %v", under.Consistency, over.Consistency)
	}

	notes := strings.Join(over.Notes, "\n")
	for _, want := range []string{
		"load function",  // that a read may call the caller's own code
		"30s",            // the freshness window
		"10s",            // the stale window
		"2s",             // the negative-cache window
		"without asking", // that a read may report no value without asking the store
	} {
		if !strings.Contains(notes, want) {
			t.Errorf("the notes do not mention %q:\n%s", want, notes)
		}
	}
}

// TestADefaultLoaderSaysOnlyWhatItDoes is the other side of the notes: a
// wrapper with no windows does not describe windows it has not got.
func TestADefaultLoaderSaysOnlyWhatItDoes(t *testing.T) {
	store := loader.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), nothing)
	defer closeStore(t, store)

	notes := strings.Join(store.Descriptor().Notes, "\n")
	if !strings.Contains(notes, "load function") {
		t.Errorf("the notes do not say a read may call the caller's code:\n%s", notes)
	}
	for _, unwanted := range []string{"remembered", "refreshed behind", "beta"} {
		if strings.Contains(notes, unwanted) {
			t.Errorf("the notes mention %q, which this wrapper was not configured to do:\n%s", unwanted, notes)
		}
	}
}

// TestWrapRefusesAConfigurationItCannotHonour holds the panics to construction,
// which is the moment they are useful.
func TestWrapRefusesAConfigurationItCannotHonour(t *testing.T) {
	full := kvtest.NewFake(kvtest.FakeOptions{})
	// A store with no expiry of its own, which is what makes a freshness window
	// unenforceable rather than merely unusual.
	noTTL := kvtest.NewFake(kvtest.FakeOptions{Withhold: iqkvs.CapTTL})

	for name, build := range map[string]func(){
		"no store":            func() { loader.Wrap(nil, nothing) },
		"no load function":    func() { loader.Wrap(full, nil) },
		"stale without fresh": func() { loader.Wrap(full, nothing, loader.WithStale(time.Second)) },
		"early without fresh": func() { loader.Wrap(full, nothing, loader.WithEarlyRefresh(1)) },
		"failures without window": func() {
			loader.Wrap(full, nothing, loader.WithFailureCache())
		},
		"negative window":   func() { loader.Wrap(full, nothing, loader.WithNegativeCache(-time.Second)) },
		"fresh without ttl": func() { loader.Wrap(noTTL, nothing, loader.WithFresh(time.Second)) },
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

// TestUnwrapReachesTheStoreUnderneath is what a caller uses to read past the
// loader deliberately.
func TestUnwrapReachesTheStoreUnderneath(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	store := loader.Wrap(inner, nothing)
	defer closeStore(t, store)

	if got := store.Unwrap(); got != iqkvs.Store(inner) {
		t.Errorf("Unwrap returned %T", got)
	}
}
