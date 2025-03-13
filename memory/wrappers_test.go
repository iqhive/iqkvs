package memory_test

import (
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/namespace"
)

// A wrapper is only trustworthy if the store it produces still satisfies the
// whole contract. These run the same suite through each wrapper, and through a
// stack of them, because the failure mode is a wrapper that works alone and
// loses something when combined.

func TestNamespacedConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return namespace.Prefix(newTestStore(clock), "tenant-a")
	}, kvtest.WithClock(clock))
}

func TestEmulatedConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return emulate.Wrap(newTestStore(clock))
	}, kvtest.WithClock(clock))
}

// A typed store of bytes is a store, and it is held to the suite over both
// engines without AllowDeclaredUnsupported. Its descriptor was forwarded from
// the engine while its methods had other shapes, so it advertised capabilities
// it had no method for, and only a second rebuild in the test toolkit kept the
// suite from saying so.
func TestTypedConformance(t *testing.T) {
	for _, engine := range []struct {
		name string
		open func(memory.Config) iqkvs.Store
	}{
		{"read-mostly", func(c memory.Config) iqkvs.Store { return memory.NewReadMostly(c) }},
		{"balanced", func(c memory.Config) iqkvs.Store { return memory.NewBalanced(c) }},
	} {
		t.Run(engine.name, func(t *testing.T) {
			clock := kvtest.NewClock()
			kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
				inner := engine.open(memory.Config{
					Clock:      clockAdapter{clock},
					Expiration: memory.ExpirationConfig{ClockResolution: -1},
				})
				return iqkvs.Typed(inner, codec.Bytes())
			}, kvtest.WithClock(clock))
		})
	}
}

// The stack that matters: a namespace over an emulating wrapper over a faulty
// wrapper over a store. Each is fine alone; the question is whether they
// compose.
func TestWrapperStackConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		inner := newTestStore(clock)
		faulty := kvtest.NewFaulty(inner, kvtest.FaultConfig{})
		return namespace.Prefix(emulate.Wrap(faulty), "stacked")
	}, kvtest.WithClock(clock))
}

func newTestStore(clock *kvtest.Clock) iqkvs.Store {
	return memory.NewReadMostly(memory.Config{
		Clock:      clockAdapter{clock},
		Expiration: memory.ExpirationConfig{ClockResolution: -1},
	})
}

// Two namespaces over one backend must not see each other, which is the whole
// point of the wrapper.
func TestNamespacesAreIsolated(t *testing.T) {
	inner := memory.NewBalanced(memory.Config{})
	t.Cleanup(func() { _ = inner.Close() })

	a := namespace.Prefix(inner, "a")
	b := namespace.Prefix(inner, "b")
	ctx := testutil.CleanupContext(t)

	if err := a.Set(ctx, "key", []byte("from a")); err != nil {
		t.Fatal(err)
	}
	if err := b.Set(ctx, "key", []byte("from b")); err != nil {
		t.Fatal(err)
	}

	value, found, err := a.Get(ctx, "key")
	if err != nil || !found || string(value) != "from a" {
		t.Errorf("namespace a read %q found=%v err=%v", value, found, err)
	}

	// Clearing one namespace must not touch the other. This is the failure
	// that is silent, immediate and total when a wrapper falls through to the
	// backend's own clear.
	if err := a.Clear(ctx); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := a.Get(ctx, "key"); found {
		t.Error("clearing namespace a left its own key behind")
	}
	if _, found, _ := b.Get(ctx, "key"); !found {
		t.Fatal("clearing namespace a emptied namespace b")
	}
}

// Prefixes that share a leading string must not overlap, which is what the
// separator is for.
func TestAdjacentNamespacesDoNotOverlap(t *testing.T) {
	inner := memory.NewBalanced(memory.Config{})
	t.Cleanup(func() { _ = inner.Close() })

	user := namespace.Prefix(inner, "user")
	users := namespace.Prefix(inner, "users")
	ctx := testutil.CleanupContext(t)

	if err := users.Set(ctx, "1", []byte("plural")); err != nil {
		t.Fatal(err)
	}
	// Without a separator, "user" + "s:1" and "users" + ":1" would collide.
	if _, found, _ := user.Get(ctx, "s:1"); found {
		t.Error("the prefix \"user\" reached into the namespace \"users\"")
	}

	var seen []string
	for key, err := range user.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatal(err)
		}
		seen = append(seen, key)
	}
	if len(seen) != 0 {
		t.Errorf("scanning namespace \"user\" returned %v", seen)
	}
}

// A namespace returns the caller's keys, not the backend's spelling of them.
func TestNamespaceStripsItsPrefixFromResults(t *testing.T) {
	inner := memory.NewBalanced(memory.Config{})
	t.Cleanup(func() { _ = inner.Close() })

	ns := namespace.Prefix(inner, "app")
	ctx := testutil.CleanupContext(t)
	for _, k := range []string{"one", "two"} {
		if err := ns.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}

	results, err := ns.GetMany(ctx, []string{"one", "two"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"one", "two"} {
		if results[i].Key != want {
			t.Errorf("batch result %d has key %q, want %q", i, results[i].Key, want)
		}
	}

	for key, err := range ns.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatal(err)
		}
		if key != "one" && key != "two" {
			t.Errorf("a scan returned %q, which is the backend's key rather than the caller's", key)
		}
	}
}

// Counting the whole backend is not counting a namespace. Where the backend
// cannot count a prefix, the capability goes rather than reporting somebody
// else's number.
func TestNamespaceCountsItselfOrNotAtAll(t *testing.T) {
	inner := memory.NewBalanced(memory.Config{})
	t.Cleanup(func() { _ = inner.Close() })
	ctx := testutil.CleanupContext(t)

	other := namespace.Prefix(inner, "other")
	for i := range 5 {
		if err := other.Set(ctx, string(rune('a'+i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}

	ns := namespace.Prefix(inner, "mine")
	for i := range 2 {
		if err := ns.Set(ctx, string(rune('a'+i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}

	n, err := ns.Len(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Errorf("the namespace reports %d entries; it holds 2 and the backend holds 7", n)
	}
}

// The emulating wrapper must record what it composed, so that a caller can see
// that a batch is not really a batch.
func TestEmulationIsRecordedInTheDescriptor(t *testing.T) {
	// A store with neither existence checks nor batches, so both are composed.
	inner := kvtest.NewFake(kvtest.FakeOptions{
		Withhold: iqkvs.CapExists | iqkvs.CapBatch,
	})
	t.Cleanup(func() { _ = inner.Close() })

	wrapped := emulate.Wrap(inner)
	d := iqkvs.Inspect(wrapped)

	for _, c := range []iqkvs.Capability{iqkvs.CapExists, iqkvs.CapBatch} {
		if !d.Capabilities.Has(c) {
			t.Errorf("%v was not added", c)
			continue
		}
		if level := d.SupportFor(c); level != iqkvs.EmulatedWeak {
			t.Errorf("%v is reported as %v; a composed operation is weakly emulated", c, level)
		}
	}

	// And a strict requirement rejects it, which is the point of recording it.
	err := iqkvs.Require(wrapped, iqkvs.Requirements{
		Capabilities: iqkvs.CapExists,
		MinSupport:   iqkvs.Native,
	})
	if err == nil {
		t.Error("a composed operation satisfied a demand for native support")
	}
}

// The short list of what is never composed, however the wrapper is configured.
func TestEmulationRefusesToComposeAtomicOperations(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{
		Withhold: iqkvs.CapCounter | iqkvs.CapConditional | iqkvs.CapValueCAS |
			iqkvs.CapSwap | iqkvs.CapTTL | iqkvs.CapWatch | iqkvs.CapAtomicBatch,
	})
	t.Cleanup(func() { _ = inner.Close() })

	wrapped := emulate.Wrap(inner)
	d := iqkvs.Inspect(wrapped)
	ctx := testutil.CleanupContext(t)

	for _, c := range []iqkvs.Capability{
		iqkvs.CapCounter, iqkvs.CapConditional, iqkvs.CapValueCAS,
		iqkvs.CapSwap, iqkvs.CapTTL, iqkvs.CapWatch, iqkvs.CapAtomicBatch,
	} {
		if d.Capabilities.HasAny(c) {
			t.Errorf("%v was composed; a read followed by a write is not an atomic operation", c)
		}
	}

	// The methods exist, as Go requires, and refuse.
	if _, err := wrapped.Increment(ctx, "k", 1, 0); err == nil {
		t.Error("a composed increment succeeded")
	}
	if _, err := wrapped.Create(ctx, "k", []byte("v"), iqkvs.WriteOptions{}); err == nil {
		t.Error("a composed create succeeded")
	}
	// Expiry is never emulated: storing without one would make a temporary
	// entry permanent.
	if err := wrapped.SetTTL(ctx, "k", []byte("v"), time.Minute); err == nil {
		t.Error("a composed expiring write succeeded")
	}
}

// the codec contract's rules about a value transformer are rules about a backend: a
// capability goes when the backend has to read the bytes to perform it, and
// stays when it does not. They were decided against a map written beside the
// wrapper, so what passed was the code agreeing with a list somebody typed. Here
// they are decided against the two engines a caller actually uses, which have
// counters, images, borrowed reads and value comparison to lose.
func TestTypedCapabilityRulesOverBothEngines(t *testing.T) {
	for _, engine := range []struct {
		name string
		open func() iqkvs.Store
	}{
		{"ReadMostly", func() iqkvs.Store { return memory.NewReadMostly(memory.Config{}) }},
		{"Balanced", func() iqkvs.Store { return memory.NewBalanced(memory.Config{}) }},
	} {
		t.Run(engine.name, func(t *testing.T) {
			kvtest.TypedCapabilityRules(t, func(tb testing.TB) iqkvs.Store {
				st := engine.open()
				tb.Cleanup(func() { _ = iqkvs.Close(st) })
				return st
			})
		})
	}
}
