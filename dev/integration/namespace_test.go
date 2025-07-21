package integration

import (
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

func TestNamespaceCleansItsOwnPrefixAndNothingElse(t *testing.T) {
	ctx := t.Context()
	store := kvtest.NewFake(kvtest.FakeOptions{})
	t.Cleanup(func() { _ = store.Close() })

	owner := &recorderTB{TB: t}
	ns := NewNamespace(owner, store)

	if !strings.HasPrefix(ns.Key("a"), ns.Prefix()) {
		t.Fatalf("the key %q is outside the namespace %q", ns.Key("a"), ns.Prefix())
	}
	if err := store.Set(ctx, ns.Key("a"), []byte("mine")); err != nil {
		t.Fatal(err)
	}
	// Somebody else's key, which a cleanup that reached for Clear would take
	// with it.
	const neighbour = "another-test-entirely"
	if err := store.Set(ctx, neighbour, []byte("theirs")); err != nil {
		t.Fatal(err)
	}

	owner.runCleanups()

	if failures := owner.reported(); len(failures) != 0 {
		t.Errorf("a clean namespace reported %v", failures)
	}
	if _, found, err := store.Get(ctx, ns.Key("a")); err != nil || found {
		t.Errorf("the namespace's own key survived the cleanup (found=%v, err=%v)", found, err)
	}
	if _, found, err := store.Get(ctx, neighbour); err != nil || !found {
		t.Errorf("the cleanup removed a key belonging to somebody else (found=%v, err=%v)", found, err)
	}
}

// The clause this harness exists for: the prefix is read back rather than
// trusted, so a cleanup that failed is a failed test and not a surprise for
// whoever runs the suite next.
//
// Making it fail on purpose is the only way to know it can. The store is the
// fake under the fault injector with every delete failing, which is a cleanup
// that runs, reports, and removes nothing.
func TestNamespaceFailsWhenTheCleanupLeavesSomethingBehind(t *testing.T) {
	ctx := t.Context()
	store := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{
		Seed:      1,
		ErrorRate: map[iqkvs.Operation]float64{iqkvs.OpDelete: 1},
	})
	t.Cleanup(func() { _ = store.Close() })

	owner := &recorderTB{TB: t}
	ns := NewNamespace(owner, store)
	if err := store.Set(ctx, ns.Key("survivor"), []byte("left behind")); err != nil {
		t.Fatal(err)
	}

	owner.runCleanups()

	if !owner.saw("is not empty") {
		t.Errorf("a namespace with a key still in it was reported as clean: %v", owner.reported())
	}
	if !owner.saw("clearing the namespace") {
		t.Errorf("the failed removal was not reported: %v", owner.reported())
	}
}

// A store that cannot enumerate, which is memcached and not a hypothetical. The
// keys that went through Key are the ones the cleanup can remove and the ones
// the assertion can check, and a key built by hand is beyond both, which is
// stated here as a limit rather than left for somebody to discover.
func TestNamespaceOnAStoreThatCannotEnumerate(t *testing.T) {
	ctx := t.Context()
	store := kvtest.NewFake(kvtest.FakeOptions{
		Withhold: iqkvs.CapScan | iqkvs.CapPrefixDelete,
	})
	t.Cleanup(func() { _ = store.Close() })

	if _, ok := iqkvs.FeaturesOf(store).Scanner(); ok {
		t.Fatal("the store still enumerates, so this test is not testing what it says")
	}

	owner := &recorderTB{TB: t}
	ns := NewNamespace(owner, store)
	if err := store.Set(ctx, ns.Key("declared"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	handMade := ns.Prefix() + "undeclared"
	if err := store.Set(ctx, handMade, []byte("v")); err != nil {
		t.Fatal(err)
	}

	owner.runCleanups()

	if failures := owner.reported(); len(failures) != 0 {
		t.Errorf("the keys the namespace handed out were not cleaned: %v", failures)
	}
	if _, found, err := store.Get(ctx, ns.Key("declared")); err != nil || found {
		t.Errorf("a declared key survived (found=%v, err=%v)", found, err)
	}
	// The limit, asserted so that it is a known one: a key the namespace never
	// handed out is invisible to a store that cannot be scanned.
	if _, found, err := store.Get(ctx, handMade); err != nil || !found {
		t.Errorf("the hand-made key was removed after all (found=%v, err=%v), so this limit has changed", found, err)
	}
}

func TestNamespaceKeyIsRecordedOnce(t *testing.T) {
	store := kvtest.NewFake(kvtest.FakeOptions{})
	t.Cleanup(func() { _ = store.Close() })

	owner := &recorderTB{TB: t}
	ns := NewNamespace(owner, store)
	first, second := ns.Key("same"), ns.Key("same")
	if first != second {
		t.Errorf("the same name produced %q and %q", first, second)
	}
	if got := len(ns.recorded()); got != 1 {
		t.Errorf("the same key was recorded %d times", got)
	}
	owner.runCleanups()
}
