package redis

import (
	"errors"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/namespace"
)

// TestThereIsNoUnscopedClear is the test the prefix question was settled by.
//
// The question the design leaves open is whether this driver's Config
// carries a key prefix of its own. It does not: prefixing is the namespace
// wrapper's job, there is one implementation of it, and a second one here would
// be a second place for the scope of Clear and of Len to be decided. The
// consequence is that this store's scope is the logical database it selected,
// which it shares, so Len is honestly DBSIZE and a Clear of the scope would
// remove keys this store never wrote.
//
// Rather than do that behind a method whose name sounds tidy, the driver
// implements no Clearer at all. This is the whole of that decision: the
// interface is absent, the capability is not advertised, and the two views
// agree with each other, which is what stops a caller from checking the
// capability and taking a path that would have emptied somebody else's
// database.
func TestThereIsNoUnscopedClear(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	var store iqkvs.Store = h.open(t)

	if _, ok := store.(iqkvs.Clearer); ok {
		t.Error("the store implements Clearer, and the only clear it could perform empties a database it shares")
	}
	if store.(*Store).Descriptor().Capabilities.Has(iqkvs.CapClear) {
		t.Error("the descriptor advertises clear")
	}
	if _, ok := iqkvs.FeaturesOf(store).Clearer(); ok {
		t.Error("the feature set offers a clear")
	}
	if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
		t.Errorf("the descriptor and the method set disagree: %v", err)
	}
	// And a caller who needs one is refused rather than given something else.
	if err := iqkvs.Require(store, iqkvs.Requirements{Capabilities: iqkvs.CapClear}); err == nil {
		t.Error("a caller requiring a clear was accepted by a store that has none")
	}
}

// TestDeletePrefixLeavesWhatItWasNotToldToRemove is the scoped removal, over a
// database somebody else is using.
//
// This is the assertion the checkpoint owes whichever way the prefix question
// was settled: a key the store does not own survives. The key that survives is
// on the same database as the one that goes, written by a second store through
// a second connection, because a key on another database survives by
// construction and would pass this test with the scoping removed.
func TestDeletePrefixLeavesWhatItWasNotToldToRemove(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	ctx := t.Context()

	ours := h.open(t)
	theirs := h.open(t)

	if err := ours.Set(ctx, "ours:one", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := ours.Set(ctx, "ours:two", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := theirs.Set(ctx, "someone-elses-key", []byte("v")); err != nil {
		t.Fatal(err)
	}

	if err := ours.DeletePrefix(ctx, "ours:"); err != nil {
		t.Fatalf("removing our own prefix: %v", err)
	}
	for _, key := range []string{"ours:one", "ours:two"} {
		if _, found, _ := ours.Get(ctx, key); found {
			t.Errorf("%q survived the removal of its own prefix", key)
		}
	}
	if _, found, err := theirs.Get(ctx, "someone-elses-key"); err != nil || !found {
		t.Errorf("a key on the same database that this store never wrote was removed: found=%v err=%v", found, err)
	}
}

// TestDeletePrefixRefusesTheEmptyPrefix closes the other route to the same
// outcome.
//
// The empty prefix matches every key, so a removal under it is the database
// rather than a scope within it. Refusing it by name is what keeps the gate in
// front of FLUSHDB from being decoration, because a caller who wanted the
// database emptied could otherwise reach it through the method that needs no
// permission.
func TestDeletePrefixRefusesTheEmptyPrefix(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	ctx := t.Context()

	for _, allowFlush := range []bool{false, true} {
		name := "WithoutAllowFlush"
		var opts []Option
		if allowFlush {
			name, opts = "EvenWithAllowFlush", []Option{WithAllowFlush()}
		}
		t.Run(name, func(t *testing.T) {
			store := h.open(t, opts...)
			if err := store.Set(ctx, "k", []byte("v")); err != nil {
				t.Fatal(err)
			}
			err := store.DeletePrefix(ctx, "")
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("the empty prefix returned %v, want an invalid-argument error", err)
			}
			if !strings.Contains(err.Error(), "FlushDB") {
				t.Errorf("the refusal does not name what does empty a database: %v", err)
			}
			if _, found, _ := store.Get(ctx, "k"); !found {
				t.Error("the refused removal emptied the database anyway")
			}
		})
	}
}

// TestNamespacedClearLeavesEverythingElse is the clear this driver does have,
// through the wrapper that owns prefixing.
//
// The wrapper reaches DeletePrefix rather than Clear, which is why this driver
// implements it: a namespace clearing itself by enumerating in the wrapper
// would read every key in the database to throw most of them away. A namespace
// is a scope that exists, so the wrapper's descriptor advertises the clear this
// driver's own does not.
func TestNamespacedClearLeavesEverythingElse(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	ctx := t.Context()
	store := h.open(t)
	// A second connection, writing a key outside the namespace, so that what
	// survives is a key this store did not write rather than one it did.
	other := h.open(t)

	if err := store.Set(ctx, "outside", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := other.Set(ctx, "someone-elses-key", []byte("v")); err != nil {
		t.Fatal(err)
	}
	scoped := namespace.Prefix(store, "inside:")
	if err := scoped.Set(ctx, "key", []byte("v")); err != nil {
		t.Fatal(err)
	}

	if err := scoped.Clear(ctx); err != nil {
		t.Fatalf("clearing the namespace: %v", err)
	}
	if _, found, _ := scoped.Get(ctx, "key"); found {
		t.Error("a key inside the namespace survived its Clear")
	}
	if _, found, err := store.Get(ctx, "outside"); err != nil || !found {
		t.Errorf("a key outside the namespace was removed by its Clear: found=%v err=%v", found, err)
	}
	if _, found, err := other.Get(ctx, "someone-elses-key"); err != nil || !found {
		t.Errorf("a key another client wrote was removed by this namespace's Clear: found=%v err=%v", found, err)
	}
	// What the wrapper does not do is advertise the clear it just performed.
	// Its descriptor is rebuilt from the inner store's capabilities, and the
	// branch that keeps the clear for a store with a prefix delete keeps a bit
	// that this store, the first in the repository with no Clear of its own,
	// does not set. That is the wrapper's rule to settle rather than this
	// driver's, and it is recorded rather than pinned here: asserting either
	// answer would fix in place a decision that belongs one directory up.
	if !iqkvs.Inspect(scoped).Capabilities.Has(iqkvs.CapClear) {
		t.Logf("the namespaced store performs a clear and advertises none, which is the wrapper's own accounting")
	}
}

// TestNamespacingDropsTheLengthThisDriverCannotScope checks the consequence of
// the same decision on the other side.
//
// Len is DBSIZE and this driver claims no prefix count, so a namespaced store
// cannot report its own length. The wrapper drops the capability rather than
// reporting the database's count as the namespace's, which would be somebody
// else's number.
func TestNamespacingDropsTheLengthThisDriverCannotScope(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)

	if !store.Descriptor().Capabilities.Has(iqkvs.CapLen) {
		t.Fatal("the store does not claim a length, so this test is about nothing")
	}
	scoped := iqkvs.Inspect(namespace.Prefix(store, "scoped:"))
	if scoped.Capabilities.Has(iqkvs.CapLen) {
		t.Error("a namespaced store claims a length, which would be the whole database's")
	}
	if scoped.Capabilities.Has(iqkvs.CapBytes) {
		t.Error("a namespaced store claims a size, which this driver cannot report even unscoped")
	}
}

// TestLenIsTheDatabaseAndBytesIsUnknown pins what the two sizing calls answer.
func TestLenIsTheDatabaseAndBytesIsUnknown(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	before, err := store.Len(ctx)
	if err != nil {
		t.Fatalf("Len: %v", err)
	}
	for _, key := range []string{"a", "b", "c"} {
		if err := store.Set(ctx, key, []byte(key)); err != nil {
			t.Fatal(err)
		}
	}
	after, err := store.Len(ctx)
	if err != nil {
		t.Fatalf("Len: %v", err)
	}
	if after != before+3 {
		t.Errorf("Len went from %d to %d after three writes", before, after)
	}
	// It is not claimed to be exact, because DBSIZE counts keys the server has
	// not yet reclaimed after their expiry.
	if store.Descriptor().Capabilities.Has(iqkvs.CapExactLen) {
		t.Error("the store claims an exact length, and DBSIZE is an estimate")
	}

	size, err := store.Bytes(ctx)
	if err != nil {
		t.Errorf("Bytes returned an error rather than the documented unknown: %v", err)
	}
	if size != -1 {
		t.Errorf("Bytes returned %d; this store cannot weigh its own scope and says so with minus one", size)
	}
	if level := store.Descriptor().SupportFor(iqkvs.CapBytes); level != iqkvs.Unknown {
		t.Errorf("bytes is reported as %v; a capability that always answers unknown is unknown", level)
	}
}
