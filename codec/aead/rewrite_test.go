package aead_test

import (
	"context"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/codec/aead"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// A rewrite moves values from a retired key to the primary, and it is asked for
// rather than implied: rotation costs nothing at the moment it happens, and a
// store-wide rewrite is a write to every key, which is a cost and a risk a
// caller decides to pay.
func TestRewriteMovesOnlyWhatIsNotAlreadyPrimary(t *testing.T) {
	old := keyOf("old-key", 1)
	fresh := keyOf("rotated-key", 2)
	ctx := t.Context()

	store := memory.NewReadMostly(memory.Config{})
	defer func() { _ = iqkvs.Close(store) }()

	before, err := aead.AESGCM(aead.Keyring{Primary: old})
	if err != nil {
		t.Fatal(err)
	}
	writeThrough(t, store, before, map[string]string{
		"a": "one", "b": "two", "c": "three",
	})

	after, err := aead.AESGCM(aead.Keyring{Primary: fresh, Previous: []aead.Key{old}})
	if err != nil {
		t.Fatal(err)
	}
	// One value already written under the new key, which a rewrite must leave
	// alone rather than re-seal for nothing.
	writeThrough(t, store, after, map[string]string{"d": "four"})

	scanner, _ := iqkvs.ScannerOf(iqkvs.FeaturesOf(store))
	report, err := aead.Rewrite(ctx, store, after, scanner.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}))
	if err != nil {
		t.Fatal(err)
	}
	if report.Seen != 4 || report.Rewritten != 3 || report.AlreadyPrimary != 1 {
		t.Errorf("the rewrite reported %+v over three old values and one new", report)
	}

	// Every value reads back through a ring that no longer holds the old key,
	// which is what the rewrite was for: the old key can now be destroyed.
	only, err := aead.AESGCM(aead.Keyring{Primary: fresh})
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{"a": "one", "b": "two", "c": "three", "d": "four"} {
		stored, found, gerr := store.Get(ctx, key)
		if gerr != nil || !found {
			t.Fatalf("%s: found=%v err=%v", key, found, gerr)
		}
		plain, rerr := only.Reverse(nil, stored)
		if rerr != nil || string(plain) != want {
			t.Errorf("%s after the rewrite: %q err=%v", key, plain, rerr)
		}
	}

	// Running it again moves nothing, which is what makes it safe to run after
	// an interruption.
	again, err := aead.Rewrite(ctx, store, after, scanner.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}))
	if err != nil {
		t.Fatal(err)
	}
	if again.Rewritten != 0 || again.AlreadyPrimary != 4 {
		t.Errorf("a second rewrite reported %+v", again)
	}
}

// A value this keyring cannot open is left exactly as it is. It may belong to
// another program, or to a key nobody has any more, and overwriting it would
// destroy what somebody else is responsible for.
func TestRewriteLeavesWhatItCannotOpen(t *testing.T) {
	ctx := t.Context()
	store := memory.NewReadMostly(memory.Config{})
	defer func() { _ = iqkvs.Close(store) }()

	stranger, err := aead.AESGCM(aead.Keyring{Primary: keyOf("somebody-elses", 7)})
	if err != nil {
		t.Fatal(err)
	}
	writeThrough(t, store, stranger, map[string]string{"theirs": "not ours"})
	before, _, _ := store.Get(ctx, "theirs")

	ours, err := aead.AESGCM(aead.Keyring{Primary: keyOf("ours", 1)})
	if err != nil {
		t.Fatal(err)
	}
	scanner, _ := iqkvs.ScannerOf(iqkvs.FeaturesOf(store))
	report, err := aead.Rewrite(ctx, store, ours, scanner.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}))
	if err != nil {
		t.Fatal(err)
	}
	if report.Unreadable != 1 || report.Rewritten != 0 {
		t.Errorf("the rewrite reported %+v over one value it cannot read", report)
	}
	if after, _, _ := store.Get(ctx, "theirs"); string(after) != string(before) {
		t.Error("a value this keyring cannot open was overwritten")
	}
}

// A store that cannot compare values is refused rather than served with a read
// followed by a write, which would lose whatever was written in between.
func TestRewriteRefusesAStoreThatCannotCompareValues(t *testing.T) {
	store := kvtest.NewFake(kvtest.FakeOptions{Withhold: iqkvs.CapValueCAS})
	transform, err := aead.AESGCM(aead.Keyring{Primary: keyOf("k1", 1)})
	if err != nil {
		t.Fatal(err)
	}
	scanner, _ := iqkvs.ScannerOf(iqkvs.FeaturesOf(store))
	_, err = aead.Rewrite(t.Context(), store, transform, scanner.Keys(t.Context(), iqkvs.ScanOptions{Unbounded: true}))
	if err == nil {
		t.Fatal("a store without value comparison was accepted")
	}
}

// writeThrough seals each value and stores it, which is what a caller's typed
// store does for them.
func writeThrough(t *testing.T, store iqkvs.Store, transform codec.Transform, values map[string]string) {
	t.Helper()
	for key, value := range values {
		sealed, err := transform.Apply(nil, []byte(value))
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Set(t.Context(), key, sealed); err != nil {
			t.Fatal(err)
		}
	}
}

var _ = context.Background
