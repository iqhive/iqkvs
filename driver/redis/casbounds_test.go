package redis

import (
	"errors"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs"
)

// TestABoundedEnumerationYieldsTheCallersBound is the defect a strategy that
// keeps keys of its own invites.
//
// The store underneath yields the caller's keys and this driver's version keys
// together, so a bound applied down there is spent partly on keys that are then
// thrown away: a bounded enumeration returns fewer keys than it was asked for,
// and on a keyspace whose version keys are reached first it returns none.
// The keys are all present throughout, so the scan descriptor's MayMiss does
// not cover it and nothing in the toolkit would report it.
//
// Both key shapes are driven because the in-process server's enumeration is in
// the order of the keys, which decides how many of the wrong kind a bound is
// spent on before the right kind is reached: a key that sorts after the brace a
// version key begins with is the shape that returns nothing at all.
func TestABoundedEnumerationYieldsTheCallersBound(t *testing.T) {
	for _, shape := range []struct {
		name   string
		prefix string
	}{
		{"KeysBeforeTheVersionKeys", "k"},
		{"KeysAfterTheVersionKeys", "~k"},
	} {
		for _, subject := range []casSubject{
			{mode: CASSidecar, versioning: true},
			{mode: CASEnvelope, versioning: true},
		} {
			t.Run(shape.name+"/"+subject.name(), func(t *testing.T) {
				h := newHarness(t, configAnswers, defaultSettings())
				store := subject.openCAS(t, h)
				scanner, ok := store.(iqkvs.Scanner)
				if !ok {
					t.Fatal("a compare-and-swap store cannot be enumerated")
				}
				ctx := t.Context()
				const written = 20
				for i := range written {
					key := shape.prefix + strconv.Itoa(i)
					if err := store.Set(ctx, key, []byte("v")); err != nil {
						t.Fatal(err)
					}
				}

				const bound = 10
				var keys []string
				for key, err := range scanner.Keys(ctx, iqkvs.ScanOptions{Limit: bound}) {
					if err != nil {
						t.Fatalf("enumerating: %v", err)
					}
					if isCompanionKey(key) {
						t.Fatalf("the enumeration yielded this driver's own key %q", key)
					}
					keys = append(keys, key)
				}
				if len(keys) != bound {
					t.Errorf("a scan bounded at %d yielded %d keys of the %d written: %v", bound, len(keys), written, keys)
				}

				var entries int
				for entry, err := range scanner.Scan(ctx, iqkvs.ScanOptions{Limit: bound, Values: true}) {
					if err != nil {
						t.Fatalf("enumerating with values: %v", err)
					}
					if string(entry.Value) != "v" {
						t.Errorf("the entry for %q carries %q", entry.Key, entry.Value)
					}
					entries++
				}
				if entries != bound {
					t.Errorf("a scan with values bounded at %d yielded %d entries", bound, entries)
				}
			})
		}
	}
}

// TestAnUnboundedEnumerationStillYieldsEverything is the other half of the
// bound.
//
// A store that kept the caller's count itself could have stopped early on an
// enumeration that was never bounded, which is the mistake the fix invites, so
// the unbounded walk is held to returning every key that was written and none
// of this driver's.
func TestAnUnboundedEnumerationStillYieldsEverything(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASSidecar, versioning: true}.openCAS(t, h)
	scanner, _ := store.(iqkvs.Scanner)
	ctx := t.Context()
	const written = 20
	for i := range written {
		if err := store.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}

	seen := 0
	for key, err := range scanner.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatalf("enumerating: %v", err)
		}
		if isCompanionKey(key) {
			t.Fatalf("the enumeration yielded this driver's own key %q", key)
		}
		seen++
	}
	if seen != written {
		t.Errorf("an unbounded enumeration yielded %d keys of the %d written", seen, written)
	}
}

// TestAnEnumerationWithNoBoundAtAllIsStillRefused holds the rewriting of the
// caller's options to the option it rewrites.
//
// The bound is moved above the strategy's filter, and an enumeration that is
// neither bounded nor explicitly unbounded must still be refused rather than
// quietly becoming the unbounded walk this store now performs underneath.
func TestAnEnumerationWithNoBoundAtAllIsStillRefused(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASSidecar, versioning: true}.openCAS(t, h)

	scanner, _ := store.(iqkvs.Scanner)
	var refusal error
	for _, err := range scanner.Keys(t.Context(), iqkvs.ScanOptions{}) {
		refusal = err
		break
	}
	if !errors.Is(refusal, iqkvs.ErrInvalidArgument) {
		t.Fatalf("an enumeration with no bound gave %v, want the refusal every store makes", refusal)
	}
	iterators, ok := store.(iqkvs.IteratorScanner)
	if !ok {
		t.Fatal("a compare-and-swap store has no iterator")
	}
	if _, err := iterators.NewIterator(t.Context(), iqkvs.ScanOptions{}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("an iterator with no bound gave %v, want the same refusal", err)
	}
}

// TestAKeyInTheReservedSpaceIsRefusedByName is what a sidecar store owes a
// caller who names one of its own keys.
//
// A key of that shape is this driver's: the strategy writes its bookkeeping
// there, no enumeration yields it back, and a value stored under one is
// invisible to everything but a direct read. Worse, a key that happens to be
// another key's version key makes that other key unswappable at the version its
// holder read, for ever and with no error. So it is refused by name and before
// anything is sent, which is the same answer this store gives a key whose
// version key would land on another node.
func TestAKeyInTheReservedSpaceIsRefusedByName(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASSidecar, versioning: true}.openCAS(t, h)
	ctx := t.Context()
	if err := store.Set(ctx, "foo", []byte("v1")); err != nil {
		t.Fatal(err)
	}
	reserved := companionKey("foo")

	sent := h.record(t)
	for _, call := range []struct {
		name string
		run  func() error
	}{
		{"Set", func() error { return store.Set(ctx, reserved, []byte("not a number")) }},
		{"Get", func() error {
			_, _, err := store.Get(ctx, reserved)
			return err
		}},
		{"Delete", func() error { return store.Delete(ctx, reserved) }},
		{"Exists", func() error {
			exister, ok := store.(iqkvs.Exister)
			if !ok {
				t.Fatal("a compare-and-swap store has no Exists")
			}
			_, err := exister.Exists(ctx, reserved)
			return err
		}},
		{"CompareAndSwapValue", func() error {
			_, err := store.CompareAndSwapValue(ctx, reserved, []byte("1"), []byte("2"), iqkvs.WriteOptions{})
			return err
		}},
		{"SetMany", func() error {
			writer, ok := store.(iqkvs.BatchWriter)
			if !ok {
				t.Fatal("a sidecar store has no batch writer")
			}
			return writer.SetMany(ctx, []iqkvs.SetItem{{Key: reserved, Value: []byte("v")}})
		}},
	} {
		t.Run(call.name, func(t *testing.T) {
			if err := call.run(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("%s of a reserved key gave %v, want a refusal naming the space", call.name, err)
			}
		})
	}
	if commands := commandNames(sent.take()); len(commands) != 0 {
		t.Errorf("a refused key reached the server as %v, and a key this driver refuses is refused before anything is sent", commands)
	}

	// The version the holder read still works, which is what the refusal
	// protects: the key it belongs to is swappable at the version it reports.
	reader, _ := store.(iqkvs.VersionedReader)
	current, found, err := reader.GetVersioned(ctx, "foo")
	if err != nil || !found {
		t.Fatalf("reading the version back: found=%v err=%v", found, err)
	}
	swapper, _ := store.(iqkvs.CompareAndSwapper)
	applied, _, err := swapper.CompareAndSwap(ctx, "foo", current.Version, []byte("v2"), iqkvs.WriteOptions{})
	if err != nil || !applied {
		t.Fatalf("the swap at the version just read gave applied=%v err=%v", applied, err)
	}
}

// TestAModeThatReservesNothingAcceptsTheSameKey is the control.
//
// The refusal above is the strategy's rather than this driver's idea of a
// well-formed key, so a mode that keeps no key of its own stores a key of that
// shape exactly as it stores any other. A refusal written at the wrong level
// would fail here.
func TestAModeThatReservesNothingAcceptsTheSameKey(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASEnvelope, versioning: true}.openCAS(t, h)
	ctx := t.Context()

	key := companionKey("foo")
	if err := store.Set(ctx, key, []byte("mine")); err != nil {
		t.Fatalf("a store that reserves nothing refused a key of that shape: %v", err)
	}
	value, found, err := store.Get(ctx, key)
	if err != nil || !found || string(value) != "mine" {
		t.Fatalf("reading it back gave %q found=%v err=%v", value, found, err)
	}
}
