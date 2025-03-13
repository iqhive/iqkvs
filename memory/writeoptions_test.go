package memory_test

import (
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// A swap asked to preserve the expiry keeps the deadline the key already had,
// and a swap asked for nothing clears it, because a write without a time to
// live is a write of a permanent value.
func TestASwapThatPreservesTheExpiryKeepsTheDeadline(t *testing.T) {
	clock := kvtest.NewClock()
	s := memory.NewBalanced(memory.Config{
		Clock:      clockAdapter{clock},
		Expiration: memory.ExpirationConfig{ClockResolution: -1},
	})
	t.Cleanup(func() { _ = s.Close() })
	ctx := testutil.CleanupContext(t)

	if err := s.SetTTL(ctx, "kept", []byte("one"), time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := s.SetTTL(ctx, "cleared", []byte("one"), time.Minute); err != nil {
		t.Fatal(err)
	}
	before, err := s.Expiration(ctx, "kept")
	if err != nil || before.State != iqkvs.ExpirationScheduled {
		t.Fatalf("the key was written with a time to live and reads back as %v (%v)", before.State, err)
	}

	prev, ok, err := s.Swap(ctx, "kept", []byte("two"), iqkvs.WriteOptions{PreserveTTL: true})
	if err != nil || !ok || string(prev) != "one" {
		t.Fatalf("Swap returned found=%v, the previous value intact=%v, %v", ok, string(prev) == "one", err)
	}
	if _, _, err := s.Swap(ctx, "cleared", []byte("two"), iqkvs.WriteOptions{}); err != nil {
		t.Fatal(err)
	}

	after, err := s.Expiration(ctx, "kept")
	if err != nil {
		t.Fatal(err)
	}
	if after.State != iqkvs.ExpirationScheduled || !after.ExpiresAt.Equal(before.ExpiresAt) {
		t.Errorf("a swap that preserves the expiry left the key %v at %v, want scheduled at %v",
			after.State, after.ExpiresAt, before.ExpiresAt)
	}
	if info, _ := s.Expiration(ctx, "cleared"); info.State != iqkvs.ExpirationPersistent {
		t.Errorf("a swap with no expiry left the key %v, want persistent", info.State)
	}

	clock.Advance(2 * time.Minute)
	if _, ok, _ := s.Get(ctx, "kept"); ok {
		t.Error("the swapped value outlived the deadline it was meant to keep")
	}
	if v, ok, _ := s.Get(ctx, "cleared"); !ok || string(v) != "two" {
		t.Error("the value swapped in without an expiry expired")
	}
}

// A version token from another store names nothing in this one, so a
// compare-and-delete given one is refused as invalid rather than treated as a
// mismatch, and the key is left where it is.
func TestCompareAndDeleteRefusesAVersionFromAnotherStore(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	other := memory.NewBalanced(memory.Config{})
	t.Cleanup(func() { _ = other.Close() })
	if err := other.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	foreign, ok, err := other.GetVersioned(ctx, "k")
	if err != nil || !ok {
		t.Fatalf("reading the other store's version: found=%v, %v", ok, err)
	}

	s := memory.NewBalanced(memory.Config{})
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	deleted, err := s.CompareAndDelete(ctx, "k", foreign.Version)
	if deleted {
		t.Error("a compare-and-delete with another store's version deleted the key")
	}
	var oe *iqkvs.OpError
	if !errors.As(err, &oe) || oe.Kind != iqkvs.KindInvalid || oe.Operation != iqkvs.OpCompareAndDelete {
		t.Errorf("a compare-and-delete with another store's version returned %v, want an invalid-argument error", err)
	}
	if !errors.Is(err, iqkvs.ErrInvalidVersion) {
		t.Errorf("the refusal %v does not match ErrInvalidVersion", err)
	}
	if _, ok, _ := s.Get(ctx, "k"); !ok {
		t.Error("the key is gone")
	}
}

// A counter is held in its canonical decimal form, so a value that parses as a
// number but would not be written back the same way is not a counter: "007"
// would come back from an increment as "8", and the caller who stored it would
// not recognise what they got.
func TestIncrementRefusesANumberThatIsNotInCanonicalForm(t *testing.T) {
	s := memory.NewBalanced(memory.Config{})
	t.Cleanup(func() { _ = s.Close() })
	ctx := testutil.CleanupContext(t)

	for form, v := range map[string]string{"leading zeros": "007", "a plus sign": "+7", "negative zero": "-0"} {
		t.Run(form, func(t *testing.T) {
			if err := s.Set(ctx, "n", []byte(v)); err != nil {
				t.Fatal(err)
			}
			_, err := s.Increment(ctx, "n", 1, 0)
			if !errors.Is(err, iqkvs.ErrNotAnInteger) {
				t.Errorf("incrementing a number written with %s returned %v, want ErrNotAnInteger", form, err)
			}
			if got, _, _ := s.Get(ctx, "n"); string(got) != v {
				t.Errorf("a refused increment of a number written with %s changed the value", form)
			}
		})
	}
}

// A caller that stops ranging over Keys stops the walk: the iterator hands over
// nothing more, which is what a range-over-function loop requires of it.
func TestKeysStopsWhenTheCallerDoes(t *testing.T) {
	s := memory.NewBalanced(memory.Config{})
	t.Cleanup(func() { _ = s.Close() })
	ctx := testutil.CleanupContext(t)
	for _, k := range []string{"a", "b", "c", "d"} {
		if err := s.Set(ctx, k, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}

	seen := 0
	for _, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatal(err)
		}
		seen++
		if seen == 2 {
			break
		}
	}
	if seen != 2 {
		t.Errorf("the loop saw %d keys and stopped at two", seen)
	}
}
