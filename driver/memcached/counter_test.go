package memcached

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// TestTheCounterOnEveryProtocol drives the two halves of section 7 that
// memcached's own arithmetic does not answer.
//
// The server's increment is unsigned, floors at zero rather than going
// negative, and refuses a key that is not there. The portable counter does none
// of those things, so every case below is one this driver composes, and it is
// composed differently on the two protocols that can create a key in the same
// command and the two that cannot.
func TestTheCounterOnEveryProtocol(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			ctx := t.Context()

			t.Run("AKeyThatDoesNotExistStartsAtZero", func(t *testing.T) {
				store := h.open(t)
				got, err := store.Increment(ctx, "fresh", 7, 0)
				if err != nil || got != 7 {
					t.Fatalf("incrementing an absent counter by seven gave %d, %v", got, err)
				}
				value, found, err := store.Get(ctx, "fresh")
				if err != nil || !found || string(value) != "7" {
					t.Fatalf("the counter reads back as %q, %v, %v", value, found, err)
				}
			})

			t.Run("TheExpiryAppliesOnlyWhenTheCallCreatedTheKey", func(t *testing.T) {
				store := h.open(t)
				if _, err := store.Increment(ctx, "c", 1, 30*time.Second); err != nil {
					t.Fatalf("creating a counter with an expiry: %v", err)
				}
				if _, err := store.Increment(ctx, "c", 1, time.Hour); err != nil {
					t.Fatalf("incrementing again: %v", err)
				}
				// The second call's expiry must not have reached the key: the
				// portable contract says an expiry applies only where the call
				// created the key, and Touch is how a caller asks for the other
				// thing.
				h.server.Advance(31 * time.Second)
				if _, found, err := store.Get(ctx, "c"); err != nil || found {
					t.Errorf("the second increment extended the expiry: found=%v err=%v", found, err)
				}
			})

			t.Run("ANegativeDeltaGoesBelowZero", func(t *testing.T) {
				store := h.open(t)
				if _, err := store.Increment(ctx, "n", 3, 0); err != nil {
					t.Fatal(err)
				}
				got, err := store.Increment(ctx, "n", -5, 0)
				if err != nil {
					t.Fatalf("decrementing past zero: %v", err)
				}
				if got != -2 {
					t.Errorf("three minus five gave %d; memcached's own decrement floors at zero and the portable counter does not", got)
				}
				// A counter that has gone negative is a value the server will
				// not add to, so the next increment has to notice and take the
				// emulated path rather than reporting the server's refusal.
				got, err = store.Increment(ctx, "n", 4, 0)
				if err != nil || got != 2 {
					t.Errorf("incrementing a negative counter gave %d, %v", got, err)
				}
			})

			t.Run("AValueThatIsNotACounter", func(t *testing.T) {
				store := h.open(t)
				if err := store.Set(ctx, "text", []byte("not a number")); err != nil {
					t.Fatal(err)
				}
				if _, err := store.Increment(ctx, "text", 1, 0); !errors.Is(err, iqkvs.ErrNotAnInteger) {
					t.Errorf("incrementing a value that is not a number gave %v", err)
				}
			})

			t.Run("OverflowLeavesTheValueAlone", func(t *testing.T) {
				store := h.open(t)
				const atTheEdge = "9223372036854775807"
				if err := store.Set(ctx, "edge", []byte(atTheEdge)); err != nil {
					t.Fatal(err)
				}
				if _, err := store.Increment(ctx, "edge", 1, 0); !errors.Is(err, iqkvs.ErrOverflow) {
					t.Errorf("incrementing past the end of the range gave %v", err)
				}
				value, _, err := store.Get(ctx, "edge")
				if err != nil {
					t.Fatal(err)
				}
				if string(value) != atTheEdge {
					t.Errorf("an overflow left the counter at %q", value)
				}
			})

			t.Run("TwoGoroutinesCreatingTheSameCounterAtOnce", func(t *testing.T) {
				store := h.open(t)
				// This is what the emulated creation path exists for. On the
				// two protocols that can create a key in the same command it is
				// one command each and the server serialises them; on the other
				// two it is an add and an increment, and one of the two callers
				// loses the add and has to increment what the other created.
				// Either way the total must be the sum.
				// Enough callers that a creation race is certain rather than
				// possible, which is the case the emulated creation path
				// exists for.
				const goroutines = 32
				var wg sync.WaitGroup
				errs := make([]error, goroutines)
				start := make(chan struct{})
				for i := range goroutines {
					wg.Go(func() {
						<-start
						_, errs[i] = store.Increment(ctx, "shared", 1, 0)
					})
				}
				close(start)
				wg.Wait()
				for i, err := range errs {
					if err != nil {
						t.Errorf("goroutine %d: %v", i, err)
					}
				}
				value, found, err := store.Get(ctx, "shared")
				if err != nil || !found {
					t.Fatalf("reading the counter back: found=%v err=%v", found, err)
				}
				if string(value) != "32" {
					t.Errorf("%d concurrent increments of one left the counter at %q", goroutines, value)
				}
			})
		})
	}
}

// TestTheEmulatedCounterLeavesAnExistingExpiryAlone decides the rule of section
// 7 on the path that does not go through the server's own arithmetic.
//
// The portable contract is that the expiry a caller passes applies only where
// the call created the key, and refreshing one on every increment is Touch and
// is spelled differently. The native path is where a counter with an expiry
// ordinarily lives, and it is decided by the suite; this is the other path, the
// compare-and-swap loop a negative delta and a non-numeric value take, and it is
// the one that has to read the item's own expiry and send it back. It is
// checked by the two ways it can go wrong rather than by one: sending the
// caller's expiry would move the deadline, and sending none at all would make
// the counter permanent, and each of those is a different failure for whoever
// was relying on the key going away.
func TestTheEmulatedCounterLeavesAnExistingExpiryAlone(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)
			ctx := t.Context()

			// An hour, so that a caller's minute below is visibly different
			// from what the item already has and so that neither is the
			// absence of an expiry.
			const existing = time.Hour
			if err := store.SetTTL(ctx, "c", []byte("10"), existing); err != nil {
				t.Fatalf("creating the counter: %v", err)
			}

			// A negative delta, which memcached's own decrement cannot do
			// because it floors at zero, so this is the emulated loop.
			value, err := store.Increment(ctx, "c", -3, time.Minute)
			if err != nil {
				t.Fatalf("decrementing: %v", err)
			}
			if value != 7 {
				t.Errorf("the counter reads %d after ten less three", value)
			}

			info, err := store.Expiration(ctx, "c")
			if err != nil {
				t.Fatalf("reading the expiry back: %v", err)
			}
			if info.State != iqkvs.ExpirationScheduled {
				t.Fatalf("the counter's expiry is %v, and an increment of a key that was already there must not change whether it expires", info.State)
			}
			// The remaining time is the hour less whatever the exchange took,
			// rounded to the second the protocol carries. A minute would be
			// the caller's expiry applied to a key they did not create.
			if info.Remaining <= time.Minute || info.Remaining > existing {
				t.Errorf("the counter has %v left of the hour it was given, so the expiry the increment carried replaced the item's own", info.Remaining)
			}
		})
	}
}

// TestACounterThatWrapsPastTheUnsignedMaximumIsAnOverflow decides the half of
// the overflow rule the signed maximum does not catch.
//
// memcached's addition is unsigned and wraps at two to the sixty-fourth, and
// nothing in the reply says that it did: a value another client wrote near the
// top plus a delta that carries past the bound comes back as a small positive
// number. A guard that only looked for a result above the signed maximum would
// miss it entirely and return that small number as the counter's new value,
// with no error, which is section 7's rule inverted rather than applied.
//
// Both halves of the rule are checked here: the caller is told it overflowed,
// and the value is left as it was, which for this backend means put back by the
// same arithmetic that moved it.
func TestACounterThatWrapsPastTheUnsignedMaximumIsAnOverflow(t *testing.T) {
	// One less than two to the sixty-fourth, so that any delta above one goes
	// round. It is written by another client as far as this driver is
	// concerned, which is the only way a value above the signed maximum comes
	// to be under a key at all.
	const nearTheTop = "18446744073709551614"

	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)
			ctx := t.Context()

			if err := store.Set(ctx, "c", []byte(nearTheTop)); err != nil {
				t.Fatalf("writing the value another client would have written: %v", err)
			}

			value, err := store.Increment(ctx, "c", 5, 0)
			if !errors.Is(err, iqkvs.ErrOverflow) {
				t.Fatalf("an increment that carried past the unsigned maximum returned %d and %v", value, err)
			}
			if value != 0 {
				t.Errorf("an increment that failed returned %d rather than nothing", value)
			}

			got, found, err := store.GetString(ctx, "c")
			if err != nil || !found {
				t.Fatalf("reading the counter back: %v, found=%v", err, found)
			}
			if got != nearTheTop {
				t.Errorf("the counter reads %q after an overflow, and section 7 leaves the value alone", got)
			}
		})
	}
}

// TestACounterAgainstAServerWithoutTheMetaCommands decides what the three
// classic variants do about a counter when nothing they can send reads an
// item's remaining expiry.
//
// It is the configuration the ordinary counter cases cannot reach. The
// in-process server has the meta commands, as every memcached since 1.6 does, so
// the rewriting path reads the expiry it must preserve and the emulation is
// exact; against a server without them that read is a bare ERROR. What must not
// happen then is the rewrite going ahead with no expiry on it, because an item
// the caller gave an hour would silently become an item that never goes away and
// the caller would have no way to find out. Two things are decided here: that
// the call fails instead, and that the descriptor said so beforehand.
//
// The meta protocol is not in this list because a store configured for it does
// not open against such a server at all, which is the no-silent-fallback rule
// and is decided by the probe's own tests.
func TestACounterAgainstAServerWithoutTheMetaCommands(t *testing.T) {
	for _, protocol := range []Protocol{ProtocolAdapter, ProtocolText, ProtocolBinary} {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			h.server.DisableMeta()
			store := h.open(t)
			ctx := t.Context()

			t.Run("TheDescriptorDoesNotPromiseTheCounter", func(t *testing.T) {
				level, stated := store.Descriptor().Support[iqkvs.CapCounter]
				if !stated || level != iqkvs.Unknown {
					t.Errorf("the counter is published as %v against a server whose expiry read this driver cannot perform; a caller reading that would rely on an emulation this store cannot complete", level)
				}
				if err := iqkvs.Require(store, iqkvs.Requirements{
					Capabilities: iqkvs.CapCounter,
					Strict:       true,
				}); err == nil {
					t.Error("a strict requirement for the counter was accepted")
				}
			})

			t.Run("CreatingAndAddingStillWork", func(t *testing.T) {
				// Neither goes through the rewriting path: the creation carries
				// its own expiry and the server's own increment leaves the
				// item's alone, so a server without the meta commands is no
				// worse at either than one with them.
				if got, err := store.Increment(ctx, "still-works", 5, time.Hour); err != nil || got != 5 {
					t.Fatalf("creating a counter gave %d, %v", got, err)
				}
				if got, err := store.Increment(ctx, "still-works", 2, 0); err != nil || got != 7 {
					t.Fatalf("adding to a counter gave %d, %v", got, err)
				}
			})

			t.Run("ADecrementRefusesRatherThanDroppingTheExpiry", func(t *testing.T) {
				if _, err := store.Increment(ctx, "expiring", 5, time.Hour); err != nil {
					t.Fatalf("creating a counter with an expiry: %v", err)
				}
				_, err := store.Increment(ctx, "expiring", -2, 0)
				if err == nil {
					t.Fatal("a decrement that had to rewrite the item reported success; the item it wrote back carries no expiry and nothing will ever remove it")
				}
				if !errors.Is(err, iqkvs.ErrUnsupported) {
					t.Errorf("the refusal arrived as %v rather than as the portable unsupported error a caller has a branch for", err)
				}
				// The item the caller created is still the item they created,
				// expiry and all, which is the half of section 7 a silent
				// rewrite would have broken.
				h.server.Advance(time.Hour + time.Second)
				if _, found, err := store.Get(ctx, "expiring"); err != nil || found {
					t.Errorf("the counter outlived the expiry it was created with: found=%v err=%v", found, err)
				}
			})
		})
	}
}
