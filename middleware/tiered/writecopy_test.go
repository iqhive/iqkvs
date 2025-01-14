package tiered_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/tiered"
)

// TestAWriteThroughCopyDoesNotLandAfterANewerChange is a write through the
// tier whose L2 write has been applied and whose change to L1 has not been
// made yet, while another change to the key is made in full: a second write
// through the tier, a delete, an expiry call, a DeletePrefix or a Clear, or a
// change behind the tier's back that Invalidate or a feed's event reports.
// Once both have returned, a read through the tier must answer as L2 does.
//
// A write-through write copied its value into L1 after the other change had
// been made there, so L1 held the value L2 had replaced, or a value L2 had
// deleted or expired, and served it for as long as L1 kept it: for ever with
// no bound. It failed under write-through, with the bound and without it, for
// Set, SetString, SetTTL and SetMany with and without an expiry, after every
// one of those changes. The writes that take the key out of L1 after their L2
// write rather than copying it there, and write-around, which only takes it
// out, passed before as well; they are here so that each path that changes L1
// after L2 is held to the same rule.
//
// The change can also be a write to another key that shares the key's lock,
// which moves the same count and leaves L1 holding the value the held write
// replaced. A copy that, finding the count moved, skipped L1 rather than
// taking the key out of it left that value there, and every other change here
// leaves L1 as L2 has it whether the copy is skipped or the key taken out, so
// that case is the one that holds the removal.
func TestAWriteThroughCopyDoesNotLandAfterANewerChange(t *testing.T) {
	const key = "k"
	firsts := map[string]copyRaceFirst{
		"Set": {seed: "v0", do: func(ctx context.Context, s *tiered.Store) error {
			return s.Set(ctx, key, []byte("v1"))
		}},
		"SetString": {seed: "v0", do: func(ctx context.Context, s *tiered.Store) error {
			return s.SetString(ctx, key, "v1")
		}},
		"SetTTL": {seed: "v0", do: func(ctx context.Context, s *tiered.Store) error {
			return s.SetTTL(ctx, key, []byte("v1"), time.Hour)
		}},
		"SetMany": {seed: "v0", do: func(ctx context.Context, s *tiered.Store) error {
			return s.SetMany(ctx, []iqkvs.SetItem{{Key: key, Value: []byte("v1")}})
		}},
		"SetManyWithAnExpiry": {seed: "v0", do: func(ctx context.Context, s *tiered.Store) error {
			return s.SetMany(ctx, []iqkvs.SetItem{{Key: key, Value: []byte("v1"), TTL: time.Hour}})
		}},
		"Swap": {seed: "v0", do: func(ctx context.Context, s *tiered.Store) error {
			_, _, err := s.Swap(ctx, key, []byte("v1"), iqkvs.WriteOptions{})
			return err
		}},
		"Create": {do: func(ctx context.Context, s *tiered.Store) error {
			return written(s.Create(ctx, key, []byte("v1"), iqkvs.WriteOptions{}))
		}},
		"Replace": {seed: "v0", do: func(ctx context.Context, s *tiered.Store) error {
			return written(s.Replace(ctx, key, []byte("v1"), iqkvs.WriteOptions{}))
		}},
		"CompareAndSwap": {seed: "v0", do: func(ctx context.Context, s *tiered.Store) error {
			vv, found, err := s.GetVersioned(ctx, key)
			if err != nil || !found {
				return errors.Join(errNotWritten, err)
			}
			swapped, _, err := s.CompareAndSwap(ctx, key, vv.Version, []byte("v1"), iqkvs.WriteOptions{})
			return written(swapped, err)
		}},
		"CompareAndSwapValue": {seed: "v0", do: func(ctx context.Context, s *tiered.Store) error {
			return written(s.CompareAndSwapValue(ctx, key, []byte("v0"), []byte("v1"), iqkvs.WriteOptions{}))
		}},
		"Increment": {do: func(ctx context.Context, s *tiered.Store) error {
			_, err := s.Increment(ctx, key, 1, 0)
			return err
		}},
		"Txn": {seed: "v0", do: func(ctx context.Context, s *tiered.Store) error {
			return s.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Set(key, []byte("v1"), iqkvs.WriteOptions{}) })
		}},
		"AtomicSetMany": {seed: "v0", do: func(ctx context.Context, s *tiered.Store) error {
			return s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: key, Value: []byte("v1")}})
		}},
	}
	behindTheTier := func(t *testing.T, ctx context.Context, l2 *kvtest.Fake) {
		t.Helper()
		if err := l2.Set(ctx, key, []byte("v2")); err != nil {
			t.Fatalf("changing the key behind the tier: %v", err)
		}
	}
	seconds := map[string]copyRaceSecond{
		"Set": {do: func(t *testing.T, ctx context.Context, s *tiered.Store, _ *kvtest.Fake, _ chan<- iqkvs.Event) {
			if err := s.Set(ctx, key, []byte("v2")); err != nil {
				t.Fatalf("the second write: %v", err)
			}
		}},
		"Delete": {do: func(t *testing.T, ctx context.Context, s *tiered.Store, _ *kvtest.Fake, _ chan<- iqkvs.Event) {
			if err := s.Delete(ctx, key); err != nil {
				t.Fatalf("the delete: %v", err)
			}
		}},
		"Touch": {expires: true, do: func(t *testing.T, ctx context.Context, s *tiered.Store, _ *kvtest.Fake, _ chan<- iqkvs.Event) {
			if _, err := s.Touch(ctx, key, time.Second); err != nil {
				t.Fatalf("Touch: %v", err)
			}
		}},
		"GetAndTouch": {expires: true, do: func(t *testing.T, ctx context.Context, s *tiered.Store, _ *kvtest.Fake, _ chan<- iqkvs.Event) {
			if _, _, err := s.GetAndTouch(ctx, key, time.Second); err != nil {
				t.Fatalf("GetAndTouch: %v", err)
			}
		}},
		"DeletePrefix": {do: func(t *testing.T, ctx context.Context, s *tiered.Store, _ *kvtest.Fake, _ chan<- iqkvs.Event) {
			if err := s.DeletePrefix(ctx, key); err != nil {
				t.Fatalf("DeletePrefix: %v", err)
			}
		}},
		"Clear": {do: func(t *testing.T, ctx context.Context, s *tiered.Store, _ *kvtest.Fake, _ chan<- iqkvs.Event) {
			if err := s.Clear(ctx); err != nil {
				t.Fatalf("Clear: %v", err)
			}
		}},
		"Invalidate": {do: func(t *testing.T, ctx context.Context, s *tiered.Store, l2 *kvtest.Fake, _ chan<- iqkvs.Event) {
			behindTheTier(t, ctx, l2)
			if err := s.Invalidate(ctx, key); err != nil {
				t.Fatalf("Invalidate: %v", err)
			}
		}},
		"AnotherKeyInTheStripe": {do: func(t *testing.T, ctx context.Context, s *tiered.Store, _ *kvtest.Fake, _ chan<- iqkvs.Event) {
			if err := s.Set(ctx, inTheSameStripe(t, s, key), []byte("v2")); err != nil {
				t.Fatalf("the write to another key: %v", err)
			}
		}},
		"FeedEvent": {feed: true, do: func(t *testing.T, ctx context.Context, s *tiered.Store, l2 *kvtest.Fake, events chan<- iqkvs.Event) {
			behindTheTier(t, ctx, l2)
			before := s.Invalidations()
			events <- iqkvs.Event{Type: iqkvs.EventPut, Key: key}
			awaitInvalidation(t, s, before)
		}},
	}
	policies := map[string][]tiered.Option{
		"Through":        nil,
		"ThroughBounded": {tiered.WithL1TTL(time.Hour)},
		"Around":         {tiered.WithWritePolicy(tiered.WriteAround)},
	}
	for firstName, first := range firsts {
		for secondName, second := range seconds {
			for policy, opts := range policies {
				t.Run(firstName+"/"+secondName+"/"+policy, func(t *testing.T) {
					ctx := testutil.CleanupContext(t)
					clock := kvtest.NewClock()
					o := keeping
					o.Clock = clock
					l1 := kvtest.NewFake(o)
					l2 := &appliedThenHeldL2{Fake: kvtest.NewFake(o), after: newHold()}
					if first.seed != "" {
						for _, tier := range []iqkvs.Store{l1, l2.Fake} {
							if err := tier.Set(ctx, key, []byte(first.seed)); err != nil {
								t.Fatalf("seeding the tiers: %v", err)
							}
						}
					}
					events := make(chan iqkvs.Event)
					all := append([]tiered.Option{tiered.WithClock(clock)}, opts...)
					if second.feed {
						all = append(all, tiered.WithInvalidationFeed(sentFeed(events)))
					}
					store := tiered.Wrap(l1, l2, all...)
					defer closeStore(t, store)

					l2.after.arm()
					firstDone := eventually(func() error { return first.do(ctx, store) })
					l2.after.reached(t)
					second.do(t, ctx, store, l2.Fake, events)
					l2.after.let()
					settled(t, "the first write", firstDone)

					if second.expires {
						clock.Advance(2 * time.Second)
					}
					wantAsL2(t, store, l2.Fake, key)
				})
			}
		}
	}
}

// TestAWriteL2TookSucceedsWhereItsChangeToL1Fails is a write-through write
// that L2 has applied and whose caller's context ends before the write changes
// L1, over an L1 that refuses a change under an ended context. L2 took the
// write, and a write committed where this store's acknowledgement says it is
// returns success whatever L1 then does, as it always did where L1 failed the
// copy. Where a write to another key sharing the lock had moved the count
// meanwhile, the removal made in the copy's place returned L1's failure, the
// context's error, unclassified and not ambiguous, for a write L2 had taken.
func TestAWriteL2TookSucceedsWhereItsChangeToL1Fails(t *testing.T) {
	const key = "k"
	for _, moved := range []bool{false, true} {
		name := "Copy"
		if moved {
			name = "RemovalAfterAnotherKeysChange"
		}
		t.Run(name, func(t *testing.T) {
			l1 := kvtest.NewFake(keeping)
			l2 := &appliedThenHeldL2{Fake: kvtest.NewFake(keeping), after: newHold()}
			store := tiered.Wrap(l1, l2)
			defer closeStore(t, store)

			ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
			l2.after.arm()
			done := eventually(func() error { return store.Set(ctx, key, []byte("v1")) })
			l2.after.reached(t)
			if moved {
				if err := store.Set(testutil.CleanupContext(t), inTheSameStripe(t, store, key), []byte("v2")); err != nil {
					t.Fatalf("the write to another key: %v", err)
				}
			}
			cancel()
			l2.after.let()
			settled(t, "a write L2 took", done)
			wantValue(t, "L2 after the write", l2.Fake, key, "v1")
		})
	}
}
