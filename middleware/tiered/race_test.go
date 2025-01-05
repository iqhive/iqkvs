package tiered_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/tiered"
)

// TestAFillDoesNotOverwriteAWaitingWrite is a read that falls through to L2
// while a write-back write of the same key is made.
//
// The read's fill read L2's old value, the write put the new one in L1 and
// recorded it as waiting, and the fill then wrote the old value over it. A
// read then returned the old value, and once L1's entry for it expired, which
// it did under the bound or under L2's own expiry, the next read found the
// key waiting and absent from L1, forgot the write, and the flush left it out:
// an acknowledged write lost over two tiers that evict nothing.
func TestAFillDoesNotOverwriteAWaitingWrite(t *testing.T) {
	cases := []struct {
		name string
		opts []tiered.Option
		// seed puts the old value into L2.
		seed func(ctx context.Context, l2 *heldStore) error
	}{
		{
			name: "UnderTheBound",
			opts: []tiered.Option{tiered.WithL1TTL(50 * time.Millisecond)},
			seed: func(ctx context.Context, l2 *heldStore) error {
				return l2.Fake.Set(ctx, "k", []byte("old"))
			},
		},
		{
			name: "UnderL2sExpiry",
			seed: func(ctx context.Context, l2 *heldStore) error {
				return l2.SetTTL(ctx, "k", []byte("old"), 2*time.Second)
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			clock := kvtest.NewClock()
			strictOpts := keeping
			strictOpts.Clock = clock
			l2 := &heldStore{Fake: kvtest.NewFake(strictOpts), get: newHold()}
			if err := c.seed(ctx, l2); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(kvtest.NewFake(strictOpts), l2,
				append([]tiered.Option{tiered.WithWriteBack(8)}, c.opts...)...)
			defer closeStore(t, store)

			l2.get.arm()
			read := eventually(func() error {
				_, _, err := store.Get(ctx, "k")
				return err
			})
			l2.get.reached(t)
			if err := store.Set(ctx, "k", []byte("new")); err != nil {
				t.Fatalf("setting: %v", err)
			}
			l2.get.let()
			settled(t, "the racing read", read)

			wantValue(t, "straight after the race", store, "k", "new")
			clock.Advance(3 * time.Second)
			wantValue(t, "after the old value's L1 entry would have expired", store, "k", "new")
			if err := store.Flush(ctx); err != nil {
				t.Fatalf("flushing: %v", err)
			}
			wantValue(t, "L2 after the flush", l2.Fake, "k", "new")
		})
	}
}

// TestAFillDoesNotOverwriteAWriteBeingFlushed is the same race with a flush
// in it: the write has been taken from the pending map by a flush when the
// fill that read L2's old value lands, while the flush is still writing it to
// L2 or after the flush has finished.
//
// Before either case was closed, the fill wrote the old value over the new one
// in L1, the flush put the new one in L2, and L1 went on serving the old one,
// which with no bound and no expiry on the old value was for ever. While the
// flush is writing, the write still counts as waiting, because the pending
// check asks the flush's writes too. Once the flush has finished nothing is
// waiting, and what keeps the fill out is the change the write counted in the
// key's stripe when it put its value in L1.
func TestAFillDoesNotOverwriteAWriteBeingFlushed(t *testing.T) {
	for _, c := range []struct {
		name string
		// finished says whether the flush finishes before the fill is let go.
		finished bool
	}{
		{name: "WhileTheFlushWrites"},
		{name: "AfterTheFlush", finished: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l2 := &heldStore{Fake: kvtest.NewFake(keeping), get: newHold(), set: newHold()}
			if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
			defer closeStore(t, store)

			l2.get.arm()
			read := eventually(func() error {
				_, _, err := store.Get(ctx, "k")
				return err
			})
			l2.get.reached(t)
			if err := store.Set(ctx, "k", []byte("new")); err != nil {
				t.Fatalf("setting: %v", err)
			}
			switch {
			case c.finished:
				if err := store.Flush(ctx); err != nil {
					t.Fatalf("flushing: %v", err)
				}
				l2.get.let()
				settled(t, "the racing read", read)
			default:
				l2.set.arm()
				flush := eventually(func() error { return store.Flush(ctx) })
				l2.set.reached(t)
				l2.get.let()
				settled(t, "the racing read", read)
				l2.set.let()
				settled(t, "the flush", flush)
			}

			wantValue(t, "after the flush", store, "k", "new")
		})
	}
}

// TestAReadDuringAFlushDoesNotBringBackAWaitingDelete is a read of a key
// deleted under write-back, made while a flush is telling L2 about the delete.
//
// The flush had taken the delete from the pending map, so the read found
// nothing waiting, fell through to L2, which still held the value, returned
// it, and filled L1 with it. After the flush L2 no longer had the key and L1
// went on serving it, with no bound and no expiry for ever. Pending, which is
// what the store would lose if the process ended, did not count the delete
// either while the flush was writing it.
func TestAReadDuringAFlushDoesNotBringBackAWaitingDelete(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l2 := &heldStore{Fake: kvtest.NewFake(keeping), del: newHold()}
	if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)

	if err := store.Delete(ctx, "k"); err != nil {
		t.Fatalf("deleting: %v", err)
	}
	l2.del.arm()
	flush := eventually(func() error { return store.Flush(ctx) })
	l2.del.reached(t)
	if n := store.Pending(); n != 1 {
		t.Errorf("during the flush of one delete Pending says %d, want 1: L2 does not have it yet", n)
	}
	if _, found, err := store.Get(ctx, "k"); err != nil || found {
		t.Errorf("a key deleted before the read was read during the flush: found=%v err=%v", found, err)
	}
	l2.del.let()
	settled(t, "the flush", flush)
	if n := store.Pending(); n != 0 {
		t.Errorf("after the flush Pending says %d, want 0", n)
	}

	if _, found, err := store.Get(ctx, "k"); err != nil || found {
		t.Errorf("a key deleted and flushed was read after the flush: found=%v err=%v", found, err)
	}
}

// TestAnExpiryCallDoesNotRemoveAWaitingWrite is Touch, Persist and
// GetAndTouch under write-back, with a write of the same key made while L2 is
// answering them.
//
// Each settles, asks L2, and then removes the key from L1, and GetAndTouch
// fills it again with what L2 returned. A write made after the settle was
// waiting in L1 when that happened: the removal took it out of L1, a read
// then forgot it, and the flush left it out; GetAndTouch's fill put L2's
// older value over it.
func TestAnExpiryCallDoesNotRemoveAWaitingWrite(t *testing.T) {
	cases := []struct {
		name string
		held func(*heldStore) *hold
		call func(ctx context.Context, s *tiered.Store) error
	}{
		{
			name: "Touch",
			held: func(h *heldStore) *hold { return h.touch },
			call: func(ctx context.Context, s *tiered.Store) error {
				_, err := s.Touch(ctx, "k", time.Hour)
				return err
			},
		},
		{
			name: "Persist",
			held: func(h *heldStore) *hold { return h.persist },
			call: func(ctx context.Context, s *tiered.Store) error {
				_, err := s.Persist(ctx, "k")
				return err
			},
		},
		{
			name: "GetAndTouch",
			held: func(h *heldStore) *hold { return h.getAndTouch },
			call: func(ctx context.Context, s *tiered.Store) error {
				_, _, err := s.GetAndTouch(ctx, "k", time.Hour)
				return err
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			clock := kvtest.NewClock()
			strictOpts := keeping
			strictOpts.Clock = clock
			l2 := &heldStore{
				Fake:  kvtest.NewFake(strictOpts),
				touch: newHold(), persist: newHold(), getAndTouch: newHold(),
			}
			if err := l2.SetTTL(ctx, "k", []byte("old"), time.Minute); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(kvtest.NewFake(strictOpts), l2, tiered.WithWriteBack(8))
			defer closeStore(t, store)

			h := c.held(l2)
			h.arm()
			call := eventually(func() error { return c.call(ctx, store) })
			h.reached(t)
			if err := store.Set(ctx, "k", []byte("new")); err != nil {
				t.Fatalf("setting: %v", err)
			}
			h.let()
			settled(t, c.name, call)

			wantValue(t, "after "+c.name+" returned", store, "k", "new")
			clock.Advance(2 * time.Hour)
			wantValue(t, "after "+c.name+"'s expiry would have passed", store, "k", "new")
			if err := store.Flush(ctx); err != nil {
				t.Fatalf("flushing: %v", err)
			}
			wantValue(t, "L2 after the flush", l2.Fake, "k", "new")
		})
	}
}

// TestAnExpiryCallHoldsTheNextWriteOut is Touch under write-back removing
// the key from L1, with a write of the key made after Touch has found nothing
// waiting and before its removal lands.
//
// Touch checks and removes under the key's lock, so the write goes after it.
// A Touch that did not hold the lock across both removed the write's value
// from L1 after the write had recorded it, and a read then took it to be gone.
func TestAnExpiryCallHoldsTheNextWriteOut(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l1 := &heldStore{Fake: kvtest.NewFake(keeping), del: newHold()}
	l2 := kvtest.NewFake(keeping)
	if err := l2.SetTTL(ctx, "k", []byte("old"), time.Minute); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)

	l1.del.arm()
	touching := eventually(func() error {
		_, err := store.Touch(ctx, "k", time.Hour)
		return err
	})
	l1.del.reached(t)
	writing := eventually(func() error { return store.Set(ctx, "k", []byte("new")) })
	finished, err := overtaking(writing)
	l1.del.let()
	settled(t, "Touch", touching)
	switch {
	case finished:
		if err != nil {
			t.Fatalf("setting: %v", err)
		}
	default:
		settled(t, "the write", writing)
	}

	wantValue(t, "after Touch and the write", store, "k", "new")
	if err := store.Flush(ctx); err != nil {
		t.Fatalf("flushing: %v", err)
	}
	wantValue(t, "L2 after the flush", l2, "k", "new")
}

// TestAReadThatMissedL1DoesNotForgetAWriteMadeSince is a read that found
// nothing in L1 while a write-back write of the same key was being made.
//
// The read then found the write waiting, took L1's miss as the write having
// gone, and forgot it, although L1 had had it since just after the read
// looked. L1 went on serving it, the flush left it out, and L2 never had it.
func TestAReadThatMissedL1DoesNotForgetAWriteMadeSince(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l1 := &heldStore{Fake: kvtest.NewFake(keeping), get: newHold()}
	l2 := kvtest.NewFake(keeping)
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(8))
	defer closeStore(t, store)

	l1.get.arm()
	read := eventually(func() error {
		_, _, err := store.Get(ctx, "k")
		return err
	})
	l1.get.reached(t)
	if err := store.Set(ctx, "k", []byte("new")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	l1.get.let()
	settled(t, "the racing read", read)

	if err := store.Flush(ctx); err != nil {
		t.Fatalf("flushing: %v", err)
	}
	wantValue(t, "L2 after the flush", l2, "k", "new")
}

// TestAWriteWaitsForAFillThatHasChecked is a write-back write of a key made
// while a fill that has found nothing changed is writing L1.
//
// The fill checks and writes under the key's lock, so the write, which holds
// the same lock from its L1 write to its record in the pending map, goes after
// it. A write that did not take the lock put its value in L1 and recorded it
// between the fill's check and the fill's write, and the fill's older value
// then sat over it in L1.
func TestAWriteWaitsForAFillThatHasChecked(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l1 := &heldStore{Fake: kvtest.NewFake(keeping), set: newHold()}
	l2 := kvtest.NewFake(keeping)
	if err := l2.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)

	l1.set.arm()
	read := eventually(func() error {
		_, _, err := store.Get(ctx, "k")
		return err
	})
	l1.set.reached(t)
	writing := eventually(func() error { return store.Set(ctx, "k", []byte("new")) })
	finished, err := overtaking(writing)
	l1.set.let()
	settled(t, "the racing read", read)
	switch {
	case finished:
		if err != nil {
			t.Fatalf("setting: %v", err)
		}
	default:
		settled(t, "the write", writing)
	}

	wantValue(t, "after the fill and the write", store, "k", "new")
}

// TestAWriteRecordsItselfUnderTheLockItWroteL1Under is a write-back write held
// after its write to L1 and before its record in the pending map, with a fill
// or an expiry call's removal of the same key made meanwhile.
//
// The write holds the key's lock from its L1 write to its record, and the fill
// and the removal each wait for it. A write that let the lock go between the
// two let a fill that read L2 before the write put L2's older value over its
// own, or let Touch, having found nothing waiting, take its value out of L1,
// and then recorded itself: the pending map said the write was waiting for a
// value L1 did not have, a read served the older value or took the write to
// be gone, and the flush left it out.
func TestAWriteRecordsItselfUnderTheLockItWroteL1Under(t *testing.T) {
	cases := []struct {
		name string
		// before starts the other call, before the write, if it has to have
		// begun by then; during starts it while the write is held.
		before, during func(t *testing.T, ctx context.Context, s *tiered.Store, l2 *heldStore) func() error
	}{
		{
			name: "AFill",
			before: func(t *testing.T, ctx context.Context, s *tiered.Store, l2 *heldStore) func() error {
				l2.get.arm()
				read := eventually(func() error {
					_, _, err := s.Get(ctx, "k")
					return err
				})
				l2.get.reached(t)
				return func() error {
					l2.get.let()
					return <-read
				}
			},
		},
		{
			name: "AnExpiryCall",
			during: func(_ *testing.T, ctx context.Context, s *tiered.Store, _ *heldStore) func() error {
				return func() error {
					_, err := s.Touch(ctx, "k", time.Hour)
					return err
				}
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l2 := &heldStore{Fake: kvtest.NewFake(keeping), get: newHold()}
			if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
			defer closeStore(t, store)
			recording := newHold()
			tiered.HoldRecording(store, recording.pass)

			var other func() error
			if c.before != nil {
				other = c.before(t, ctx, store, l2)
			}
			recording.arm()
			writing := eventually(func() error { return store.Set(ctx, "k", []byte("new")) })
			recording.reached(t)
			if c.during != nil {
				other = c.during(t, ctx, store, l2)
			}
			calling := eventually(other)
			finished, err := overtaking(calling)
			recording.let()
			settled(t, "the write", writing)
			switch {
			case finished:
				if err != nil {
					t.Fatalf("the other call: %v", err)
				}
			default:
				settled(t, "the other call", calling)
			}

			wantValue(t, "after the write and the other call", store, "k", "new")
			if err := store.Flush(ctx); err != nil {
				t.Fatalf("flushing: %v", err)
			}
			wantValue(t, "L2 after the flush", l2.Fake, "k", "new")
		})
	}
}

// TestAReadThatForgetsAWriteHoldsTheNextWriteOut is a read that has found a
// waiting write gone from L1, with a new write of the key made before it
// forgets the old one, or, where the old one's expiry has passed, before it
// turns the old one into a waiting delete.
//
// The read asks L1 and decides under the key's lock, so the new write goes
// after it. A read that did not hold the lock found the first write gone, the
// new write then put its value in L1 and recorded it, and the read forgot the
// record, which was now the new write's: L1 served the new value and the flush
// left it out. The first write's expiry passing on the tier's clock would have
// the read turn the new write into a delete instead.
func TestAReadThatForgetsAWriteHoldsTheNextWriteOut(t *testing.T) {
	cases := []struct {
		name string
		// lose takes the first write out of L1.
		lose func(ctx context.Context, clock *kvtest.Clock, l1 *heldStore) error
	}{
		{
			name: "Evicted",
			lose: func(ctx context.Context, _ *kvtest.Clock, l1 *heldStore) error {
				return l1.Fake.Delete(ctx, "k")
			},
		},
		{
			name: "Expired",
			lose: func(_ context.Context, clock *kvtest.Clock, _ *heldStore) error {
				clock.Advance(2 * time.Second)
				return nil
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			clock := kvtest.NewClock()
			o := keeping
			o.Clock = clock
			l1 := &heldStore{Fake: kvtest.NewFake(o), get: newHold()}
			l2 := kvtest.NewFake(o)
			store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64), tiered.WithClock(clock))
			defer closeStore(t, store)

			if err := store.SetTTL(ctx, "k", []byte("first"), time.Second); err != nil {
				t.Fatalf("setting: %v", err)
			}
			if err := c.lose(ctx, clock, l1); err != nil {
				t.Fatalf("taking the write out of L1: %v", err)
			}

			// The read's first look at L1 goes through; its second, under the
			// lock, is held after it has found the first write gone.
			l1.get.armAfter(1)
			read := eventually(func() error {
				_, _, err := store.Get(ctx, "k")
				return err
			})
			l1.get.reached(t)
			writing := eventually(func() error { return store.Set(ctx, "k", []byte("second")) })
			finished, err := overtaking(writing)
			l1.get.let()
			settled(t, "the racing read", read)
			switch {
			case finished:
				if err != nil {
					t.Fatalf("setting again: %v", err)
				}
			default:
				settled(t, "the write", writing)
			}

			if err := store.Flush(ctx); err != nil {
				t.Fatalf("flushing: %v", err)
			}
			wantValue(t, "L2 after the flush", l2, "k", "second")
		})
	}
}

// TestAReadJudgesTheWriteWaitingOnceItHasTheLock is a read that found one
// write of a key waiting, and then waited for the key's lock while a delete of
// the key held it.
//
// The read looks for a waiting write without the lock first, and asks again
// under it. By the time it has the lock the delete is the write waiting, and
// the read must judge that one: a read that went on with its first look found
// the earlier write's value gone from L1, forgot the record, which was now the
// delete's, and the flush left the delete out, so L2's value came back. The
// earlier write is taken out of L1 before its expiry, as an evicting L1 would,
// because a write whose expiry has passed is turned into a delete and not
// forgotten, which would leave the delete in place whichever write the read
// judged.
func TestAReadJudgesTheWriteWaitingOnceItHasTheLock(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()
	o := keeping
	o.Clock = clock
	l1 := &heldStore{Fake: kvtest.NewFake(o), del: newHold()}
	l2 := kvtest.NewFake(o)
	if err := l2.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64), tiered.WithClock(clock))
	defer closeStore(t, store)

	// A waiting write whose value L1 no longer has.
	if err := store.SetTTL(ctx, "k", []byte("first"), time.Second); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if err := l1.Fake.Delete(ctx, "k"); err != nil {
		t.Fatalf("taking the write out of L1: %v", err)
	}

	l1.del.arm()
	deleting := eventually(func() error { return store.Delete(ctx, "k") })
	l1.del.reached(t)
	read := eventually(func() error {
		_, _, err := store.Get(ctx, "k")
		return err
	})
	finished, err := overtaking(read)
	l1.del.let()
	settled(t, "the delete", deleting)
	switch {
	case finished:
		if err != nil {
			t.Fatalf("the racing read: %v", err)
		}
	default:
		settled(t, "the racing read", read)
	}

	if err := store.Flush(ctx); err != nil {
		t.Fatalf("flushing: %v", err)
	}
	wantAbsent(t, "L2 after the flush", l2, "k")
	wantAbsent(t, "a read through the tier after the flush", store, "k")
}

// TestDeletePrefixFlushesWhatWasWaitingWhenItBegan is a write-back write under
// the prefix, made and returned before DeletePrefix began, over an L1 that
// deletes by prefix, with nothing reading the key before the next flush.
//
// DeletePrefix flushes first so that L2's delete covers what was waiting.
// Without that flush the write stayed waiting after L1 had lost it, nothing
// read it, and the next flush wrote it to L2 after the prefix had been deleted.
func TestDeletePrefixFlushesWhatWasWaitingWhenItBegan(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l2 := kvtest.NewFake(keeping)
	store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)

	if err := store.Set(ctx, "p/a", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if err := store.DeletePrefix(ctx, "p/"); err != nil {
		t.Fatalf("deleting the prefix: %v", err)
	}
	if err := store.Flush(ctx); err != nil {
		t.Fatalf("flushing: %v", err)
	}
	wantAbsent(t, "L2 after DeletePrefix and a flush", l2, "p/a")
	wantAbsent(t, "a read after DeletePrefix and a flush", store, "p/a")
}

// TestDeletePrefixFlushesAgainOnceItHoldsEveryLock is a write-back write of a
// key outside the prefix whose L1 write is under way when DeletePrefix, over
// an L1 that cannot delete by prefix, has made its first flush and is taking
// every key's lock.
//
// The write records itself after the first flush, so only the second, made
// under every lock, sends it to L2 before L1 is emptied. Without the second
// flush it was waiting when L1 was emptied, a read took it to be gone, and the
// flush left it out.
func TestDeletePrefixFlushesAgainOnceItHoldsEveryLock(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	withoutPrefixDelete := keeping
	withoutPrefixDelete.Withhold = iqkvs.CapPrefixDelete
	l1 := &heldStore{Fake: kvtest.NewFake(withoutPrefixDelete), without: iqkvs.CapPrefixDelete, set: newHold()}
	l2 := kvtest.NewFake(keeping)
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)

	l1.set.arm()
	writing := eventually(func() error { return store.Set(ctx, "q", []byte("new")) })
	l1.set.reached(t)
	deleting := eventually(func() error { return store.DeletePrefix(ctx, "p/") })
	finished, err := overtaking(deleting)
	l1.set.let()
	settled(t, "the write", writing)
	switch {
	case finished:
		if err != nil {
			t.Fatalf("deleting the prefix: %v", err)
		}
	default:
		settled(t, "DeletePrefix", deleting)
	}

	wantValue(t, "after DeletePrefix of another prefix", store, "q", "new")
	if err := store.Flush(ctx); err != nil {
		t.Fatalf("flushing: %v", err)
	}
	wantValue(t, "L2 after the flush", l2, "q", "new")
}

// TestDeletePrefixDropsWhatL2RefusesForGoodAtItsSecondFlush is the same write
// with L2 refusing it for good, as invalid.
//
// The second flush is made with every key's lock held, so it cannot take the
// dropped write out of L1 as a flush does once it has let go of the flush
// lock, by taking the key's lock: that would wait for DeletePrefix itself. It
// takes the write out of L1 under the locks it holds. DeletePrefix has not
// run, and says so, as an error that may be retried at once with the drop's
// report under it. Before a refusal for good was dropped, the write stayed
// waiting, and every flush after, and every DeletePrefix, failed with L2's
// refusal; then DeletePrefix returned the drop's report, never to be retried,
// though the same call made again ran. And where DeletePrefix's context ended
// as L2 refused the write, the removal from L1 failed under it, and L1 went
// on serving the dropped value.
func TestDeletePrefixDropsWhatL2RefusesForGoodAtItsSecondFlush(t *testing.T) {
	for _, ends := range []bool{false, true} {
		name := "ContextLives"
		if ends {
			name = "ContextEnds"
		}
		t.Run(name, func(t *testing.T) {
			bg := testutil.CleanupContext(t)
			ctx, cancel := context.WithCancel(bg)
			defer cancel()
			withoutPrefixDelete := keeping
			withoutPrefixDelete.Withhold = iqkvs.CapPrefixDelete
			l1 := &heldStore{Fake: kvtest.NewFake(withoutPrefixDelete), without: iqkvs.CapPrefixDelete, set: newHold()}
			l2 := &refusingL2{Fake: kvtest.NewFake(keeping), key: "q"}
			if ends {
				l2.refused = cancel
			}
			if err := l2.Fake.Set(bg, "q", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64))
			defer closeStore(t, store)

			l1.set.arm()
			writing := eventually(func() error { return store.Set(bg, "q", []byte("new")) })
			l1.set.reached(t)
			deleting := eventually(func() error { return store.DeletePrefix(ctx, "p/") })
			finished, err := overtaking(deleting)
			l1.set.let()
			settled(t, "the write", writing)
			if !finished {
				select {
				case err = <-deleting:
				case <-time.After(5 * time.Second):
					t.Fatal("DeletePrefix did not return within five seconds")
				}
			}
			switch {
			case err == nil || !errors.Is(err, iqkvs.ErrInvalidKey):
				t.Errorf("DeletePrefix did not report the write its flush dropped: %v", err)
			case !iqkvs.IsRetryable(err):
				t.Errorf("DeletePrefix, which did not run, said a retry cannot help: %v", err)
			case errors.Is(err, context.Canceled):
				t.Errorf("taking the dropped write out of L1 failed: %v", err)
			}

			if n := store.Pending(); n != 0 {
				t.Errorf("%d writes are waiting after the flush, want 0", n)
			}
			wantNoDropNumbersKept(t, store)
			wantValue(t, "a read after DeletePrefix", store, "q", "old")
			if err := store.DeletePrefix(bg, "p/"); err != nil {
				t.Errorf("DeletePrefix again: %v", err)
			}
			if err := store.Flush(bg); err != nil {
				t.Errorf("flushing: %v", err)
			}
			wantValue(t, "a read after the flush", store, "q", "old")
		})
	}
}

// TestDeletePrefixWhoseSecondFlushFailsToTakeADropOutOfL1IsClassifiedByThat
// is the same write with L2 refusing it for good, and L1 failing to take it
// out once the second flush has dropped it.
//
// DeletePrefix does not run, and its error is classified by L1's failure,
// after which a retry may help, and not as the conflict of an operation whose
// flush did nothing worse than drop writes: L1 may serve the dropped value
// until the next flush makes the removal again, which DeletePrefix made again
// does in its first flush.
func TestDeletePrefixWhoseSecondFlushFailsToTakeADropOutOfL1IsClassifiedByThat(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	withoutPrefixDelete := keeping
	withoutPrefixDelete.Withhold = iqkvs.CapPrefixDelete
	l1 := &heldStore{Fake: kvtest.NewFake(withoutPrefixDelete), without: iqkvs.CapPrefixDelete, set: newHold()}
	l2 := &refusingL2{Fake: kvtest.NewFake(keeping), key: "q"}
	if err := l2.Fake.Set(ctx, "q", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)
	l1.failDelete.Store(true)

	l1.set.arm()
	writing := eventually(func() error { return store.Set(ctx, "q", []byte("new")) })
	l1.set.reached(t)
	deleting := eventually(func() error { return store.DeletePrefix(ctx, "p/") })
	finished, err := overtaking(deleting)
	l1.set.let()
	settled(t, "the write", writing)
	if !finished {
		select {
		case err = <-deleting:
		case <-time.After(5 * time.Second):
			t.Fatal("DeletePrefix did not return within five seconds")
		}
	}
	var opErr *iqkvs.OpError
	switch {
	case err == nil:
		t.Fatal("DeletePrefix, whose second flush failed to take a dropped write out of L1, reported nothing")
	case !errors.As(err, &opErr) || opErr.Kind != iqkvs.KindNotAvailable:
		t.Errorf("the error is not classified by L1's failure: %v", err)
	case errors.Is(err, iqkvs.ErrConflict):
		t.Errorf("the error says the flush did nothing worse than drop writes: %v", err)
	case !errors.Is(err, iqkvs.ErrUnavailable) || !errors.Is(err, iqkvs.ErrInvalidKey):
		t.Errorf("the error does not carry L1's failure and the drop: %v", err)
	}

	if err := store.DeletePrefix(ctx, "p/"); err != nil {
		t.Errorf("DeletePrefix again, whose first flush makes the removal again: %v", err)
	}
	wantValue(t, "a read after DeletePrefix again", store, "q", "old")
}

// TestExistsOverAnL1WithoutExistsDoesNotForgetAWaitingWrite is Exists under
// write-back over an L1 that cannot answer it.
//
// Exists skipped L1 when L1 had no Exists of its own, found the write waiting,
// and took that as L1 having lost it: it answered absent for a key L1 held and
// forgot the write, so the flush left it out.
func TestExistsOverAnL1WithoutExistsDoesNotForgetAWaitingWrite(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	withoutExists := keeping
	withoutExists.Withhold = iqkvs.CapExists
	l2 := kvtest.NewFake(keeping)
	store := tiered.Wrap(kvtest.NewFake(withoutExists), l2, tiered.WithWriteBack(8))
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("new")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if found, err := store.Exists(ctx, "k"); err != nil || !found {
		t.Errorf("a key written and waiting for the flush is reported absent: found=%v err=%v", found, err)
	}
	if err := store.Flush(ctx); err != nil {
		t.Fatalf("flushing: %v", err)
	}
	wantValue(t, "L2 after the flush", l2, "k", "new")
}

// TestAnL1ReadErrorDoesNotForgetAWaitingWrite is a read of a waiting write
// that L1 failed to answer.
//
// A failed L1 read is a miss everywhere else in this wrapper, because L2 has
// the value. For a waiting write it is not: the read took the failure as L1
// having lost the write, reported the key absent and forgot the write, and the
// flush left it out, although L1 still had it.
func TestAnL1ReadErrorDoesNotForgetAWaitingWrite(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l1 := &heldStore{Fake: kvtest.NewFake(keeping)}
	l2 := kvtest.NewFake(keeping)
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(8))
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("new")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	l1.failGet.Store(true)
	if _, found, err := store.Get(ctx, "k"); err == nil && !found {
		t.Error("a waiting write whose L1 read failed was reported absent")
	}
	if err := store.Flush(ctx); err != nil {
		t.Fatalf("flushing: %v", err)
	}
	wantValue(t, "L2 after the flush", l2, "k", "new")
}

// TestFlushesReachL2InTheOrderTheyTookTheirWrites is two flushes of two
// writes of one key, the second made while the first flush was writing.
//
// Nothing kept the flushes apart, so the second could write the newer value
// to L2 before the first wrote the older one, and L2 ended with the older
// value although both flushes had returned. L1 went on serving the newer
// value until it lost the entry, and then the store answered with the older.
func TestFlushesReachL2InTheOrderTheyTookTheirWrites(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l2 := &heldStore{Fake: kvtest.NewFake(keeping), set: newHold()}
	store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("older")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	l2.set.arm()
	first := eventually(func() error { return store.Flush(ctx) })
	l2.set.reached(t)
	if err := store.Set(ctx, "k", []byte("newer")); err != nil {
		t.Fatalf("setting again: %v", err)
	}
	second := eventually(func() error { return store.Flush(ctx) })
	finished, err := overtaking(second)
	l2.set.let()
	settled(t, "the first flush", first)
	switch {
	case finished:
		if err != nil {
			t.Fatalf("the second flush: %v", err)
		}
	default:
		settled(t, "the second flush", second)
	}
	wantValue(t, "L2 after both flushes", l2.Fake, "k", "newer")
}

// TestClearWaitsForAFlushInProgress is Clear made while a flush is writing a
// write that was made before Clear began.
//
// Clear discarded what was waiting and cleared L2, but the write the flush had
// already taken was not waiting any more, and the flush put it in L2 after
// Clear had returned. A read then found a key that had been written before the
// Clear and should have gone with it.
func TestClearWaitsForAFlushInProgress(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l2 := &heldStore{Fake: kvtest.NewFake(keeping), set: newHold()}
	store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	l2.set.arm()
	flush := eventually(func() error { return store.Flush(ctx) })
	l2.set.reached(t)
	clearing := eventually(func() error { return store.Clear(ctx) })
	finished, err := overtaking(clearing)
	l2.set.let()
	settled(t, "the flush", flush)
	switch {
	case finished:
		if err != nil {
			t.Fatalf("clearing: %v", err)
		}
	default:
		settled(t, "Clear", clearing)
	}

	if _, found, err := store.Get(ctx, "k"); err != nil || found {
		t.Errorf("a key written before Clear was read after it: found=%v err=%v", found, err)
	}
}

// TestDeletePrefixDoesNotDiscardAWriteToAnotherKey is DeletePrefix under
// write-back over an L1 that cannot delete by prefix, with a write of a key
// outside the prefix made while L2 was deleting.
//
// DeletePrefix settles, deletes from L2, and then empties L1, because L1
// cannot remove only the prefix. The write made after the settle was waiting
// in L1 when L1 was emptied: a read then forgot it and the flush left it out,
// although it was not under the prefix.
func TestDeletePrefixDoesNotDiscardAWriteToAnotherKey(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	withoutPrefixDelete := keeping
	withoutPrefixDelete.Withhold = iqkvs.CapPrefixDelete
	l2 := &heldStore{Fake: kvtest.NewFake(keeping), deletePrefix: newHold()}
	store := tiered.Wrap(kvtest.NewFake(withoutPrefixDelete), l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)

	l2.deletePrefix.arm()
	deleting := eventually(func() error { return store.DeletePrefix(ctx, "p/") })
	l2.deletePrefix.reached(t)
	writing := eventually(func() error { return store.Set(ctx, "q", []byte("new")) })
	finished, err := overtaking(writing)
	l2.deletePrefix.let()
	settled(t, "DeletePrefix", deleting)
	switch {
	case finished:
		if err != nil {
			t.Fatalf("setting: %v", err)
		}
	default:
		settled(t, "the write", writing)
	}

	wantValue(t, "after DeletePrefix returned", store, "q", "new")
	if err := store.Flush(ctx); err != nil {
		t.Fatalf("flushing: %v", err)
	}
	wantValue(t, "L2 after the flush", l2.Fake, "q", "new")
}

// TestDeletePrefixHoldsOutOnlyWhatItMust is a write-back DeletePrefix held in
// L2's prefix delete, with calls on a key outside the prefix made meanwhile.
// Each of them must return while DeletePrefix is still held.
//
// DeletePrefix held every key's lock for the whole call, whatever L1 was, and
// every read that missed L1 took its key's lock before it asked whether a
// write was waiting. So a write of any key, and a read of any key L1 did not
// have, waited for L2's prefix delete, and a reader's context did not end the
// wait. Over an L1 that deletes by prefix nothing is held now. Over one that
// cannot, the locks are still held, and a read with nothing waiting does not
// take one: a read of a key L2 does not have returns, and a read of one it has
// waits to fill L1, which the reader's context ends.
func TestDeletePrefixHoldsOutOnlyWhatItMust(t *testing.T) {
	cases := []struct {
		name                  string
		l1WithoutPrefixDelete bool
		call                  func(ctx context.Context, s *tiered.Store) error
	}{
		{
			name: "AWriteOverAnL1ThatDeletesByPrefix",
			call: func(ctx context.Context, s *tiered.Store) error { return s.Set(ctx, "w", []byte("v")) },
		},
		{
			name: "AReadOverAnL1ThatDeletesByPrefix",
			call: func(ctx context.Context, s *tiered.Store) error {
				_, _, err := s.Get(ctx, "q")
				return err
			},
		},
		{
			name:                  "AReadOfAnAbsentKeyOverAnL1ThatCannot",
			l1WithoutPrefixDelete: true,
			call: func(ctx context.Context, s *tiered.Store) error {
				_, _, err := s.Get(ctx, "absent")
				return err
			},
		},
		{
			name:                  "AReadWithADeadlineOverAnL1ThatCannot",
			l1WithoutPrefixDelete: true,
			call: func(ctx context.Context, s *tiered.Store) error {
				rctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
				defer cancel()
				_, _, err := s.Get(rctx, "q")
				if errors.Is(err, context.DeadlineExceeded) {
					return nil
				}
				return err
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l1 := keeping
			if c.l1WithoutPrefixDelete {
				l1.Withhold = iqkvs.CapPrefixDelete
			}
			l2 := &heldStore{Fake: kvtest.NewFake(keeping), deletePrefix: newHold()}
			if err := l2.Fake.Set(ctx, "q", []byte("v")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(kvtest.NewFake(l1), l2, tiered.WithWriteBack(64))
			defer closeStore(t, store)

			l2.deletePrefix.arm()
			deleting := eventually(func() error { return store.DeletePrefix(ctx, "p/") })
			l2.deletePrefix.reached(t)
			calling := eventually(func() error { return c.call(ctx, store) })
			select {
			case err := <-calling:
				if err != nil {
					t.Errorf("the call failed: %v", err)
				}
				calling = nil
			case <-time.After(5 * time.Second):
				t.Error("the call waited for DeletePrefix's L2 call")
			}
			l2.deletePrefix.let()
			settled(t, "DeletePrefix", deleting)
			if calling != nil {
				settled(t, "the call", calling)
			}
		})
	}
}

// TestPendingDuringAFlushCountsOnlyWhatL2DoesNotHave is Pending read while a
// flush of two writes has written one of them and is writing the other.
//
// Every write the flush had taken was counted until the whole flush ended, so
// Pending said two when L2 lacked one, although it is documented as the size of
// what the store would lose if the process ended.
func TestPendingDuringAFlushCountsOnlyWhatL2DoesNotHave(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l2 := &heldStore{Fake: kvtest.NewFake(keeping), set: newHold()}
	store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)

	keys := []string{"a", "b"}
	for _, key := range keys {
		if err := store.Set(ctx, key, []byte("v")); err != nil {
			t.Fatalf("setting: %v", err)
		}
	}
	l2.set.armAfter(1)
	flush := eventually(func() error { return store.Flush(ctx) })
	l2.set.reached(t)
	lacking := 0
	for _, key := range keys {
		if _, found, err := l2.Fake.Get(ctx, key); err != nil || !found {
			lacking++
		}
	}
	if n := store.Pending(); n != lacking {
		t.Errorf("during a flush L2 lacks %d of the writes and Pending says %d", lacking, n)
	}
	l2.set.let()
	settled(t, "the flush", flush)
	if n := store.Pending(); n != 0 {
		t.Errorf("after the flush Pending says %d, want 0", n)
	}
}

// TestAClearThatFailsKeepsWhatWasWaiting is Clear under write-back failing,
// because its context was cancelled before the call or because L2's Clear
// failed, with a delete and a write waiting for the flush.
//
// Clear discarded what was waiting before it asked L2 to clear, and on L2's
// failure returned without emptying L1. The waiting delete was undone: L1 did
// not have the key, nothing said L2's value should go, and reads returned it.
// The waiting write stayed in L1 and never reached L2, so it was not
// enumerated, and it was gone once L1 lost it. A call cancelled before it
// starts does nothing, and a Clear that failed has not cleared what was
// waiting.
func TestAClearThatFailsKeepsWhatWasWaiting(t *testing.T) {
	for _, c := range []struct {
		name      string
		cancelled bool
	}{
		{name: "CancelledBeforeTheCall", cancelled: true},
		{name: "L2Failed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l2 := &heldStore{Fake: kvtest.NewFake(keeping)}
			if err := l2.Fake.Set(ctx, "deleted", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
			defer closeStore(t, store)

			if err := store.Delete(ctx, "deleted"); err != nil {
				t.Fatalf("deleting: %v", err)
			}
			if err := store.Set(ctx, "written", []byte("new")); err != nil {
				t.Fatalf("setting: %v", err)
			}
			clearCtx := ctx
			switch {
			case c.cancelled:
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				clearCtx = cancelled
			default:
				l2.failClear.Store(true)
			}
			if err := store.Clear(clearCtx); err == nil {
				t.Fatal("Clear succeeded")
			}
			l2.failClear.Store(false)

			if n := store.Pending(); n != 2 {
				t.Errorf("after a Clear that failed Pending says %d, want 2", n)
			}
			wantAbsent(t, "a key deleted before a Clear that failed", store, "deleted")
			wantValue(t, "a key written before a Clear that failed", store, "written", "new")
			if err := store.Flush(ctx); err != nil {
				t.Fatalf("flushing: %v", err)
			}
			wantAbsent(t, "L2 after the flush, for the deleted key", l2.Fake, "deleted")
			wantValue(t, "L2 after the flush, for the written key", l2.Fake, "written", "new")
		})
	}
}

// TestAReadDuringAClearDoesNotBringBackAWaitingDelete is a read of a key
// deleted under write-back, made while Clear is clearing L2.
//
// Clear had taken the delete from the pending map before asking L2 to clear,
// so the read found nothing waiting, fell through to L2, which had not been
// cleared yet, and returned the value deleted before Clear began.
func TestAReadDuringAClearDoesNotBringBackAWaitingDelete(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l2 := &heldStore{Fake: kvtest.NewFake(keeping), clear: newHold()}
	if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)

	if err := store.Delete(ctx, "k"); err != nil {
		t.Fatalf("deleting: %v", err)
	}
	l2.clear.arm()
	clearing := eventually(func() error { return store.Clear(ctx) })
	l2.clear.reached(t)
	if _, found, err := store.Get(ctx, "k"); err != nil || found {
		t.Errorf("a key deleted before Clear began was read while Clear was clearing L2: found=%v err=%v",
			found, err)
	}
	l2.clear.let()
	settled(t, "Clear", clearing)
	wantAbsent(t, "a read after Clear", store, "k")
}

// TestAWriteThatRacesCloseReachesL2OrFails is a write-back write that passed
// the closed check before Close began and recorded itself after Close had
// flushed.
//
// Close's flush did not see it and nothing flushed afterwards, so the write
// returned success and never reached L2.
func TestAWriteThatRacesCloseReachesL2OrFails(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l1 := &heldStore{Fake: kvtest.NewFake(keeping), set: newHold()}
	l2 := kvtest.NewFake(keeping)
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64))

	l1.set.arm()
	writing := eventually(func() error { return store.Set(ctx, "k", []byte("new")) })
	l1.set.reached(t)
	settled(t, "Close", eventually(store.Close))
	l1.set.let()

	select {
	case err := <-writing:
		if err == nil {
			wantValue(t, "L2 after a write that raced Close returned success", l2, "k", "new")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the write did not return within five seconds")
	}
}

// TestAWriteRecordedDuringClosesFlushReachesL2OrFails is a write-back write
// that passed the closed check before Close began and records itself while
// Close's own flush is writing to L2.
//
// That flush took what was waiting before the write was among it, and nothing
// flushes after Close, so the write must see that Close has begun and flush
// itself. It sees that only if Close marks itself closed before its flush
// takes what is waiting: marked afterwards, the write returned success and
// never reached L2.
func TestAWriteRecordedDuringClosesFlushReachesL2OrFails(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l1 := &heldStore{Fake: kvtest.NewFake(keeping), set: newHold()}
	l2 := &heldStore{Fake: kvtest.NewFake(keeping), set: newHold()}
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64))

	// Something waiting, so that Close's flush has a write to make, which
	// the test holds in L2's write.
	if err := store.Set(ctx, "a", []byte("v")); err != nil {
		t.Fatalf("setting another key: %v", err)
	}
	l1.set.arm()
	writing := eventually(func() error { return store.Set(ctx, "k", []byte("new")) })
	l1.set.reached(t) // the write has passed the closed check
	l2.set.arm()
	closing := eventually(store.Close)
	l2.set.reached(t) // Close's flush has taken what was waiting
	l1.set.let()
	// The write records itself while Close's flush is still held: Pending
	// counts the key Close's flush is writing and, once it is recorded, this
	// one.
	deadline := time.Now().Add(5 * time.Second)
	for store.Pending() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("the write did not record itself within five seconds")
		}
		time.Sleep(time.Millisecond)
	}
	l2.set.let()
	settled(t, "Close", closing)

	select {
	case err := <-writing:
		if err == nil {
			wantValue(t, "L2 after a write recorded during Close's flush returned success", l2.Fake, "k", "new")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the write did not return within five seconds")
	}
}

// TestAFillDoesNotLandAfterANewerChange is the fill race under the other
// write policies, and after the changes the store makes to L1 for a key it
// cannot name.
//
// A read's fill read L2's old value; then a write-through write put the new
// value in L2 and in L1, a write-around write put it in L2 and removed L1's
// entry, a write behind the store's back was followed by an Invalidate, or a
// Clear or a DeletePrefix removed the key from both tiers; and the fill then
// wrote the old value into L1. The next read through the same handle returned
// the old value, or the deleted one, for as long as L1 kept the entry, which
// with no bound and a value with no expiry was for ever.
//
// Clear and DeletePrefix change L1 without naming the key, so they count a
// change in every stripe; under write-back a DeletePrefix over an L1 that
// cannot delete by prefix holds every stripe instead, and counts each change
// as it lets go. Each case fails without the count it names.
func TestAFillDoesNotLandAfterANewerChange(t *testing.T) {
	set := func(ctx context.Context, s *tiered.Store, _ *kvtest.Fake) error {
		return s.Set(ctx, "p/k", []byte("new"))
	}
	deletePrefix := func(ctx context.Context, s *tiered.Store, _ *kvtest.Fake) error {
		return s.DeletePrefix(ctx, "p/")
	}
	cases := []struct {
		name   string
		policy []tiered.Option
		// l1WithoutPrefixDelete builds L1 without a prefix delete of its own.
		l1WithoutPrefixDelete bool
		change                func(ctx context.Context, s *tiered.Store, l2 *kvtest.Fake) error
		// want is what the next read finds, and empty for absent.
		want string
	}{
		{name: "WriteThrough", change: set, want: "new"},
		{
			name:   "WriteAround",
			policy: []tiered.Option{tiered.WithWritePolicy(tiered.WriteAround)},
			change: set,
			want:   "new",
		},
		{
			name: "Invalidate",
			change: func(ctx context.Context, s *tiered.Store, l2 *kvtest.Fake) error {
				if err := l2.Set(ctx, "p/k", []byte("new")); err != nil {
					return err
				}
				return s.Invalidate(ctx, "p/k")
			},
			want: "new",
		},
		{
			name:   "Clear",
			change: func(ctx context.Context, s *tiered.Store, _ *kvtest.Fake) error { return s.Clear(ctx) },
		},
		{name: "DeletePrefix", change: deletePrefix},
		{
			name:   "DeletePrefixWritingBack",
			policy: []tiered.Option{tiered.WithWriteBack(64)},
			change: deletePrefix,
		},
		{
			name:                  "DeletePrefixWritingBackOverAnL1WithoutPrefixDelete",
			policy:                []tiered.Option{tiered.WithWriteBack(64)},
			l1WithoutPrefixDelete: true,
			change:                deletePrefix,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l2 := &heldStore{Fake: kvtest.NewFake(keeping), get: newHold()}
			if err := l2.Fake.Set(ctx, "p/k", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			l1 := keeping
			if c.l1WithoutPrefixDelete {
				l1.Withhold = iqkvs.CapPrefixDelete
			}
			store := tiered.Wrap(kvtest.NewFake(l1), l2, c.policy...)
			defer closeStore(t, store)

			l2.get.arm()
			read := eventually(func() error {
				_, _, err := store.Get(ctx, "p/k")
				return err
			})
			l2.get.reached(t)
			if err := c.change(ctx, store, l2.Fake); err != nil {
				t.Fatalf("changing the key: %v", err)
			}
			l2.get.let()
			settled(t, "the racing read", read)

			wantState(t, "the next read", store, "p/k", c.want)
		})
	}
}

// TestAFillDoesNotLandAfterAFeedEmptiedL1 is the fill race with a feed's
// reset as the change: L2 changed behind the store's back, and the feed said
// only that something had.
//
// The reset empties L1, and every stripe counts a change first. Without that
// count the fill that read L2's old value before the reset wrote it into L1
// after it, and L1 served it until something else removed it.
func TestAFillDoesNotLandAfterAFeedEmptiedL1(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l2 := &heldStore{Fake: kvtest.NewFake(keeping), get: newHold()}
	if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	events := make(chan iqkvs.Event)
	store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithInvalidationFeed(sentFeed(events)))
	defer closeStore(t, store)

	l2.get.arm()
	read := eventually(func() error {
		_, _, err := store.Get(ctx, "k")
		return err
	})
	l2.get.reached(t)
	if err := l2.Fake.Set(ctx, "k", []byte("new")); err != nil {
		t.Fatalf("changing the key behind the store's back: %v", err)
	}
	before := store.Invalidations()
	events <- iqkvs.Event{Type: iqkvs.EventReset}
	awaitInvalidation(t, store, before)
	l2.get.let()
	settled(t, "the racing read", read)

	wantValue(t, "the next read", store, "k", "new")
}

// TestAFillDoesNotLandAfterTouchGaveAnExpiry is a read whose fill has read a
// value with no expiry, and L2 saying so, before Touch gives the key one.
//
// Touch removes the key from L1 under its lock and counts the removal. Without
// that count the fill then wrote the value into L1 with no expiry, and the
// store went on serving it after L2's copy had expired.
func TestAFillDoesNotLandAfterTouchGaveAnExpiry(t *testing.T) {
	for _, c := range []struct {
		name   string
		policy []tiered.Option
	}{
		{name: "WriteThrough"},
		{name: "WriteBack", policy: []tiered.Option{tiered.WithWriteBack(64)}},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			clock := kvtest.NewClock()
			o := keeping
			o.Clock = clock
			l2 := &heldStore{Fake: kvtest.NewFake(o), expiration: newHold()}
			if err := l2.Fake.Set(ctx, "k", []byte("v")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(kvtest.NewFake(o), l2, c.policy...)
			defer closeStore(t, store)

			l2.expiration.arm()
			read := eventually(func() error {
				_, _, err := store.Get(ctx, "k")
				return err
			})
			l2.expiration.reached(t)
			if _, err := store.Touch(ctx, "k", time.Second); err != nil {
				t.Fatalf("touching: %v", err)
			}
			l2.expiration.let()
			settled(t, "the racing read", read)

			clock.Advance(2 * time.Second)
			wantAbsent(t, "a read after the expiry Touch set", store, "k")
		})
	}
}

// TestAReadThatJoinsAFillDoesNotReturnWhatANewerWriteReplaced is a read that
// begins after a write through the tier has returned and joins a fill that
// read L2 before the write.
//
// The fill read L2's old value and is held; a write through the tier returns;
// L1 then loses the key, as an evicting L1 does, which the write-around write
// arranges by itself; and a second read misses L1, finds nothing waiting and
// joins the fill still in flight. The fill does not land in L1, because the
// write moved the stripe's count, but the second read was given what the fill
// had read: the old value, from a read that began after the write that
// replaced it had returned. A joiner whose own count has moved past the one
// the fill was started with reads L2 for itself.
func TestAReadThatJoinsAFillDoesNotReturnWhatANewerWriteReplaced(t *testing.T) {
	cases := []struct {
		name   string
		policy []tiered.Option
		// write makes the newer write through the tier and takes the key out
		// of L1 without the tier knowing, where the write left it there.
		write func(ctx context.Context, s *tiered.Store, l1 *kvtest.Fake) error
	}{
		{
			name: "WriteThrough",
			write: func(ctx context.Context, s *tiered.Store, l1 *kvtest.Fake) error {
				if err := s.Set(ctx, "k", []byte("new")); err != nil {
					return err
				}
				return l1.Delete(ctx, "k")
			},
		},
		{
			name:   "WriteAround",
			policy: []tiered.Option{tiered.WithWritePolicy(tiered.WriteAround)},
			write: func(ctx context.Context, s *tiered.Store, _ *kvtest.Fake) error {
				return s.Set(ctx, "k", []byte("new"))
			},
		},
		{
			name:   "WriteBack",
			policy: []tiered.Option{tiered.WithWriteBack(64)},
			write: func(ctx context.Context, s *tiered.Store, l1 *kvtest.Fake) error {
				if err := s.Set(ctx, "k", []byte("new")); err != nil {
					return err
				}
				if err := s.Flush(ctx); err != nil {
					return err
				}
				return l1.Delete(ctx, "k")
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l2 := &heldStore{Fake: kvtest.NewFake(keeping), get: newHold()}
			if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			l1 := kvtest.NewFake(keeping)
			store := tiered.Wrap(l1, l2, c.policy...)
			defer closeStore(t, store)

			l2.get.arm()
			first := eventually(func() error {
				_, _, err := store.Get(ctx, "k")
				return err
			})
			l2.get.reached(t)
			if err := c.write(ctx, store, l1); err != nil {
				t.Fatalf("writing: %v", err)
			}
			second := eventually(func() error {
				value, found, err := store.Get(ctx, "k")
				switch {
				case err != nil:
					return err
				case !found || string(value) != "new":
					return errors.New("a read begun after the write returned did not return it")
				}
				return nil
			})
			// The second read joins the fill and waits for it, so it does not
			// finish while the fill is held.
			if finished, err := overtaking(second); finished {
				t.Fatalf("the second read did not wait for the fill in flight: %v", err)
			}
			l2.get.let()
			settled(t, "the first read", first)
			settled(t, "the second read", second)

			wantValue(t, "a third read", store, "k", "new")
		})
	}
}

// TestAReadThatJoinsAFillAndReadsL2ItselfDoesNotFillL1 is the other half of
// what a read that joins a fill does when its count has moved past the
// fill's: it reads L2 for itself, and it does not fill L1 with what it read.
//
// The fill reads L2's old value and is held; a write through the tier
// returns and L1 loses the key; a second read joins the fill, and once the
// fill has returned reads L2 for itself, which finds the write's value and is
// held; a newer write through the tier returns; and the second read goes on.
// Had it filled L1 with what it read, without the lock and the count the fill
// is made under, the value the newer write replaced would have landed in L1
// after the newer write, over the newer value where that write had left it in
// L1, and a read after the newer write returned would have been answered with
// it.
func TestAReadThatJoinsAFillAndReadsL2ItselfDoesNotFillL1(t *testing.T) {
	cases := []struct {
		name   string
		policy []tiered.Option
		// write makes a write through the tier and takes the key out of L1
		// without the tier knowing, where the write left it there.
		write func(ctx context.Context, s *tiered.Store, l1 *kvtest.Fake, value string) error
	}{
		{
			name: "WriteThrough",
			write: func(ctx context.Context, s *tiered.Store, l1 *kvtest.Fake, value string) error {
				if err := s.Set(ctx, "k", []byte(value)); err != nil {
					return err
				}
				return l1.Delete(ctx, "k")
			},
		},
		{
			name:   "WriteAround",
			policy: []tiered.Option{tiered.WithWritePolicy(tiered.WriteAround)},
			write: func(ctx context.Context, s *tiered.Store, _ *kvtest.Fake, value string) error {
				return s.Set(ctx, "k", []byte(value))
			},
		},
		{
			name:   "WriteBack",
			policy: []tiered.Option{tiered.WithWriteBack(64)},
			write: func(ctx context.Context, s *tiered.Store, l1 *kvtest.Fake, value string) error {
				if err := s.Set(ctx, "k", []byte(value)); err != nil {
					return err
				}
				if err := s.Flush(ctx); err != nil {
					return err
				}
				return l1.Delete(ctx, "k")
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l2 := &twoHeldReads{Fake: kvtest.NewFake(keeping), first: newHold(), second: newHold()}
			if err := l2.Set(ctx, "k", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			l1 := kvtest.NewFake(keeping)
			store := tiered.Wrap(l1, l2, c.policy...)
			defer closeStore(t, store)

			l2.first.arm()
			l2.second.arm()
			first := eventually(func() error {
				_, _, err := store.Get(ctx, "k")
				return err
			})
			l2.first.reached(t)
			if err := c.write(ctx, store, l1, "new"); err != nil {
				t.Fatalf("writing: %v", err)
			}
			second := eventually(func() error {
				value, found, err := store.Get(ctx, "k")
				switch {
				case err != nil:
					return err
				case !found || string(value) != "new":
					return errors.New("a read begun after the write returned did not return it")
				}
				return nil
			})
			if finished, err := overtaking(second); finished {
				t.Fatalf("the second read did not wait for the fill in flight: %v", err)
			}
			l2.first.let()
			settled(t, "the first read", first)
			l2.second.reached(t)
			// The newer write is not taken out of L1: under write-back it is
			// waiting there, and a fill landing over it is what this looks for.
			if err := store.Set(ctx, "k", []byte("newer")); err != nil {
				t.Fatalf("the newer write: %v", err)
			}
			l2.second.let()
			settled(t, "the second read", second)

			wantValue(t, "a read after the newer write returned", store, "k", "newer")
			if err := store.Flush(ctx); err != nil {
				t.Fatalf("flushing: %v", err)
			}
			wantValue(t, "a read after the flush", store, "k", "newer")
		})
	}
}

// TestAJoiningReadsOwnReadOfL2EndsWithItsContext is a read that joins a fill
// after its count has moved past the fill's, and reads L2 for itself, over
// an L2 that does not answer that read.
//
// That read is the caller's and not the fill's, so it is made under the
// caller's context, and the caller's cancellation ends it. Made under the
// store's fill context, it would go on for up to the fill timeout after the
// caller had given up, and without the caller's values.
func TestAJoiningReadsOwnReadOfL2EndsWithItsContext(t *testing.T) {
	// Far longer than the test waits for the read to end, so that a read
	// bounded by it and not by its caller's context fails the test.
	const fillTimeout = time.Minute
	cases := []struct {
		name   string
		policy []tiered.Option
		// write makes a write through the tier and takes the key out of L1
		// without the tier knowing, where the write left it there.
		write func(ctx context.Context, s *tiered.Store, l1 *kvtest.Fake) error
	}{
		{
			name: "WriteThrough",
			write: func(ctx context.Context, s *tiered.Store, l1 *kvtest.Fake) error {
				if err := s.Set(ctx, "k", []byte("new")); err != nil {
					return err
				}
				return l1.Delete(ctx, "k")
			},
		},
		{
			name:   "WriteAround",
			policy: []tiered.Option{tiered.WithWritePolicy(tiered.WriteAround)},
			write: func(ctx context.Context, s *tiered.Store, _ *kvtest.Fake) error {
				return s.Set(ctx, "k", []byte("new"))
			},
		},
		{
			name:   "WriteBack",
			policy: []tiered.Option{tiered.WithWriteBack(64)},
			write: func(ctx context.Context, s *tiered.Store, l1 *kvtest.Fake) error {
				if err := s.Set(ctx, "k", []byte("new")); err != nil {
					return err
				}
				if err := s.Flush(ctx); err != nil {
					return err
				}
				return l1.Delete(ctx, "k")
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l2 := &heldThenUnanswering{Fake: kvtest.NewFake(keeping), first: newHold(), second: make(chan struct{})}
			if err := l2.Set(ctx, "k", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			l1 := kvtest.NewFake(keeping)
			store := tiered.Wrap(l1, l2, append(c.policy, tiered.WithFillTimeout(fillTimeout))...)
			defer closeStore(t, store)

			l2.first.arm()
			first := eventually(func() error {
				_, _, err := store.Get(ctx, "k")
				return err
			})
			l2.first.reached(t)
			if err := c.write(ctx, store, l1); err != nil {
				t.Fatalf("writing: %v", err)
			}
			rctx, cancel := context.WithCancel(ctx)
			defer cancel()
			second := eventually(func() error {
				_, _, err := store.Get(rctx, "k")
				return err
			})
			if finished, err := overtaking(second); finished {
				t.Fatalf("the second read did not wait for the fill in flight: %v", err)
			}
			l2.first.let()
			settled(t, "the first read", first)
			select {
			case <-l2.second:
			case <-time.After(5 * time.Second):
				t.Fatal("the second read did not read L2 for itself within five seconds of the fill")
			}

			cancel()
			select {
			case err := <-second:
				if !errors.Is(err, context.Canceled) {
					t.Errorf("the second read returned %v, not its own context's cancellation", err)
				}
			case <-time.After(5 * time.Second):
				t.Error("the second read's own read of L2 went on five seconds after its caller's context was cancelled")
				// Close ends the store's own contexts, which a read made under
				// one of them waits for.
				_ = store.Close()
				<-second
			}
		})
	}
}

// TestAJoiningReadWhoseFillFailedReadsL2Itself is a read that joins a fill
// after its count has moved past the fill's, where the fill's read of L2,
// made before the write that moved the count, fails.
//
// The read took the fill's failure as its own and did not read L2, although
// it began after the write had returned and L2 would have answered it: a
// joining read whose count had moved read L2 for itself only where the fill
// succeeded. What the fill produced predates the write whether it is a value
// or a failure, so such a read reads L2 for itself either way.
func TestAJoiningReadWhoseFillFailedReadsL2Itself(t *testing.T) {
	for _, c := range newerWrites() {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l2 := &heldThenFailing{Fake: kvtest.NewFake(keeping), first: newHold()}
			if err := l2.Set(ctx, "k", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			l1 := kvtest.NewFake(keeping)
			store := tiered.Wrap(l1, l2, c.policy...)
			defer closeStore(t, store)

			l2.first.arm()
			first := eventually(func() error {
				_, _, err := store.Get(ctx, "k")
				return err
			})
			l2.first.reached(t)
			if err := c.write(ctx, store, l1); err != nil {
				t.Fatalf("writing: %v", err)
			}
			second := eventually(func() error {
				value, found, err := store.Get(ctx, "k")
				switch {
				case err != nil:
					return err
				case !found || string(value) != "new":
					return errors.New("a read begun after the write returned did not return it")
				}
				return nil
			})
			if finished, err := overtaking(second); finished {
				t.Fatalf("the second read did not wait for the fill in flight: %v", err)
			}
			l2.first.let()
			select {
			case err := <-first:
				if !errors.Is(err, iqkvs.ErrUnavailable) {
					t.Errorf("the read that began the fill did not return its failure: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the read that began the fill did not return within five seconds")
			}
			settled(t, "the second read", second)
			if n := l2.n.Load(); n != 2 {
				t.Errorf("L2 was read %d times, want 2: the fill's read and the second read's own", n)
			}
		})
	}
}

// TestAJoiningReadWhoseContextEndsDoesNotReadL2 is a read that joins a fill
// after its count has moved past the fill's, and whose context is cancelled
// while it waits for the fill.
//
// The wait ends with the read's own context, which leaves the read without
// the fill's result and with a count that says it must read L2 for itself.
// It returns its context's error and does not read L2: a read made under a
// context that has ended is a round trip for nothing.
func TestAJoiningReadWhoseContextEndsDoesNotReadL2(t *testing.T) {
	for _, c := range newerWrites() {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l2 := &heldThenFailing{Fake: kvtest.NewFake(keeping), first: newHold()}
			if err := l2.Set(ctx, "k", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			l1 := kvtest.NewFake(keeping)
			store := tiered.Wrap(l1, l2, c.policy...)
			defer closeStore(t, store)

			l2.first.arm()
			first := eventually(func() error {
				_, _, err := store.Get(ctx, "k")
				return err
			})
			l2.first.reached(t)
			if err := c.write(ctx, store, l1); err != nil {
				t.Fatalf("writing: %v", err)
			}
			rctx, cancel := context.WithCancel(ctx)
			second := eventually(func() error {
				_, _, err := store.Get(rctx, "k")
				return err
			})
			if finished, err := overtaking(second); finished {
				t.Fatalf("the second read did not wait for the fill in flight: %v", err)
			}
			cancel()
			select {
			case err := <-second:
				if !errors.Is(err, context.Canceled) {
					t.Errorf("the second read returned %v, not its own context's cancellation", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the second read did not return within five seconds of its context's cancellation")
			}
			if n := l2.n.Load(); n != 1 {
				t.Errorf("L2 was read %d times, want 1: the fill's read alone", n)
			}
			l2.first.let()
			<-first
		})
	}
}

// TestAFillAnswersEveryReadWhoseCountHasNotMoved is a read that begins a fill,
// and a second read that joins it with the same stripe count, where a write
// of the key through the tier was counted before either began, as it is in
// the tests above. The fill's read of L2 fails, finds the key absent, or finds
// the value.
//
// Neither read's count is higher than the one the fill was begun with, so
// both take what the fill produced as their answer, and L2 is read once. A
// fill that carried no count left both counts higher than the fill's wherever
// the stripe had counted a change before it began, and each read L2 again for
// itself. The tests above begin every fill before any change is counted, and
// passed with each of the fill's three answers carrying no count.
func TestAFillAnswersEveryReadWhoseCountHasNotMoved(t *testing.T) {
	outcomes := []struct {
		name       string
		fail, miss bool
	}{
		{name: "Fails", fail: true},
		{name: "Misses", miss: true},
		{name: "Finds"},
	}
	for _, o := range outcomes {
		for _, c := range newerWrites() {
			t.Run(o.name+"/"+c.name, func(t *testing.T) {
				ctx := testutil.CleanupContext(t)
				l2 := &heldFirstRead{Fake: kvtest.NewFake(keeping), first: newHold(), fail: o.fail, miss: o.miss}
				l1 := kvtest.NewFake(keeping)
				store := tiered.Wrap(l1, l2, c.policy...)
				defer closeStore(t, store)
				if err := c.write(ctx, store, l1); err != nil {
					t.Fatalf("the write counted before the reads: %v", err)
				}

				read := func() error {
					value, found, err := store.Get(ctx, "k")
					switch {
					case o.fail:
						if !errors.Is(err, iqkvs.ErrUnavailable) {
							if err == nil {
								return errors.New("the read did not return the fill's failure; it returned none")
							}
							return fmt.Errorf("the read did not return the fill's failure: %w", err)
						}
					case err != nil:
						return err
					case o.miss && found:
						return errors.New("the read did not return the fill's miss")
					case !o.miss && (!found || string(value) != "new"):
						return errors.New("the read did not return the value the fill found")
					}
					return nil
				}
				l2.first.arm()
				first := eventually(read)
				l2.first.reached(t)
				second := eventually(read)
				if finished, err := overtaking(second); finished {
					t.Fatalf("the second read did not wait for the fill in flight: %v", err)
				}
				l2.first.let()
				settled(t, "the read that began the fill", first)
				settled(t, "the read that joined it", second)
				if n := l2.n.Load(); n != 1 {
					t.Errorf("L2 was read %d times, want 1: the fill's read alone", n)
				}
			})
		}
	}
}

// TestGetAndTouchDoesNotRefillOverANewerChange is GetAndTouch reading L2's
// value, a write or a delete of the same key made through the tier while L2's
// answer is on its way back, and GetAndTouch then filling L1 with what L2
// returned.
//
// The refill asked only whether write-back was holding a write for the key.
// Under write-through and write-around, and under write-back once the write
// had been flushed, by the write reaching the limit or by a Flush, it put the
// older value, or the deleted one, back in L1, and reads through the same
// handle returned it for as long as the expiry GetAndTouch had set.
func TestGetAndTouchDoesNotRefillOverANewerChange(t *testing.T) {
	set := func(ctx context.Context, s *tiered.Store) error { return s.Set(ctx, "k", []byte("new")) }
	del := func(ctx context.Context, s *tiered.Store) error { return s.Delete(ctx, "k") }
	flushed := func(change func(context.Context, *tiered.Store) error) func(context.Context, *tiered.Store) error {
		return func(ctx context.Context, s *tiered.Store) error {
			if err := change(ctx, s); err != nil {
				return err
			}
			return s.Flush(ctx)
		}
	}
	around := []tiered.Option{tiered.WithWritePolicy(tiered.WriteAround)}
	cases := []struct {
		name   string
		policy []tiered.Option
		change func(context.Context, *tiered.Store) error
		// want is what L2 and the next reads hold, and empty for absent.
		want string
	}{
		{name: "WriteThrough", change: set, want: "new"},
		{name: "WriteAround", policy: around, change: set, want: "new"},
		{name: "WriteBackFlushedAtTheLimit", policy: []tiered.Option{tiered.WithWriteBack(1)}, change: set, want: "new"},
		{name: "WriteBackFlushed", policy: []tiered.Option{tiered.WithWriteBack(8)}, change: flushed(set), want: "new"},
		{name: "DeleteWritingThrough", change: del},
		{name: "DeleteWritingAround", policy: around, change: del},
		{name: "DeleteWritingBackFlushed", policy: []tiered.Option{tiered.WithWriteBack(8)}, change: flushed(del)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			clock := kvtest.NewClock()
			o := keeping
			o.Clock = clock
			l2 := &heldStore{Fake: kvtest.NewFake(o), gotAndTouched: newHold()}
			if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(kvtest.NewFake(o), l2, c.policy...)
			defer closeStore(t, store)

			l2.gotAndTouched.arm()
			call := eventually(func() error {
				_, _, err := store.GetAndTouch(ctx, "k", time.Hour)
				return err
			})
			l2.gotAndTouched.reached(t)
			if err := c.change(ctx, store); err != nil {
				t.Fatalf("changing the key: %v", err)
			}
			l2.gotAndTouched.let()
			settled(t, "GetAndTouch", call)

			wantState(t, "L2 after the change", l2.Fake, "k", c.want)
			wantState(t, "the next read through the tier", store, "k", c.want)
			clock.Advance(30 * time.Minute)
			wantState(t, "a read half an hour later", store, "k", c.want)
		})
	}
}

// TestGetAndTouchDoesNotRefillOverAWriteMadeDuringItsSettle is a write-back
// write of the key made while GetAndTouch's settle is flushing another key,
// and flushed by another caller while L2 answers GetAndTouch.
//
// GetAndTouch took the stripe's count after its settle. The write recorded
// itself after the settle had taken what was waiting, so the settle did not
// flush it, and its change was already in the count GetAndTouch took. L2 then
// answered with the older value, the Flush wrote the write to L2, so nothing
// was waiting when GetAndTouch removed L1's entry, and the refill found the
// count unmoved and put the older value, or the deleted one, back in L1 under
// the new expiry. Reads through the tier returned it after every call had
// returned, while L2 held the write.
func TestGetAndTouchDoesNotRefillOverAWriteMadeDuringItsSettle(t *testing.T) {
	for _, name := range []string{"Set", "Delete"} {
		t.Run(name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			clock := kvtest.NewClock()
			o := keeping
			o.Clock = clock
			l2 := &heldStore{Fake: kvtest.NewFake(o), set: newHold(), gotAndTouched: newHold()}
			if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(kvtest.NewFake(o), l2, tiered.WithWriteBack(64))
			defer closeStore(t, store)

			// Another key waiting, so that GetAndTouch's settle has a flush
			// to make, which the test holds in L2's write.
			if err := store.Set(ctx, "other", []byte("v")); err != nil {
				t.Fatalf("setting another key: %v", err)
			}
			l2.set.arm()
			l2.gotAndTouched.arm()
			call := eventually(func() error {
				_, _, err := store.GetAndTouch(ctx, "k", time.Hour)
				return err
			})
			l2.set.reached(t)
			want := "new"
			switch name {
			case "Delete":
				want = ""
				if err := store.Delete(ctx, "k"); err != nil {
					t.Fatalf("deleting: %v", err)
				}
			default:
				if err := store.Set(ctx, "k", []byte("new")); err != nil {
					t.Fatalf("setting: %v", err)
				}
			}
			l2.set.let()
			l2.gotAndTouched.reached(t)
			if err := store.Flush(ctx); err != nil {
				t.Fatalf("flushing: %v", err)
			}
			l2.gotAndTouched.let()
			settled(t, "GetAndTouch", call)

			wantState(t, "L2 after the flush", l2.Fake, "k", want)
			wantState(t, "the next read through the tier", store, "k", want)
			clock.Advance(30 * time.Minute)
			wantState(t, "a read half an hour later", store, "k", want)
		})
	}
}

// TestAContextEndsTheWaitForAnotherCallersFlush is each operation that flushes
// under write-back, called while another caller's flush is held in L2's
// write, with a context whose deadline passes during the wait or that was
// cancelled before the call.
//
// One flush writes to L2 at a time, and the lock that kept them apart was a
// mutex, so each of these waited for the other caller's flush however long it
// took, whatever its own context said, and returned its context's error only
// once that flush had ended. Each must now return its context's error while
// the other flush is still held.
func TestAContextEndsTheWaitForAnotherCallersFlush(t *testing.T) {
	withoutPrefixDelete := keeping
	withoutPrefixDelete.Withhold = iqkvs.CapPrefixDelete
	cases := []struct {
		name string
		l1   kvtest.FakeOptions
		call func(ctx context.Context, s *tiered.Store) error
	}{
		{name: "Flush", call: func(ctx context.Context, s *tiered.Store) error { return s.Flush(ctx) }},
		{name: "AWriteAtTheLimit", call: func(ctx context.Context, s *tiered.Store) error {
			return s.Set(ctx, "w", []byte("v"))
		}},
		{name: "Clear", call: func(ctx context.Context, s *tiered.Store) error { return s.Clear(ctx) }},
		{name: "DeletePrefix", call: func(ctx context.Context, s *tiered.Store) error {
			return s.DeletePrefix(ctx, "p/")
		}},
		{
			name: "DeletePrefixOverAnL1WithoutPrefixDelete",
			l1:   withoutPrefixDelete,
			call: func(ctx context.Context, s *tiered.Store) error { return s.DeletePrefix(ctx, "p/") },
		},
		{name: "Keys", call: func(ctx context.Context, s *tiered.Store) error {
			for _, err := range s.Keys(ctx, iqkvs.ScanOptions{}) {
				if err != nil {
					return err
				}
			}
			return nil
		}},
		{name: "Scan", call: func(ctx context.Context, s *tiered.Store) error {
			for _, err := range s.Scan(ctx, iqkvs.ScanOptions{}) {
				if err != nil {
					return err
				}
			}
			return nil
		}},
		{name: "NewIterator", call: func(ctx context.Context, s *tiered.Store) error {
			it, err := s.NewIterator(ctx, iqkvs.ScanOptions{})
			if err == nil {
				err = it.Close()
			}
			return err
		}},
		{name: "Expiration", call: func(ctx context.Context, s *tiered.Store) error {
			_, err := s.Expiration(ctx, "k")
			return err
		}},
		{name: "Touch", call: func(ctx context.Context, s *tiered.Store) error {
			_, err := s.Touch(ctx, "k", time.Hour)
			return err
		}},
		{name: "Persist", call: func(ctx context.Context, s *tiered.Store) error {
			_, err := s.Persist(ctx, "k")
			return err
		}},
		{name: "GetAndTouch", call: func(ctx context.Context, s *tiered.Store) error {
			_, _, err := s.GetAndTouch(ctx, "k", time.Hour)
			return err
		}},
	}
	for _, c := range cases {
		for _, cancelled := range []bool{false, true} {
			name := c.name + "WithADeadline"
			if cancelled {
				name = c.name + "CancelledBeforeTheCall"
			}
			t.Run(name, func(t *testing.T) {
				l1 := c.l1
				if l1 == (kvtest.FakeOptions{}) {
					l1 = keeping
				}
				l2 := &heldStore{Fake: kvtest.NewFake(keeping), set: newHold()}
				// A limit of one, so that every write flushes: the other
				// caller's write is held in its own flush, and the write in
				// the table reaches the limit.
				store := tiered.Wrap(kvtest.NewFake(l1), l2, tiered.WithWriteBack(1))
				defer closeStore(t, store)

				l2.set.arm()
				other := eventually(func() error { return store.Set(testutil.CleanupContext(t), "k", []byte("v")) })
				l2.set.reached(t)

				ctx, cancel := context.WithTimeout(testutil.CleanupContext(t), 50*time.Millisecond)
				defer cancel()
				if cancelled {
					cancel()
				}
				calling := eventually(func() error { return c.call(ctx, store) })
				select {
				case err := <-calling:
					if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
						t.Errorf("it returned %v, want its context's error", err)
					}
					// The flush or the Clear whose wait ended sent nothing,
					// so only the write, which had written L1 first, may
					// say it took effect.
					if c.name != "AWriteAtTheLimit" && iqkvs.IsAmbiguous(err) {
						t.Errorf("it says it may have taken effect, although it sent nothing: %v", err)
					}
					var opErr *iqkvs.OpError
					if c.name == "Clear" && (!errors.As(err, &opErr) || opErr.Operation != iqkvs.OpClear) {
						t.Errorf("it does not name Clear as the operation: %v", err)
					}
					calling = nil
				case <-time.After(2 * time.Second):
					t.Error("it was still waiting for the other caller's flush two seconds later")
				}
				l2.set.let()
				settled(t, "the other caller's write", other)
				if calling != nil {
					<-calling
				}
			})
		}
	}
}

// TestAWriteMadeWhileAFailedCallHeldTheKeyWins is a key written under
// write-back and written again while a Clear, or a flush, holds the first
// write, and the Clear or the flush's write of the key then fails.
//
// Each puts back what it took when it fails, so that the next flush tries
// again. A key written again in the meantime keeps the newer write: putting
// the older one back over it would make the next flush write the older value
// to L2, while L1 went on serving the newer one until it lost it.
func TestAWriteMadeWhileAFailedCallHeldTheKeyWins(t *testing.T) {
	for _, name := range []string{"Clear", "Flush"} {
		t.Run(name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l2 := &heldStore{Fake: kvtest.NewFake(keeping), set: newHold(), clear: newHold()}
			store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
			defer closeStore(t, store)

			if err := store.Set(ctx, "k", []byte("older")); err != nil {
				t.Fatalf("setting: %v", err)
			}
			held, failing := l2.clear, (<-chan error)(nil)
			switch name {
			case "Clear":
				l2.failClear.Store(true)
				l2.clear.arm()
				failing = eventually(func() error { return store.Clear(ctx) })
			default:
				held = l2.set
				l2.failWrite.Store(true)
				l2.set.arm()
				failing = eventually(func() error { return store.Flush(ctx) })
			}
			held.reached(t)
			if err := store.Set(ctx, "k", []byte("newer")); err != nil {
				t.Fatalf("setting again: %v", err)
			}
			held.let()
			select {
			case err := <-failing:
				if err == nil {
					t.Fatalf("the %s succeeded over an L2 that refused it", name)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("the %s did not return within five seconds", name)
			}
			l2.failClear.Store(false)
			l2.failWrite.Store(false)

			if err := store.Flush(ctx); err != nil {
				t.Fatalf("flushing: %v", err)
			}
			wantValue(t, "L2 after the next flush", l2.Fake, "k", "newer")
			wantValue(t, "a read through the tier after the next flush", store, "k", "newer")
		})
	}
}

// TestAfterAClearThatSucceedsNothingIsWaiting is a key deleted under
// write-back and then cleared, and written to L2 behind the tier afterwards.
//
// Clear counts what it takes as waiting until L2 has been cleared, and not
// after. Still counted, the delete went on being answered: a read of the key
// another handle had since written to L2 found it absent, and Pending counted
// a write that nothing would ever flush.
func TestAfterAClearThatSucceedsNothingIsWaiting(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l2 := kvtest.NewFake(keeping)
	if err := l2.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)

	if err := store.Delete(ctx, "k"); err != nil {
		t.Fatalf("deleting: %v", err)
	}
	if err := store.Clear(ctx); err != nil {
		t.Fatalf("clearing: %v", err)
	}
	if n := store.Pending(); n != 0 {
		t.Errorf("after a Clear that succeeded Pending says %d, want 0", n)
	}
	if err := l2.Set(ctx, "k", []byte("behind")); err != nil {
		t.Fatalf("writing L2 behind the tier: %v", err)
	}
	wantValue(t, "a key written to L2 behind the tier after Clear", store, "k", "behind")
}

// TestAWriteAtTheLimitWhoseFlushFailsMayHaveTakenEffect is a write-back write
// that reaches the limit and whose flush then fails, because L2 refused it or
// because the write's context ended while it waited for another caller's
// flush.
//
// By then the write is in L1 and waiting: a read finds it, and the next flush
// writes it to L2. The error said the write had not happened, not ambiguous
// and, for a deadline, retryable, when the error model says a write that may
// have taken effect is ambiguous.
func TestAWriteAtTheLimitWhoseFlushFailsMayHaveTakenEffect(t *testing.T) {
	writes := []struct {
		name string
		op   iqkvs.Operation
		want string
		call func(ctx context.Context, s *tiered.Store) error
	}{
		{name: "Set", op: iqkvs.OpSet, want: "new", call: func(ctx context.Context, s *tiered.Store) error {
			return s.Set(ctx, "w", []byte("new"))
		}},
		{name: "Delete", op: iqkvs.OpDelete, call: func(ctx context.Context, s *tiered.Store) error {
			return s.Delete(ctx, "w")
		}},
	}
	for _, w := range writes {
		for _, contextEnded := range []bool{false, true} {
			name := w.name + "WhoseFlushL2Refused"
			if contextEnded {
				name = w.name + "WhoseContextEndedWaiting"
			}
			t.Run(name, func(t *testing.T) {
				ctx := testutil.CleanupContext(t)
				l2 := &heldStore{Fake: kvtest.NewFake(keeping), set: newHold()}
				if err := l2.Fake.Set(ctx, "w", []byte("old")); err != nil {
					t.Fatalf("seeding L2: %v", err)
				}
				// A limit of one, so that every write flushes.
				store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(1))
				defer closeStore(t, store)

				writeCtx := ctx
				var other <-chan error
				switch {
				case contextEnded:
					l2.set.arm()
					other = eventually(func() error { return store.Set(ctx, "other", []byte("v")) })
					l2.set.reached(t)
					var cancel context.CancelFunc
					writeCtx, cancel = context.WithTimeout(ctx, 50*time.Millisecond)
					defer cancel()
				default:
					l2.failWrite.Store(true)
				}

				err := w.call(writeCtx, store)
				var opErr *iqkvs.OpError
				switch {
				case err == nil:
					t.Fatal("the write succeeded")
				case !iqkvs.IsAmbiguous(err):
					t.Errorf("the error does not say the write may have taken effect: %v", err)
				case iqkvs.IsRetryable(err):
					t.Errorf("the error says a retry is safe although the write may have taken effect: %v", err)
				case !errors.As(err, &opErr) || opErr.Operation != w.op:
					t.Errorf("the error does not name the write: %v", err)
				case contextEnded && !errors.Is(err, context.DeadlineExceeded):
					t.Errorf("the error is not the write's context's: %v", err)
				}
				// The kind is the failure's, and the retry class the one for a
				// write that may have been applied.
				wantKind := iqkvs.KindNotAvailable
				if contextEnded {
					wantKind = iqkvs.KindTimeout
				}
				if opErr != nil {
					if opErr.Kind != wantKind {
						t.Errorf("the error's kind is %v, want %v, the failure's", opErr.Kind, wantKind)
					}
					if opErr.Retry != iqkvs.RetryUnsafe {
						t.Errorf("the error's retry class is %v, want %v", opErr.Retry, iqkvs.RetryUnsafe)
					}
				}
				wantState(t, "a read through the tier straight after the write", store, "w", w.want)

				l2.failWrite.Store(false)
				if other != nil {
					l2.set.let()
					settled(t, "the other caller's write", other)
				}
				if err := store.Flush(ctx); err != nil {
					t.Fatalf("flushing: %v", err)
				}
				wantState(t, "L2 after the next flush", l2.Fake, "w", w.want)
			})
		}
	}
}

// TestADropLeavesANewerWaitingWriteInL1 is a write of a key made while the
// flush that drops an older write of it is writing that one to L2.
//
// The newer write is what L1 holds for the key once it has been made, so the
// flush that dropped the older one must not take the key out of L1: a flush
// that did left the newer write waiting and gone from L1, the next read
// forgot it, and the key read as absent and never reached L2.
func TestADropLeavesANewerWaitingWriteInL1(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l2 := &valueRefusingL2{Fake: kvtest.NewFake(keeping), bad: "bad", hold: newHold()}
	if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("bad")); err != nil {
		t.Fatalf("the write L2 refuses: %v", err)
	}
	l2.hold.arm()
	flushing := eventually(func() error { return store.Flush(ctx) })
	l2.hold.reached(t)
	if err := store.Set(ctx, "k", []byte("good")); err != nil {
		t.Fatalf("the newer write: %v", err)
	}
	l2.hold.let()
	select {
	case err := <-flushing:
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("the flush did not report the drop: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the flush did not return within five seconds")
	}

	wantValue(t, "a read after the drop", store, "k", "good")
	if err := store.Flush(ctx); err != nil {
		t.Fatalf("flushing the newer write: %v", err)
	}
	wantValue(t, "L2 after the next flush", l2.Fake, "k", "good")
}

// TestAWriteWhoseExpiryPassesWhileItsFlushWritesItStaysAbsent is a waiting
// write with an expiry that the flush has taken, and has worked out what is
// left of, when its expiry passes and a read finds it gone from L1.
//
// The tier, L1 and L2 are on one clock. The read answered absent, but the
// flush, which had found a second left, then gave L2 the value with that
// second, and a read after the flush found it, a second after its deadline.
// The read leaves a waiting delete behind whether the write is waiting or is
// with the flush in progress, so the key reads as absent after that flush and
// the next flush deletes what that one wrote.
func TestAWriteWhoseExpiryPassesWhileItsFlushWritesItStaysAbsent(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()
	o := keeping
	o.Clock = clock
	l2 := &ttlHeldL2{Fake: kvtest.NewFake(o), setTTL: newHold()}
	if err := l2.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(kvtest.NewFake(o), l2, tiered.WithWriteBack(8), tiered.WithClock(clock))
	defer closeStore(t, store)

	if err := store.SetTTL(ctx, "k", []byte("new"), 2*time.Second); err != nil {
		t.Fatalf("setting with an expiry: %v", err)
	}
	clock.Advance(time.Second)
	l2.setTTL.arm()
	flushing := eventually(func() error { return store.Flush(ctx) })
	l2.setTTL.reached(t)
	clock.Advance(2 * time.Second)

	wantAbsent(t, "a read during the flush, after the expiry", store, "k")
	l2.setTTL.let()
	settled(t, "the flush", flushing)
	wantAbsent(t, "a read after the flush", store, "k")
	if err := store.Flush(ctx); err != nil {
		t.Fatalf("the next flush: %v", err)
	}
	wantAbsent(t, "L2 after the next flush", l2.Fake, "k")
	wantAbsent(t, "a read after the next flush", store, "k")
}

// TestTheExpiryOfADroppedWriteGoesWithIt is a waiting write with an expiry
// that the flush in progress has taken and L2 then refuses for good, where a
// read made during that flush found it gone from L1 with its deadline passed,
// or within the resolution L1 publishes, and left a delete of the key waiting
// in its place.
//
// The flush dropped the write, reported it as a write that did not take
// effect, and wrote to L2 in its place the write it had replaced, or left L2
// as it was where there was none. The delete stayed waiting all the same: the
// key read as absent, and the next flush removed from L2 the value the drop
// had left there. The delete stands for the dropped write's expiry, and goes
// with the write: taken away when the flush drops the write, before another
// flush can take it, from behind a newer write of the key made during the
// flush as well, and not recorded by a read that finds the write waiting
// before the flush drops it and decides after.
func TestTheExpiryOfADroppedWriteGoesWithIt(t *testing.T) {
	for _, c := range []struct{ name, prev, want string }{
		{name: "NothingBehind", want: "old"},
		{name: "AWriteBehind", prev: "prev", want: "prev"},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			store, _, l2, flushing := droppedWithItsExpiryPassed(t, c.prev)
			wantAbsent(t, "a read during the flush, after the expiry", store, "k")
			l2.setTTL.let()
			wantDropReported(t, flushing)
			wantNoDropNumbersKept(t, store)

			wantValue(t, "a read after the drop", store, "k", c.want)
			if err := store.Flush(ctx); err != nil {
				t.Fatalf("the next flush: %v", err)
			}
			wantValue(t, "L2 after the next flush", l2.Fake, "k", c.want)
			wantValue(t, "a read after the next flush", store, "k", c.want)
		})
	}

	// L1's clock runs 5ms behind the tier's and L1 publishes a 10ms
	// resolution, as in TestAWaitingWriteL1ExpiredWithinItsResolutionStaysAbsent:
	// the tier's clock never reaches the deadline, the flush gives L2 the 4ms
	// it finds left, and L1 has expired the write by the read.
	t.Run("WithinL1sResolution", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		tierClock := kvtest.NewClock()
		l1Clock := kvtest.NewClockAt(tierClock.Now().Add(-5 * time.Millisecond))
		o1, o2 := keeping, keeping
		o1.Clock, o2.Clock = l1Clock, tierClock
		l1 := &coarseL1{Fake: kvtest.NewFake(o1), resolution: 10 * time.Millisecond}
		l2 := &expiryRefusingL2{Fake: kvtest.NewFake(o2), key: "k", setTTL: newHold()}
		if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
			t.Fatalf("seeding L2: %v", err)
		}
		store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64), tiered.WithClock(tierClock))
		defer func() { _ = store.Close() }()
		if err := store.Set(ctx, "k", []byte("prev")); err != nil {
			t.Fatalf("the write the dropped one replaces: %v", err)
		}
		if err := store.SetTTL(ctx, "k", []byte("new"), time.Second); err != nil {
			t.Fatalf("the write L2 refuses: %v", err)
		}
		l1Clock.Advance(1001 * time.Millisecond)
		tierClock.Advance(996 * time.Millisecond)
		l2.setTTL.arm()
		flushing := eventually(func() error { return store.Flush(ctx) })
		l2.setTTL.reached(t)

		wantAbsent(t, "a read during the flush, after L1 expired the write", store, "k")
		l2.setTTL.let()
		wantDropReported(t, flushing)
		wantNoDropNumbersKept(t, store)
		wantValue(t, "a read after the drop", store, "k", "prev")
		if err := store.Flush(ctx); err != nil {
			t.Fatalf("the next flush: %v", err)
		}
		wantValue(t, "L2 after the next flush", l2.Fake, "k", "prev")
	})

	// A write of the key made during the flush, after the read, keeps the
	// delete behind it, and L2 refuses that write for good at the next flush,
	// which writes what it kept in its place.
	t.Run("BehindANewerWrite", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		store, _, l2, flushing := droppedWithItsExpiryPassed(t, "prev")
		wantAbsent(t, "a read during the flush, after the expiry", store, "k")
		if err := store.Set(ctx, "k", []byte("bad")); err != nil {
			t.Fatalf("the newer write: %v", err)
		}
		l2.setTTL.let()
		wantDropReported(t, flushing)
		wantNoDropNumbersKept(t, store)

		if err := store.Flush(ctx); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("the next flush did not report the drop of the newer write: %v", err)
		}
		wantValue(t, "L2 after the next flush", l2.Fake, "k", "prev")
		wantValue(t, "a read after the next flush", store, "k", "prev")
	})

	// Two writes of the key made during the flush, after the read, keep the
	// delete behind them, and the flush that drops the write takes it from
	// there. L2 refuses both for good at the next flush. Every acknowledged
	// write of the key is then reported dropped but the one the first flush
	// wrote in the dropped write's place, which L2 has, so the next flush must
	// not say that an earlier write was lost with them. When a key kept one
	// replaced write, the second let the delete go and marked the first as
	// having let a write go, which is what the mark's number was for; a key
	// now keeps both, and a mark for a delete is covered by
	// TestAMarkForAnExpiryDeleteGoesWithTheDroppedWrite.
	t.Run("BehindTwoNewerWrites", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		store, _, l2, flushing := droppedWithItsExpiryPassed(t, "prev")
		wantAbsent(t, "a read during the flush, after the expiry", store, "k")
		for range 2 {
			if err := store.Set(ctx, "k", []byte("bad")); err != nil {
				t.Fatalf("a newer write: %v", err)
			}
		}
		l2.setTTL.let()
		wantDropReported(t, flushing)
		wantNoDropNumbersKept(t, store)

		err := store.Flush(ctx)
		switch {
		case !errors.Is(err, iqkvs.ErrInvalidArgument):
			t.Errorf("the next flush did not report the drops of the newer writes: %v", err)
		case strings.Contains(err.Error(), "were lost with it"):
			t.Errorf("the next flush says an earlier write was lost, and every write of the key is reported or in L2: %v", err)
		}
		wantValue(t, "L2 after the next flush", l2.Fake, "k", "prev")
		wantValue(t, "a read after the next flush", store, "k", "prev")
	})

	// Another caller's flush runs after the flush that drops the write and
	// before that flush has taken the write out of L1: an Invalidate of the
	// key holds the key's lock, which the removal needs.
	t.Run("AnotherFlushBeforeTheRemoval", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		store, l1, l2, flushing := droppedWithItsExpiryPassed(t, "prev")
		wantAbsent(t, "a read during the flush, after the expiry", store, "k")
		l1.del.arm()
		invalidating := eventually(func() error { return store.Invalidate(ctx, "k") })
		l1.del.reached(t)
		l2.setTTL.let()
		// This flush waits for the one that drops the write and does not
		// need the key's lock.
		settled(t, "the other caller's flush", eventually(func() error { return store.Flush(ctx) }))
		l1.del.let()
		settled(t, "the invalidation", invalidating)
		wantDropReported(t, flushing)
		wantNoDropNumbersKept(t, store)

		wantValue(t, "L2 after both flushes", l2.Fake, "k", "prev")
		wantValue(t, "a read after both flushes", store, "k", "prev")
	})

	// The read finds the write waiting, and asks L1 for it again under the
	// key's lock, before the flush drops it, and decides that it has expired
	// after: L1's answer is held until another caller's flush, which waits
	// for the one that drops the write, has returned.
	t.Run("AReadThatDecidesAfterTheDrop", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		store, l1, l2, flushing := droppedWithItsExpiryPassed(t, "prev")
		l1.get.armAfter(1)
		reading := eventually(func() error {
			_, found, err := store.Get(ctx, "k")
			if err == nil && found {
				return errors.New("a read after the expiry found the key")
			}
			return err
		})
		l1.get.reached(t)
		l2.setTTL.let()
		settled(t, "the other caller's flush", eventually(func() error { return store.Flush(ctx) }))
		l1.get.let()
		settled(t, "the read", reading)
		wantDropReported(t, flushing)
		wantNoDropNumbersKept(t, store)

		wantValue(t, "a read after the drop", store, "k", "prev")
		if err := store.Flush(ctx); err != nil {
			t.Fatalf("the next flush: %v", err)
		}
		wantValue(t, "L2 after the next flush", l2.Fake, "k", "prev")
	})
}

// TestARefusedWriteThatWaitsAgainGoesBehindAWriteMadeDuringItsFlush is a
// waiting write with an expiry, "new", that replaced a waiting write "w0",
// where the flush in progress has taken "new", L2 refuses it for good, and L2
// then fails for now to take "w0" in its place, so that the flush drops
// neither and both wait again.
//
// L1's clock runs 5ms behind the tier's and L1 publishes a 10ms resolution,
// as in TestTheExpiryOfADroppedWriteGoesWithIt's WithinL1sResolution: by the
// time L2 answers, L1 has expired "new" and the tier's clock is 4ms short of
// its deadline. With nothing else made during the flush, the next flush drops
// "new" and writes "w0". Where a read made during the flush found "new"
// expired, it left a delete of the key waiting, and where a newer write of
// the key was made, that write is waiting: "new" waits behind it and "w0" is
// let go, so the next flush makes the delete or the newer write alone. With
// the delete, the key ends absent, as it does with no read where the next
// flush comes after the deadline of "new", which it makes as a delete. What
// decides is a write of the key waiting when the failed flush ends, and not
// one recorded while it had them: a newer write that Invalidate took out of
// L1 and a read then forgot before the flush ended leaves both waiting, and
// the next flush drops "new" and writes "w0".
func TestARefusedWriteThatWaitsAgainGoesBehindAWriteMadeDuringItsFlush(t *testing.T) {
	for _, c := range []struct {
		name string
		// read has a read made during the flush, and newer a write of newer,
		// which forget has Invalidate take out of L1 and a read then forget.
		read   bool
		newer  string
		forget bool
		// pastTheDeadline moves the tier's clock past the deadline of "new"
		// before the next flush.
		pastTheDeadline bool
		// want is what the key holds after the next flush, empty for absent,
		// and dropped whether that flush reports a drop.
		want    string
		dropped bool
	}{
		{name: "NothingMadeDuringTheFlush", want: "w0", dropped: true},
		{name: "NothingMadeAndTheNextFlushAfterTheDeadline", pastTheDeadline: true},
		{name: "AReadFoundItExpired", read: true},
		{name: "ANewerWrite", newer: "w2", want: "w2"},
		{name: "ANewerWriteForgotten", newer: "w2", forget: true, want: "w0", dropped: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			tierClock := kvtest.NewClock()
			l1Clock := kvtest.NewClockAt(tierClock.Now().Add(-5 * time.Millisecond))
			o1, o2 := keeping, keeping
			o1.Clock, o2.Clock = l1Clock, tierClock
			l1 := &coarseL1{Fake: kvtest.NewFake(o1), resolution: 10 * time.Millisecond}
			l2 := &expiryRefusingL2{Fake: kvtest.NewFake(o2), key: "k", setTTL: newHold()}
			if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64), tiered.WithClock(tierClock))
			defer func() { _ = store.Close() }()

			if err := store.Set(ctx, "k", []byte("w0")); err != nil {
				t.Fatalf("the write the refused one replaces: %v", err)
			}
			if err := store.SetTTL(ctx, "k", []byte("new"), time.Second); err != nil {
				t.Fatalf("the write L2 refuses: %v", err)
			}
			l2.setTTL.arm()
			l2.failNextSet.Store(true)
			flushing := eventually(func() error { return store.Flush(ctx) })
			l2.setTTL.reached(t)
			l1Clock.Advance(1001 * time.Millisecond)
			tierClock.Advance(996 * time.Millisecond)
			if c.read {
				wantAbsent(t, "a read during the flush, after L1 expired the write", store, "k")
			}
			if c.newer != "" {
				if err := store.Set(ctx, "k", []byte(c.newer)); err != nil {
					t.Fatalf("the newer write: %v", err)
				}
			}
			if c.forget {
				if err := store.Invalidate(ctx, "k"); err != nil {
					t.Fatalf("invalidating: %v", err)
				}
				wantAbsent(t, "a read during the flush, after Invalidate took the newer write out of L1", store, "k")
			}
			l2.setTTL.let()
			select {
			case err := <-flushing:
				if !errors.Is(err, iqkvs.ErrUnavailable) || errors.Is(err, iqkvs.ErrInvalidArgument) {
					t.Errorf("the flush's error is not L2's failure alone: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the flush did not return within five seconds")
			}
			if n := store.Pending(); n != 1 {
				t.Errorf("%d keys have a write waiting after the failed flush, want 1", n)
			}

			if c.pastTheDeadline {
				tierClock.Advance(5 * time.Millisecond)
			}
			err := store.Flush(ctx)
			switch {
			case c.dropped && !errors.Is(err, iqkvs.ErrInvalidArgument):
				t.Errorf("the next flush did not report the drop: %v", err)
			case !c.dropped && err != nil:
				t.Errorf("the next flush: %v", err)
			}
			wantState(t, "L2 after the next flush", l2.Fake, "k", c.want)
			wantState(t, "a read after the next flush", store, "k", c.want)
		})
	}
}

// TestAWriteAFlushFailedToTakeStaysBehindANewerOne is a write of a key that
// the flush in progress has taken and that L2 then fails to take for now,
// made to wait again behind a newer write of the key made during that flush,
// which L2 refuses for good at the next flush.
//
// The newer write had nothing to give way to, because the older one was with
// the flush when it was recorded, and the failed flush discarded the older
// one because a newer write was waiting. The next flush dropped the newer
// write, and the key read as L2 had it before both. The failed flush now puts
// the older write behind the newer one, and the drop writes it in its place.
func TestAWriteAFlushFailedToTakeStaysBehindANewerOne(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l2 := &valueRefusingL2{Fake: kvtest.NewFake(keeping), bad: "bad", taken: newHold()}
	if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("a")); err != nil {
		t.Fatalf("the first write: %v", err)
	}
	l2.taken.arm()
	flushing := eventually(func() error { return store.Flush(ctx) })
	l2.taken.reached(t)
	l2.down.Store(true)
	if err := store.Set(ctx, "k", []byte("bad")); err != nil {
		t.Fatalf("the write L2 refuses: %v", err)
	}
	l2.taken.let()
	select {
	case err := <-flushing:
		if !errors.Is(err, iqkvs.ErrUnavailable) {
			t.Errorf("the flush L2 failed did not report it: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the flush did not return within five seconds")
	}

	l2.down.Store(false)
	if err := store.Flush(ctx); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("the next flush did not report the drop: %v", err)
	}
	wantValue(t, "a read after the next flush", store, "k", "a")
	wantValue(t, "L2 after the next flush", l2.Fake, "k", "a")
}

// TestAFailedFlushLeavesANewerWriteKeepingTheOneItReplaced is a write "a"
// that the flush in progress has taken and L2 then fails to take for now,
// while "b" and then "bad", which L2 refuses for good, are written to its key.
//
// "bad" keeps "b", which is newer than "a", so the failed flush must leave
// "bad" keeping "b" and put "a" behind "b". Kept ahead of "b" instead, "a"
// was what the next flush wrote in the dropped write's place, and the key
// read as a value an acknowledged write had replaced.
func TestAFailedFlushLeavesANewerWriteKeepingTheOneItReplaced(t *testing.T) {
	store, l2 := failWhileTwoWritesAreMade(t, "b", "bad")
	err := store.Flush(testutil.CleanupContext(t))
	switch {
	case !errors.Is(err, iqkvs.ErrInvalidArgument):
		t.Errorf("the next flush did not report the drop: %v", err)
	case strings.Contains(err.Error(), "were lost with it"):
		t.Errorf("the next flush says an earlier write was lost, and it wrote the one kept: %v", err)
	}
	wantValue(t, "a read after the next flush", store, "k", "b")
	wantValue(t, "L2 after the next flush", l2.Fake, "k", "b")
}

// TestAFailedFlushKeepsItsWriteBehindTwoLaterWritesTheNextFlushDrops is the
// same failed flush with two writes of the key made during it, both of which
// L2 refuses for good.
//
// The failed flush let "a" go, because the newer write already kept one, and
// marked the one kept as having let a write go. The next flush dropped both
// later writes, and "a", which L2 would have taken, was lost: the key read as
// L2 had it before all three, and the flush could only say so. The failed
// flush now puts "a" behind both, and the next flush drops both and writes
// "a" in their place.
func TestAFailedFlushKeepsItsWriteBehindTwoLaterWritesTheNextFlushDrops(t *testing.T) {
	store, l2 := failWhileTwoWritesAreMade(t, "bad", "bad")
	err := store.Flush(testutil.CleanupContext(t))
	switch {
	case !errors.Is(err, iqkvs.ErrInvalidArgument):
		t.Errorf("the next flush did not report the drops: %v", err)
	case strings.Count(err.Error(), "was dropped at the flush") != 2:
		t.Errorf("the next flush did not report both drops: %v", err)
	case strings.Contains(err.Error(), "lost"):
		t.Errorf("the next flush says a write was lost, and it wrote the one kept: %v", err)
	}
	if n := store.Pending(); n != 0 {
		t.Errorf("%d writes are waiting after the flush, want 0", n)
	}
	if n := tiered.HeldWrites(store); n != 0 {
		t.Errorf("%d writes are held after the flush, want 0", n)
	}
	wantValue(t, "a read after the next flush", store, "k", "a")
	wantValue(t, "L2 after the next flush", l2.Fake, "k", "a")
}

// TestAnExpiryDeleteBehindTwoLaterWritesTheFlushDropsIsMade is a delete a
// read left waiting for the expiry of a write no flush has dropped, behind
// which two later writes of the key are made, where L2 then refuses both of
// them for good.
//
// The write whose expiry the delete stands for was acknowledged, and the
// delete is what takes from L2 the value that write replaced. The second
// later write let it go to keep the key one deep, and once the flush dropped
// both later writes the key read as that value, which the flush could only
// report as a loss. It is now kept, and the flush makes it in their place: the
// key ends absent, as it does under write-through, where the expired write
// took L2's value and the two refused writes left nothing. The delete is let
// go only where the write it stands for is dropped
// (TestTheExpiryOfADroppedWriteGoesWithIt). In the second case a flush L2
// failed puts the delete back behind the two later writes, made during it.
func TestAnExpiryDeleteBehindTwoLaterWritesTheFlushDropsIsMade(t *testing.T) {
	for _, c := range []struct {
		name string
		// failed has L2 fail for now to make the delete at a flush, during
		// which both later writes are made; otherwise they are made while
		// the delete waits.
		failed bool
	}{{name: "BehindNewerWrites"}, {name: "PutBackByAFailedFlush", failed: true}} {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			clock := kvtest.NewClock()
			o := keeping
			o.Clock = clock
			l2 := &valueRefusingL2{Fake: kvtest.NewFake(o), bad: "bad", deleteHold: newHold()}
			if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(kvtest.NewFake(o), l2, tiered.WithWriteBack(64), tiered.WithClock(clock))
			defer closeStore(t, store)

			if err := store.SetTTL(ctx, "k", []byte("new"), time.Second); err != nil {
				t.Fatalf("setting with an expiry: %v", err)
			}
			clock.Advance(2 * time.Second)
			wantAbsent(t, "a read after the expiry", store, "k")

			newer := func() {
				t.Helper()
				for range 2 {
					if err := store.Set(ctx, "k", []byte("bad")); err != nil {
						t.Fatalf("a later write: %v", err)
					}
				}
			}
			switch {
			case c.failed:
				l2.deleteHold.arm()
				l2.deleteDown.Store(true)
				flushing := eventually(func() error { return store.Flush(ctx) })
				l2.deleteHold.reached(t)
				newer()
				l2.deleteHold.let()
				select {
				case err := <-flushing:
					if !errors.Is(err, iqkvs.ErrUnavailable) {
						t.Errorf("the flush L2 failed did not report it: %v", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("the flush did not return within five seconds")
				}
				l2.deleteDown.Store(false)
			default:
				newer()
			}

			err := store.Flush(ctx)
			switch {
			case !errors.Is(err, iqkvs.ErrInvalidArgument):
				t.Errorf("the flush did not report the drops: %v", err)
			case strings.Contains(err.Error(), "lost"):
				t.Errorf("the flush says a write was lost, and it made the delete kept: %v", err)
			}
			wantAbsent(t, "L2 after the flush", l2.Fake, "k")
			wantAbsent(t, "a read after the flush", store, "k")
		})
	}
}

// TestAWriteAtTheLimitIsNotToldANewerWritesDropIsItsOwn is a write that
// reaches the limit, waits for another caller's flush, and is replaced
// before its own flush takes what is waiting by a newer write of the key,
// which L2 refuses for good. The newer write's caller gave up waiting, so the
// first write's flush is the one that drops it.
//
// The drop is of the newer write and not of this one, which that flush
// writes to L2 in the dropped write's place, so this write's error must not
// say that it did not take effect. The two are told apart by the number each
// was given when it was recorded, not by the key.
func TestAWriteAtTheLimitIsNotToldANewerWritesDropIsItsOwn(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l1 := kvtest.NewFake(keeping)
	l2 := &valueRefusingL2{Fake: kvtest.NewFake(keeping), bad: "bad", taken: newHold()}
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(1))
	defer closeStore(t, store)

	l2.taken.arm()
	other := eventually(func() error { return store.Set(ctx, "x", []byte("v")) })
	l2.taken.reached(t)

	first := eventually(func() error { return store.Set(ctx, "k", []byte("a")) })
	if finished, err := overtaking(first); finished {
		t.Fatalf("the write did not wait for the flush in progress: %v", err)
	}
	newerCtx, cancel := context.WithCancel(ctx)
	newer := eventually(func() error { return store.Set(newerCtx, "k", []byte("bad")) })
	if finished, err := overtaking(newer); finished {
		t.Fatalf("the newer write did not wait for the flush in progress: %v", err)
	}
	cancel()
	select {
	case err := <-newer:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("the newer write's wait did not end with its context: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the newer write did not return within five seconds")
	}
	l2.taken.let()
	settled(t, "the other caller's write", other)

	var err error
	select {
	case err = <-first:
	case <-time.After(5 * time.Second):
		t.Fatal("the write did not return within five seconds")
	}
	var opErr *iqkvs.OpError
	switch {
	case err == nil:
		t.Fatal("the write's flush dropped a write and reported nothing")
	case !iqkvs.IsAmbiguous(err):
		t.Errorf("the write is told it did not take effect, and the write dropped was the newer one: %v", err)
	case !errors.As(err, &opErr) || opErr.Operation != iqkvs.OpSet || opErr.Kind == iqkvs.KindInvalid:
		t.Errorf("the write's error is not its own, or calls it invalid: %v", err)
	}
	// The flush took the key out of L1, which held the dropped write, so the
	// write is in L2 and not in L1 until a read fills it.
	wantAbsent(t, "L1 after the write's flush", l1, "k")
	wantValue(t, "L2 after the write's flush", l2.Fake, "k", "a")
	wantValue(t, "a read after the write's flush", store, "k", "a")
}

// TestAWriteOfAKeyAtItsLimitFlushesBeforeItIsMade is a key that keeps as many
// waiting writes as the limit while another caller's flush is writing to L2,
// and a write of it whose caller gives up waiting.
//
// Recorded at once, the write let the key's oldest waiting write go to keep it
// within the limit, and a flush that then dropped every write the key kept
// lost that one, although every flush had succeeded. The write now flushes
// first, and waits for the flush in progress to do so; where its context ends
// while it waits, it is not made, and its error says so.
func TestAWriteOfAKeyAtItsLimitFlushesBeforeItIsMade(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l1 := kvtest.NewFake(keeping)
	l2 := &valueRefusingL2{Fake: kvtest.NewFake(keeping), bad: "bad", taken: newHold()}
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(2))
	defer closeStore(t, store)

	if err := store.Set(ctx, "y", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	l2.taken.arm()
	flushing := eventually(func() error { return store.Flush(ctx) })
	l2.taken.reached(t)
	// Let go before the store is closed, so that a test that fails before it
	// lets the flush go does not leave Close waiting for it.
	var release sync.Once
	letGo := func() { release.Do(l2.taken.let) }
	defer letGo()

	if err := store.Set(ctx, "k", []byte("a")); err != nil {
		t.Fatalf("the first write of the key: %v", err)
	}
	secondCtx, cancelSecond := context.WithCancel(ctx)
	second := eventually(func() error { return store.Set(secondCtx, "k", []byte("b")) })
	if finished, err := overtaking(second); finished {
		cancelSecond()
		t.Fatalf("the write at the limit did not wait for the flush in progress: %v", err)
	}
	cancelSecond()
	settledWith(t, "the write at the limit", second, iqkvs.IsAmbiguous)

	thirdCtx, cancelThird := context.WithCancel(ctx)
	third := eventually(func() error { return store.Set(thirdCtx, "k", []byte("c")) })
	if finished, err := overtaking(third); finished {
		cancelThird()
		t.Fatalf("the write of a key at its limit did not wait for the flush in progress: %v", err)
	}
	cancelThird()
	var err error
	select {
	case err = <-third:
	case <-time.After(5 * time.Second):
		t.Fatal("the write of a key at its limit did not return within five seconds")
	}
	switch {
	case err == nil:
		t.Fatal("the write of a key at its limit was made while the flush it needed could not run")
	case iqkvs.IsAmbiguous(err):
		t.Errorf("the write that was not made says it may have taken effect: %v", err)
	case !errors.Is(err, context.Canceled):
		t.Errorf("the write that was not made does not say why: %v", err)
	}
	wantValue(t, "a read after the write that was not made", store, "k", "b")

	letGo()
	settled(t, "the flush in progress", flushing)
	if err := store.Flush(ctx); err != nil {
		t.Fatalf("flushing: %v", err)
	}
	wantValue(t, "L2 after the flush", l2.Fake, "k", "b")
}
