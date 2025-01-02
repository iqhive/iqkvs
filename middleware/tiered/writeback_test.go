package tiered_test

import (
	"context"
	"errors"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errkind"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/middleware/tiered"
	"iter"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestAnInvalidationUnderWriteBackMayDiscardAWaitingWrite is what an
// invalidation mechanism costs under write-back, and what the descriptor
// therefore says.
//
// An invalidation removes L1's entry, and a value still waiting for the flush
// that L1 no longer has is taken to be gone. A read before the flush forgets
// it, as it would a value L1 evicted, and the flush then does not write it to
// L2. So a write-back tier with a feed may discard an acknowledged write by
// itself, whatever its tiers promise, and it publishes MayEvict. It used to
// publish the weaker of its tiers' retentions, which over two tiers that evict
// nothing was NoEviction, and Require accepted a caller who needed a store
// that does not discard data.
//
// Should a waiting write ever survive an invalidation, the first half of this
// test fails, and the descriptor may promise again what the tiers promise.
func TestAnInvalidationUnderWriteBackMayDiscardAWaitingWrite(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l2 := kvtest.NewFake(keeping)
	events := make(chan iqkvs.Event)
	store := tiered.Wrap(kvtest.NewFake(keeping), l2,
		tiered.WithWriteBack(8), tiered.WithInvalidationFeed(sentFeed(events)))
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	before := store.Invalidations()
	events <- iqkvs.Event{Type: iqkvs.EventReset}
	awaitInvalidation(t, store, before)

	if _, found, err := store.Get(ctx, "k"); err != nil || found {
		t.Errorf("a waiting write was read after a reset emptied L1: found=%v err=%v", found, err)
	}
	if err := store.Flush(ctx); err != nil {
		t.Fatalf("flushing: %v", err)
	}
	if _, found, err := l2.Get(ctx, "k"); err != nil || found {
		t.Errorf("a waiting write reached L2 after a reset emptied L1: found=%v err=%v", found, err)
	}

	if got := store.Descriptor().Retention; got != iqkvs.MayEvict {
		t.Errorf("a write-back tier that discarded an acknowledged write publishes retention %v", got)
	}
	if err := iqkvs.Require(store, iqkvs.Requirements{NoEviction: true}); !errors.Is(err, iqkvs.ErrRequirementsNotMet) {
		t.Errorf("a caller requiring no eviction was accepted by a tier that discarded a write: %v", err)
	}
}

// TestWriteBackRetentionFollowsTheInvalidationMechanism is the rule for each
// mechanism that can be configured, over two tiers that evict nothing.
//
// L2's watch removes an L1 entry as the feed above does, when L2 reports a
// change to the key, and that includes the change a flush makes: a key written
// again after its earlier value was flushed, and before L2's event for that
// flush has arrived, is waiting in L1 when the event removes it.
//
// The L1 bound does not touch a waiting write. The write is held under the
// caller's expiry and not the bound, and a fill, which is what the bound
// applies to, does not write over a waiting write: it did once, and a bounded
// copy of L2's older value then expired from over the write and took it with
// it, which TestAFillDoesNotOverwriteAWaitingWrite holds closed. An explicit
// call is the caller's own request. So with either of those, or with none,
// the tier promises what its tiers promise, and the nothing-evicted rows
// below are true only while no other path loses a waiting write; the tests in
// race_test.go hold closed the paths that were found.
func TestWriteBackRetentionFollowsTheInvalidationMechanism(t *testing.T) {
	never := func(context.Context) iter.Seq2[iqkvs.Event, error] {
		return func(func(iqkvs.Event, error) bool) {}
	}
	cases := []struct {
		name string
		opt  tiered.Option
		want iqkvs.Retention
	}{
		{"Explicit", func(*tiered.Options) {}, iqkvs.NoEviction},
		{"Bound", tiered.WithL1TTL(time.Minute), iqkvs.NoEviction},
		{"Feed", tiered.WithInvalidationFeed(never), iqkvs.MayEvict},
		{"Watch", tiered.WithWatchInvalidation(), iqkvs.MayEvict},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			store := tiered.Wrap(kvtest.NewFake(keeping), kvtest.NewFake(keeping),
				tiered.WithWriteBack(8), c.opt)
			defer closeStore(t, store)

			if got := store.Descriptor().Retention; got != c.want {
				t.Errorf("a write-back tier over two tiers that evict nothing publishes %v, want %v", got, c.want)
			}
		})
	}
}

// TestAWaitingDeleteIsKeptOnlyInThisProcess is what write-back's durability
// is capped at.
//
// A delete under write-back removes the key from L1 and records that L2 is
// still to be told. That record is in this process's memory and nowhere else:
// L2 still holds the value, and a process that ended before the flush would
// leave it there for the next process over the same tiers to read. So however
// durable the tiers are, a write that has returned has reached this process,
// which is ProcessLocal, and no further. The descriptor used to publish the
// weaker of the two tiers' durabilities, replicated over two replicated tiers,
// and Require accepted a caller who needed a write to reach more than one
// machine.
func TestAWaitingDeleteIsKeptOnlyInThisProcess(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l1, l2 := kvtest.NewFake(keeping), kvtest.NewFake(keeping)
	if err := l2.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(8))
	if err := store.Delete(ctx, "k"); err != nil {
		t.Fatalf("deleting: %v", err)
	}

	// The process ends here as far as the tiers can tell: nothing flushes,
	// and a second tier over the same two stores is the next process.
	next := tiered.Wrap(l1, l2, tiered.WithWriteBack(8))
	if _, found, err := next.Get(ctx, "k"); err != nil || !found {
		t.Errorf("the next process over the same tiers did not read the deleted value back: found=%v err=%v",
			found, err)
	}
	closeStore(t, next)
	closeStore(t, store)

	got := store.Descriptor().Durability
	if got != iqkvs.ProcessLocal {
		t.Errorf("a write-back tier over two %v tiers publishes durability %v, want %v",
			keeping.Durability, got, iqkvs.ProcessLocal)
	}
	for _, d := range []iqkvs.Durability{iqkvs.OSBuffered, iqkvs.Fsynced, iqkvs.Replicated} {
		if err := iqkvs.Require(store, iqkvs.Requirements{MinDurability: d}); !errors.Is(err, iqkvs.ErrRequirementsNotMet) {
			t.Errorf("a caller requiring durability %v was accepted by a tier that keeps a delete only in this process: %v",
				d, err)
		}
	}
	if err := iqkvs.Require(store, iqkvs.Requirements{MinDurability: iqkvs.ProcessLocal}); err != nil {
		t.Errorf("a caller requiring durability %v was refused by a tier that keeps every write in this process: %v",
			iqkvs.ProcessLocal, err)
	}
}

// TestWriteBackDurabilityIsNoBetterThanThisProcess is the rule over pairs of
// tiers: the weaker of the two, and never better than ProcessLocal.
//
// A tier that already promises less than that keeps the pair to its promise,
// and one that promises nothing leaves the pair promising nothing.
func TestWriteBackDurabilityIsNoBetterThanThisProcess(t *testing.T) {
	cases := []struct{ l1, l2, want iqkvs.Durability }{
		{iqkvs.Replicated, iqkvs.Replicated, iqkvs.ProcessLocal},
		{iqkvs.Fsynced, iqkvs.OSBuffered, iqkvs.ProcessLocal},
		{iqkvs.ProcessLocal, iqkvs.Replicated, iqkvs.ProcessLocal},
		{iqkvs.Replicated, iqkvs.Volatile, iqkvs.Volatile},
	}
	for _, c := range cases {
		store := tiered.Wrap(kvtest.NewFake(kvtest.FakeOptions{Durability: c.l1}),
			kvtest.NewFake(kvtest.FakeOptions{Durability: c.l2}), tiered.WithWriteBack(8))
		if got := store.Descriptor().Durability; got != c.want {
			t.Errorf("a write-back tier over an L1 that is %v and an L2 that is %v publishes %v, want %v",
				c.l1, c.l2, got, c.want)
		}
		closeStore(t, store)
	}
	store := tiered.Wrap(kvtest.NewFake(keeping), newPlainStore(), tiered.WithWriteBack(8))
	defer closeStore(t, store)
	if got := store.Descriptor().Durability; got != iqkvs.DurabilityUnknown {
		t.Errorf("a write-back tier over an L2 that promises nothing publishes durability %v", got)
	}
}

// TestUnderWriteBackTheBoundDoesNotLimitAWrittenValue is what the notes say
// about WithL1TTL under write-back, and why.
//
// A value written under write-back is held in L1 under its own expiry and not
// the bound, because a read before the flush that finds it gone from L1 takes
// the write to be gone and forgets it, and it stays there on those terms after
// the flush. So a read of it can be staler than the bound,
// and the notes, which said that the bound was how stale a read could be, say
// instead that it does not limit a written value.
func TestUnderWriteBackTheBoundDoesNotLimitAWrittenValue(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()
	o := keeping
	o.Clock = clock
	l2 := kvtest.NewFake(o)
	store := tiered.Wrap(kvtest.NewFake(o), l2, tiered.WithWriteBack(8), tiered.WithL1TTL(time.Minute))
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("mine")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if err := store.Flush(ctx); err != nil {
		t.Fatalf("flushing: %v", err)
	}
	// Another writer changes L2, and nothing tells this tier.
	if err := l2.Set(ctx, "k", []byte("theirs")); err != nil {
		t.Fatalf("writing to L2 behind the tier: %v", err)
	}
	clock.Advance(2 * time.Minute)
	wantValue(t, "twice the bound after another writer's change", store, "k", "mine")

	notes := strings.Join(store.Descriptor().Notes, "\n")
	if strings.Contains(notes, "which is how stale a read can be") {
		t.Errorf("the notes say the bound limits every read:\n%s", notes)
	}
	if !strings.Contains(notes, "the bound does not limit how stale a read of it can be") {
		t.Errorf("the notes do not say the bound leaves a written value alone:\n%s", notes)
	}
}

// TestAWaitingWriteWhoseExpiryPassedStaysAbsent is a write-back write with an
// expiry whose expiry passes before anything flushes it.
//
// Forgetting a pending write after L1 expiry could resurrect an older L2
// value on the following read. Expired pending writes must remain absent, and
// a flush must not leave the superseded L2 value behind.
func TestAWaitingWriteWhoseExpiryPassedStaysAbsent(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, _, l2, clock := onOneClock(t)

	if err := store.SetTTL(ctx, "k", []byte("new"), time.Second); err != nil {
		t.Fatalf("setting with an expiry: %v", err)
	}
	wantValue(t, "before the expiry", store, "k", "new")
	clock.Advance(2 * time.Second)

	wantAbsent(t, "the first read after the expiry", store, "k")
	wantAbsent(t, "the second read after the expiry", store, "k")
	if found, err := store.Exists(ctx, "k"); err != nil || found {
		t.Errorf("Exists after the expiry: found=%v err=%v", found, err)
	}
	if err := store.Flush(ctx); err != nil {
		t.Fatalf("flushing: %v", err)
	}
	wantAbsent(t, "L2 after the flush", l2, "k")
	wantAbsent(t, "a read after the flush", store, "k")
}

// TestTheFlushGivesL2WhatIsLeftOfAnExpiry is a write-back write with an
// expiry, flushed after part or all of its expiry has passed.
//
// The flush wrote it to L2 with its whole expiry, counted from the flush
// rather than from the write, so L2 kept it for as long after the flush as the
// caller had asked for after the write, and a read found it after it should
// have expired: after L1's copy expired, or in place of what it replaced when
// the expiry had passed before the flush. What is left is on the tier's clock,
// and nothing left is a delete.
func TestTheFlushGivesL2WhatIsLeftOfAnExpiry(t *testing.T) {
	t.Run("PartOfItLeft", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		store, _, l2, clock := onOneClock(t)
		if err := store.SetTTL(ctx, "k", []byte("new"), 10*time.Second); err != nil {
			t.Fatalf("setting with an expiry: %v", err)
		}
		clock.Advance(6 * time.Second)
		if err := store.Flush(ctx); err != nil {
			t.Fatalf("flushing: %v", err)
		}
		info, err := l2.Expiration(ctx, "k")
		if err != nil {
			t.Fatalf("reading L2's expiry: %v", err)
		}
		if info.State != iqkvs.ExpirationScheduled || info.Remaining != 4*time.Second {
			t.Errorf("L2 was given %v left (%v), want 4s", info.Remaining, info.State)
		}
		clock.Advance(5 * time.Second)
		wantAbsent(t, "L2 after the write's expiry", l2, "k")
		wantAbsent(t, "a read after the write's expiry", store, "k")
	})
	t.Run("NoneOfItLeft", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		store, _, l2, clock := onOneClock(t)
		if err := store.SetTTL(ctx, "k", []byte("new"), time.Second); err != nil {
			t.Fatalf("setting with an expiry: %v", err)
		}
		clock.Advance(2 * time.Second)
		// Nothing reads the key before the flush.
		if err := store.Flush(ctx); err != nil {
			t.Fatalf("flushing: %v", err)
		}
		wantAbsent(t, "L2 after the flush", l2, "k")
		wantAbsent(t, "a read after the flush", store, "k")
	})
	// At the deadline itself nothing is left, and an expiry of nothing is one
	// L2 refuses for good: given to L2, the flush dropped the write, reported
	// it as a write that did not take effect, and left L2 holding what it
	// replaced.
	t.Run("ExactlyAtTheDeadline", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		store, _, l2, clock := onOneClock(t)
		if err := store.SetTTL(ctx, "k", []byte("new"), time.Second); err != nil {
			t.Fatalf("setting with an expiry: %v", err)
		}
		clock.Advance(time.Second)
		if err := store.Flush(ctx); err != nil {
			t.Fatalf("flushing at the deadline: %v", err)
		}
		wantAbsent(t, "L2 after the flush", l2, "k")
		wantAbsent(t, "a read after the flush", store, "k")
	})
}

// TestAWaitingWriteL1ExpiredWithinItsResolutionStaysAbsent is the same write
// over an L1 whose clock lagged the tier's when it stamped the write's expiry
// and has caught up by the read, as the reading of a coarse clock that lags
// real time by up to its resolution does between ticks. L1 publishes that
// resolution, and it expires the write before the deadline the tier took, by
// less than the resolution.
//
// Judged on the tier's clock alone, the write had not yet expired, so the read
// took it to be gone as an evicted one is, forgot it, and the read after that
// returned from L2 the value it had replaced.
func TestAWaitingWriteL1ExpiredWithinItsResolutionStaysAbsent(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	tierClock := kvtest.NewClock()
	l1Clock := kvtest.NewClockAt(tierClock.Now().Add(-5 * time.Millisecond))
	o1, o2 := keeping, keeping
	o1.Clock, o2.Clock = l1Clock, tierClock
	l1 := &coarseL1{Fake: kvtest.NewFake(o1), resolution: 10 * time.Millisecond}
	l2 := kvtest.NewFake(o2)
	if err := l2.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(8), tiered.WithClock(tierClock))
	defer closeStore(t, store)

	if err := store.SetTTL(ctx, "k", []byte("new"), time.Second); err != nil {
		t.Fatalf("setting with an expiry: %v", err)
	}
	// L1's clock catches up and passes the expiry it stamped; the tier's is
	// four milliseconds short of its deadline.
	l1Clock.Advance(1001 * time.Millisecond)
	tierClock.Advance(996 * time.Millisecond)

	wantAbsent(t, "the first read after L1 expired the write", store, "k")
	wantAbsent(t, "the second read after L1 expired the write", store, "k")
	if err := store.Flush(ctx); err != nil {
		t.Fatalf("flushing: %v", err)
	}
	wantAbsent(t, "L2 after the flush", l2, "k")
}

// TestAWriteL2CannotHoldIsRefusedBeforeItIsAcknowledged is a write-back write
// that L2's descriptor says L2 refuses, over an L1 that takes it: a key beyond
// the key limit L2 publishes, or empty where L2 offers no empty key, in a
// value written or in a delete; a value beyond the value limit L2 publishes;
// an expiry longer than the longest L2 publishes; or an expiry where L2 takes
// none.
func TestAWriteL2CannotHoldIsRefusedBeforeItIsAcknowledged(t *testing.T) {
	const longest = time.Hour
	noEmptyKey := func(o kvtest.FakeOptions) iqkvs.Store {
		o.Withhold = iqkvs.CapEmptyKey
		return newDriverLikeL2(o, 0)
	}
	withLongest := func(o kvtest.FakeOptions) iqkvs.Store { return newDriverLikeL2(o, longest) }
	cases := []struct {
		name  string
		write func(ctx context.Context, s *tiered.Store) error
		want  error
		// op is the operation the refusal names; the zero value is Set.
		op iqkvs.Operation
		// kind is how the refusal is classified; the zero value is invalid.
		kind iqkvs.ErrorKind
		// l2 builds L2 from the fake's options, which publish a key and a
		// value limit of eight bytes; nil is a driverLikeL2 that publishes no
		// longest expiry.
		l2 func(o kvtest.FakeOptions) iqkvs.Store
		// accepted is how many writes the call makes that fit, each of them
		// to the key "fits", which L2 holds as "old" beforehand, and fitted is
		// what L2 holds under it after the flush, "" for nothing.
		accepted int
		fitted   string
	}{
		{
			name:  "Value",
			write: func(ctx context.Context, s *tiered.Store) error { return s.Set(ctx, "k", []byte("123456789")) },
			want:  iqkvs.ErrValueTooLarge,
		},
		{
			name: "ValueWithAnExpiry",
			write: func(ctx context.Context, s *tiered.Store) error {
				return s.SetTTL(ctx, "k", []byte("123456789"), time.Minute)
			},
			want: iqkvs.ErrValueTooLarge,
		},
		{
			name:  "Key",
			write: func(ctx context.Context, s *tiered.Store) error { return s.Set(ctx, "long-key!", []byte("v")) },
			want:  iqkvs.ErrKeyTooLarge,
		},
		{
			name: "InABatch",
			write: func(ctx context.Context, s *tiered.Store) error {
				return s.SetMany(ctx, []iqkvs.SetItem{
					{Key: "k", Value: []byte("123456789")},
					{Key: "fits", Value: []byte("v")},
				})
			},
			want:     iqkvs.ErrValueTooLarge,
			accepted: 1, fitted: "v",
		},
		{
			// As the drivers that publish a key limit refuse a Delete of a
			// key beyond it, which write-through passes on to L2.
			name:  "ADeleteOfAKeyBeyondL2sLimit",
			write: func(ctx context.Context, s *tiered.Store) error { return s.Delete(ctx, "long-key!") },
			want:  iqkvs.ErrKeyTooLarge,
			op:    iqkvs.OpDelete,
		},
		{
			name: "ADeleteOfAKeyBeyondL2sLimitInABatch",
			write: func(ctx context.Context, s *tiered.Store) error {
				return s.DeleteMany(ctx, []string{"long-key!", "fits"})
			},
			want:     iqkvs.ErrKeyTooLarge,
			op:       iqkvs.OpDelete,
			accepted: 1,
		},
		{
			name:  "AnEmptyKeyWhereL2TakesNone",
			write: func(ctx context.Context, s *tiered.Store) error { return s.Set(ctx, "", []byte("v")) },
			want:  iqkvs.ErrInvalidKey,
			l2:    noEmptyKey,
		},
		{
			name:  "ADeleteOfAnEmptyKeyWhereL2TakesNone",
			write: func(ctx context.Context, s *tiered.Store) error { return s.Delete(ctx, "") },
			want:  iqkvs.ErrInvalidKey,
			op:    iqkvs.OpDelete,
			l2:    noEmptyKey,
		},
		{
			name: "AnExpiryBeyondL2sLongest",
			write: func(ctx context.Context, s *tiered.Store) error {
				return s.SetTTL(ctx, "k", []byte("v"), longest+time.Second)
			},
			want: iqkvs.ErrInvalidTTL,
			l2:   withLongest,
		},
		{
			name: "AnExpiryBeyondL2sLongestInABatch",
			write: func(ctx context.Context, s *tiered.Store) error {
				return s.SetMany(ctx, []iqkvs.SetItem{
					{Key: "k", Value: []byte("v"), TTL: longest + time.Second},
					{Key: "fits", Value: []byte("v"), TTL: longest},
				})
			},
			want:     iqkvs.ErrInvalidTTL,
			l2:       withLongest,
			accepted: 1, fitted: "v",
		},
		{
			// A request can violate value and expiry bounds together; retain
			// the lower tier's reported refusal rather than substituting one.
			name: "AValueBeyondL2sLimitWithAnExpiryBeyondItsLongest",
			write: func(ctx context.Context, s *tiered.Store) error {
				return s.SetTTL(ctx, "k", []byte("123456789"), longest+time.Second)
			},
			want: iqkvs.ErrValueTooLarge,
			l2:   withLongest,
		},
		{
			name: "AKeyBeyondL2sLimitWithAnExpiryBeyondItsLongest",
			write: func(ctx context.Context, s *tiered.Store) error {
				return s.SetTTL(ctx, "long-key!", []byte("v"), longest+time.Second)
			},
			want: iqkvs.ErrKeyTooLarge,
			l2:   withLongest,
		},
		{
			// The tier's SetTTL is not offered over such an L2, so an item of
			// SetMany is the one write that can name an expiry there.
			name: "AnExpiryWhereL2TakesNoneInABatch",
			write: func(ctx context.Context, s *tiered.Store) error {
				return s.SetMany(ctx, []iqkvs.SetItem{
					{Key: "k", Value: []byte("v"), TTL: time.Minute},
					{Key: "fits", Value: []byte("v")},
				})
			},
			want: iqkvs.ErrUnsupported,
			kind: iqkvs.KindUnsupported,
			l2: func(o kvtest.FakeOptions) iqkvs.Store {
				o.Withhold = iqkvs.CapTTL
				return kvtest.NewFake(o)
			},
			accepted: 1, fitted: "v",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			newL2 := func() iqkvs.Store {
				o := keeping
				o.Limits = &iqkvs.Limits{MaxKeyBytes: 8, MaxValueBytes: 8}
				l2 := c.l2
				if l2 == nil {
					l2 = func(o kvtest.FakeOptions) iqkvs.Store { return newDriverLikeL2(o, 0) }
				}
				s := l2(o)
				for _, key := range []string{"k", "fits"} {
					if err := s.Set(ctx, key, []byte("old")); err != nil {
						t.Fatalf("seeding L2: %v", err)
					}
				}
				return s
			}

			// What write-through gets from the same L2, which is the error
			// the refusal before the acknowledgement stands in for.
			through := tiered.Wrap(kvtest.NewFake(keeping), newL2())
			defer closeStore(t, through)
			if err := c.write(ctx, through); !errors.Is(err, c.want) {
				t.Fatalf("write-through over this L2 does not refuse the write as the test expects: %v", err)
			}

			l2 := newL2()
			store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
			defer closeStore(t, store)

			kind, driver := iqkvs.KindInvalid, iqkvs.Inspect(l2).Driver
			if c.kind != iqkvs.KindUnknown {
				kind, driver = c.kind, store.Descriptor().Driver
			}
			op := iqkvs.OpSet
			if c.op != iqkvs.OpUnknown {
				op = c.op
			}
			err := c.write(ctx, store)
			var opErr *iqkvs.OpError
			switch {
			case err == nil:
				t.Fatal("a write L2 cannot hold was acknowledged")
			case !errors.Is(err, c.want):
				t.Errorf("the refusal is not the one L2 gives: %v", err)
			case !errors.As(err, &opErr) || opErr.Kind != kind || opErr.Retry != iqkvs.RetryNever:
				t.Errorf("the refusal is not classified as %v and never to be retried: %v", kind, err)
			case opErr.Driver != driver:
				t.Errorf("the refusal names %q and not %q", opErr.Driver, driver)
			case opErr.Operation != op:
				t.Errorf("the refusal names %v and not %v", opErr.Operation, op)
			case iqkvs.IsAmbiguous(err):
				t.Errorf("the refusal says the write may have taken effect: %v", err)
			case strings.Contains(err.Error(), "long-key!"):
				t.Error("the refusal names the key")
			}
			if n := store.Pending(); n != c.accepted {
				t.Errorf("%d writes are waiting after the refusal, want %d", n, c.accepted)
			}
			wantValue(t, "a read after the refusal", store, "k", "old")
			if err := store.Flush(ctx); err != nil {
				t.Errorf("a flush after the refusal failed: %v", err)
			}
			switch {
			case c.accepted == 0:
			case c.fitted == "":
				wantAbsent(t, "L2 after the flush", l2, "fits")
			default:
				wantValue(t, "L2 after the flush", l2, "fits", c.fitted)
			}
			notes := strings.Join(store.Descriptor().Notes, "\n")
			if !strings.Contains(notes, refusedBeforeTheAcknowledgement) {
				t.Errorf("the notes do not say which writes are refused before they are acknowledged:\n%s", notes)
			}
		})
	}
}

// TestWhatL2CanHoldIsAcknowledgedUnderWriteBack is the other side of the
// refusals above: an expiry as long as the longest L2 publishes, and a write
// or a delete of an empty key over tiers that both offer one, are
// acknowledged and reach L2 at the flush. An empty key is refused before the
// acknowledgement only where L2's descriptor offers none.
func TestWhatL2CanHoldIsAcknowledgedUnderWriteBack(t *testing.T) {
	const longest = time.Hour
	cases := []struct {
		name  string
		key   string
		write func(ctx context.Context, s *tiered.Store, key string) error
		// want is what L2 holds under the key after the flush, "" for
		// nothing; it holds "old" before the write.
		want string
	}{
		{name: "AnExpiryAsLongAsL2sLongest", key: "k", want: "v", write: func(ctx context.Context, s *tiered.Store, key string) error {
			return s.SetTTL(ctx, key, []byte("v"), longest)
		}},
		{name: "AnExpiryAsLongAsL2sLongestInABatch", key: "k", want: "v", write: func(ctx context.Context, s *tiered.Store, key string) error {
			return s.SetMany(ctx, []iqkvs.SetItem{{Key: key, Value: []byte("v"), TTL: longest}})
		}},
		{name: "AnEmptyKey", key: "", want: "v", write: func(ctx context.Context, s *tiered.Store, key string) error {
			return s.Set(ctx, key, []byte("v"))
		}},
		{name: "ADeleteOfAnEmptyKey", key: "", write: func(ctx context.Context, s *tiered.Store, key string) error {
			return s.Delete(ctx, key)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l1, l2 := kvtest.NewFake(keeping), newDriverLikeL2(keeping, longest)
			if !l1.Descriptor().Capabilities.Has(iqkvs.CapEmptyKey) || !l2.Descriptor().Capabilities.Has(iqkvs.CapEmptyKey) {
				t.Fatal("the fakes no longer offer an empty key, which this test needs")
			}
			if err := l2.Set(ctx, c.key, []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64))
			defer closeStore(t, store)
			if got := store.Descriptor().TTL.Max; got != longest {
				t.Errorf("the tier publishes a longest expiry of %v, want L2's %v", got, longest)
			}
			if err := c.write(ctx, store, c.key); err != nil {
				t.Fatalf("a write L2 can hold was refused: %v", err)
			}
			if n := store.Pending(); n != 1 {
				t.Errorf("%d writes are waiting, want 1", n)
			}
			if err := store.Flush(ctx); err != nil {
				t.Fatalf("flushing: %v", err)
			}
			if c.want == "" {
				wantAbsent(t, "L2 after the flush", l2, c.key)
				return
			}
			wantValue(t, "L2 after the flush", l2, c.key, c.want)
		})
	}
}

// TestAWaitingWriteL2RefusesForGoodIsDropped is a write-back write that L2
// refuses at the flush for good: as invalid, unsupported, internal or full
// with a retry class of never, or with a bare sentinel the error model
// classifies as invalid.
//
// It stayed waiting, so every later flush failed with L2's error, and so did
// every operation that flushes before it asks L2, and L1 went on serving a
// value L2 refused. The flush that is refused now stops keeping it
// waiting, takes it out of L1 so that the key reads as L2 has it, and reports
// it as a write that did not take effect, naming the operation and not the
// key; later flushes do not fail over it. A write whose own flush was the one
// refused is told it did not take effect, and not that it may have.
func TestAWaitingWriteL2RefusesForGoodIsDropped(t *testing.T) {
	const refused = "refused-key"
	refusals := []struct {
		name string
		err  error
		// want is the sentinel the report carries, and kind its kind.
		want error
		kind iqkvs.ErrorKind
	}{
		{name: "Invalid", want: iqkvs.ErrInvalidKey, kind: iqkvs.KindInvalid},
		{
			name: "Unsupported",
			err: &iqkvs.OpError{
				Operation: iqkvs.OpSet, Driver: "refusing", Kind: iqkvs.KindUnsupported,
				Retry: iqkvs.RetryNever, Err: iqkvs.ErrUnsupported,
			},
			want: iqkvs.ErrUnsupported, kind: iqkvs.KindUnsupported,
		},
		{name: "SentinelOnly", err: iqkvs.ErrInvalidKey, want: iqkvs.ErrInvalidKey, kind: iqkvs.KindInvalid},
		{

			name: "Internal",
			err: &iqkvs.OpError{
				Operation: iqkvs.OpSet, Driver: "refusing", Kind: iqkvs.KindInternal,
				Retry: iqkvs.RetryNever, Err: errServerRefused,
			},
			want: errServerRefused, kind: iqkvs.KindInternal,
		},
		{

			name: "Full",
			err: &iqkvs.OpError{
				Operation: iqkvs.OpSet, Driver: "refusing", Kind: iqkvs.KindCapacity,
				Retry: iqkvs.RetryNever, Err: iqkvs.ErrCapacity,
			},
			want: iqkvs.ErrCapacity, kind: iqkvs.KindCapacity,
		},
	}
	cases := []struct {
		name  string
		limit int
		op    iqkvs.Operation
		write func(ctx context.Context, s *tiered.Store) error
		// flushed says whether the write's own call flushed it.
		flushed bool
	}{
		{
			name: "SetFlushedLater", limit: 64, op: iqkvs.OpSet,
			write: func(ctx context.Context, s *tiered.Store) error { return s.Set(ctx, refused, []byte("new")) },
		},
		{
			name: "SetWithAnExpiryFlushedLater", limit: 64, op: iqkvs.OpSet,
			write: func(ctx context.Context, s *tiered.Store) error {
				return s.SetTTL(ctx, refused, []byte("new"), time.Hour)
			},
		},
		{
			name: "DeleteFlushedLater", limit: 64, op: iqkvs.OpDelete,
			write: func(ctx context.Context, s *tiered.Store) error { return s.Delete(ctx, refused) },
		},
		{
			name: "SetFlushedAtTheLimit", limit: 1, op: iqkvs.OpSet, flushed: true,
			write: func(ctx context.Context, s *tiered.Store) error { return s.Set(ctx, refused, []byte("new")) },
		},
		{
			name: "DeleteFlushedAtTheLimit", limit: 1, op: iqkvs.OpDelete, flushed: true,
			write: func(ctx context.Context, s *tiered.Store) error { return s.Delete(ctx, refused) },
		},
	}
	for _, r := range refusals {
		for _, c := range cases {
			t.Run(r.name+"/"+c.name, func(t *testing.T) {
				ctx := testutil.CleanupContext(t)
				l2 := &refusingL2{Fake: kvtest.NewFake(keeping), key: refused, err: r.err}
				if err := l2.Fake.Set(ctx, refused, []byte("old")); err != nil {
					t.Fatalf("seeding L2: %v", err)
				}
				store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(c.limit))
				defer closeStore(t, store)

				err := c.write(ctx, store)
				if !c.flushed {
					if err != nil {
						t.Fatalf("the write: %v", err)
					}
					if err := store.Set(ctx, "other", []byte("v")); err != nil {
						t.Fatalf("writing another key: %v", err)
					}
					err = store.Flush(ctx)
				}
				var opErr *iqkvs.OpError
				switch {
				case err == nil:
					t.Fatal("the flush L2 refused reported nothing")
				case !errors.Is(err, r.want):
					t.Errorf("the report does not carry L2's refusal: %v", err)
				case !errors.As(err, &opErr) || opErr.Operation != c.op:
					t.Errorf("the report does not name the write's operation: %v", err)
				case opErr.Kind != r.kind || opErr.Retry != iqkvs.RetryNever:
					t.Errorf("the report is classified %v and %v, want %v and never: %v", opErr.Kind, opErr.Retry, r.kind, err)
				case iqkvs.IsAmbiguous(err):
					t.Errorf("the report says the write may have taken effect: %v", err)
				case strings.Contains(err.Error(), refused):
					t.Error("the report names the key")
				}

				if n := store.Pending(); n != 0 {
					t.Errorf("%d writes are waiting after the flush, want 0", n)
				}
				wantValue(t, "a read after the flush", store, refused, "old")
				if err := store.Flush(ctx); err != nil {
					t.Errorf("the next flush failed: %v", err)
				}
				if _, err := store.Expiration(ctx, refused); err != nil {
					t.Errorf("an operation that flushes first failed: %v", err)
				}
				if !c.flushed {
					wantValue(t, "L2 after the flush", l2.Fake, "other", "v")
				}
				notes := strings.Join(store.Descriptor().Notes, "\n")
				if !strings.Contains(notes, "reported by that flush as a write that did not take effect") {
					t.Errorf("the notes do not say what the flush does with a write L2 refuses for good:\n%s", notes)
				}
				if !strings.Contains(notes, "as invalid, unsupported, internal or full and never to be retried, "+
					"as L2's driver classifies the refusal, whether or not the refusal would clear") {
					t.Errorf("the notes do not say which refusals the flush drops, and by whose classification:\n%s", notes)
				}
			})
		}
	}
}

// TestAWaitingWriteL2FailsToTakeForNowStaysWaiting is the other side of what
// the flush drops: a failure that is not a refusal its driver says retrying
// cannot help, or one that may have taken effect, leaves the write waiting,
// served from L1, for the next flush to write. A failure classified unknown
// is not such a refusal whatever its retry class.
func TestAWaitingWriteL2FailsToTakeForNowStaysWaiting(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{"Unavailable", &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "failing", Kind: iqkvs.KindNotAvailable,
			Retry: iqkvs.RetryBackoff, Err: iqkvs.ErrUnavailable,
		}},
		{"Full", &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "failing", Kind: iqkvs.KindCapacity,
			Retry: iqkvs.RetryBackoff, Err: iqkvs.ErrCapacity,
		}},
		{"Closed", &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "failing", Kind: iqkvs.KindClosed,
			Retry: iqkvs.RetryNever, Err: iqkvs.ErrClosed,
		}},
		{"InvalidButAmbiguous", &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "failing", Kind: iqkvs.KindInvalid,
			Retry: iqkvs.RetryNever, Ambiguous: true, Err: iqkvs.ErrInvalidArgument,
		}},
		{"InvalidButRetryable", &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "failing", Kind: iqkvs.KindInvalid,
			Retry: iqkvs.RetryBackoff, Err: iqkvs.ErrInvalidArgument,
		}},
		{"Cancelled", context.Canceled},
		{"Unclassified", errors.New("something nothing classified")},
		{"FullButAmbiguous", &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "failing", Kind: iqkvs.KindCapacity,
			Retry: iqkvs.RetryNever, Ambiguous: true, Err: iqkvs.ErrCapacity,
		}},
		// Unknown and never to be retried, which is what driverutil.Classify
		// gives every failure it does not recognise: a retry class that says
		// nothing about this write.
		{"UnknownForGood", &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "failing", Kind: iqkvs.KindUnknown,
			Retry: iqkvs.RetryNever, Err: errors.New("something the driver did not recognise"),
		}},
		{"InternalButRetryable", &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "failing", Kind: iqkvs.KindInternal,
			Retry: iqkvs.RetryBackoff, Err: errServerRefused,
		}},
		{"InternalButAmbiguous", &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "failing", Kind: iqkvs.KindInternal,
			Retry: iqkvs.RetryNever, Ambiguous: true, Err: errServerRefused,
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l2 := &failingL2{Fake: kvtest.NewFake(keeping)}
			store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
			defer closeStore(t, store)

			if err := store.Set(ctx, "k", []byte("new")); err != nil {
				t.Fatalf("setting: %v", err)
			}
			l2.err.Store(&c.err)
			if err := store.Flush(ctx); err == nil {
				t.Fatal("a flush L2 failed reported nothing")
			}
			if n := store.Pending(); n != 1 {
				t.Errorf("%d writes are waiting after the failed flush, want 1", n)
			}
			wantValue(t, "a read after the failed flush", store, "k", "new")

			l2.err.Store(nil)
			if err := store.Flush(ctx); err != nil {
				t.Fatalf("flushing once L2 takes writes again: %v", err)
			}
			wantValue(t, "L2 after the next flush", l2.Fake, "k", "new")
		})
	}
}

// TestAWaitingWriteWhoseRefusalMayClearWaitsUntilL2TakesIt is a waiting write
// that L2 refuses at a flush with a refusal its driver classifies as one a
// retry may help, with any retry class but never, or as one that may have
// taken effect, whatever its kind, as a driver classifies a refusal that
// clears, or with a kind that is transient or unknown, whatever its retry
// class.
//
// The flush reports the refusal and keeps the write waiting, served from L1,
// however many flushes L2 refuses it at, and the first flush after the
// refusal clears writes it to L2: nothing drops an acknowledged write on a
// refusal that says a retry may help. That holds for a Set, a Set with an
// expiry and a Delete, for a write a newer write of its key replaced and L2
// refuses for good, which the flush tries in that one's place, and for a write
// whose own call flushed it at the limit, which is told that it may have taken
// effect.
func TestAWaitingWriteWhoseRefusalMayClearWaitsUntilL2TakesIt(t *testing.T) {
	kinds := []iqkvs.ErrorKind{
		iqkvs.KindInvalid, iqkvs.KindUnsupported, iqkvs.KindInternal, iqkvs.KindCapacity,
		iqkvs.KindNotAvailable, iqkvs.KindTimeout, iqkvs.KindConflict, iqkvs.KindCorrupt,
		iqkvs.KindClosed, iqkvs.KindUnknown,
	}
	type refusal struct {
		name string
		err  error
	}
	refusals := make([]refusal, 0, 4*len(kinds)+10)
	for _, kind := range kinds {
		for _, retry := range []iqkvs.RetryClass{iqkvs.RetryImmediate, iqkvs.RetryBackoff, iqkvs.RetryUnsafe} {
			refusals = append(refusals, refusal{kind.String() + "/" + retry.String(), &iqkvs.OpError{
				Operation: iqkvs.OpSet, Driver: "clearing", Kind: kind, Retry: retry, Err: errServerRefused,
			}})
		}
		refusals = append(refusals, refusal{kind.String() + "/never-but-ambiguous", &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "clearing", Kind: kind, Retry: iqkvs.RetryNever,
			Ambiguous: true, Err: errServerRefused,
		}})
	}

	refusals = append(refusals,
		refusal{"RedisRefusalThatClears", &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "clearing", Kind: iqkvs.KindNotAvailable,
			Retry: iqkvs.RetryBackoff, Err: errServerRefused,
		}},
		refusal{"MemcachedOutOfMemory", &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "clearing", Kind: iqkvs.KindCapacity,
			Retry: iqkvs.RetryBackoff, Err: errServerRefused,
		}},
		refusal{"EtcdQuotaOfAWriteSent", &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "clearing", Kind: iqkvs.KindCapacity,
			Retry: iqkvs.RetryUnsafe, Ambiguous: true, Err: errServerRefused,
		}},
		refusal{"EtcdQuotaOfALease", &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "clearing", Kind: iqkvs.KindCapacity,
			Retry: iqkvs.RetryBackoff, Err: errServerRefused,
		}},
	)
	// And a kind that is itself transient, or says nothing, whatever the
	// retry class: a store that could not be reached, a timeout, a conflict,
	// a corrupt value, a closed store, a failure nobody recognised.
	for _, kind := range []iqkvs.ErrorKind{
		iqkvs.KindNotAvailable, iqkvs.KindTimeout, iqkvs.KindConflict,
		iqkvs.KindCorrupt, iqkvs.KindClosed, iqkvs.KindUnknown,
	} {
		refusals = append(refusals, refusal{kind.String() + "/never", &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "clearing", Kind: kind, Retry: iqkvs.RetryNever, Err: errServerRefused,
		}})
	}
	cases := []struct {
		name  string
		limit int
		// write makes the write the refusal is of, and newer any write of the
		// key after it; want is what the key reads once L2 takes the write,
		// empty for absent.
		write func(ctx context.Context, s *tiered.Store) error
		newer func(ctx context.Context, s *tiered.Store) error
		want  string
		// atTheLimit says that the write's own call flushes it.
		atTheLimit bool
	}{
		{
			name: "Set", limit: 64, want: "new",
			write: func(ctx context.Context, s *tiered.Store) error { return s.Set(ctx, "k", []byte("new")) },
		},
		{
			name: "SetWithAnExpiry", limit: 64, want: "new",
			write: func(ctx context.Context, s *tiered.Store) error {
				return s.SetTTL(ctx, "k", []byte("new"), time.Hour)
			},
		},
		{
			name: "Delete", limit: 64,
			write: func(ctx context.Context, s *tiered.Store) error { return s.Delete(ctx, "k") },
		},
		{
			name: "BehindAWriteL2RefusesForGood", limit: 64, want: "new",
			write: func(ctx context.Context, s *tiered.Store) error { return s.Set(ctx, "k", []byte("new")) },
			newer: func(ctx context.Context, s *tiered.Store) error { return s.Set(ctx, "k", []byte("bad")) },
		},
		{
			name: "AtTheLimit", limit: 1, want: "new", atTheLimit: true,
			write: func(ctx context.Context, s *tiered.Store) error { return s.Set(ctx, "k", []byte("new")) },
		},
	}
	for _, r := range refusals {
		for _, c := range cases {
			t.Run(r.name+"/"+c.name, func(t *testing.T) {
				ctx := testutil.CleanupContext(t)
				l2 := &clearingL2{Fake: kvtest.NewFake(keeping), bad: "bad"}
				if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
					t.Fatalf("seeding L2: %v", err)
				}
				store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(c.limit))
				defer closeStore(t, store)

				l2.err.Store(&r.err)
				err := c.write(ctx, store)
				switch {
				case !c.atTheLimit && err != nil:
					t.Fatalf("the write: %v", err)
				case c.atTheLimit && !iqkvs.IsAmbiguous(err):
					t.Errorf("the write at the limit whose flush L2 refused is not told it may have taken effect: %v", err)
				}
				if c.newer != nil {
					if err := c.newer(ctx, store); err != nil {
						t.Fatalf("the newer write: %v", err)
					}
				}
				for range 3 {
					err := store.Flush(ctx)
					if !errors.Is(err, errServerRefused) {
						t.Fatalf("a flush L2 refused did not report the refusal: %v", err)
					}
				}
				if n := store.Pending(); n != 1 {
					t.Errorf("%d keys have a write waiting after the refused flushes, want 1", n)
				}
				wantValue(t, "L2 while it refuses", l2.Fake, "k", "old")
				if c.newer == nil {
					wantState(t, "a read while L2 refuses", store, "k", c.want)
				}

				l2.err.Store(nil)
				err = store.Flush(ctx)
				switch {
				case c.newer == nil && err != nil:
					t.Fatalf("the flush once the refusal cleared: %v", err)
				case c.newer != nil && !errors.Is(err, iqkvs.ErrInvalidArgument):
					t.Errorf("the flush once the refusal cleared did not report the newer write's drop: %v", err)
				}
				if n := store.Pending(); n != 0 {
					t.Errorf("%d keys have a write waiting once L2 took it, want 0", n)
				}
				wantState(t, "L2 once the refusal cleared", l2.Fake, "k", c.want)
				wantState(t, "a read once the refusal cleared", store, "k", c.want)
			})
		}
	}
}

// TestADroppedWriteLeavesL1WhenTheCallersContextEnds is a flush that drops a
// write L2 refuses for good, made under a context that ends while the flush
// is writing to L2, as a deadline that passes during its round trips does.
//
// The dropped write was taken out of L1 under the caller's context, which had
// ended by then, so L1's Delete failed, over the fake and over a memory store
// that checks its context. The write was no longer waiting and nothing made
// the removal again, so L1 went on serving the value the flush had reported
// did not take effect, after later flushes as well.
//
// A Flush then calls L2's Flush under the caller's context, which fails once
// that context has ended, so the error of the Flush carries the context's
// cancellation whether or not the removal failed; the removal's failure is
// the one that names a delete.
func TestADroppedWriteLeavesL1WhenTheCallersContextEnds(t *testing.T) {
	const refused = "refused-key"
	l1s := []struct {
		name string
		make func(t *testing.T) iqkvs.Store
	}{
		{name: "Fake", make: func(*testing.T) iqkvs.Store { return kvtest.NewFake(keeping) }},
		{name: "Memory", make: func(t *testing.T) iqkvs.Store {
			l1 := memory.NewBalanced(memory.Config{})
			t.Cleanup(func() { _ = iqkvs.Close(l1) })
			return l1
		}},
	}
	paths := []struct {
		name  string
		limit int
		// drop makes the write and the flush that drops it, under ctx.
		drop func(ctx context.Context, s *tiered.Store) error
	}{
		{name: "Flush", limit: 64, drop: func(ctx context.Context, s *tiered.Store) error {
			if err := s.Set(ctx, refused, []byte("new")); err != nil {
				return err
			}
			return s.Flush(ctx)
		}},
		{name: "AWriteAtTheLimit", limit: 1, drop: func(ctx context.Context, s *tiered.Store) error {
			return s.Set(ctx, refused, []byte("new"))
		}},
	}
	for _, l1 := range l1s {
		for _, p := range paths {
			t.Run(l1.name+"/"+p.name, func(t *testing.T) {
				bg := testutil.CleanupContext(t)
				ctx, cancel := context.WithCancel(bg)
				defer cancel()
				l2 := &refusingL2{Fake: kvtest.NewFake(keeping), key: refused, refused: cancel}
				if err := l2.Fake.Set(bg, refused, []byte("old")); err != nil {
					t.Fatalf("seeding L2: %v", err)
				}
				store := tiered.Wrap(l1.make(t), l2, tiered.WithWriteBack(p.limit))
				defer closeStore(t, store)

				err := p.drop(ctx, store)
				switch {
				case err == nil:
					t.Fatal("the flush L2 refused reported nothing")
				case !errors.Is(err, iqkvs.ErrInvalidKey):
					t.Errorf("the flush did not report the drop: %v", err)
				case carriesOpError(err, func(e *iqkvs.OpError) bool {
					return e.Operation == iqkvs.OpDelete && errors.Is(e, context.Canceled)
				}):
					t.Errorf("taking the dropped write out of L1 failed: %v", err)
				}
				if n := store.Pending(); n != 0 {
					t.Errorf("%d writes are waiting after the drop, want 0", n)
				}
				wantValue(t, "a read after the drop", store, refused, "old")
				wantValue(t, "a second read after the drop", store, refused, "old")
				if err := store.Flush(bg); err != nil {
					t.Errorf("the next flush: %v", err)
				}
				wantValue(t, "a read after the next flush", store, refused, "old")
			})
		}
	}
}

// TestARemovalL1FailedIsMadeAgainAtTheNextFlush is a flush that drops a write
// L2 refuses for good, over an L1 that fails to take it out, as one that could
// not be reached fails.
//
// Nothing made the removal again, so L1 went on serving the value the flush
// had reported did not take effect, after every later flush. The flush reports
// L1's failure ahead of the drop, so that its error says a retry may help, and
// the next flush makes the removal again. Once L1 has made it, later flushes
// do not make it again: made at every flush, it would take out of L1 what
// reads had filled it with since, and count a change each time.
func TestARemovalL1FailedIsMadeAgainAtTheNextFlush(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l1 := &heldStore{Fake: kvtest.NewFake(keeping)}
	l2 := &refusingL2{Fake: kvtest.NewFake(keeping), key: "k"}
	if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("new")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	l1.failDelete.Store(true)
	err := store.Flush(ctx)
	switch {
	case err == nil:
		t.Fatal("a flush whose removal from L1 failed reported nothing")
	case !errors.Is(err, iqkvs.ErrUnavailable):
		t.Errorf("the flush did not report L1's failure: %v", err)
	case !errors.Is(err, iqkvs.ErrInvalidKey):
		t.Errorf("the flush did not report the drop: %v", err)
	case !iqkvs.IsRetryable(err):
		t.Errorf("the flush's error says a retry cannot help, and the next flush makes the removal: %v", err)
	}
	if err := store.Flush(ctx); err != nil {
		t.Errorf("the next flush: %v", err)
	}
	// This read fills L1 from L2.
	wantValue(t, "a read after the next flush", store, "k", "old")
	wantValue(t, "L1 after the read", l1.Fake, "k", "old")
	if err := store.Flush(ctx); err != nil {
		t.Errorf("a flush after the removal: %v", err)
	}
	wantValue(t, "L1 after a flush that follows the removal", l1.Fake, "k", "old")
}

// TestTheRemovalOfADroppedWriteIsBoundedByTheFillTimeout is a flush that
// drops a write L2 refuses for good, made under a context with no deadline,
// over an L1 whose Delete does not answer.
//
// The removal from L1 is made under the caller's values without its
// cancellation, so something else must end it: the fill timeout. Without that
// bound it held the flush's caller, and the key's lock, for as long as L1 did
// not answer. With it, the flush reports L1's failure beside the drop once
// the fill timeout has passed, and the next flush makes the removal again.
func TestTheRemovalOfADroppedWriteIsBoundedByTheFillTimeout(t *testing.T) {
	const refused = "refused-key"
	ctx := testutil.CleanupContext(t)
	l1 := &unansweringL1{Fake: kvtest.NewFake(keeping), release: make(chan struct{})}
	l2 := &refusingL2{Fake: kvtest.NewFake(keeping), key: refused}
	if err := l2.Fake.Set(ctx, refused, []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64), tiered.WithFillTimeout(50*time.Millisecond))
	defer closeStore(t, store)
	if err := store.Set(ctx, refused, []byte("new")); err != nil {
		t.Fatalf("setting: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- store.Flush(ctx) }()
	var err error
	select {
	case err = <-done:
	case <-time.After(5 * time.Second):
		close(l1.release)
		<-done
		t.Fatal("the flush was still waiting for L1's removal five seconds after a fill timeout of 50ms")
	}
	switch {
	case err == nil:
		t.Fatal("the flush reported neither the drop nor L1's failure")
	case !errors.Is(err, context.DeadlineExceeded):
		t.Errorf("the flush did not report that L1's removal ran out of time: %v", err)
	case !errors.Is(err, iqkvs.ErrInvalidKey):
		t.Errorf("the flush did not report the drop: %v", err)
	}

	l1.answering.Store(true)
	if err := store.Flush(ctx); err != nil {
		t.Errorf("the next flush, which makes the removal again: %v", err)
	}
	wantAbsent(t, "L1 after the next flush", l1.Fake, refused)
	wantValue(t, "a read after the next flush", store, refused, "old")
}

// TestClosesFlushTakesADroppedWriteOutOfL1 is Close, over a borrowed L1,
// whose flush drops a write L2 refuses for good.
//
// Close's flush takes the dropped write out of L1, as every other flush does,
// so that L1 does not go on serving what Close reported did not take effect:
// a tier built again over the same two stores reads the key as L2 has it.
func TestClosesFlushTakesADroppedWriteOutOfL1(t *testing.T) {
	const refused = "refused-key"
	ctx := testutil.CleanupContext(t)
	l1 := kvtest.NewFake(keeping)
	l2 := &refusingL2{Fake: kvtest.NewFake(keeping), key: refused}
	if err := l2.Fake.Set(ctx, refused, []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64))
	if err := store.Set(ctx, refused, []byte("new")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	switch err := store.Close(); {
	case err == nil:
		t.Error("Close reported nothing of the write its flush dropped")
	case !errors.Is(err, iqkvs.ErrInvalidKey):
		t.Errorf("Close did not report the drop: %v", err)
	}
	wantAbsent(t, "L1 after Close", l1, refused)

	next := tiered.Wrap(l1, l2)
	defer closeStore(t, next)
	wantValue(t, "a tier over the same stores after Close", next, refused, "old")
}

// TestAnOperationWhoseFlushDropsAWriteCanBeRetriedAtOnce is each operation
// that flushes before it asks L2, where that flush drops a write L2 refuses
// for good and fails in no other way.
//
// Each returned the drop's report as its own error, classified invalid and
// never to be retried, and did not do its work; the same call made again at
// once did it, because the drop is not repeated. It returns an error naming
// its own operation that says it did not run and may be retried at once,
// with the drop's report under it.
func TestAnOperationWhoseFlushDropsAWriteCanBeRetriedAtOnce(t *testing.T) {
	const refused = "refused-key"
	scheduled := func(ctx context.Context, t *testing.T, l2 *kvtest.Fake) {
		t.Helper()
		info, err := l2.Expiration(ctx, "p/a")
		if err != nil || info.State != iqkvs.ExpirationScheduled || info.Remaining <= time.Minute {
			t.Errorf("L2's expiry after the retry: %v %v %v, want about an hour", info.State, info.Remaining, err)
		}
	}
	cases := []struct {
		name string
		op   iqkvs.Operation
		call func(ctx context.Context, s *tiered.Store) error
		// done checks that the retry did the operation's work.
		done func(ctx context.Context, t *testing.T, l2 *kvtest.Fake)
	}{
		{
			name: "DeletePrefix", op: iqkvs.OpDelete,
			call: func(ctx context.Context, s *tiered.Store) error { return s.DeletePrefix(ctx, "p/") },
			done: func(_ context.Context, t *testing.T, l2 *kvtest.Fake) {
				t.Helper()
				wantAbsent(t, "L2 after the retry", l2, "p/a")
			},
		},
		{
			name: "Touch", op: iqkvs.OpTouch,
			call: func(ctx context.Context, s *tiered.Store) error {
				_, err := s.Touch(ctx, "p/a", time.Hour)
				return err
			},
			done: scheduled,
		},
		{
			name: "GetAndTouch", op: iqkvs.OpGetAndTouch,
			call: func(ctx context.Context, s *tiered.Store) error {
				_, _, err := s.GetAndTouch(ctx, "p/a", time.Hour)
				return err
			},
			done: scheduled,
		},
		{
			name: "Persist", op: iqkvs.OpPersist,
			call: func(ctx context.Context, s *tiered.Store) error {
				_, err := s.Persist(ctx, "p/a")
				return err
			},
			done: func(ctx context.Context, t *testing.T, l2 *kvtest.Fake) {
				t.Helper()
				if info, err := l2.Expiration(ctx, "p/a"); err != nil || info.State != iqkvs.ExpirationPersistent {
					t.Errorf("L2's expiry after the retry: %v %v, want persistent", info.State, err)
				}
			},
		},
		{
			name: "Expiration", op: iqkvs.OpExpiration,
			call: func(ctx context.Context, s *tiered.Store) error {
				_, err := s.Expiration(ctx, "p/a")
				return err
			},
		},
		{
			name: "Scan", op: iqkvs.OpScan,
			call: func(ctx context.Context, s *tiered.Store) error {
				for _, err := range s.Scan(ctx, iqkvs.ScanOptions{Prefix: "p/", Limit: 10}) {
					if err != nil {
						return err
					}
				}
				return nil
			},
		},
		{
			name: "Keys", op: iqkvs.OpScan,
			call: func(ctx context.Context, s *tiered.Store) error {
				for _, err := range s.Keys(ctx, iqkvs.ScanOptions{Prefix: "p/", Limit: 10}) {
					if err != nil {
						return err
					}
				}
				return nil
			},
		},
		{
			name: "NewIterator", op: iqkvs.OpScan,
			call: func(ctx context.Context, s *tiered.Store) error {
				it, err := s.NewIterator(ctx, iqkvs.ScanOptions{Prefix: "p/", Limit: 10})
				if err != nil {
					return err
				}
				return it.Close()
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l2 := &refusingL2{Fake: kvtest.NewFake(keeping), key: refused}
			if err := l2.Fake.SetTTL(ctx, "p/a", []byte("v"), time.Minute); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
			defer closeStore(t, store)
			if err := store.Set(ctx, refused, []byte("new")); err != nil {
				t.Fatalf("the write L2 will refuse: %v", err)
			}

			err := c.call(ctx, store)
			var opErr *iqkvs.OpError
			switch {
			case err == nil:
				t.Fatal("the operation did not report the write its flush dropped")
			case !errors.As(err, &opErr) || opErr.Operation != c.op:
				t.Errorf("the error does not name the operation: %v", err)
			case opErr.Kind != iqkvs.KindConflict || opErr.Retry != iqkvs.RetryImmediate || opErr.Ambiguous:
				t.Errorf("the error is classified %v, %v, ambiguous %v; want conflict, immediate and not ambiguous: %v",
					opErr.Kind, opErr.Retry, opErr.Ambiguous, err)
			case !iqkvs.IsRetryable(err):
				t.Errorf("the error says a retry cannot help: %v", err)
			case !errors.Is(err, iqkvs.ErrInvalidKey):
				t.Errorf("the error does not carry the drop's report: %v", err)
			case strings.Contains(err.Error(), refused):
				t.Error("the error names the key")
			}
			if n := store.Pending(); n != 0 {
				t.Errorf("%d writes are waiting after the drop, want 0", n)
			}

			if err := c.call(ctx, store); err != nil {
				t.Fatalf("the operation made again at once: %v", err)
			}
			if c.done != nil {
				c.done(ctx, t, l2.Fake)
			}
		})
	}
}

// TestAFlushWhoseFlushDropsAWriteFlushesL2 is Flush, where its flush of what
// write-back holds drops a write L2 refuses for good and writes the rest.
//
// Flush returned the drop's report without calling L2's Flush, so what the
// flush had written to an L2 that holds writes until it is flushed was not
// pushed, and the error said a retry cannot help, when the same Flush made
// again at once succeeded and did push it, because the drop is not repeated.
// It now calls L2's Flush after a flush that did nothing worse than drop
// writes, as after one that dropped nothing, and returns L2's failure, if it
// has one, ahead of the reports, so that the error is classified by it: as
// L2 classified it, or, where it carries no classification, as the flush
// classifies such a failure, by its sentinel and as one that may have taken
// effect. A flush that failed in another way is returned as it is, without
// L2's Flush, as before, and so is a Flush whose removal from L1 of the write
// its flush dropped failed, which the case L1sRemovalFails pins: its error is
// L1's failure ahead of the drop's report, a Flush made again while L1 fails
// the removal it makes again does not call L2's Flush either, and the Flush
// made once L1 makes the removal does.
func TestAFlushWhoseFlushDropsAWriteFlushesL2(t *testing.T) {
	const refused = "refused-key"
	cases := []struct {
		name     string
		flushErr error
		down     string
		// removalFails makes L1's next Delete fail, which is the flush's
		// removal from L1 of the write it drops.
		removalFails bool
		// flushes is how many times L2's Flush is called, and kind, op,
		// retry and ambiguous the first classification in the error.
		flushes   int32
		kind      iqkvs.ErrorKind
		op        iqkvs.Operation
		retry     iqkvs.RetryClass
		ambiguous bool
	}{
		{name: "NothingElseFails", flushes: 1, kind: iqkvs.KindInvalid, op: iqkvs.OpSet, retry: iqkvs.RetryNever},
		{
			name: "L2sFlushFails", flushErr: unreachable(iqkvs.OpFlush),
			flushes: 1, kind: iqkvs.KindNotAvailable, op: iqkvs.OpFlush, retry: iqkvs.RetryBackoff,
		},
		{
			name: "L2sFlushFailsUnclassified", flushErr: iqkvs.ErrUnavailable,
			flushes: 1, kind: iqkvs.KindNotAvailable, op: iqkvs.OpFlush, retry: iqkvs.RetryUnsafe, ambiguous: true,
		},
		{
			name: "AnotherWriteFails", down: "other",
			flushes: 0, kind: iqkvs.KindNotAvailable, op: iqkvs.OpSet, retry: iqkvs.RetryBackoff,
		},
		{
			name: "L1sRemovalFails", removalFails: true,
			flushes: 0, kind: iqkvs.KindNotAvailable, op: iqkvs.OpDelete, retry: iqkvs.RetryBackoff,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l1 := &heldStore{Fake: kvtest.NewFake(keeping)}
			l2 := &flushCountingL2{refusingL2: &refusingL2{Fake: kvtest.NewFake(keeping), key: refused}}
			store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64))
			defer closeStore(t, store)
			if err := store.Set(ctx, refused, []byte("new")); err != nil {
				t.Fatalf("the write L2 will refuse: %v", err)
			}
			if err := store.Set(ctx, "other", []byte("v")); err != nil {
				t.Fatalf("the write L2 takes: %v", err)
			}
			l2.down, l2.flushErr = c.down, c.flushErr
			l1.failDelete.Store(c.removalFails)

			err := store.Flush(ctx)
			var opErr *iqkvs.OpError
			switch {
			case err == nil:
				t.Fatal("the Flush did not report the write its flush dropped")
			case !errors.Is(err, iqkvs.ErrInvalidKey):
				t.Errorf("the error does not carry the drop's report: %v", err)
			case !errors.As(err, &opErr) || opErr.Kind != c.kind || opErr.Operation != c.op:
				t.Errorf("the error's first classification is not %v naming %v: %v", c.kind, c.op, err)
			case opErr.Retry != c.retry || opErr.Ambiguous != c.ambiguous:
				t.Errorf("the error is classified %v, ambiguous %v; want %v, ambiguous %v: %v",
					opErr.Retry, opErr.Ambiguous, c.retry, c.ambiguous, err)
			case strings.Contains(err.Error(), refused):
				t.Error("the error names the key")
			}
			if n := l2.flushes.Load(); n != c.flushes {
				t.Errorf("L2's Flush was called %d times, want %d", n, c.flushes)
			}
			if c.down == "" {
				wantValue(t, "L2 after the Flush", l2.Fake, "other", "v")
			}
			if c.removalFails {
				l1.failDelete.Store(true)
				if err := store.Flush(ctx); !errors.Is(err, iqkvs.ErrUnavailable) {
					t.Errorf("a Flush made again while L1 fails the removal it makes again did not report L1's failure: %v", err)
				}
				if n := l2.flushes.Load(); n != c.flushes {
					t.Errorf("L2's Flush was called %d times after a Flush made again while L1 fails the removal, want %d",
						n, c.flushes)
				}
			}

			l2.down, l2.flushErr = "", nil
			if err := store.Flush(ctx); err != nil {
				t.Errorf("the Flush made again: %v", err)
			}
			if n := l2.flushes.Load(); n != c.flushes+1 {
				t.Errorf("L2's Flush was called %d times after the Flush made again, want %d", n, c.flushes+1)
			}
			wantValue(t, "L2 after the Flush made again", l2.Fake, "other", "v")
		})
	}
}

// TestAFlushThatDropsAWriteAndFailsAnotherIsClassifiedByTheFailure is a
// flush that drops one write L2 refuses for good and fails to write another,
// made by Flush, by operations that flush first, and by a write that reaches
// the limit.
//
// The drop's report came first, so the error was classified as never to be
// retried, though the write L2 failed to take is waiting and a retry may
// write it. The failure comes first, and the drop's report after it.
//
// And a failure that carried no classification, a bare sentinel, a context's
// error or one nothing classified, was read past: the error model reads the
// first classification in a joined error, which was the drop's, so the error
// was invalid, never to be retried and not the backend's trouble. Such a
// failure is now given a classification of its own before it is joined: the
// kind its sentinel or context error has, and, because the write was sent,
// one that may have taken effect.
func TestAFlushThatDropsAWriteAndFailsAnotherIsClassifiedByTheFailure(t *testing.T) {
	failures := []struct {
		name string
		// err is L2's failure; nil is an OpError that could not be reached.
		err  error
		kind iqkvs.ErrorKind
		// classified is whether L2's failure carried its own classification,
		// which the error then keeps.
		classified bool
	}{
		{name: "Classified", kind: iqkvs.KindNotAvailable, classified: true},
		{name: "BareUnavailable", err: iqkvs.ErrUnavailable, kind: iqkvs.KindNotAvailable},
		{name: "BareTimeout", err: iqkvs.ErrTimeout, kind: iqkvs.KindTimeout},
		{name: "DeadlineExceeded", err: context.DeadlineExceeded, kind: iqkvs.KindTimeout},
		{name: "Unclassified", err: errors.New("something nothing classified"), kind: iqkvs.KindUnknown},
	}
	calls := []struct {
		name string
		call func(ctx context.Context, s *tiered.Store) error
		// write is whether the call is a write, whose error says it may have
		// taken effect whatever its flush's failure was.
		write bool
	}{
		{name: "Flush", call: func(ctx context.Context, s *tiered.Store) error { return s.Flush(ctx) }},
		{name: "DeletePrefix", call: func(ctx context.Context, s *tiered.Store) error { return s.DeletePrefix(ctx, "p/") }},
		{name: "Expiration", call: func(ctx context.Context, s *tiered.Store) error {
			_, err := s.Expiration(ctx, "p/a")
			return err
		}},
		{name: "AWriteAtTheLimit", write: true, call: func(ctx context.Context, s *tiered.Store) error {
			return s.Set(ctx, "third", []byte("v"))
		}},
	}
	for _, f := range failures {
		for _, c := range calls {
			t.Run(f.name+"/"+c.name, func(t *testing.T) {
				ctx := testutil.CleanupContext(t)
				l2 := &refusingL2{Fake: kvtest.NewFake(keeping), key: "refused", down: "down", downErr: f.err}
				store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(3))
				defer closeStore(t, store)
				for _, key := range []string{"refused", "down"} {
					if err := store.Set(ctx, key, []byte("v")); err != nil {
						t.Fatalf("setting: %v", err)
					}
				}

				err := c.call(ctx, store)
				var opErr *iqkvs.OpError
				switch {
				case err == nil:
					t.Fatal("the flush reported nothing")
				case !errors.As(err, &opErr) || opErr.Kind != f.kind:
					t.Errorf("the error is not classified by the failure (%v): %v", f.kind, err)
				case !errkind.Backend(errkind.Of(err)):
					t.Errorf("the error does not count as the backend's trouble: %v", err)
				case !errors.Is(err, iqkvs.ErrInvalidKey):
					t.Errorf("the error does not carry the drop's report: %v", err)
				case f.err != nil && !errors.Is(err, f.err):
					t.Errorf("the error does not carry L2's failure: %v", err)
				}
				switch {
				case opErr == nil:
				case c.write || !f.classified:
					if !opErr.Ambiguous || opErr.Retry != iqkvs.RetryUnsafe {
						t.Errorf("the error does not say a write may have taken effect: %v", err)
					}
				case opErr.Retry != iqkvs.RetryBackoff || !iqkvs.IsRetryable(err):
					t.Errorf("the error does not keep the failure's retry class: %v", err)
				}
				if n := store.Pending(); n != 1 {
					t.Errorf("%d writes are waiting, want the one L2 failed to take", n)
				}
				l2.down = ""
			})
		}
	}
}

// TestAnOperationWhoseFlushFailsToTakeADropOutOfL1IsClassifiedByThat is an
// operation that flushes before it asks L2, whose flush drops a write L2
// refuses for good, fails in no other way, and then fails to take that write
// out of L1.
//
// L1 may serve the dropped value until the next flush makes the removal
// again, so the operation does not run, and its error is classified by L1's
// failure, after which a retry may help, with the drop's report behind it.
// Classified as the conflict of an operation whose flush did nothing worse
// than drop writes, it said that the operation did not run only so that the
// drop could be reported, and that the same call made again at once would
// run, of a flush after which L1 was serving a value L2 does not have.
func TestAnOperationWhoseFlushFailsToTakeADropOutOfL1IsClassifiedByThat(t *testing.T) {
	calls := []struct {
		name string
		call func(ctx context.Context, s *tiered.Store) error
	}{
		{name: "Expiration", call: func(ctx context.Context, s *tiered.Store) error {
			_, err := s.Expiration(ctx, "other")
			return err
		}},
		{name: "Touch", call: func(ctx context.Context, s *tiered.Store) error {
			_, err := s.Touch(ctx, "other", time.Hour)
			return err
		}},
		{name: "Keys", call: func(ctx context.Context, s *tiered.Store) error {
			for _, err := range s.Keys(ctx, iqkvs.ScanOptions{Prefix: "p/", Limit: 10}) {
				if err != nil {
					return err
				}
			}
			return nil
		}},
		{name: "DeletePrefix", call: func(ctx context.Context, s *tiered.Store) error { return s.DeletePrefix(ctx, "p/") }},
	}
	for _, c := range calls {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l1 := &heldStore{Fake: kvtest.NewFake(keeping)}
			l2 := &refusingL2{Fake: kvtest.NewFake(keeping), key: "k"}
			if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64))
			defer closeStore(t, store)
			if err := store.Set(ctx, "k", []byte("new")); err != nil {
				t.Fatalf("the write L2 refuses: %v", err)
			}
			l1.failDelete.Store(true)

			err := c.call(ctx, store)
			var opErr *iqkvs.OpError
			switch {
			case err == nil:
				t.Fatal("an operation whose flush failed to take a dropped write out of L1 reported nothing")
			case !errors.As(err, &opErr) || opErr.Kind != iqkvs.KindNotAvailable || opErr.Operation != iqkvs.OpDelete:
				t.Errorf("the error is not classified by L1's failure: %v", err)
			case errors.Is(err, iqkvs.ErrConflict):
				t.Errorf("the error says the flush did nothing worse than drop writes: %v", err)
			case !errors.Is(err, iqkvs.ErrUnavailable) || !errors.Is(err, iqkvs.ErrInvalidKey):
				t.Errorf("the error does not carry L1's failure and the drop: %v", err)
			}

			if err := c.call(ctx, store); err != nil {
				t.Errorf("the operation made again, whose flush makes the removal again: %v", err)
			}
			wantValue(t, "a read after the removal was made again", store, "k", "old")
		})
	}
}

// TestARemovalL1FailsWithoutAClassificationIsClassified is a flush whose
// removal from L1 of the write it dropped fails with an error that carries
// no classification.
//
// The flush reports L1's failure ahead of the drop, so that its error says a
// retry may help. Without a classification of its own, it was read past, and
// the error took the drop's: invalid, never to be retried.
func TestARemovalL1FailsWithoutAClassificationIsClassified(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l1 := &bareFailingL1{Fake: kvtest.NewFake(keeping)}
	l2 := &refusingL2{Fake: kvtest.NewFake(keeping), key: "k"}
	if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("new")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	l1.failDelete.Store(true)
	err := store.Flush(ctx)
	var opErr *iqkvs.OpError
	switch {
	case err == nil:
		t.Fatal("a flush whose removal from L1 failed reported nothing")
	case !errors.As(err, &opErr) || opErr.Kind != iqkvs.KindNotAvailable || opErr.Operation != iqkvs.OpDelete:
		t.Errorf("the error is not classified by L1's failure: %v", err)
	case !errors.Is(err, iqkvs.ErrUnavailable) || !errors.Is(err, iqkvs.ErrInvalidKey):
		t.Errorf("the error does not carry L1's failure and the drop: %v", err)
	}
	if err := store.Flush(ctx); err != nil {
		t.Errorf("the next flush: %v", err)
	}
	wantValue(t, "a read after the next flush", store, "k", "old")
}

// TestADroppedWriteGivesWayToTheWaitingWriteItReplaced is a write L2 refuses
// for good that replaced, before the flush, an acknowledged write of the same
// key that L2 would take: a Set, a Delete, or a Set with an expiry.
//
// The flush dropped the refused write and took the key out of L1, and the
// write it had replaced was gone with it, so the key read as L2 had it before
// either write: a value an acknowledged Set had replaced, or one an
// acknowledged Delete had removed. Nothing reported the earlier write, and
// write-through over the same tiers reads it. The flush now writes the
// replaced write to L2 in the dropped one's place.
func TestADroppedWriteGivesWayToTheWaitingWriteItReplaced(t *testing.T) {
	cases := []struct {
		name    string
		deletes bool
		first   func(ctx context.Context, s *tiered.Store) error
		second  func(ctx context.Context, s *tiered.Store) error
		// op is the dropped write's operation, and want what the key reads
		// after the flush, empty for absent.
		op   iqkvs.Operation
		want string
	}{
		{
			name:   "ASetReplacedByASetL2Refuses",
			first:  func(ctx context.Context, s *tiered.Store) error { return s.Set(ctx, "k", []byte("a")) },
			second: func(ctx context.Context, s *tiered.Store) error { return s.Set(ctx, "k", []byte("bad")) },
			op:     iqkvs.OpSet, want: "a",
		},
		{
			name:   "ADeleteReplacedByASetL2Refuses",
			first:  func(ctx context.Context, s *tiered.Store) error { return s.Delete(ctx, "k") },
			second: func(ctx context.Context, s *tiered.Store) error { return s.Set(ctx, "k", []byte("bad")) },
			op:     iqkvs.OpSet,
		},
		{
			name: "ASetReplacedByADeleteL2Refuses", deletes: true,
			first:  func(ctx context.Context, s *tiered.Store) error { return s.Set(ctx, "k", []byte("a")) },
			second: func(ctx context.Context, s *tiered.Store) error { return s.Delete(ctx, "k") },
			op:     iqkvs.OpDelete, want: "a",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l2 := &valueRefusingL2{Fake: kvtest.NewFake(keeping), bad: "bad", deletes: c.deletes}
			if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
			defer closeStore(t, store)

			if err := c.first(ctx, store); err != nil {
				t.Fatalf("the first write: %v", err)
			}
			if err := c.second(ctx, store); err != nil {
				t.Fatalf("the write L2 refuses: %v", err)
			}
			err := store.Flush(ctx)
			var opErr *iqkvs.OpError
			switch {
			case err == nil:
				t.Fatal("the flush did not report the write it dropped")
			case !errors.As(err, &opErr) || opErr.Operation != c.op || opErr.Kind != iqkvs.KindInvalid:
				t.Errorf("the flush's report is not the drop's: %v", err)
			case iqkvs.IsAmbiguous(err):
				t.Errorf("the report says the dropped write may have taken effect: %v", err)
			case strings.Contains(err.Error(), "lost"):
				t.Errorf("the report says a write was lost, and none was: %v", err)
			}
			if n := store.Pending(); n != 0 {
				t.Errorf("%d writes are waiting after the flush, want 0", n)
			}
			wantState(t, "a read after the flush", store, "k", c.want)
			wantState(t, "L2 after the flush", l2.Fake, "k", c.want)
			if err := store.Flush(ctx); err != nil {
				t.Errorf("the next flush: %v", err)
			}
			wantState(t, "a read after the next flush", store, "k", c.want)
		})
	}

	t.Run("ASetWithAnExpiryReplacedByASetL2Refuses", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		clock := kvtest.NewClock()
		o := keeping
		o.Clock = clock
		l2 := &valueRefusingL2{Fake: kvtest.NewFake(o), bad: "bad"}
		if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
			t.Fatalf("seeding L2: %v", err)
		}
		store := tiered.Wrap(kvtest.NewFake(o), l2, tiered.WithWriteBack(64), tiered.WithClock(clock))
		defer closeStore(t, store)

		if err := store.SetTTL(ctx, "k", []byte("a"), 10*time.Second); err != nil {
			t.Fatalf("setting with an expiry: %v", err)
		}
		clock.Advance(4 * time.Second)
		if err := store.Set(ctx, "k", []byte("bad")); err != nil {
			t.Fatalf("the write L2 refuses: %v", err)
		}
		if err := store.Flush(ctx); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("the flush did not report the drop: %v", err)
		}
		wantValue(t, "a read after the flush", store, "k", "a")
		info, err := l2.Expiration(ctx, "k")
		if err != nil || info.State != iqkvs.ExpirationScheduled || info.Remaining != 6*time.Second {
			t.Errorf("L2 was given %v left (%v, %v), want 6s", info.Remaining, info.State, err)
		}
		clock.Advance(7 * time.Second)
		wantAbsent(t, "a read after the replaced write's expiry", store, "k")
	})
}

// TestADroppedWriteWhoseReplacedWriteL2FailsToTakeStaysWaiting is the same
// drop where L2 fails to take the replaced write for now, as a store that
// could not be reached fails it.
//
// Neither is dropped: the refused write stays waiting, served from L1, with
// the one it replaced behind it, and the flush reports L2's failure. The next
// flush that L2 answers drops the refused write and writes the other.
func TestADroppedWriteWhoseReplacedWriteL2FailsToTakeStaysWaiting(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l2 := &valueRefusingL2{Fake: kvtest.NewFake(keeping), bad: "bad"}
	if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("a")); err != nil {
		t.Fatalf("the first write: %v", err)
	}
	if err := store.Set(ctx, "k", []byte("bad")); err != nil {
		t.Fatalf("the write L2 refuses: %v", err)
	}
	l2.down.Store(true)
	err := store.Flush(ctx)
	switch {
	case err == nil:
		t.Fatal("the flush reported nothing")
	case !errors.Is(err, iqkvs.ErrUnavailable) || errors.Is(err, iqkvs.ErrInvalidArgument):
		t.Errorf("the flush's error is not L2's failure alone: %v", err)
	}
	if n := store.Pending(); n != 1 {
		t.Errorf("%d writes are waiting after the failed flush, want 1", n)
	}
	wantValue(t, "L2 after the failed flush", l2.Fake, "k", "old")

	l2.down.Store(false)
	if err := store.Flush(ctx); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("the next flush did not report the drop: %v", err)
	}
	wantValue(t, "a read after the next flush", store, "k", "a")
	wantValue(t, "L2 after the next flush", l2.Fake, "k", "a")
}

// TestEveryWriteAKeyKeptIsTriedUntilL2TakesOne is a key written several
// times between flushes, where L2 refuses the newest writes for good.
//
// A key kept one replaced write behind the newest, so that a key written many
// times between flushes held two values and not all of them. Where L2 refused
// both, what the older one had replaced was not kept: the key read as L2 had
// it before all three, and the flush could only say that an earlier write was
// lost. A key now keeps every write it replaced while they waited, and the
// flush that drops the newest writes the newest of the others that L2 takes
// in their place, dropping and reporting each that L2 refuses as well, so the
// key ends as it ends under write-through over the same tiers.
func TestEveryWriteAKeyKeptIsTriedUntilL2TakesOne(t *testing.T) {
	set := func(v string) func(context.Context, *tiered.Store) error {
		return func(ctx context.Context, s *tiered.Store) error { return s.Set(ctx, "k", []byte(v)) }
	}
	del := func(ctx context.Context, s *tiered.Store) error { return s.Delete(ctx, "k") }
	cases := []struct {
		name   string
		writes []func(context.Context, *tiered.Store) error
		// want is what the key reads after the flush, empty for absent, and
		// dropped how many writes the flush reports dropping.
		want    string
		dropped int
	}{
		{"TwoRefusedAfterASet", []func(context.Context, *tiered.Store) error{set("a"), set("bad"), set("bad")}, "a", 2},
		{"FourRefusedAfterASet", []func(context.Context, *tiered.Store) error{
			set("a"), set("bad"), set("bad"), set("bad"), set("bad"),
		}, "a", 4},
		{"TwoRefusedAfterADelete", []func(context.Context, *tiered.Store) error{del, set("bad"), set("bad")}, "", 2},
		{"TheNewestTakenWins", []func(context.Context, *tiered.Store) error{
			set("a"), set("b"), set("bad"), set("bad"),
		}, "b", 2},
		{"RefusedBetweenTaken", []func(context.Context, *tiered.Store) error{
			set("a"), set("bad"), set("b"), set("bad"), set("bad"),
		}, "b", 2},
		{"EveryOneRefused", []func(context.Context, *tiered.Store) error{set("bad"), set("bad"), set("bad")}, "old", 3},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l2 := &valueRefusingL2{Fake: kvtest.NewFake(keeping), bad: "bad"}
			if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
				t.Fatalf("seeding L2: %v", err)
			}
			store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
			defer closeStore(t, store)

			for _, write := range c.writes {
				if err := write(ctx, store); err != nil {
					t.Fatalf("a write: %v", err)
				}
			}
			if n := tiered.HeldWrites(store); n != len(c.writes) {
				t.Errorf("%d writes are held before the flush, want %d", n, len(c.writes))
			}
			err := store.Flush(ctx)
			switch {
			case !errors.Is(err, iqkvs.ErrInvalidArgument):
				t.Errorf("the flush did not report the drops: %v", err)
			case strings.Count(err.Error(), "was dropped at the flush") != c.dropped:
				t.Errorf("the flush reported %d drops, want %d: %v",
					strings.Count(err.Error(), "was dropped at the flush"), c.dropped, err)
			case strings.Contains(err.Error(), "lost"):
				t.Errorf("the flush says a write was lost, and every write is in L2 or reported: %v", err)
			}
			if n := store.Pending(); n != 0 {
				t.Errorf("%d keys have a write waiting after the flush, want 0", n)
			}
			if n := tiered.HeldWrites(store); n != 0 {
				t.Errorf("%d writes are held after the flush, want 0", n)
			}
			wantState(t, "a read after the flush", store, "k", c.want)
			wantState(t, "L2 after the flush", l2.Fake, "k", c.want)
			if err := store.Flush(ctx); err != nil {
				t.Errorf("the next flush: %v", err)
			}
			wantState(t, "a read after the next flush", store, "k", c.want)

			notes := strings.Join(store.Descriptor().Notes, "\n")
			if !strings.Contains(notes, "the newest of the waiting writes of the key it replaced that L2 takes is "+
				"written in its place") || strings.Contains(notes, "any earlier waiting write of the key is lost") {
				t.Errorf("the notes do not say what a drop does to the writes it replaced:\n%s", notes)
			}
		})
	}

	t.Run("AnExpiryBehindTwoRefused", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		clock := kvtest.NewClock()
		o := keeping
		o.Clock = clock
		l2 := &valueRefusingL2{Fake: kvtest.NewFake(o), bad: "bad"}
		if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
			t.Fatalf("seeding L2: %v", err)
		}
		store := tiered.Wrap(kvtest.NewFake(o), l2, tiered.WithWriteBack(64), tiered.WithClock(clock))
		defer closeStore(t, store)

		if err := store.SetTTL(ctx, "k", []byte("a"), 10*time.Second); err != nil {
			t.Fatalf("setting with an expiry: %v", err)
		}
		clock.Advance(4 * time.Second)
		for range 2 {
			if err := store.Set(ctx, "k", []byte("bad")); err != nil {
				t.Fatalf("a write L2 refuses: %v", err)
			}
		}
		if err := store.Flush(ctx); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("the flush did not report the drops: %v", err)
		}
		wantValue(t, "a read after the flush", store, "k", "a")
		info, err := l2.Expiration(ctx, "k")
		if err != nil || info.State != iqkvs.ExpirationScheduled || info.Remaining != 6*time.Second {
			t.Errorf("L2 was given %v left (%v, %v), want 6s", info.Remaining, info.State, err)
		}
	})
}

// TestWriteBackEndsAsWriteThroughWouldOverRefusalsForGood runs random
// sequences of writes, deletes and flushes through a write-back tier over an
// L2 that refuses one value for good and fails every write for now during
// some of the flushes, and compares what L2 holds once a last flush has
// succeeded with what the same writes, made one by one, leave in an L2 that
// refuses the same value: write-through's answer. The limit is small in some
// runs, so that writes flush themselves and a key can be given more writes
// than it keeps while flushes fail.
//
// It checks three things. Where a key ends otherwise than under write-through,
// some error the run returned said that earlier writes of a key were lost,
// which happens only where a key was given more writes than the limit while
// flushes failed and L2 then refused for good every write it kept. The
// errors report no more drops than the run made writes L2 refuses. And a
// write whose error says that it did not take effect is one L2 refuses. A key
// kept one replaced write, and a sequence with two refused writes after a good
// one, or a flush that failed while two were made, left the key as L2 had it
// before the good one, with only the drop's report saying so.
func TestWriteBackEndsAsWriteThroughWouldOverRefusalsForGood(t *testing.T) {
	keys := []string{"k0", "k1", "k2"}
	values := []string{"a", "b", "bad"}
	rng := rand.New(rand.NewPCG(20241105, 52))
	for run := range 400 {
		ctx := testutil.CleanupContext(t)
		reference := &valueRefusingL2{Fake: kvtest.NewFake(keeping), bad: "bad"}
		l2 := &valueRefusingL2{Fake: kvtest.NewFake(keeping), bad: "bad"}
		for _, key := range keys {
			for _, s := range []iqkvs.Store{reference.Fake, l2.Fake} {
				if err := s.Set(ctx, key, []byte("old")); err != nil {
					t.Fatalf("seeding: %v", err)
				}
			}
		}
		limit := []int{1, 2, 3, 64}[rng.IntN(4)]
		store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(limit))
		var reported []string
		keep := func(err error) {
			if err != nil {
				reported = append(reported, err.Error())
			}
		}
		// acknowledged fails the run where a write's error says that the
		// write did not take effect and L2 would have taken it.
		acknowledged := func(err error, refusedForGood bool) {
			t.Helper()
			keep(err)
			if err != nil && !iqkvs.IsAmbiguous(err) && !refusedForGood {
				t.Fatalf("run %d: a write L2 takes was told it did not take effect: %v", run, err)
			}
		}

		steps := []string{"limit " + strconv.Itoa(limit)}
		bad := 0
		for range 1 + rng.IntN(16) {
			if n := tiered.ChainsMisCounted(store); n != 0 {
				t.Fatalf("run %d: %d keys keep a miscounted chain, or one beyond the limit, after %s",
					run, n, strings.Join(steps, ", "))
			}
			key := keys[rng.IntN(len(keys))]
			switch r := rng.IntN(10); {
			case r < 2:
				steps = append(steps, "delete "+key)
				_ = reference.Delete(ctx, key)
				acknowledged(store.Delete(ctx, key), false)
			case r < 3:
				steps = append(steps, "a flush L2 fails")
				l2.down.Store(true)
				l2.deleteDown.Store(true)
				keep(store.Flush(ctx))
				l2.down.Store(false)
				l2.deleteDown.Store(false)
			case r < 4:
				steps = append(steps, "a flush")
				keep(store.Flush(ctx))
			default:
				v := rng.IntN(len(values))
				steps = append(steps, "set "+key+" to value "+strconv.Itoa(v))
				if values[v] == "bad" {
					bad++
				}
				_ = reference.Set(ctx, key, []byte(values[v]))
				acknowledged(store.Set(ctx, key, []byte(values[v])), values[v] == "bad")
			}
		}
		keep(store.Flush(ctx))
		if n := store.Pending(); n != 0 {
			t.Errorf("run %d: %d keys have a write waiting after the last flush, want 0", run, n)
		}
		all := strings.Join(reported, "\n")
		if n := strings.Count(all, "was dropped at the flush"); n > bad {
			t.Errorf("run %d: the errors report %d drops, and %d writes were of a value L2 refuses, after %s",
				run, n, bad, strings.Join(steps, ", "))
		}
		lost := strings.Contains(all, "were lost with it")
		for _, key := range keys {
			want, wantFound, _ := reference.Get(ctx, key)
			for what, s := range map[string]iqkvs.Store{"L2": l2.Fake, "a read through the tier": store} {
				got, found, err := s.Get(ctx, key)
				if (err != nil || found != wantFound || string(got) != string(want)) && !lost {
					t.Errorf("run %d: %s differs from write-through for %s, and no error said a write was lost, after %s",
						run, what, key, strings.Join(steps, ", "))
				}
			}
		}
		if err := store.Close(); err != nil {
			t.Errorf("run %d: closing: %v", run, err)
		}
	}
}

// TestAKeyL2FailsToTakeHoldsBackNoOtherKey is a key whose every write L2
// fails to take for now, as a store refuses what it cannot hold in a way that
// says a retry may help, written many times, beside keys L2 takes.
//
// Counted whole against the limit, the key's writes, which a failed flush puts
// back, kept the count at the limit, so that every write of every key flushed,
// failed with the stuck key's failure and said it may have taken effect, and
// the key's writes piled up without bound. A key put back counts once, as a
// key did when the limit counted keys, and keeps no more writes than the
// limit: the rest of the keys are flushed together, a flush in every limit
// writes failing, and once L2 takes the key, the next flush writes its newest
// write and reports nothing lost.
func TestAKeyL2FailsToTakeHoldsBackNoOtherKey(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	const limit = 8
	l2 := &refusingL2{Fake: kvtest.NewFake(keeping), key: "nothing refused", down: "p"}
	store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(limit))
	defer closeStore(t, store)

	for i := range limit {
		err := store.Set(ctx, "p", []byte("p"+strconv.Itoa(i)))
		if (err != nil) != (i == limit-1) {
			t.Fatalf("write %d of the key L2 fails to take: %v", i, err)
		}
	}
	failed := 0
	for i := range 3 * limit {
		if err := store.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
			failed++
			if !iqkvs.IsAmbiguous(err) || !errors.Is(err, iqkvs.ErrUnavailable) {
				t.Errorf("a write whose flush L2 failed for another key is told otherwise: %v", err)
			}
		}
	}
	if failed > 3 {
		t.Errorf("%d of %d writes of other keys failed with the stuck key's failure, want at most 3", failed, 3*limit)
	}
	wantValue(t, "L2 after writes of other keys", l2.Fake, "k0", "v")

	for i := range 10 * limit {
		_ = store.Set(ctx, "p", []byte("p"+strconv.Itoa(limit+i)))
	}
	if n := tiered.ChainsMisCounted(store); n != 0 {
		t.Errorf("%d keys keep more waiting writes than the limit, or miscount them", n)
	}
	last := "p" + strconv.Itoa(11*limit-1)
	wantValue(t, "a read of the key L2 fails to take", store, "p", last)

	l2.down = ""
	if err := store.Flush(ctx); err != nil {
		t.Errorf("the flush once L2 takes the key: %v", err)
	}
	wantValue(t, "L2 once it takes the key", l2.Fake, "p", last)
	if n := store.Pending(); n != 0 {
		t.Errorf("%d keys have a write waiting, want 0", n)
	}
}

// TestAKeyGivenMoreWritesThanItKeepsWhileFlushesFailReportsWhatIsLost is the
// loss that remains. A key keeps no more waiting writes than the limit, and
// never fewer than two, so that a key L2 fails to take for now holds a bounded
// number of them. Where flushes fail to write the key and it is given more
// writes than that, the oldest is let go; a flush that then drops every write
// the key kept, because L2 refuses each for good, has lost the one let go, and
// its report says that earlier writes were lost. The key reads as L2 had it
// before all of them, where write-through would have left the write let go.
func TestAKeyGivenMoreWritesThanItKeepsWhileFlushesFailReportsWhatIsLost(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l2 := &valueRefusingL2{Fake: kvtest.NewFake(keeping), bad: "bad"}
	if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(2))
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("a")); err != nil {
		t.Fatalf("the first write: %v", err)
	}
	l2.down.Store(true)
	if err := store.Flush(ctx); !errors.Is(err, iqkvs.ErrUnavailable) {
		t.Fatalf("the flush L2 failed: %v", err)
	}
	if err := store.Set(ctx, "k", []byte("bad")); !iqkvs.IsAmbiguous(err) {
		t.Errorf("the write whose flush L2 failed is not told it may have taken effect: %v", err)
	}
	err := store.Set(ctx, "k", []byte("bad"))
	switch {
	case !errors.Is(err, iqkvs.ErrInvalidArgument):
		t.Errorf("the write whose flush dropped every write of the key does not carry the drops: %v", err)
	case !strings.Contains(err.Error(), "earlier waiting writes of the key, let go to keep it within the write-back limit, were lost with it"):
		t.Errorf("the flush that dropped every write the key kept does not say the one let go was lost: %v", err)
	}
	l2.down.Store(false)
	if err := store.Flush(ctx); err != nil {
		t.Errorf("the next flush: %v", err)
	}
	wantValue(t, "L2 after the loss", l2.Fake, "k", "old")
	wantValue(t, "a read after the loss", store, "k", "old")
	notes := strings.Join(store.Descriptor().Notes, "\n")
	if !strings.Contains(notes, "a key keeps no more waiting writes than the write-back limit") {
		t.Errorf("the notes do not say what a key given more writes than it keeps may lose:\n%s", notes)
	}
}

// TestAKeyWrittenManyTimesFlushesAtTheLimit is what keeps a key within the
// limit while flushes succeed. Every write a key replaced while they waited is
// kept until the flush, so the limit counts writes recorded and not keys: a
// key written limit times between flushes flushes at the last of them.
func TestAKeyWrittenManyTimesFlushesAtTheLimit(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l2 := kvtest.NewFake(keeping)
	store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(4))
	defer closeStore(t, store)

	for i := range 3 {
		if err := store.Set(ctx, "k", []byte("v"+strconv.Itoa(i))); err != nil {
			t.Fatalf("setting: %v", err)
		}
	}
	if n := tiered.HeldWrites(store); n != 3 {
		t.Errorf("%d writes are held, want 3", n)
	}
	wantAbsent(t, "L2 before the limit", l2, "k")
	if err := store.Set(ctx, "k", []byte("v3")); err != nil {
		t.Fatalf("the write at the limit: %v", err)
	}
	if n := tiered.HeldWrites(store); n != 0 {
		t.Errorf("%d writes are held after the write at the limit, want 0", n)
	}
	wantValue(t, "L2 after the write at the limit", l2, "k", "v3")
}

// TestAWriteAtTheLimitWhoseFlushDropsOnlyOtherWritesIsNotCalledInvalid is a
// write that reaches the limit, whose flush drops another write L2 refuses
// for good and fails in no other way.
//
// Its error took its kind from the other write's refusal, so a caller that
// read the kind was told that its own write, which is valid, was invalid. It
// is classified as a conflict, as an operation whose flush only dropped
// other writes is, and it still says that the write may have taken effect,
// which it has: it was written to L1 and recorded as waiting, where a read
// finds it, and from then on it fares as any waiting write does. The subtests
// say what its flush leaves where newer writes of the key replaced it before
// the flush took what was waiting: L2 has the newer write where it took that
// one, and this write where the flush dropped every newer one.
func TestAWriteAtTheLimitWhoseFlushDropsOnlyOtherWritesIsNotCalledInvalid(t *testing.T) {
	check := func(t *testing.T, err error) {
		t.Helper()
		var opErr *iqkvs.OpError
		switch {
		case err == nil:
			t.Fatal("the write's flush dropped a write and reported nothing")
		case !errors.As(err, &opErr) || opErr.Operation != iqkvs.OpSet:
			t.Errorf("the error does not name the write: %v", err)
		case opErr.Kind != iqkvs.KindConflict || !errors.Is(err, iqkvs.ErrConflict):
			t.Errorf("the error is of kind %v, want conflict: %v", opErr.Kind, err)
		case !opErr.Ambiguous || opErr.Retry != iqkvs.RetryUnsafe:
			t.Errorf("the error does not say the write may have taken effect: %v", err)
		case !errors.Is(err, iqkvs.ErrInvalidArgument):
			t.Errorf("the error does not carry the drop's report: %v", err)
		case strings.Contains(err.Error(), "bad"):
			t.Error("the error names a value")
		}
	}

	t.Run("ItsOwnWriteReachesL2", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		l2 := &valueRefusingL2{Fake: kvtest.NewFake(keeping), bad: "bad"}
		store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(2))
		defer closeStore(t, store)
		if err := store.Set(ctx, "x", []byte("bad")); err != nil {
			t.Fatalf("the write L2 refuses: %v", err)
		}
		check(t, store.Set(ctx, "k", []byte("good")))
		wantValue(t, "L2 after the write at the limit", l2.Fake, "k", "good")
		if n := store.Pending(); n != 0 {
			t.Errorf("%d writes are waiting, want 0", n)
		}
	})

	// The write is replaced, before its flush takes what is waiting, by a
	// newer write of the key, whose caller gives up waiting for the flush in
	// progress; L2 then has the newer write and not this one, so an error
	// saying that L2 took this write, and that it is not ambiguous, would be
	// untrue.
	t.Run("ItsOwnWriteReplacedBeforeItsFlush", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		l2 := &valueRefusingL2{Fake: kvtest.NewFake(keeping), bad: "bad", taken: newHold()}
		store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(2))
		defer closeStore(t, store)

		if err := store.Set(ctx, "y", []byte("v")); err != nil {
			t.Fatalf("setting: %v", err)
		}
		l2.taken.arm()
		flushing := eventually(func() error { return store.Flush(ctx) })
		l2.taken.reached(t)
		if err := store.Set(ctx, "x", []byte("bad")); err != nil {
			t.Fatalf("the write L2 refuses: %v", err)
		}
		first := eventually(func() error { return store.Set(ctx, "k", []byte("a")) })
		if finished, err := overtaking(first); finished {
			t.Fatalf("the write did not wait for the flush in progress: %v", err)
		}
		newerCtx, cancel := context.WithCancel(ctx)
		newer := eventually(func() error { return store.Set(newerCtx, "k", []byte("b")) })
		if finished, err := overtaking(newer); finished {
			t.Fatalf("the newer write did not wait for the flush in progress: %v", err)
		}
		cancel()
		select {
		case <-newer:
		case <-time.After(5 * time.Second):
			t.Fatal("the newer write did not return within five seconds")
		}
		l2.taken.let()
		settled(t, "the flush in progress", flushing)
		select {
		case err := <-first:
			check(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("the write did not return within five seconds")
		}
		wantValue(t, "L2 after the write's flush", l2.Fake, "k", "b")
	})

	// The write is replaced, before its flush takes what is waiting, by two
	// newer writes of the key, both of which L2 refuses for good and whose
	// callers give up waiting. The second kept the first and let this one go
	// to keep the key one deep, so the flush dropped both and this one was
	// lost: neither tier had it, and the key read as L2 had it before all
	// three. A key now keeps every write it replaced, so the flush drops both
	// and writes this one in their place. The error still says that the write
	// may have taken effect, as a conflict carrying the reports.
	t.Run("ItsOwnWriteReachesL2BehindTwoNewerWritesItsFlushDrops", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		l1 := kvtest.NewFake(keeping)
		l2 := &valueRefusingL2{Fake: kvtest.NewFake(keeping), bad: "bad", taken: newHold()}
		if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
			t.Fatalf("seeding L2: %v", err)
		}
		store := tiered.Wrap(l1, l2, tiered.WithWriteBack(2))
		defer closeStore(t, store)

		if err := store.Set(ctx, "y", []byte("v")); err != nil {
			t.Fatalf("setting: %v", err)
		}
		l2.taken.arm()
		flushing := eventually(func() error { return store.Flush(ctx) })
		l2.taken.reached(t)
		if err := store.Set(ctx, "x", []byte("v")); err != nil {
			t.Fatalf("setting: %v", err)
		}
		first := eventually(func() error { return store.Set(ctx, "k", []byte("a")) })
		if finished, err := overtaking(first); finished {
			t.Fatalf("the write did not wait for the flush in progress: %v", err)
		}
		for range 2 {
			newerCtx, cancel := context.WithCancel(ctx)
			newer := eventually(func() error { return store.Set(newerCtx, "k", []byte("bad")) })
			if finished, err := overtaking(newer); finished {
				cancel()
				t.Fatalf("a newer write did not wait for the flush in progress: %v", err)
			}
			cancel()
			select {
			case <-newer:
			case <-time.After(5 * time.Second):
				t.Fatal("a newer write did not return within five seconds")
			}
		}
		l2.taken.let()
		settled(t, "the flush in progress", flushing)
		var err error
		select {
		case err = <-first:
		case <-time.After(5 * time.Second):
			t.Fatal("the write did not return within five seconds")
		}
		check(t, err)
		if err != nil && strings.Contains(err.Error(), "lost") {
			t.Errorf("the error says a write was lost, and the write is in L2: %v", err)
		}
		if n := store.Pending(); n != 0 {
			t.Errorf("%d writes are waiting, want 0", n)
		}
		wantAbsent(t, "L1 after the write's flush", l1, "k")
		wantValue(t, "L2 after the write's flush", l2.Fake, "k", "a")
		wantValue(t, "a read after the write's flush", store, "k", "a")
	})
}

// TestAWriteAtTheLimitWhoseOwnFlushDropsItAndFailsAnotherDidNotTakeEffect is
// a write that reaches the limit and that L2 refuses for good, whose flush
// drops it and also fails to write another waiting write, which L2 cannot be
// reached for.
//
// The caller's own write did not take effect, so its error says so, with the
// drop's report first: not ambiguous, never to be retried, and carrying L2's
// refusal, and the other write's failure behind it. With the other write's
// failure first, the error would say what that failure says, here that a
// retry may help, of a write that no retry makes take effect.
func TestAWriteAtTheLimitWhoseOwnFlushDropsItAndFailsAnotherDidNotTakeEffect(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l2 := &valueRefusingL2{Fake: kvtest.NewFake(keeping), bad: "bad"}
	store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(2))
	defer closeStore(t, store)
	if err := store.Set(ctx, "other", []byte("v")); err != nil {
		t.Fatalf("the write L2 cannot be reached for: %v", err)
	}
	l2.down.Store(true)

	err := store.Set(ctx, "k", []byte("bad"))
	var opErr *iqkvs.OpError
	switch {
	case err == nil:
		t.Fatal("a write at the limit that its own flush dropped reported nothing")
	case iqkvs.IsAmbiguous(err) || iqkvs.IsRetryable(err):
		t.Errorf("the dropped write is told that it may have taken effect, or that a retry may help: %v", err)
	case !errors.As(err, &opErr) || opErr.Kind != iqkvs.KindInvalid || opErr.Retry != iqkvs.RetryNever ||
		opErr.Operation != iqkvs.OpSet:
		t.Errorf("the error's first classification is not the drop's report: %v", err)
	case !errors.Is(err, iqkvs.ErrInvalidArgument):
		t.Errorf("the error does not carry L2's refusal: %v", err)
	case !errors.Is(err, iqkvs.ErrUnavailable):
		t.Errorf("the error does not carry the other write's failure: %v", err)
	}
	if n := store.Pending(); n != 1 {
		t.Errorf("%d writes are waiting, want the one L2 could not be reached for", n)
	}

	l2.down.Store(false)
	if err := store.Flush(ctx); err != nil {
		t.Errorf("the next flush: %v", err)
	}
	wantValue(t, "L2 after the next flush", l2.Fake, "other", "v")
	wantAbsent(t, "a read of the dropped write's key", store, "k")
}

// TestAWriteAtTheLimitWhoseFlushFailsToTakeADropOutOfL1IsClassifiedByThat is
// a write that reaches the limit, whose flush drops another write L2 refuses
// for good and then fails to take that write out of L1.
//
// The removal is made again at the next flush, and until then L1 may serve
// the dropped value, so the write's error is classified by L1's failure,
// after which a retry may help, and not as a conflict, which says the flush
// did nothing worse than drop writes. It still says that the write may have
// taken effect, with a retry class of unsafe.
func TestAWriteAtTheLimitWhoseFlushFailsToTakeADropOutOfL1IsClassifiedByThat(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	l1 := &bareFailingL1{Fake: kvtest.NewFake(keeping)}
	l2 := &refusingL2{Fake: kvtest.NewFake(keeping), key: "k"}
	if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(2))
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("new")); err != nil {
		t.Fatalf("the write L2 refuses: %v", err)
	}
	l1.failDelete.Store(true)
	err := store.Set(ctx, "x", []byte("v"))
	var opErr *iqkvs.OpError
	switch {
	case err == nil:
		t.Fatal("the write's flush failed to take a dropped write out of L1 and reported nothing")
	case !errors.As(err, &opErr) || opErr.Operation != iqkvs.OpSet:
		t.Errorf("the error does not name the write: %v", err)
	case opErr.Kind != iqkvs.KindNotAvailable || errors.Is(err, iqkvs.ErrConflict):
		t.Errorf("the error is of kind %v, want L1's failure's, unavailable: %v", opErr.Kind, err)
	case !opErr.Ambiguous || opErr.Retry != iqkvs.RetryUnsafe:
		t.Errorf("the error does not say the write may have taken effect: %v", err)
	case !errors.Is(err, iqkvs.ErrUnavailable) || !errors.Is(err, iqkvs.ErrInvalidKey):
		t.Errorf("the error does not carry L1's failure and the drop: %v", err)
	}
	wantValue(t, "L2 after the write at the limit", l2.Fake, "x", "v")
	if err := store.Flush(ctx); err != nil {
		t.Errorf("the next flush: %v", err)
	}
	wantValue(t, "a read after the next flush", store, "k", "old")
}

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

// A write-through copy decides whether anything changed under the key's lock,
// not before taking it. The first write has reached L2 and waits; a second
// write reaches L2 and is copying into L1 under the key's lock; the first goes
// on and must wait for that lock. Once both have returned, a read answers as L2
// does. A check made before the lock passes every other test here and fails
// this one.
func TestAWriteThroughCopyIsCheckedUnderTheKeysLock(t *testing.T) {
	ctx := context.Background()
	l1 := &heldSetL1{Fake: kvtest.NewFake(keeping), value: "v2", h: newHold()}
	l2 := &appliedThenHeldL2{Fake: kvtest.NewFake(keeping), after: newHold()}
	store := tiered.Wrap(l1, l2)
	defer closeStore(t, store)

	l2.after.arm()
	first := eventually(func() error { return store.Set(ctx, "k", []byte("v1")) })
	l2.after.reached(t)

	l1.h.arm()
	second := eventually(func() error { return store.Set(ctx, "k", []byte("v2")) })
	l1.h.reached(t) // the second write's copy is in L1.Set, under the lock

	l2.after.let()                     // the first write goes on to its copy
	time.Sleep(100 * time.Millisecond) // and waits for the lock
	l1.h.let()
	settled(t, "the second write", second)
	settled(t, "the first write", first)

	l1v, l1f, _ := l1.Get(ctx, "k")
	l2v, l2f, _ := l2.Get(ctx, "k")
	t.Logf("L2: %q %v; L1: %q %v", l2v, l2f, l1v, l1f)
	wantAsL2(t, store, l2.Fake, "k")
}

// The removal a write-through write makes in place of its copy counts as a
// change. A write whose count moved (another key in its stripe changed) takes
// its key out of L1; a fill that read L2 before the write, and took its count
// after the other key's change, must not put back the value the write
// replaced, which it would if the removal were not counted.
func TestARemovalInPlaceOfACopyCountsAChange(t *testing.T) {
	ctx := context.Background()
	l1 := kvtest.NewFake(keeping)
	l2 := &gatedL2{Fake: kvtest.NewFake(keeping), setValue: "v1", beforeSet: newHold(), getKey: "k", afterGet: newHold()}
	if err := l2.Fake.Set(ctx, "k", []byte("v0")); err != nil {
		t.Fatal(err)
	}
	store := tiered.Wrap(l1, l2)
	defer closeStore(t, store)

	l2.beforeSet.arm()
	write := eventually(func() error { return store.Set(ctx, "k", []byte("v1")) })
	l2.beforeSet.reached(t) // the write took its count, and has not reached L2

	if err := store.Set(ctx, inTheSameStripe(t, store, "k"), []byte("x")); err != nil {
		t.Fatal(err)
	}

	l2.afterGet.arm()
	read := make(chan string, 1)
	go func() { v, _, _ := store.Get(ctx, "k"); read <- string(v) }()
	l2.afterGet.reached(t) // the fill has read v0 from L2

	l2.beforeSet.let()
	settled(t, "the write", write) // L2 has v1; L1 had the key taken out
	l2.afterGet.let()
	<-read

	l1v, l1f, _ := l1.Get(ctx, "k")
	l2v, l2f, _ := l2.Fake.Get(ctx, "k")
	t.Logf("L2: %q %v; L1: %q %v", l2v, l2f, l1v, l1f)
	wantAsL2(t, store, l2.Fake, "k")
}

// With nothing changed between its L2 write and its copy, a write-through
// write leaves its value in L1, under every policy that copies: the check
// above must not turn write-through into write-around.
func TestAWriteThroughCopyIsMadeWhenNothingChanged(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		opts []tiered.Option
	}{
		{"Through", nil},
		{"ThroughBounded", []tiered.Option{tiered.WithL1TTL(time.Hour)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l1 := kvtest.NewFake(keeping)
			l2 := kvtest.NewFake(keeping)
			store := tiered.Wrap(l1, l2, tc.opts...)
			defer closeStore(t, store)
			if err := store.Set(ctx, "k", []byte("v")); err != nil {
				t.Fatal(err)
			}
			v, found, err := l1.Get(ctx, "k")
			if err != nil || !found || string(v) != "v" {
				t.Errorf("L1 after a write-through Set with nothing else changing: found=%v err=%v, want the value written", found, err)
			}
		})
	}
}
