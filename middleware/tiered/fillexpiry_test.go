package tiered_test

import (
	"context"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/tiered"
)

// TestAFillWhoseExpiryCannotBeEstablishedDoesNotOutliveIt is a fill that has
// read a value L2 gave a one-second expiry, and then cannot find out how long
// it has left: L2 says the key is missing, because the value expired or was
// deleted between the fill's read and its question; L2 says the expiry is due,
// with nothing left; or the question fails, or times out on L2's deadline or
// on the fill's own. The read that began the fill gets the value it read. Once
// L2 no longer has the value, a read through the tier must not find it either.
func TestAFillWhoseExpiryCannotBeEstablishedDoesNotOutliveIt(t *testing.T) {
	for name, c := range map[string]struct {
		answer expiryAnswer
		// alreadyGone is a case in which L2 no longer has the value by the
		// time the fill has its answer, without the clock moving on.
		alreadyGone bool
		// fillTimeout, where it is set, bounds the fill.
		fillTimeout time.Duration
	}{
		"MissingBecauseItExpired": {answer: func(ctx context.Context, l2 *scriptedExpiryL2, key string) (iqkvs.ExpirationInfo, error) {
			l2.clock.Advance(2 * time.Second)
			return l2.Fake.Expiration(ctx, key)
		}, alreadyGone: true},
		"MissingBecauseItWasDeleted": {answer: func(ctx context.Context, l2 *scriptedExpiryL2, key string) (iqkvs.ExpirationInfo, error) {
			if err := l2.Delete(ctx, key); err != nil {
				return iqkvs.ExpirationInfo{}, err
			}
			return l2.Fake.Expiration(ctx, key)
		}, alreadyGone: true},
		"IsDue": {answer: func(context.Context, *scriptedExpiryL2, string) (iqkvs.ExpirationInfo, error) {
			return iqkvs.ExpirationInfo{State: iqkvs.ExpirationScheduled, Precision: time.Second}, nil
		}},
		"Fails": {answer: func(context.Context, *scriptedExpiryL2, string) (iqkvs.ExpirationInfo, error) {
			return iqkvs.ExpirationInfo{}, unreachable(iqkvs.OpExpiration)
		}},
		"TimesOutOnL2sDeadline": {answer: func(context.Context, *scriptedExpiryL2, string) (iqkvs.ExpirationInfo, error) {
			return iqkvs.ExpirationInfo{}, timedOut(iqkvs.OpExpiration, context.DeadlineExceeded)
		}},
		"TimesOutOnTheFillsDeadline": {answer: func(ctx context.Context, _ *scriptedExpiryL2, _ string) (iqkvs.ExpirationInfo, error) {
			<-ctx.Done()
			return iqkvs.ExpirationInfo{}, timedOut(iqkvs.OpExpiration, ctx.Err())
		}, fillTimeout: 100 * time.Millisecond},
	} {
		for policy, opts := range fillPolicies() {
			t.Run(name+"/"+policy, func(t *testing.T) {
				ctx := testutil.CleanupContext(t)
				clock := kvtest.NewClock()
				o := kvtest.FakeOptions{Retention: iqkvs.NoEviction, Durability: iqkvs.Replicated, Clock: clock}
				l1 := &contextBlindL1{Fake: kvtest.NewFake(o)}
				l2 := &scriptedExpiryL2{Fake: kvtest.NewFake(o), clock: clock, answer: c.answer}
				if err := l2.SetTTL(ctx, "k", []byte("a"), time.Second); err != nil {
					t.Fatal(err)
				}
				all := append([]tiered.Option{tiered.WithClock(clock)}, opts...)
				if c.fillTimeout > 0 {
					all = append(all, tiered.WithFillTimeout(c.fillTimeout))
				}
				store := tiered.Wrap(l1, l2, all...)
				defer store.Close()

				wantValue(t, "the read that fills", store, "k", "a")
				if !c.alreadyGone {
					clock.Advance(2 * time.Second)
				}
				wantAbsent(t, "L2 after the value's expiry", l2.Fake, "k")
				wantAbsent(t, "a read through the tier after L2 stopped having the value", store, "k")
				clock.Advance(time.Hour)
				wantAbsent(t, "a read through the tier an hour later", store, "k")
			})
		}
	}
}

// TestAFillOverAnL2ThatCannotReportAnExpiry is a fill from an L2 with no
// Expiration. Over one that holds no expiry either, the value it read has none
// and is cached as it is. Over one that can hold an expiry, whether this value
// has one cannot be established, and a read after the value's expiry must
// not find it; the fill filled L1 with no expiry and L1 served it after L2 had
// expired it.
func TestAFillOverAnL2ThatCannotReportAnExpiry(t *testing.T) {
	for policy, opts := range fillPolicies() {
		t.Run("HoldsNone/"+policy, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			o := kvtest.FakeOptions{Retention: iqkvs.NoEviction, Durability: iqkvs.Replicated, Withhold: iqkvs.CapTTL}
			l1 := kvtest.NewFake(kvtest.FakeOptions{Retention: iqkvs.NoEviction, Durability: iqkvs.Replicated})
			l2 := kvtest.NewFake(o)
			if err := l2.Set(ctx, "k", []byte("a")); err != nil {
				t.Fatal(err)
			}
			store := tiered.Wrap(l1, l2, opts...)
			defer store.Close()

			wantValue(t, "the read that fills", store, "k", "a")
			wantValue(t, "L1 after the fill", l1, "k", "a")
		})
		t.Run("HoldsOne/"+policy, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			clock := kvtest.NewClock()
			o := kvtest.FakeOptions{Retention: iqkvs.NoEviction, Durability: iqkvs.Replicated, Clock: clock}
			l1 := kvtest.NewFake(o)
			l2 := unreportedExpiryL2{f: kvtest.NewFake(o)}
			if err := l2.SetTTL(ctx, "k", []byte("a"), time.Second); err != nil {
				t.Fatal(err)
			}
			store := tiered.Wrap(l1, l2, append([]tiered.Option{tiered.WithClock(clock)}, opts...)...)
			defer store.Close()

			wantValue(t, "the read that fills", store, "k", "a")
			clock.Advance(2 * time.Second)
			wantAbsent(t, "L2 after the value's expiry", l2, "k")
			wantAbsent(t, "a read through the tier after L2 stopped having the value", store, "k")
		})
	}
}

// TestAFillWhoseExpiryIsEstablishedCachesItUnderIt is the other side of the
// two above: a fill that learns how long the value has left, or that it has no
// expiry, does fill L1, and an entry it makes for a value with an expiry
// expires no later than L2's.
func TestAFillWhoseExpiryIsEstablishedCachesItUnderIt(t *testing.T) {
	for _, c := range []struct {
		name string
		ttl  time.Duration
	}{
		{"Persistent", 0},
		{"Scheduled", time.Hour},
	} {
		for policy, opts := range fillPolicies() {
			t.Run(c.name+"/"+policy, func(t *testing.T) {
				ctx := testutil.CleanupContext(t)
				clock := kvtest.NewClock()
				o := kvtest.FakeOptions{Retention: iqkvs.NoEviction, Durability: iqkvs.Replicated, Clock: clock}
				l1 := kvtest.NewFake(o)
				l2 := &scriptedExpiryL2{Fake: kvtest.NewFake(o), clock: clock, answer: truthfully}
				var err error
				switch {
				case c.ttl > 0:
					err = l2.SetTTL(ctx, "k", []byte("a"), c.ttl)
				default:
					err = l2.Set(ctx, "k", []byte("a"))
				}
				if err != nil {
					t.Fatal(err)
				}
				store := tiered.Wrap(l1, l2, append([]tiered.Option{tiered.WithClock(clock)}, opts...)...)
				defer store.Close()

				wantValue(t, "the read that fills", store, "k", "a")
				wantValue(t, "L1 after the fill", l1, "k", "a")
				if c.ttl == 0 {
					return
				}
				info, err := l1.Expiration(ctx, "k")
				if err != nil {
					t.Fatal(err)
				}
				if info.State != iqkvs.ExpirationScheduled || info.Remaining > c.ttl {
					t.Errorf("L1's entry for a value L2 expires in %v is %v with %v left", c.ttl, info.State, info.Remaining)
				}
				clock.Advance(c.ttl + time.Second)
				wantAbsent(t, "a read through the tier after the value's expiry", store, "k")
			})
		}
	}
}
