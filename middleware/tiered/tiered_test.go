package tiered_test

import (
	"context"
	"errors"
	"iter"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/goutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/tiered"
)

// countingL2 is a store that says how many reads reached it.
//
// It embeds the fake rather than forwarding every method, which a wrapper in
// this library may never do and a test may: the point here is to count the one
// call the tier makes directly, and everything else is the fake's.
type countingL2 struct {
	*kvtest.Fake
	gets  atomic.Int64
	delay time.Duration
}

// Get counts, waits and forwards.
//
// The wait is what makes the count decidable. Without it the callers do not
// overlap: a flight that finishes while another caller is between its own L1
// miss and the flight group starts a second flight, which is a race the single
// flight does not close and cannot. With it, every caller is inside the window
// and the answer is one.
func (c *countingL2) Get(ctx context.Context, key string) ([]byte, bool, error) {
	c.gets.Add(1)
	if c.delay > 0 {
		select {
		case <-time.After(c.delay):
		case <-ctx.Done():
			return nil, false, ctx.Err()
		}
	}
	return c.Fake.Get(ctx, key)
}

// closeStore closes a store and reports what it refused, having checked
// that the writes write-back counts against its limit are the writes it holds.
func closeStore(t *testing.T, s *tiered.Store) {
	t.Helper()
	if n := tiered.ChainsMisCounted(s); n != 0 {
		t.Errorf("%d keys keep a chain of waiting writes that is miscounted or beyond the limit", n)
	}
	if err := s.Close(); err != nil {
		t.Errorf("closing the tier: %v", err)
	}
}

// TestConcurrentMissesOnOneKeyMakeOneL2Read is a correctness requirement rather
// than an optimisation, which is why it has a test of its own.
//
// N concurrent misses that became N L2 reads would be N chances to fill L1 from
// N different moments, and the last of them to land is the one L1 keeps, which
// is not necessarily the newest.
func TestConcurrentMissesOnOneKeyMakeOneL2Read(t *testing.T) {
	ctx := t.Context()
	l1 := kvtest.NewFake(kvtest.FakeOptions{})
	l2 := &countingL2{Fake: kvtest.NewFake(kvtest.FakeOptions{}), delay: 100 * time.Millisecond}
	store := tiered.Wrap(l1, l2)
	defer closeStore(t, store)

	if err := l2.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}

	const callers = 64
	start := make(chan struct{})
	var wg sync.WaitGroup
	var failures atomic.Int64
	for range callers {
		goutil.StartGroup(&wg, func() {
			<-start
			value, found, err := store.Get(ctx, "k")
			if err != nil || !found || string(value) != "v" {
				failures.Add(1)
			}
		})
	}
	close(start)
	wg.Wait()

	if n := failures.Load(); n != 0 {
		t.Fatalf("%d of %d callers did not get the value", n, callers)
	}
	if n := l2.gets.Load(); n != 1 {
		t.Errorf("%d callers missing on one key made %d reads of L2, want 1", callers, n)
	}
	if n := store.L2Reads(); n != 1 {
		t.Errorf("the tier counted %d reads of L2, want 1", n)
	}
}

// TestAValueEvictedFromL1IsServedAgainFromL2 is the property the descriptor's
// retention rule exists to protect.
//
// An L1 entry going away is a cache miss and a refill, not a loss, and this is
// the assertion that the intersection would have excused: a composite
// publishing MayEvict tells kvtest.ContractOf that a value which disappeared
// without being deleted is not necessarily a defect.
func TestAValueEvictedFromL1IsServedAgainFromL2(t *testing.T) {
	ctx := t.Context()
	l1 := kvtest.NewFake(kvtest.FakeOptions{})
	l2 := kvtest.NewFake(kvtest.FakeOptions{})
	store := tiered.Wrap(l1, l2)
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	// The eviction, made to happen rather than waited for.
	if err := l1.Delete(ctx, "k"); err != nil {
		t.Fatalf("emptying L1: %v", err)
	}

	wantValue(t, "after L1 lost the entry", store, "k", "v")
	// And L1 was filled again, so the next read does not reach L2 either.
	if _, found, err := l1.Get(ctx, "k"); err != nil || !found {
		t.Errorf("the read did not refill L1: found=%v err=%v", found, err)
	}
}

// TestReadYourWritesThroughTheSameHandle is what this shape promises and the
// strongest thing it may claim.
//
// kvtest.CheckLinearizable is deliberately not run over this store and no
// linearizability is claimed anywhere, because the design says a tier
// never claims it. What a caller may rely on is that their own writes are
// visible to their own reads through the same store, under every policy.
func TestReadYourWritesThroughTheSameHandle(t *testing.T) {
	ctx := t.Context()
	for name, opts := range map[string][]tiered.Option{
		"through": nil,
		"around":  {tiered.WithWritePolicy(tiered.WriteAround)},
		"back":    {tiered.WithWriteBack(4)},
	} {
		t.Run(name, func(t *testing.T) {
			store := tiered.Wrap(
				kvtest.NewFake(kvtest.FakeOptions{}),
				kvtest.NewFake(kvtest.FakeOptions{}),
				opts...,
			)
			defer closeStore(t, store)

			for i := range 32 {
				key := "k" + strconv.Itoa(i)
				value := []byte("v" + strconv.Itoa(i))
				if err := store.Set(ctx, key, value); err != nil {
					t.Fatalf("setting key %d: %v", i, err)
				}
				got, found, err := store.Get(ctx, key)
				if err != nil || !found || string(got) != string(value) {
					t.Fatalf("reading back key %d: found=%v err=%v matched=%v",
						i, found, err, string(got) == string(value))
				}
				if err := store.Delete(ctx, key); err != nil {
					t.Fatalf("deleting key %d: %v", i, err)
				}
				if _, found, err := store.Get(ctx, key); err != nil || found {
					t.Fatalf("after deleting key %d: found=%v err=%v", i, found, err)
				}
			}
		})
	}
}

// TestWriteAroundDoesNotFillL1, which is the whole of what the policy is for.
func TestWriteAroundDoesNotFillL1(t *testing.T) {
	ctx := t.Context()
	l1 := kvtest.NewFake(kvtest.FakeOptions{})
	l2 := kvtest.NewFake(kvtest.FakeOptions{})
	store := tiered.Wrap(l1, l2, tiered.WithWritePolicy(tiered.WriteAround))
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if _, found, err := l1.Get(ctx, "k"); err != nil || found {
		t.Errorf("a write-around write reached L1: found=%v err=%v", found, err)
	}
	if _, found, err := l2.Get(ctx, "k"); err != nil || !found {
		t.Errorf("a write-around write did not reach L2: found=%v err=%v", found, err)
	}
	// And a read fills L1, which is what makes it read-through.
	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatalf("reading: %v", err)
	}
	if _, found, err := l1.Get(ctx, "k"); err != nil || !found {
		t.Errorf("the read did not fill L1: found=%v err=%v", found, err)
	}
}

// TestWriteBackHoldsTheWriteUntilSomethingFlushesIt, which is what the policy
// costs and what its descriptor publishes.
func TestWriteBackHoldsTheWriteUntilSomethingFlushesIt(t *testing.T) {
	ctx := t.Context()
	l1 := kvtest.NewFake(kvtest.FakeOptions{})
	l2 := kvtest.NewFake(kvtest.FakeOptions{})
	store := tiered.Wrap(l1, l2, tiered.WithWriteBack(4))

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if _, found, err := l2.Get(ctx, "k"); err != nil || found {
		t.Errorf("a write-back write reached L2 before anything flushed it: found=%v err=%v", found, err)
	}
	if n := store.Pending(); n != 1 {
		t.Errorf("the tier reports %d pending writes for one", n)
	}

	if err := store.Flush(ctx); err != nil {
		t.Fatalf("flushing: %v", err)
	}
	if _, found, err := l2.Get(ctx, "k"); err != nil || !found {
		t.Errorf("a flush did not reach L2: found=%v err=%v", found, err)
	}
	if n := store.Pending(); n != 0 {
		t.Errorf("%d writes are still pending after a flush", n)
	}

	// And the limit flushes on its own, on the write that crosses it.
	for i := range 4 {
		if err := store.Set(ctx, "limit"+strconv.Itoa(i), []byte("v")); err != nil {
			t.Fatalf("setting: %v", err)
		}
	}
	if n := store.Pending(); n != 0 {
		t.Errorf("%d writes are still pending after the limit was reached", n)
	}
	closeStore(t, store)
}

// TestClosingFlushesWhatWriteBackIsHolding, because a pending write is an
// acknowledged write and dropping it on Close would be the loss this policy
// warns about happening for no reason at all.
func TestClosingFlushesWhatWriteBackIsHolding(t *testing.T) {
	ctx := t.Context()
	l2 := kvtest.NewFake(kvtest.FakeOptions{})
	store := tiered.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), l2, tiered.WithWriteBack(1000))

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	if _, found, err := l2.Get(ctx, "k"); err != nil || !found {
		t.Errorf("Close dropped an acknowledged write: found=%v err=%v", found, err)
	}
}

// TestInvalidateRemovesFromL1AndNotFromL2, which is what the word means.
func TestInvalidateRemovesFromL1AndNotFromL2(t *testing.T) {
	ctx := t.Context()
	l1 := kvtest.NewFake(kvtest.FakeOptions{})
	l2 := kvtest.NewFake(kvtest.FakeOptions{})
	store := tiered.Wrap(l1, l2)
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if err := store.Invalidate(ctx, "k"); err != nil {
		t.Fatalf("invalidating: %v", err)
	}
	if _, found, err := l1.Get(ctx, "k"); err != nil || found {
		t.Errorf("the key is still in L1: found=%v err=%v", found, err)
	}
	if _, found, err := l2.Get(ctx, "k"); err != nil || !found {
		t.Errorf("invalidating removed the key from L2: found=%v err=%v", found, err)
	}
	if _, found, err := store.Get(ctx, "k"); err != nil || !found {
		t.Errorf("the value is no longer readable through the tier: found=%v err=%v", found, err)
	}
	if n := store.Invalidations(); n != 1 {
		t.Errorf("the tier counted %d invalidations for one", n)
	}
}

// TestAFeedInvalidatesWhatItNames is the push-based mechanism, which is how an
// L2 watch and a backend's own invalidation both arrive.
func TestAFeedInvalidatesWhatItNames(t *testing.T) {
	ctx := t.Context()
	l1 := kvtest.NewFake(kvtest.FakeOptions{})
	l2 := kvtest.NewFake(kvtest.FakeOptions{})

	events := make(chan iqkvs.Event)
	store := tiered.Wrap(l1, l2, tiered.WithInvalidationFeed(
		func(ctx context.Context) iter.Seq2[iqkvs.Event, error] {
			return func(yield func(iqkvs.Event, error) bool) {
				for {
					select {
					case e, ok := <-events:
						if !ok || !yield(e, nil) {
							return
						}
					case <-ctx.Done():
						return
					}
				}
			}
		}))

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	// Changed behind the tier's back, which is what a feed exists to report.
	if err := l2.Set(ctx, "k", []byte("newer")); err != nil {
		t.Fatalf("writing behind the tier: %v", err)
	}
	events <- iqkvs.Event{Type: iqkvs.EventPut, Key: "k"}

	deadline := time.Now().Add(2 * time.Second)
	for {
		value, found, err := store.Get(ctx, "k")
		if err != nil {
			t.Fatalf("reading: %v", err)
		}
		if found && string(value) == "newer" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the feed did not invalidate the key within two seconds: found=%v", found)
		}
		time.Sleep(time.Millisecond)
	}
	closeStore(t, store)
}

// TestAWatchingTierInvalidatesFromL2sOwnFeed is the same mechanism with the
// feed this wrapper can build for itself.
func TestAWatchingTierInvalidatesFromL2sOwnFeed(t *testing.T) {
	ctx := t.Context()
	l1 := kvtest.NewFake(kvtest.FakeOptions{})
	l2 := kvtest.NewFake(kvtest.FakeOptions{})
	store := tiered.Wrap(l1, l2, tiered.WithWatchInvalidation())

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}

	// Written repeatedly rather than once, because a watch is established
	// asynchronously: the goroutine subscribes when it runs, and a write made
	// before it did is a write the feed never saw. That window is a property
	// of every push-based invalidation and is one of the reasons this wrapper
	// never claims better than eventual.
	deadline := time.Now().Add(2 * time.Second)
	for {
		if err := l2.Set(ctx, "k", []byte("newer")); err != nil {
			t.Fatalf("writing behind the tier: %v", err)
		}
		value, _, err := store.Get(ctx, "k")
		if err != nil {
			t.Fatalf("reading: %v", err)
		}
		if string(value) == "newer" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("L2's own feed did not invalidate the key within two seconds")
		}
		time.Sleep(time.Millisecond)
	}
	closeStore(t, store)
}

// TestClosingLeavesBorrowedTiersOpen is section 2 item 7 on a composite, and
// the goroutine count is the driver report item 3.
func TestClosingLeavesBorrowedTiersOpen(t *testing.T) {
	ctx := t.Context()
	before := runtime.NumGoroutine()

	l1 := kvtest.NewFake(kvtest.FakeOptions{})
	l2 := kvtest.NewFake(kvtest.FakeOptions{})
	store := tiered.Wrap(l1, l2, tiered.WithWatchInvalidation())

	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Errorf("closing twice: %v", err)
	}
	for who, tier := range map[string]iqkvs.Store{"L1": l1, "L2": l2} {
		if err := tier.Set(ctx, "after-close", []byte("v")); err != nil {
			t.Errorf("%s was closed with the tier: %v", who, err)
		}
	}
	if err := store.Set(ctx, "after-close", []byte("v")); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("a write to the closed tier returned %v", err)
	}
	assertNoGoroutinesLeft(t, before)
}

// TestClosingWithOperationsInFlightIsSafe, with the single-flight group drained
// rather than abandoned.
func TestClosingWithOperationsInFlightIsSafe(t *testing.T) {
	ctx := context.Background()
	before := runtime.NumGoroutine()
	store := tiered.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.NewFake(kvtest.FakeOptions{}))

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := range 8 {
		goutil.StartGroup(&wg, func() {
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				key := "flight-" + strconv.Itoa(i) + "-" + strconv.Itoa(n)
				_ = store.Set(ctx, key, []byte("v"))
				_, _, _ = store.Get(ctx, key)
			}
		})
	}
	time.Sleep(time.Millisecond)
	if err := store.Close(); err != nil {
		t.Errorf("closing with operations in flight: %v", err)
	}
	close(stop)
	wg.Wait()
	assertNoGoroutinesLeft(t, before)
}

// assertNoGoroutinesLeft is the count kvtest takes for the driver report item 3,
// written out here because a standard-library-only module does not take goleak.
func assertNoGoroutinesLeft(t *testing.T, before int) {
	t.Helper()
	for range 50 {
		runtime.Gosched()
		if runtime.NumGoroutine() <= before {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("goroutines went from %d to %d and stayed there", before, runtime.NumGoroutine())
}

// TestOpenOwnsWhatItBuilt is the other half of section 2 item 7.
//
// Open reaches only the shared registry, and a scheme registered there stays
// registered for the life of the test binary. Registering it again panicked
// on the second run of `go test -count=2`, so it is registered only when it
// is not already there. Only this test registers it, and the opener is the
// same each time, so a registration left by an earlier run serves as well.
func TestOpenOwnsWhatItBuilt(t *testing.T) {
	ctx := t.Context()
	scheme := "tiered-test-owned"
	if !slices.Contains(dsn.Default().Schemes(), scheme) {
		dsn.Default().MustRegister(scheme, func(context.Context, dsn.URL) (iqkvs.Store, error) {
			return kvtest.NewFake(kvtest.FakeOptions{}), nil
		})
	}

	store, err := tiered.Open(ctx, scheme+"://l1", scheme+"://l2")
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	l1, l2 := store.Tiers()
	for who, tier := range map[string]iqkvs.Store{"L1": l1, "L2": l2} {
		if err := tier.Set(ctx, "after-close", []byte("v")); !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("%s, which this store built, is still open: %v", who, err)
		}
	}
}

// TestOpenRefusesWhatWrapPanicsOnAndClosesWhatItBuilt is Open given tiers or
// options that cannot make a tier: WithWatchInvalidation over an L2 that does
// not watch, one store returned for both connection strings, and a nil store
// from an opener.
//
// Open built both tiers and then called what Wrap calls, which panicked on
// each, so a caller who handed Open a memcached L2 and WithWatchInvalidation
// had the program panic rather than an error returned, and the two stores
// Open had built were never closed. Open now returns the refusal as an error,
// classified as never to be retried, and closes what it built.
func TestOpenRefusesWhatWrapPanicsOnAndClosesWhatItBuilt(t *testing.T) {
	var mu sync.Mutex
	var built []iqkvs.Store
	keep := func(s iqkvs.Store) iqkvs.Store {
		mu.Lock()
		defer mu.Unlock()
		built = append(built, s)
		return s
	}
	watching := register(t, "tiered-test-watching", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		return keep(kvtest.NewFake(kvtest.FakeOptions{})), nil
	})
	notWatching := register(t, "tiered-test-not-watching", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		return keep(kvtest.NewFake(kvtest.FakeOptions{Withhold: iqkvs.CapWatch})), nil
	})
	var shared iqkvs.Store
	same := register(t, "tiered-test-same", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		mu.Lock()
		defer mu.Unlock()
		if shared == nil {
			shared = kvtest.NewFake(kvtest.FakeOptions{})
			built = append(built, shared)
		}
		return shared, nil
	})
	nothing := register(t, "tiered-test-nothing", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		return nil, nil
	})

	cases := []struct {
		name   string
		l1, l2 string
		opts   []tiered.Option
		want   error
		// built is how many stores Open's openers built.
		built int
	}{
		{
			name: "WatchInvalidationOverAnL2ThatDoesNotWatch",
			l1:   watching + "://l1", l2: notWatching + "://l2",
			opts: []tiered.Option{tiered.WithWatchInvalidation()},
			want: iqkvs.ErrUnsupported, built: 2,
		},
		{
			name: "WatchInvalidationUnderWriteBack",
			l1:   watching + "://l1", l2: notWatching + "://l2",
			opts: []tiered.Option{tiered.WithWriteBack(8), tiered.WithWatchInvalidation()},
			want: iqkvs.ErrUnsupported, built: 2,
		},
		{
			name: "TheSameStoreForBoth",
			l1:   same + "://l1", l2: same + "://l2",
			want: iqkvs.ErrInvalidArgument, built: 1,
		},
		{
			name: "NoL2",
			l1:   watching + "://l1", l2: nothing + "://l2",
			want: iqkvs.ErrInvalidArgument, built: 1,
		},
		{
			name: "NoL1",
			l1:   nothing + "://l1", l2: watching + "://l2",
			want: iqkvs.ErrInvalidArgument, built: 1,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := t.Context()
			mu.Lock()
			built, shared = nil, nil
			mu.Unlock()

			store, err := func() (store *tiered.Store, err error) {
				defer func() {
					if r := recover(); r != nil {
						err = errors.New("Open panicked")
					}
				}()
				return tiered.Open(ctx, c.l1, c.l2, c.opts...)
			}()
			var opErr *iqkvs.OpError
			switch {
			case err == nil:
				_ = store.Close()
				t.Fatal("Open built a tier it cannot build")
			case !errors.Is(err, c.want):
				t.Errorf("Open returned %v, want %v", err, c.want)
			case !errors.As(err, &opErr) || opErr.Operation != iqkvs.OpOpen || opErr.Retry != iqkvs.RetryNever:
				t.Errorf("Open's refusal is not an open that cannot be retried: %v", err)
			case store != nil:
				t.Error("Open returned a store with its error")
			}

			mu.Lock()
			defer mu.Unlock()
			if len(built) != c.built {
				t.Fatalf("the openers built %d stores, want %d", len(built), c.built)
			}
			for i, s := range built {
				if err := s.Set(ctx, "after-open", []byte("v")); !errors.Is(err, iqkvs.ErrClosed) {
					t.Errorf("store %d, which Open built, is still open: %v", i, err)
				}
			}
		})
	}
}

// TestWrapPanicsOnWhatOpenRefuses keeps the constructor that is handed its
// tiers panicking on a tier it cannot build, as every constructor here does
// on a programming error, with the message it had.
func TestWrapPanicsOnWhatOpenRefuses(t *testing.T) {
	defer func() {
		r := recover()
		msg, _ := r.(string)
		if want := "iqkvs/tiered: WithWatchInvalidation needs an L2 that watches, and this one does not"; msg != want {
			t.Errorf("Wrap panicked with %v, want %q", r, want)
		}
	}()
	tiered.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.NewFake(kvtest.FakeOptions{Withhold: iqkvs.CapWatch}),
		tiered.WithWatchInvalidation())
}

// TestTheSameStoreAsBothTiersIsRefused, which is a cache in front of itself.
func TestTheSameStoreAsBothTiersIsRefused(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("the constructor accepted one store as both tiers")
		}
	}()
	one := kvtest.NewFake(kvtest.FakeOptions{})
	tiered.Wrap(one, one)
}

// TestWriteBackIsNotReachableByChangingAConstant, which is what "off by
// default" has to mean for a policy that may lose an acknowledged write.
func TestWriteBackIsNotReachableByChangingAConstant(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("WithWritePolicy accepted write-back")
		}
	}()
	tiered.WithWritePolicy(tiered.WriteBack)
}

// TestAnL1ThatCouldNotBeEmptiedIsReported is Clear, and DeletePrefix over an
// L1 that cannot delete by prefix, with L1's Clear failing.
//
// Both empty L1 after L2 has done its part, and the L1 failure was dropped:
// each returned success with L1 still serving what it had removed from L2.
// An entry that could not be removed is an entry that goes on being served,
// which is why a failure to remove one key is returned, and a failure to
// remove all of them is returned too. Nor is an L1 that was not emptied
// counted as an invalidation.
func TestAnL1ThatCouldNotBeEmptiedIsReported(t *testing.T) {
	cases := []struct {
		name string
		opts []tiered.Option
		call func(ctx context.Context, s *tiered.Store) error
	}{
		{name: "Clear", call: func(ctx context.Context, s *tiered.Store) error { return s.Clear(ctx) }},
		{name: "DeletePrefix", call: func(ctx context.Context, s *tiered.Store) error {
			return s.DeletePrefix(ctx, "p/")
		}},
		{
			name: "DeletePrefixWritingBack",
			opts: []tiered.Option{tiered.WithWriteBack(8)},
			call: func(ctx context.Context, s *tiered.Store) error { return s.DeletePrefix(ctx, "p/") },
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := t.Context()
			l1 := &heldStore{Fake: kvtest.NewFake(keeping), without: iqkvs.CapPrefixDelete}
			store := tiered.Wrap(l1, kvtest.NewFake(keeping), c.opts...)
			defer closeStore(t, store)

			if err := store.Set(ctx, "p/k", []byte("v")); err != nil {
				t.Fatalf("setting: %v", err)
			}
			if err := store.Flush(ctx); err != nil {
				t.Fatalf("flushing: %v", err)
			}
			wantValue(t, "a read that fills L1", store, "p/k", "v")
			l1.failClear.Store(true)
			before := store.Invalidations()
			if err := c.call(ctx, store); err == nil {
				t.Errorf("%s returned success over an L1 that could not be emptied", c.name)
			}
			// The count of invalidations moves only when L1 was emptied.
			if after := store.Invalidations(); after != before {
				t.Errorf("%s counted %d invalidations over an L1 that was not emptied", c.name, after-before)
			}
		})
	}
}

// TestANilContextIsAnInvalidArgument is Clear, and each operation that
// flushes what write-back is holding before it asks L2, called with a nil
// context under each write policy.
//
// Waiting for a write-back flush asked the context whether it had ended
// before anything else did, and a nil context panicked there: Clear under
// every policy, and each of the others under write-back. A nil context is a
// caller's mistake, which the error model reports as an invalid argument.
func TestANilContextIsAnInvalidArgument(t *testing.T) {
	var nilCtx context.Context
	calls := []struct {
		name string
		call func(s *tiered.Store) error
	}{
		{"Clear", func(s *tiered.Store) error { return s.Clear(nilCtx) }},
		{"Flush", func(s *tiered.Store) error { return s.Flush(nilCtx) }},
		{"DeletePrefix", func(s *tiered.Store) error { return s.DeletePrefix(nilCtx, "p/") }},
		{"Keys", func(s *tiered.Store) error {
			for _, err := range s.Keys(nilCtx, iqkvs.ScanOptions{}) {
				if err != nil {
					return err
				}
			}
			return nil
		}},
		{"Scan", func(s *tiered.Store) error {
			for _, err := range s.Scan(nilCtx, iqkvs.ScanOptions{}) {
				if err != nil {
					return err
				}
			}
			return nil
		}},
		{"NewIterator", func(s *tiered.Store) error {
			it, err := s.NewIterator(nilCtx, iqkvs.ScanOptions{})
			if err == nil {
				err = it.Close()
			}
			return err
		}},
		{"Expiration", func(s *tiered.Store) error { _, err := s.Expiration(nilCtx, "k"); return err }},
		{"Touch", func(s *tiered.Store) error { _, err := s.Touch(nilCtx, "k", time.Hour); return err }},
		{"Persist", func(s *tiered.Store) error { _, err := s.Persist(nilCtx, "k"); return err }},
		{"GetAndTouch", func(s *tiered.Store) error {
			_, _, err := s.GetAndTouch(nilCtx, "k", time.Hour)
			return err
		}},
	}
	policies := []struct {
		name string
		opts []tiered.Option
	}{
		{"WriteThrough", nil},
		{"WriteAround", []tiered.Option{tiered.WithWritePolicy(tiered.WriteAround)}},
		{"WriteBack", []tiered.Option{tiered.WithWriteBack(8)}},
	}
	for _, p := range policies {
		for _, c := range calls {
			t.Run(p.name+"/"+c.name, func(t *testing.T) {
				store := tiered.Wrap(kvtest.NewFake(keeping), kvtest.NewFake(keeping), p.opts...)
				defer closeStore(t, store)
				err := func() (err error) {
					defer func() {
						if r := recover(); r != nil {
							err = errors.New("it panicked")
						}
					}()
					return c.call(store)
				}()
				if !errors.Is(err, iqkvs.ErrInvalidArgument) {
					t.Errorf("a nil context returned %v, want an invalid argument", err)
				}
			})
		}
	}
}
