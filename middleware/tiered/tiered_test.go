package tiered_test

import (
	"context"
	"errors"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/tiered"
	"iter"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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
	ctx := testutil.CleanupContext(t)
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
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			value, found, err := store.Get(ctx, "k")
			if err != nil || !found || string(value) != "v" {
				failures.Add(1)
			}
		}()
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
	ctx := testutil.CleanupContext(t)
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
	ctx := testutil.CleanupContext(t)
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
	ctx := testutil.CleanupContext(t)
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
	ctx := testutil.CleanupContext(t)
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
	ctx := testutil.CleanupContext(t)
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
	ctx := testutil.CleanupContext(t)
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
	ctx := testutil.CleanupContext(t)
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
	ctx := testutil.CleanupContext(t)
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

// TestClosingLeavesBorrowedTiersOpen is the portable API contract item 7 on a composite, and
// the goroutine count is the driver report item 3.
func TestClosingLeavesBorrowedTiersOpen(t *testing.T) {
	ctx := testutil.CleanupContext(t)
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
		wg.Add(1)
		go func() {
			defer wg.Done()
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
		}()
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

// TestOpenOwnsWhatItBuilt is the other half of the portable API contract item 7.
//
// Open reaches only the shared registry, and a scheme registered there stays
// registered for the life of the test binary. Registering it again panicked
// on the second run of `go test -count=2`, so it is registered only when it
// is not already there. Only this test registers it, and the opener is the
// same each time, so a registration left by an earlier run serves as well.
func TestOpenOwnsWhatItBuilt(t *testing.T) {
	ctx := testutil.CleanupContext(t)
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
			ctx := testutil.CleanupContext(t)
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
			ctx := testutil.CleanupContext(t)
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

// TestTheDescriptorIsNotAnIntersection is the sentence this shape has its own
// checkpoint for, and the one a future reader will otherwise get wrong.
//
// Retention is L2's and not the weaker of the two. A tier over an evicting L1
// and a non-evicting L2 loses nothing, because an L1 entry going away is a
// cache miss and a refill; an intersection would set MayEvict on the
// disagreement, and MayEvict is exactly what Require with NoEviction fails on.
// Worse, kvtest.ContractOf turns MayEvict into the licence that a value which
// disappeared without being deleted is not necessarily a defect, which is the
// one defect a read-through tier must not have, so the intersection would also
// excuse the failure this store's tests exist to catch.
func TestTheDescriptorIsNotAnIntersection(t *testing.T) {
	l1 := kvtest.NewFake(kvtest.FakeOptions{
		Retention:  iqkvs.MayEvict,
		Durability: iqkvs.Volatile,
	})
	l2 := kvtest.NewFake(kvtest.FakeOptions{
		Retention:  iqkvs.NoEviction,
		Durability: iqkvs.Replicated,
	})
	store := tiered.Wrap(l1, l2)
	defer closeStore(t, store)

	// The value the mistake would produce, computed here so that the test
	// fails for the right reason if the members ever stop showing it.
	floor := iqkvs.IntersectDescriptors(iqkvs.Inspect(l1), iqkvs.Inspect(l2))
	if floor.Retention != iqkvs.MayEvict {
		t.Fatalf("the intersection reports retention %v, so this case cannot show the difference",
			floor.Retention)
	}

	got := store.Descriptor()
	if got.Retention != iqkvs.NoEviction {
		t.Errorf("the tier reports retention %v, and L2 does not evict", got.Retention)
	}
	if got.Durability != iqkvs.Replicated {
		t.Errorf("the tier reports durability %v, and L2 promises %v", got.Durability, iqkvs.Replicated)
	}

	// And the whole point of the field: a caller who needs a store that does
	// not discard data is accepted by this one.
	if err := iqkvs.Require(store, iqkvs.Requirements{NoEviction: true}); err != nil {
		t.Errorf("a caller requiring no eviction was refused by a tier whose L2 does not evict: %v", err)
	}
}

// TestWriteBackPublishesTheWeakerTiersRetentionAndDurability is the exception,
// and it is the reason the design keeps write-back off by default.
//
// Until it is flushed an acknowledged write has reached L1 and not L2, and
// after the flush its lasting copy is L2's, because L1's is a cache entry whose
// loss costs a refill. So the store keeps a write no better than whichever tier
// promises less, and may genuinely lose one it acknowledged. The descriptor
// says so rather than the documentation saying it, and the same Require that
// accepted the store above refuses it here.
//
// Both directions, because the rule was once L1's alone: over an L1 that
// promised more than L2 it published L1's promise, and the write-back tier
// passed a Require that write-through over the same two tiers failed.
func TestWriteBackPublishesTheWeakerTiersRetentionAndDurability(t *testing.T) {
	cases := []struct {
		name   string
		l1, l2 kvtest.FakeOptions
	}{
		{
			name: "L1WeakerThanL2",
			l1:   kvtest.FakeOptions{Retention: iqkvs.MayEvict, Durability: iqkvs.Volatile},
			l2:   kvtest.FakeOptions{Retention: iqkvs.NoEviction, Durability: iqkvs.Replicated},
		},
		{
			name: "L2WeakerThanL1",
			l1:   kvtest.FakeOptions{Retention: iqkvs.NoEviction, Durability: iqkvs.Replicated},
			l2:   kvtest.FakeOptions{Retention: iqkvs.MayEvict, Durability: iqkvs.Volatile},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			store := tiered.Wrap(kvtest.NewFake(c.l1), kvtest.NewFake(c.l2), tiered.WithWriteBack(8))
			defer closeStore(t, store)

			got := store.Descriptor()
			if got.Retention != iqkvs.MayEvict {
				t.Errorf("a write-back tier reports retention %v, and one of its tiers evicts", got.Retention)
			}
			if got.Durability != iqkvs.Volatile {
				t.Errorf("a write-back tier reports durability %v, and one of its tiers is %v",
					got.Durability, iqkvs.Volatile)
			}
			if err := iqkvs.Require(store, iqkvs.Requirements{NoEviction: true}); !errors.Is(err, iqkvs.ErrRequirementsNotMet) {
				t.Errorf("a caller requiring no eviction was accepted by a write-back tier: %v", err)
			}
			if err := iqkvs.Require(store, iqkvs.Requirements{MinDurability: iqkvs.Fsynced}); err == nil {
				t.Error("a caller requiring durability was accepted by a tier that may lose an acknowledged write")
			}

			notes := strings.Join(got.Notes, "\n")
			if !strings.Contains(notes, "lose a write it acknowledged") {
				t.Errorf("the notes do not say what write-back costs:\n%s", notes)
			}
		})
	}
}

// TestWriteBackRetentionIsTheWeakerOfTheTwoWhicheverTierItIs is the rule
// itself, over every pair of retentions a tier can publish and in both orders.
//
// It is not the intersection's rule, which sets MayEvict on any disagreement:
// a tier that promised nothing does not become one that may evict, and a
// promise not to evict survives only where both tiers make it.
func TestWriteBackRetentionIsTheWeakerOfTheTwoWhicheverTierItIs(t *testing.T) {
	const (
		unknown    = iqkvs.RetentionUnknown
		keeps      = iqkvs.NoEviction
		evicts     = iqkvs.MayEvict
		configured = iqkvs.RetentionBackendConfigured
	)
	cases := []struct{ a, b, want iqkvs.Retention }{
		// Two tiers that agree leave the pair saying what both say. For two
		// backend-configured tiers, Redis over Redis for instance, no other
		// rule gives that: without it the pair says nothing, and
		// kvtest.ContractOf no longer grants the MayEvict licence it gives a
		// backend-configured store.
		{unknown, unknown, unknown},
		{keeps, keeps, keeps},
		{evicts, evicts, evicts},
		{configured, configured, configured},
		{keeps, evicts, evicts},
		{keeps, configured, configured},
		{keeps, unknown, unknown},
		{evicts, configured, evicts},
		{evicts, unknown, evicts},
		{configured, unknown, unknown},
	}
	// A tier that publishes a retention, and one with no descriptor at all
	// for the tier that publishes none.
	tier := func(r iqkvs.Retention) iqkvs.Store {
		if r == unknown {
			return newPlainStore()
		}
		return kvtest.NewFake(kvtest.FakeOptions{Retention: r})
	}
	for _, c := range cases {
		pairs := [][2]iqkvs.Retention{{c.a, c.b}}
		if c.a != c.b {
			pairs = append(pairs, [2]iqkvs.Retention{c.b, c.a})
		}
		for _, pair := range pairs {
			store := tiered.Wrap(tier(pair[0]), tier(pair[1]), tiered.WithWriteBack(8))
			if got := store.Descriptor().Retention; got != c.want {
				t.Errorf("a write-back tier over an L1 that is %v and an L2 that is %v publishes %v, want %v",
					pair[0], pair[1], got, c.want)
			}
			closeStore(t, store)
		}
	}
}

// TestConsistencyIsNeverBetterThanEventual, whatever the tiers are.
//
// None of the four invalidation mechanisms is both exact and synchronous, so a
// read served by L1 may precede L2's last write by however long the mechanism
// takes. Never claiming global linearizability is a rule about this field and
// not a sentence for a page.
func TestConsistencyIsNeverBetterThanEventual(t *testing.T) {
	store := tiered.Wrap(
		kvtest.NewFake(kvtest.FakeOptions{Consistency: iqkvs.Linearizable}),
		kvtest.NewFake(kvtest.FakeOptions{Consistency: iqkvs.Linearizable}),
		tiered.WithWatchInvalidation(),
	)
	defer closeStore(t, store)

	if got := store.Descriptor().Consistency; got != iqkvs.Eventual {
		t.Errorf("a tier over two linearizable stores publishes consistency %v", got)
	}
	if err := iqkvs.Require(store, iqkvs.Requirements{MinConsistency: iqkvs.Sequential}); err == nil {
		t.Error("a caller requiring better than eventual consistency was accepted")
	}
}

// TestCountingAndSizingAreDroppedRatherThanSummed.
//
// A key present in both tiers is one key and a sum counts it twice, which is
// the argument the namespace wrapper already makes about a prefix over a shared
// backend.
func TestCountingAndSizingAreDroppedRatherThanSummed(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store := tiered.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.NewFake(kvtest.FakeOptions{}))
	defer closeStore(t, store)

	caps := store.Descriptor().Capabilities
	for _, c := range []iqkvs.Capability{
		iqkvs.CapLen, iqkvs.CapExactLen, iqkvs.CapBytes, iqkvs.CapExactBytes, iqkvs.CapPrefixLen,
		iqkvs.CapImage,
	} {
		if caps.Has(c) {
			t.Errorf("the tier still advertises %v", c)
		}
	}
	for name, err := range map[string]error{
		"Len":       errOf2(store.Len(ctx)),
		"Bytes":     errOf2(store.Bytes(ctx)),
		"LenPrefix": errOf2(store.LenPrefix(ctx, "p")),
		"SaveImage": store.SaveImage(ctx, nil),
		"LoadImage": store.LoadImage(ctx, nil),
	} {
		var opErr *iqkvs.OpError
		switch {
		case err == nil:
			t.Errorf("%s did not refuse", name)
		case !errors.As(err, &opErr):
			t.Errorf("%s refused with %v, which carries no classification", name, err)
		case opErr.Kind != iqkvs.KindUnsupported || opErr.Retry != iqkvs.RetryNever:
			t.Errorf("%s refused as %v/%v", name, opErr.Kind, opErr.Retry)
		}
	}
}

// TestWriteBackDropsEveryOperationThatDependsOnWhatL2Holds.
//
// A write lives in L1 until it is flushed, so an increment applied to L2 would
// miss the pending writes and a compare-and-swap would compare against a value
// the tier has already superseded. Watching goes with them, and for a reason an
// enumeration's trick does not rescue: a scan can flush before it starts, and a
// subscription cannot, because the writes it is supposed to report are the ones
// made after it began.
func TestWriteBackDropsEveryOperationThatDependsOnWhatL2Holds(t *testing.T) {
	strictCaps := tiered.Wrap(
		kvtest.NewFake(kvtest.FakeOptions{}),
		kvtest.NewFake(kvtest.FakeOptions{}),
	)
	defer closeStore(t, strictCaps)
	back := tiered.Wrap(
		kvtest.NewFake(kvtest.FakeOptions{}),
		kvtest.NewFake(kvtest.FakeOptions{}),
		tiered.WithWriteBack(8),
	)
	defer closeStore(t, back)

	for _, c := range []iqkvs.Capability{
		iqkvs.CapCounter, iqkvs.CapConditional, iqkvs.CapVersion, iqkvs.CapValueCAS,
		iqkvs.CapSwap, iqkvs.CapTxn, iqkvs.CapAtomicBatch,
		iqkvs.CapWatch, iqkvs.CapWatchValues, iqkvs.CapWatchPrev,
	} {
		if !strictCaps.Descriptor().Capabilities.Has(c) {
			t.Fatalf("the default policy does not have %v, so this case cannot show that write-back drops it", c)
		}
		if back.Descriptor().Capabilities.Has(c) {
			t.Errorf("a write-back tier still advertises %v", c)
		}
	}

	// And the notes say so, rather than that those operations run on L2,
	// which is what they said: it is true of the other two policies only.
	notes := strings.Join(back.Descriptor().Notes, "\n")
	if strings.Contains(notes, "runs on L2 with the L1 entry invalidated") {
		t.Errorf("a write-back tier's notes say the operations it drops run on L2:\n%s", notes)
	}
	if !strings.Contains(notes, "every operation whose result depends on what L2 currently holds is dropped") {
		t.Errorf("a write-back tier's notes do not say what it drops:\n%s", notes)
	}
}

// TestOverAnL1ThatCannotRemoveWhatTheyRemoveClearAndDeletePrefixAreDropped is
// DeletePrefix and Clear over an L1 that can neither delete a prefix nor be
// emptied, over one that cannot be emptied, and over one that cannot delete a
// prefix.
//
// DeletePrefix removes the prefix from L1 by L1's own prefix delete or by
// emptying L1, and Clear empties L1. Over an L1 that could do neither, both
// removed the keys from L2, returned success, and left L1 serving them, under
// every write policy and for as long as L1 kept them. The tier now offers
// neither where it cannot do it: DeletePrefix is dropped over an L1 that can
// neither delete a prefix nor be emptied, and Clear over one that cannot be
// emptied.
func TestOverAnL1ThatCannotRemoveWhatTheyRemoveClearAndDeletePrefixAreDropped(t *testing.T) {
	cases := []struct {
		name     string
		withhold iqkvs.Capability
		// Whether the tier offers each of them.
		prefixDelete, clear bool
	}{
		{"NeitherPrefixDeleteNorClear", iqkvs.CapPrefixDelete | iqkvs.CapClear, false, false},
		{"NoClear", iqkvs.CapClear, true, false},
		{"NoPrefixDelete", iqkvs.CapPrefixDelete, true, true},
	}
	policies := []struct {
		name string
		opts []tiered.Option
	}{
		{"WriteThrough", nil},
		{"WriteBack", []tiered.Option{tiered.WithWriteBack(8)}},
	}
	for _, c := range cases {
		for _, p := range policies {
			t.Run(c.name+"/"+p.name, func(t *testing.T) {
				ctx := testutil.CleanupContext(t)
				l1 := keeping
				l1.Withhold = c.withhold
				store := tiered.Wrap(kvtest.NewFake(l1), kvtest.NewFake(keeping), p.opts...)
				defer closeStore(t, store)

				if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
					t.Error(err)
				}
				caps := store.Descriptor().Capabilities
				if got := caps.Has(iqkvs.CapPrefixDelete); got != c.prefixDelete {
					t.Errorf("the tier offers DeletePrefix: %v, want %v", got, c.prefixDelete)
				}
				if got := caps.Has(iqkvs.CapClear); got != c.clear {
					t.Errorf("the tier offers Clear: %v, want %v", got, c.clear)
				}

				// Each key is written, flushed and read, so that L1 has it.
				for _, key := range []string{"p/k", "q"} {
					if err := store.Set(ctx, key, []byte("v")); err != nil {
						t.Fatalf("setting: %v", err)
					}
				}
				if err := store.Flush(ctx); err != nil {
					t.Fatalf("flushing: %v", err)
				}
				wantValue(t, "a key under the prefix before DeletePrefix", store, "p/k", "v")
				wantValue(t, "a key outside it before Clear", store, "q", "v")

				// Refused, or done: a call that returns success has removed
				// the key from both tiers.
				err := store.DeletePrefix(ctx, "p/")
				switch {
				case c.prefixDelete && err != nil:
					t.Errorf("DeletePrefix: %v", err)
				case !c.prefixDelete && !errors.Is(err, iqkvs.ErrUnsupported):
					t.Errorf("DeletePrefix over an L1 that can neither delete a prefix nor be emptied returned %v", err)
				}
				if err == nil {
					wantAbsent(t, "a key under a prefix DeletePrefix removed", store, "p/k")
				}
				err = store.Clear(ctx)
				switch {
				case c.clear && err != nil:
					t.Errorf("Clear: %v", err)
				case !c.clear && !errors.Is(err, iqkvs.ErrUnsupported):
					t.Errorf("Clear over an L1 that cannot be emptied returned %v", err)
				}
				if err == nil {
					wantAbsent(t, "a key Clear removed", store, "q")
				}
			})
		}
	}
}

// TestAFeedOverAnL1ThatCannotBeEmptiedSaysWhatAResetLeaves is a feed's reset
// over an L1 that cannot be emptied.
//
// A reset, a lag, a required resync or a failure of the feed empties L1,
// because the feed cannot say which keys changed. An L1 with no Clear cannot
// be emptied, so its entries stay and go on being served, and the notes say
// so rather than leaving a caller to believe what the package documentation
// says a feed does.
func TestAFeedOverAnL1ThatCannotBeEmptiedSaysWhatAResetLeaves(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	withoutClear := keeping
	withoutClear.Withhold = iqkvs.CapClear
	l2 := kvtest.NewFake(keeping)
	if err := l2.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	events := make(chan iqkvs.Event)
	store := tiered.Wrap(kvtest.NewFake(withoutClear), l2, tiered.WithInvalidationFeed(sentFeed(events)))
	defer closeStore(t, store)

	wantValue(t, "a read that fills L1", store, "k", "old")
	if err := l2.Set(ctx, "k", []byte("new")); err != nil {
		t.Fatalf("changing the key behind the tier: %v", err)
	}
	// The count of invalidations does not move for an L1 that was not
	// emptied, so the reset is sent and then a key event behind it, which is
	// acted on only after the reset has been.
	before := store.Invalidations()
	events <- iqkvs.Event{Type: iqkvs.EventReset}
	events <- iqkvs.Event{Type: iqkvs.EventPut, Key: "other"}
	awaitInvalidation(t, store, before)
	wantValue(t, "a read after a reset over an L1 that cannot be emptied", store, "k", "old")

	notes := strings.Join(store.Descriptor().Notes, "\n")
	const says = "L1 cannot be emptied, so a reset, a lag, a required resync or a failure of the feed"
	if !strings.Contains(notes, says) {
		t.Errorf("the notes do not say what a reset leaves in an L1 that cannot be emptied:\n%s", notes)
	}
}

func TestTheDescriptorAgreesWithTheMethods(t *testing.T) {
	for name, opts := range map[string][]tiered.Option{
		"through": nil,
		"around":  {tiered.WithWritePolicy(tiered.WriteAround)},
		"back":    {tiered.WithWriteBack(8)},
	} {
		t.Run(name, func(t *testing.T) {
			store := tiered.Wrap(
				kvtest.NewFake(kvtest.FakeOptions{}),
				kvtest.NewFake(kvtest.FakeOptions{}),
				opts...,
			)
			defer closeStore(t, store)

			if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
				t.Error(err)
			}
			published := store.Features().Capabilities()
			methods := iqkvs.FeatureSetOf(store).Capabilities()
			if extra := published &^ methods; extra != 0 {
				t.Errorf("the tier publishes %v, which its own type has no method for", extra)
			}
		})
	}
}

// TestTheLimitsAreTheTighterOfTheTwoTiers, because every value this store
// serves has been through L1.
func TestTheLimitsAreTheTighterOfTheTwoTiers(t *testing.T) {
	l1 := kvtest.NewFake(kvtest.FakeOptions{Limits: &iqkvs.Limits{MaxValueBytes: 1024}})
	l2 := kvtest.NewFake(kvtest.FakeOptions{Limits: &iqkvs.Limits{MaxValueBytes: 1 << 20}})
	store := tiered.Wrap(l1, l2)
	defer closeStore(t, store)

	if got := store.Descriptor().Limits.MaxValueBytes; got != 1024 {
		t.Errorf("the tier publishes a value limit of %d, and L1 accepts %d", got, 1024)
	}
}

// TestTheNotesSayWhatEachTierIs, because a caller who reads eventual, volatile
// and may evict has no way to tell a tiered store from a bad one.
func TestTheNotesSayWhatEachTierIs(t *testing.T) {
	store := tiered.Wrap(
		kvtest.NewFake(kvtest.FakeOptions{}),
		kvtest.NewFake(kvtest.FakeOptions{}),
	)
	defer closeStore(t, store)

	notes := strings.Join(store.Descriptor().Notes, "\n")
	for _, want := range []string{"L1 is", "L2 is", "write-through", "one L2 read fills L1"} {
		if !strings.Contains(notes, want) {
			t.Errorf("the notes do not mention %q:\n%s", want, notes)
		}
	}
}

// TestTheNotesNameWhatInvalidatesL1, for each mechanism that can be configured.
//
// L2's own watch is the one that was missed: its feed was built after the
// descriptor, so a tier that watched L2 said in its notes that nothing but an
// explicit call invalidated L1, which is the note for a tier whose staleness
// has no bound.
func TestTheNotesNameWhatInvalidatesL1(t *testing.T) {
	const byAFeed = "L1 is invalidated by a feed"
	cases := []struct {
		name string
		opt  []tiered.Option
		want string
	}{
		{"Nothing", nil, "nothing invalidates L1 but an explicit call"},
		{"Bound", []tiered.Option{tiered.WithL1TTL(time.Minute)}, "L1 entries are bounded at 1m0s"},
		{"Feed", []tiered.Option{tiered.WithInvalidationFeed(func(context.Context) iter.Seq2[iqkvs.Event, error] {
			return func(func(iqkvs.Event, error) bool) {}
		})}, byAFeed},
		{"Watch", []tiered.Option{tiered.WithWatchInvalidation()}, byAFeed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			store := tiered.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.NewFake(kvtest.FakeOptions{}), c.opt...)
			defer closeStore(t, store)

			notes := strings.Join(store.Descriptor().Notes, "\n")
			if !strings.Contains(notes, c.want) {
				t.Errorf("the notes do not say %q:\n%s", c.want, notes)
			}
		})
	}
}

// TestTheNotesSayWhenAReadFillsL1, which depends on whether L2 can report an
// expiry, hold one, both or neither, on whether L1 can hold one, and on the
// bound: a fill writes L1 only under an expiry L2 reports, or plainly from an
// L2 that holds none, and never from an L2 that can give a value an expiry and
// cannot report one, bound or no bound; under the bound every copy needs an
// expiry, so an L1 that cannot hold one is filled by no read, and with no bound
// such an L1 takes only a copy with no expiry. A value with no expiry, and
// where L2 can hold one a value with an hour left, is read through each tier,
// and whether L1 then holds each is held to what the notes say.
//
// The notes said that L2 fills L1 whatever L2 was, and that one L2 read fills
// L1 however many callers missed, over an L2 from which no read fills it, and
// over an L1 that cannot hold an expiry under the bound, which no read fills.
func TestTheNotesSayWhenAReadFillsL1(t *testing.T) {
	const (
		never     = "one L2 read answers however many callers missed"
		always    = "one L2 read fills L1 however many callers missed"
		sometimes = "one L2 read fills L1, where a read fills it, however many callers missed"
	)
	const (
		reportedFills = "which fills L1 with the value for no longer than L2 reports it has left"
		noExpiryFills = "which fills L1 only with a value L2 reports has no expiry, because L1 cannot hold one"
		plainFills    = "falls through to L2, which fills L1\n"
		hiddenFills   = "and no read fills L1, because L2 can give a value an expiry and cannot report one"
		boundFills    = "and no read fills L1, because L1 cannot hold an expiry and every copy would need the bound's"
	)
	holds := func() *kvtest.Fake { return kvtest.NewFake(kvtest.FakeOptions{}) }
	holdsNone := func() *kvtest.Fake { return kvtest.NewFake(kvtest.FakeOptions{Withhold: iqkvs.CapTTL}) }
	// Each L2 comes with the writer that gives a value an expiry, nil where
	// it holds none.
	reported := func() (iqkvs.Store, iqkvs.TTLWriter) { f := holds(); return f, f }
	noneHeld := func() (iqkvs.Store, iqkvs.TTLWriter) { return holdsNone(), nil }
	hidden := func() (iqkvs.Store, iqkvs.TTLWriter) { u := unreportedExpiryL2{f: holds()}; return u, u }
	bound := []tiered.Option{tiered.WithL1TTL(time.Minute)}
	cases := []struct {
		name string
		l1   func() *kvtest.Fake
		l2   func() (iqkvs.Store, iqkvs.TTLWriter)
		opt  []tiered.Option
		// filled and filledExpiring are whether a read leaves in L1 a value
		// with no expiry and one with an hour left.
		filled, filledExpiring bool
		want                   []string
	}{
		{"Reported", holds, reported, nil, true, true, []string{reportedFills, sometimes}},
		{"ReportedUnderABound", holds, reported, bound, true, true, []string{reportedFills, sometimes}},
		{"NoneHeld", holds, noneHeld, nil, true, false, []string{plainFills, always}},
		{"NoneHeldUnderABound", holds, noneHeld, bound, true, false, []string{plainFills, always}},
		{"Hidden", holds, hidden, nil, false, false, []string{hiddenFills, never}},
		{"HiddenUnderABound", holds, hidden, bound, false, false, []string{hiddenFills, never}},
		{"ReportedOverAnL1WithNoExpiry", holdsNone, reported, nil, true, false, []string{noExpiryFills, sometimes}},
		{"ReportedOverAnL1WithNoExpiryUnderABound", holdsNone, reported, bound, false, false, []string{boundFills, never}},
		{"NoneHeldOverAnL1WithNoExpiry", holdsNone, noneHeld, nil, true, false, []string{plainFills, always}},
		{"NoneHeldOverAnL1WithNoExpiryUnderABound", holdsNone, noneHeld, bound, false, false, []string{boundFills, never}},
		{"HiddenOverAnL1WithNoExpiry", holdsNone, hidden, nil, false, false, []string{hiddenFills, never}},
		{"HiddenOverAnL1WithNoExpiryUnderABound", holdsNone, hidden, bound, false, false, []string{boundFills, never}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l1 := c.l1()
			l2, expires := c.l2()
			if err := l2.Set(ctx, "k", []byte("v")); err != nil {
				t.Fatal(err)
			}
			if expires != nil {
				if err := expires.SetTTL(ctx, "e", []byte("v"), time.Hour); err != nil {
					t.Fatal(err)
				}
			}
			store := tiered.Wrap(l1, l2, c.opt...)
			defer closeStore(t, store)

			notes := strings.Join(store.Descriptor().Notes, "\n")
			for _, want := range c.want {
				if !strings.Contains(notes+"\n", want) {
					t.Errorf("the notes do not say %q:\n%s", want, notes)
				}
			}
			wantValue(t, "a read through the tier", store, "k", "v")
			if _, found, err := l1.Get(ctx, "k"); err != nil || found != c.filled {
				t.Errorf("after a read through the tier L1 holds the key: %v (err=%v), and the notes say it does: %v",
					found, err, c.filled)
			}
			if expires == nil {
				return
			}
			wantValue(t, "a read through the tier of a value with an expiry", store, "e", "v")
			if _, found, err := l1.Get(ctx, "e"); err != nil || found != c.filledExpiring {
				t.Errorf("after a read through the tier of a value with an expiry L1 holds the key: %v (err=%v), "+
					"and the notes say it does: %v", found, err, c.filledExpiring)
			}
		})
	}
}

// TestConformance runs the suite over the default policy.
func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return strict(clock)
	}, kvtest.WithClock(clock))
}

// TestConformanceWritingAround runs it over the policy that writes to L2 alone.
func TestConformanceWritingAround(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return strict(clock, tiered.WithWritePolicy(tiered.WriteAround))
	}, kvtest.WithClock(clock))
}

// TestConformanceWritingBack runs it over the experiment, which ships off and
// is enabled here because a policy no suite ever ran is not an experiment, it
// is an untested branch.
func TestConformanceWritingBack(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return strict(clock, tiered.WithWriteBack(8))
	}, kvtest.WithClock(clock))
}

// TestConformanceWithABoundedL1 runs it with the invalidation mechanism that
// needs nothing from the backend.
func TestConformanceWithABoundedL1(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return strict(clock, tiered.WithL1TTL(time.Minute))
	}, kvtest.WithClock(clock))
}
