package sharded_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"

	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/sharded"
)

// TestEveryKeyGoesToOneMemberAndStaysThere is the property everything else
// rests on: a single-key operation runs entirely on one member, which is why
// this shape keeps conditional writes, versions, counters and swap.
func TestEveryKeyGoesToOneMemberAndStaysThere(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()
	parts := members(clock, 4)
	store := sharded.New(parts)
	defer closeStore(t, store)

	for i := range 200 {
		key := "key-" + strconv.Itoa(i)
		if err := store.Set(ctx, key, []byte(key)); err != nil {
			t.Fatalf("setting %d: %v", i, err)
		}
	}

	for i := range 200 {
		key := "key-" + strconv.Itoa(i)
		at := store.MemberFor(key)
		for m, member := range parts {
			_, found, err := member.Get(ctx, key)
			if err != nil {
				t.Fatalf("reading %q from member %d: %v", key, m, err)
			}
			if found != (m == at) {
				t.Fatalf("%q is on member %d and the ring places it on %d", key, m, at)
			}
		}
	}
}

// TestTheRingSpreadsKeysOverEveryMember is the reason the ring has replicas.
//
// It is not a statement about evenness, which is a property of the hash and of
// the workload's keys together. It is a statement that no member is left empty,
// which is what a ring built with one point per member would fail at.
func TestTheRingSpreadsKeysOverEveryMember(t *testing.T) {
	clock := kvtest.NewClock()
	parts := members(clock, 8)
	store := sharded.New(parts)
	defer closeStore(t, store)

	counts := make([]int, len(parts))
	const keys = 4000
	for i := range keys {
		counts[store.MemberFor("key-"+strconv.Itoa(i))]++
	}
	for i, n := range counts {
		if n == 0 {
			t.Errorf("member %d was given none of %d keys", i, keys)
		}
		// A share this far from even would mean the ring is not doing its job
		// at all. The bound is loose on purpose: tightening it would turn a
		// property of the hash into a test that fails when the key set changes.
		if share := float64(n) / float64(keys); share < 0.02 || share > 0.40 {
			t.Errorf("member %d holds %.1f%% of the keys", i, share*100)
		}
	}
}

// TestPlacementDoesNotDependOnTheProcess is the one thing a shard router may
// never do. Two stores built the same way must place a key the same way, or a
// restart loses every key that moved.
func TestPlacementDoesNotDependOnTheProcess(t *testing.T) {
	clock := kvtest.NewClock()
	first := sharded.New(members(clock, 5))
	defer closeStore(t, first)
	second := sharded.New(members(clock, 5))
	defer closeStore(t, second)

	for i := range 500 {
		key := "key-" + strconv.Itoa(i)
		if a, b := first.MemberFor(key), second.MemberFor(key); a != b {
			t.Fatalf("%q is placed on member %d by one store and %d by another", key, a, b)
		}
	}
}

// TestChangingTheMemberCountMovesOnlySomeKeys is what consistent hashing is
// for, and the reason this package does not simply take the key's hash modulo
// the member count.
func TestChangingTheMemberCountMovesOnlySomeKeys(t *testing.T) {
	clock := kvtest.NewClock()
	four := sharded.New(members(clock, 4))
	defer closeStore(t, four)
	five := sharded.New(members(clock, 5))
	defer closeStore(t, five)

	const keys = 4000
	moved := 0
	for i := range keys {
		key := "key-" + strconv.Itoa(i)
		if four.MemberFor(key) != five.MemberFor(key) {
			moved++
		}
	}
	// Adding a fifth member to four should move about a fifth of the keys.
	// Modulo placement would move about four fifths, so the bound below
	// separates the two designs rather than pinning a number.
	if share := float64(moved) / float64(keys); share > 0.40 {
		t.Errorf("adding a member moved %.1f%% of the keys, which is what modulo placement does", share*100)
	}
}

// TestACrossShardIndivisibleBatchIsRefusedByName is the refusal the grouping
// code a few lines above it makes tempting.
func TestACrossShardIndivisibleBatchIsRefusedByName(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()
	store := sharded.New(members(clock, 4))
	defer closeStore(t, store)

	const value = "a-value-that-must-not-be-quoted-back"
	a, b := keysOnTwoShards(t, store)

	items := []iqkvs.SetItem{{Key: a, Value: []byte(value)}, {Key: b, Value: []byte(value)}}
	err := store.AtomicSetMany(ctx, items)
	assertCrossShard(t, err, a, b, value)

	err = store.AtomicDeleteMany(ctx, []string{a, b})
	assertCrossShard(t, err, a, b, value)

	// And the call that has no such rule succeeds over the same keys, which is
	// the fix the message points at.
	if err := store.SetMany(ctx, items); err != nil {
		t.Errorf("SetMany over the same keys: %v", err)
	}
	for _, key := range []string{a, b} {
		if _, found, err := store.Get(ctx, key); err != nil || !found {
			t.Errorf("after SetMany, %q: found=%v err=%v", key, found, err)
		}
	}
}

// assertCrossShard holds the refusal to everything the checkpoint asks of it.
func assertCrossShard(t *testing.T, err error, keys ...string) {
	t.Helper()

	if !errors.As(err, new(*sharded.CrossShardError)) {
		t.Fatalf("the refusal is %v, which errors.As cannot find a CrossShardError in", err)
	}
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("the refusal does not reach ErrInvalidArgument: %v", err)
	}
	if iqkvs.IsRetryable(err) {
		t.Error("the refusal is reported as retryable, and retrying it will refuse again")
	}
	for _, secret := range keys {
		kvtest.AssertNoSecret(t, err, secret)
	}
}

// keysOnTwoShards finds two keys the ring places on different members.
func keysOnTwoShards(t *testing.T, store *sharded.Store) (string, string) {
	t.Helper()
	first := "shard-key-0"
	for i := 1; i < 1000; i++ {
		candidate := "shard-key-" + strconv.Itoa(i)
		if store.MemberFor(candidate) != store.MemberFor(first) {
			return first, candidate
		}
	}
	t.Fatal("no two of a thousand keys landed on different members")
	return "", ""
}

// TestAnIndivisibleBatchOnOneShardIsPerformed is the other half of the rule:
// the refusal is about the spread and not about the operation.
func TestAnIndivisibleBatchOnOneShardIsPerformed(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()
	store := sharded.New(members(clock, 4))
	defer closeStore(t, store)

	var onOne []string
	first := "shard-key-0"
	for i := range 1000 {
		candidate := "shard-key-" + strconv.Itoa(i)
		if store.MemberFor(candidate) == store.MemberFor(first) {
			onOne = append(onOne, candidate)
		}
		if len(onOne) == 3 {
			break
		}
	}
	if len(onOne) < 3 {
		t.Fatal("fewer than three of a thousand keys landed on one member")
	}

	items := make([]iqkvs.SetItem, len(onOne))
	for i, key := range onOne {
		items[i] = iqkvs.SetItem{Key: key, Value: []byte(key)}
	}
	if err := store.AtomicSetMany(ctx, items); err != nil {
		t.Fatalf("an indivisible batch on one shard was refused: %v", err)
	}
	for _, key := range onOne {
		if _, found, err := store.Get(ctx, key); err != nil || !found {
			t.Errorf("%q: found=%v err=%v", key, found, err)
		}
	}
	if err := store.AtomicDeleteMany(ctx, onOne); err != nil {
		t.Errorf("an indivisible delete on one shard was refused: %v", err)
	}
}

// TestClosingLeavesBorrowedMembersOpen is the portable API contract item 7 on a composite.
func TestClosingLeavesBorrowedMembersOpen(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()
	parts := members(clock, 3)
	store := sharded.New(parts)

	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	// Twice is safe and reports the same thing.
	if err := store.Close(); err != nil {
		t.Errorf("closing twice: %v", err)
	}

	for i, member := range parts {
		if err := member.Set(ctx, "after-close", []byte("v")); err != nil {
			t.Errorf("member %d was closed with the router: %v", i, err)
		}
	}

	// And the router itself is closed, which is a separate fact from whose
	// members those were: nothing underneath will refuse on its behalf.
	err := store.Set(ctx, "after-close", []byte("v"))
	if !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("a write to the closed router returned %v", err)
	}
	if _, _, err := store.Get(ctx, "after-close"); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("a read from the closed router returned %v", err)
	}
}

// TestClosingWithOperationsInFlightIsSafe is the driver report item 3's second half.
func TestClosingWithOperationsInFlightIsSafe(t *testing.T) {
	ctx := context.Background()
	clock := kvtest.NewClock()
	store := sharded.New(members(clock, 4))

	before := runtime.NumGoroutine()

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
				// Every one of these may be refused as closed, which is the
				// answer being asserted: it must not panic and must not hang.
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

// TestAMergedWatchLeavesNoGoroutineBehind is the same count pointed at the one
// method here that starts goroutines.
func TestAMergedWatchLeavesNoGoroutineBehind(t *testing.T) {
	clock := kvtest.NewClock()
	store := sharded.New(members(clock, 4))
	before := runtime.NumGoroutine()

	ctx, cancel := context.WithCancel(context.Background())
	seen := 0
	go func() {
		time.Sleep(20 * time.Millisecond)
		_ = store.Set(context.Background(), "watched", []byte("v"))
	}()
	for event, err := range store.Watch(ctx, iqkvs.WatchOptions{}) {
		if err != nil {
			t.Fatalf("watching: %v", err)
		}
		if event.Type == iqkvs.EventPut {
			seen++
			break
		}
	}
	cancel()
	if seen == 0 {
		t.Error("the merged feed reported nothing")
	}
	closeStore(t, store)
	assertNoGoroutinesLeft(t, before)
}

// TestAWatchWithANilContextIsTheCallersMistake is a watch asked with a nil
// context, which the portable API contract says is an invalid argument whatever it
// asks, a version to resume from included. The merged feed derived its own
// context from the caller's, and deriving one from a nil context panicked.
func TestAWatchWithANilContextIsTheCallersMistake(t *testing.T) {
	var nilCtx context.Context
	store := sharded.New(members(kvtest.NewClock(), 2))
	defer closeStore(t, store)

	for name, o := range map[string]iqkvs.WatchOptions{
		"a watch":                               {},
		"a watch from a version":                {FromVersion: iqkvs.Version{Token: []byte{1}}},
		"a watch under a prefix":                {Prefix: "p"},
		"a watch under a prefix from a version": {Prefix: "p", FromVersion: iqkvs.Version{Token: []byte{1}}},
	} {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("%s with a nil context panicked: %v", name, r)
				}
			}()
			var got error
			for _, err := range store.Watch(nilCtx, o) {
				got = err
				break
			}
			if !errors.Is(got, iqkvs.ErrInvalidArgument) {
				t.Errorf("%s with a nil context returned %v, want ErrInvalidArgument", name, got)
			}
		}()
	}
}

// TestAWatchWithACancelledContextSaysSo is a watch asked with a context that
// has already been cancelled. The members report the cancellation, and so do
// the router's own walks, ahead of refusing what they do not offer. The router
// refused a version to resume from as unsupported instead, which tells a caller
// who has given up to change the request, and a watch it merges ended with no
// error whenever every member's goroutine chose, at random, to see the context
// end rather than pass on its member's error: in 53 of 200 runs over two
// members. Each case is asked twenty times for that reason.
func TestAWatchWithACancelledContextSaysSo(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	store := sharded.New(members(kvtest.NewClock(), 2))
	defer closeStore(t, store)

	for name, o := range map[string]iqkvs.WatchOptions{
		"a watch":                               {},
		"a watch from a version":                {FromVersion: iqkvs.Version{Token: []byte{1}}},
		"a watch under a prefix":                {Prefix: "p"},
		"a watch under a prefix from a version": {Prefix: "p", FromVersion: iqkvs.Version{Token: []byte{1}}},
	} {
		for range 20 {
			var got error
			for _, err := range store.Watch(cancelled, o) {
				got = err
				break
			}
			if !errors.Is(got, context.Canceled) {
				t.Errorf("%s with a cancelled context returned %v, want context.Canceled", name, got)
				break
			}
		}
	}
}

// TestAClosedRouterSaysSoAheadOfItsWatchContext is the first step of the
// order Watch documents: a closed router reports ErrClosed, as it does for
// every operation it offers, ahead of a nil context and of one that has ended,
// with or without a version to resume from. The two tests above ask an open
// router, so either check moved ahead of the closed one passed them.
func TestAClosedRouterSaysSoAheadOfItsWatchContext(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	var nilCtx context.Context
	store := sharded.New(members(kvtest.NewClock(), 2))
	closeStore(t, store)

	for name, o := range map[string]iqkvs.WatchOptions{
		"a watch":                {},
		"a watch from a version": {FromVersion: iqkvs.Version{Token: []byte{1}}},
	} {
		for ctxName, ctx := range map[string]context.Context{"live": testutil.CleanupContext(t), "cancelled": cancelled, "nil": nilCtx} {
			var got error
			for _, err := range store.Watch(ctx, o) {
				got = err
				break
			}
			if !errors.Is(got, iqkvs.ErrClosed) {
				t.Errorf("%s with a %s context after Close returned %v, want ErrClosed", name, ctxName, got)
			}
		}
	}
}

// TestStatsAreTheWrappersOwn, not a sum of the members'.
func TestStatsAreTheWrappersOwn(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()
	store := sharded.New(members(clock, 3))
	defer closeStore(t, store)

	if err := store.Set(ctx, "a", []byte("1")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if _, _, err := store.Get(ctx, "a"); err != nil {
		t.Fatalf("reading: %v", err)
	}
	if _, _, err := store.Get(ctx, "absent"); err != nil {
		t.Fatalf("reading an absent key: %v", err)
	}

	st := store.Stats()
	if !st.ReadAccounting {
		t.Error("the router reports read accounting off, and it counts at its own seam")
	}
	if st.Gets != 2 || st.Hits != 1 || st.Misses != 1 || st.Sets != 1 {
		t.Errorf("the counters are gets=%d hits=%d misses=%d sets=%d", st.Gets, st.Hits, st.Misses, st.Sets)
	}
	if st.Entries != 0 {
		t.Errorf("Entries is %d, and the field documents zero as unknown rather than none", st.Entries)
	}
}

// TestNilAndRepeatedMembersAreRefusedAtConstruction, because both of them turn
// into a wrong answer rather than a crash: a repeated member is a ring that
// places the same key on one store twice.
func TestNilAndRepeatedMembersAreRefusedAtConstruction(t *testing.T) {
	clock := kvtest.NewClock()
	for name, build := range map[string]func(){
		"none":     func() { sharded.New(nil) },
		"nil":      func() { sharded.New([]iqkvs.Store{kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), nil}) },
		"repeated": func() { m := kvtest.NewFake(kvtest.FakeOptions{Clock: clock}); sharded.New([]iqkvs.Store{m, m}) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("the constructor accepted it")
				}
			}()
			build()
		})
	}
}

// TestReorderingTheCallersSliceDoesNotMoveKeys, because the members are copied.
func TestReorderingTheCallersSliceDoesNotMoveKeys(t *testing.T) {
	clock := kvtest.NewClock()
	parts := members(clock, 4)
	store := sharded.New(parts)
	defer closeStore(t, store)

	before := store.MemberFor("key-1")
	parts[0], parts[3] = parts[3], parts[0]
	if after := store.MemberFor("key-1"); after != before {
		t.Errorf("the key moved from member %d to %d when the caller reordered their own slice", before, after)
	}
}

// TestOpenOwnsWhatItBuilt is the other half of the portable API contract item 7: ownership
// follows from which constructor ran.
func TestOpenOwnsWhatItBuilt(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	built := map[iqkvs.Store]bool{}
	var mu sync.Mutex
	scheme := register(t, "sharded-test-owned", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		m := kvtest.NewFake(kvtest.FakeOptions{})
		mu.Lock()
		built[m] = true
		mu.Unlock()
		return m, nil
	})

	store, err := sharded.Open(ctx, []string{scheme + "://a", scheme + "://b", scheme + "://c"})
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	for _, member := range store.Members() {
		if err := member.Set(ctx, "after-close", []byte("v")); !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("a member this store built is still open: %v", err)
		}
	}
}

// TestOpenClosesWhatItBuiltWhenALaterMemberFails, because a constructor that
// returns an error and leaves backends open has leaked them somewhere the
// caller cannot see.
func TestOpenClosesWhatItBuiltWhenALaterMemberFails(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	var opened []iqkvs.Store
	var mu sync.Mutex
	good := register(t, "sharded-test-good", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		m := kvtest.NewFake(kvtest.FakeOptions{})
		mu.Lock()
		opened = append(opened, m)
		mu.Unlock()
		return m, nil
	})
	bad := register(t, "sharded-test-bad", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		return nil, errors.New("this backend is not there")
	})

	const password = "hunter2-and-then-some"
	_, err := sharded.Open(ctx, []string{good + "://a", bad + "://user:" + password + "@b"})
	if err == nil {
		t.Fatal("opening over a member that is not there succeeded")
	}
	kvtest.AssertNoSecret(t, err, password)

	mu.Lock()
	defer mu.Unlock()
	if len(opened) != 1 {
		t.Fatalf("%d members were built before the failure", len(opened))
	}
	if err := opened[0].Set(ctx, "k", []byte("v")); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("the member built before the failure is still open: %v", err)
	}
}

// memberRefusal is a member's own error type, which a caller of Open reaches
// with errors.As.
type memberRefusal struct{ code int }

func (e *memberRefusal) Error() string { return "the member refused: code " + strconv.Itoa(e.code) }

// TestOpenKeepsAMembersFailureReachable is a member whose opener fails with
// an error of its own type wrapping a sentinel.
//
// Open built its error from the member's message alone, so errors.Is and
// errors.As found nothing through it: a caller could not tell a member that
// was not there from a connection string it had got wrong, which tiered.Open
// and mirror.Open, which wrap, let it do.
func TestOpenKeepsAMembersFailureReachable(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	good := register(t, "sharded-test-reachable-good", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		return kvtest.NewFake(kvtest.FakeOptions{}), nil
	})
	bad := register(t, "sharded-test-reachable-bad", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		return nil, fmt.Errorf("%w: %w", iqkvs.ErrUnavailable, &memberRefusal{code: 7})
	})

	_, err := sharded.Open(ctx, []string{good + "://a", bad + "://b"})
	var refusal *memberRefusal
	switch {
	case err == nil:
		t.Fatal("opening over a member that is not there succeeded")
	case !errors.Is(err, iqkvs.ErrUnavailable):
		t.Errorf("errors.Is does not find the member's sentinel through %v", err)
	case !errors.As(err, &refusal) || refusal.code != 7:
		t.Errorf("errors.As does not find the member's own error through %v", err)
	case !strings.Contains(err.Error(), "opening member 1"):
		t.Errorf("the error does not say which member failed: %v", err)
	}
}

// TestOpenRefusesWhatNewPanicsOnAndClosesWhatItBuilt is Open given members no
// router can be built over: one store returned for two connection strings,
// and a nil store from an opener.
//
// Open built every member and then called what New calls, which panicked on
// both, so the program panicked instead of Open returning an error, and every
// member Open had built stayed open. Open now returns the refusal, classified
// as an open that is never to be retried, and closes what it built.
func TestOpenRefusesWhatNewPanicsOnAndClosesWhatItBuilt(t *testing.T) {
	var mu sync.Mutex
	var built []iqkvs.Store
	var shared iqkvs.Store
	fresh := register(t, "sharded-test-fresh", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		m := kvtest.NewFake(kvtest.FakeOptions{})
		mu.Lock()
		defer mu.Unlock()
		built = append(built, m)
		return m, nil
	})
	same := register(t, "sharded-test-same", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		mu.Lock()
		defer mu.Unlock()
		if shared == nil {
			shared = kvtest.NewFake(kvtest.FakeOptions{})
			built = append(built, shared)
		}
		return shared, nil
	})
	nothing := register(t, "sharded-test-nothing", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		return nil, nil
	})

	cases := []struct {
		name        string
		connections []string
		built       int
	}{
		{"TheSameStoreTwice", []string{fresh + "://a", same + "://b", same + "://c"}, 2},
		{"ANilMember", []string{fresh + "://a", nothing + "://b", fresh + "://c"}, 2},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			mu.Lock()
			built, shared = nil, nil
			mu.Unlock()

			store, err := func() (store *sharded.Store, err error) {
				defer func() {
					if r := recover(); r != nil {
						err = errors.New("Open panicked")
					}
				}()
				return sharded.Open(ctx, c.connections)
			}()
			var opErr *iqkvs.OpError
			switch {
			case err == nil:
				_ = store.Close()
				t.Fatal("Open built a router over members it cannot use")
			case !errors.Is(err, iqkvs.ErrInvalidArgument):
				t.Errorf("Open returned %v, want an invalid argument", err)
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
			for i, m := range built {
				if err := m.Set(ctx, "after-open", []byte("v")); !errors.Is(err, iqkvs.ErrClosed) {
					t.Errorf("member %d, which Open built, is still open: %v", i, err)
				}
			}
		})
	}
}

// TestNewPanicsOnWhatOpenRefuses keeps the constructor that is handed its
// members panicking on members it cannot use, with the message it had.
func TestNewPanicsOnWhatOpenRefuses(t *testing.T) {
	defer func() {
		r := recover()
		msg, _ := r.(string)
		if want := "iqkvs/sharded: member 1 is nil"; msg != want {
			t.Errorf("New panicked with %v, want %q", r, want)
		}
	}()
	sharded.New([]iqkvs.Store{kvtest.NewFake(kvtest.FakeOptions{}), nil})
}
