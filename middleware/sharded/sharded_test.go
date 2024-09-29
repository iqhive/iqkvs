package sharded_test

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/sharded"
	"iter"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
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

// closeStore closes a store and reports what it refused.
func closeStore(t *testing.T, s *sharded.Store) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Errorf("closing the router: %v", err)
	}
}

// TestTheDescriptorIsTheIntersectionWithWhatTheFanOutInvalidatesRemoved
// computes the answer from the members rather than writing it down beside the
// implementation, which is the only version of this test that can fail for a
// reason worth knowing.
func TestTheDescriptorIsTheIntersectionWithWhatTheFanOutInvalidatesRemoved(t *testing.T) {
	clock := kvtest.NewClock()
	parts := members(clock, 3)
	store := sharded.New(parts)
	defer closeStore(t, store)

	descs := make([]iqkvs.Descriptor, len(parts))
	for i, m := range parts {
		descs[i] = iqkvs.Inspect(m)
	}
	floor := iqkvs.IntersectDescriptors(descs...)
	got := store.Descriptor()

	if want := floor.Capabilities &^ sharded.Dropped; got.Capabilities != want {
		t.Errorf("the capabilities are\n\t%v\nand the intersection less what is dropped is\n\t%v",
			got.Capabilities, want)
	}

	// The six the checkpoint pins by name, so that a later change that takes
	// one of them out of Dropped fails here rather than in a caller's program.
	// CapSnapshot is in Dropped for the same reason as CapConsistentScan and
	// is not pinned here, because no member in this tree claims it and a
	// pinned capability nobody has is a test that asserts nothing.
	for _, c := range []iqkvs.Capability{
		iqkvs.CapTxn, iqkvs.CapImage, iqkvs.CapExactLen, iqkvs.CapExactBytes,
		iqkvs.CapConsistentScan, iqkvs.CapOrderedScan,
	} {
		if !floor.Capabilities.Has(c) {
			t.Fatalf("the members do not have %v, so this case cannot show that it is dropped", c)
		}
		if got.Capabilities.Has(c) {
			t.Errorf("the router still advertises %v", c)
		}
	}

	// An indivisible batch is committed by one member, so it holds within a
	// shard and nowhere wider.
	if floor.Atomicity != iqkvs.MultiKey {
		t.Fatalf("the members promise %v, so this case cannot show the narrowing", floor.Atomicity)
	}
	if got.Atomicity != iqkvs.MultiKeyScoped {
		t.Errorf("the router promises atomicity %v", got.Atomicity)
	}

	// N enumerations merged are in no order even where each of them is in one.
	if floor.Ordering != iqkvs.Bytewise {
		t.Fatalf("the members enumerate %v, so this case cannot show the loss of order", floor.Ordering)
	}
	if got.Ordering != iqkvs.Unordered {
		t.Errorf("the router claims ordering %v", got.Ordering)
	}
	if got.Scan.Ordered || got.Scan.Snapshot || got.Scan.Resumable {
		t.Errorf("the router's scan descriptor is %+v", got.Scan)
	}

	// What survives a fan-out survives weakened, because each of these is
	// several answers from several moments.
	for _, c := range []iqkvs.Capability{iqkvs.CapLen, iqkvs.CapBytes, iqkvs.CapScan, iqkvs.CapClear} {
		if !got.Capabilities.Has(c) {
			t.Fatalf("the router dropped %v, which this case is about keeping", c)
		}
		if level := got.SupportFor(c); level != iqkvs.EmulatedWeak {
			t.Errorf("%v is published at %v, and a fan-out is not that strong", c, level)
		}
	}

	// What the shape does not touch keeps whatever the intersection said, and
	// this is the half of the rule a test that only checked the drops would
	// miss.
	if got.Consistency != floor.Consistency {
		t.Errorf("the router publishes consistency %v and the members intersect to %v",
			got.Consistency, floor.Consistency)
	}
	if got.Durability != floor.Durability {
		t.Errorf("the router publishes durability %v and the members intersect to %v",
			got.Durability, floor.Durability)
	}
	if got.Retention != floor.Retention {
		t.Errorf("the router publishes retention %v and the members intersect to %v",
			got.Retention, floor.Retention)
	}
	if got.TTL != floor.TTL {
		t.Errorf("the router publishes TTL %+v and the members intersect to %+v", got.TTL, floor.TTL)
	}
	if !reflect.DeepEqual(got.Limits, floor.Limits) {
		t.Errorf("the router publishes limits %+v and the members intersect to %+v", got.Limits, floor.Limits)
	}

	notes := strings.Join(got.Notes, "\n")
	for _, want := range []string{"FNV-1a/64", "one member", "indivisible", "fixed at construction"} {
		if !strings.Contains(notes, want) {
			t.Errorf("the notes do not mention %q:\n%s", want, notes)
		}
	}
}

// [iqkvs.CheckDescriptorConsistency] asks a store for the set it publishes, so
// a composite that assembled its published set by hand would satisfy it while
// still being wrong. This asserts the published set against the concrete type's
// own methods, which is where the exposed set has to come from.
func TestTheDescriptorAgreesWithTheMethods(t *testing.T) {
	clock := kvtest.NewClock()
	for _, n := range []int{1, 2, 5} {
		store := sharded.New(members(clock, n))
		if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
			t.Errorf("over %d members: %v", n, err)
		}

		published := store.Features().Capabilities()
		methods := iqkvs.FeatureSetOf(store).Capabilities()
		if extra := published &^ methods; extra != 0 {
			t.Errorf("over %d members the router publishes %v, which its own type has no method for",
				n, extra)
		}
		closeStore(t, store)
	}
}

// TestTheExposedSetIsNarrowerThanTheMembers is the second half of the trap.
//
// A composite whose exposed set were its members' would forward a method it
// does not have through its own set and call itself, which is harder to see
// here than in namespace because the first call reaches the right member and
// the second reaches this store again.
func TestTheExposedSetIsNarrowerThanTheMembers(t *testing.T) {
	clock := kvtest.NewClock()
	parts := members(clock, 3)
	store := sharded.New(parts)
	defer closeStore(t, store)

	memberCaps := iqkvs.FeaturesOf(parts[0]).Capabilities()
	published := store.Features().Capabilities()
	if published == memberCaps {
		t.Fatal("the router exposes exactly what a member does, so nothing was dropped")
	}
	if extra := published &^ memberCaps; extra != 0 {
		t.Errorf("the router exposes %v, which no member does", extra)
	}
	if _, ok := store.Features().Transactor(); ok {
		t.Error("the router exposes a transactor, and a router cannot know a transaction's key set")
	}
	if _, ok := store.Features().Imager(); ok {
		t.Error("the router exposes an imager")
	}
}

// TestTheRefusedMethodsAreStillThereAndStillRefuse holds the other half of the
// method-set rule: a Go method set is fixed, so a dropped capability is a
// method that refuses rather than a method that is absent.
func TestTheRefusedMethodsAreStillThereAndStillRefuse(t *testing.T) {
	clock := kvtest.NewClock()
	store := sharded.New(members(clock, 3))
	defer closeStore(t, store)
	ctx := testutil.CleanupContext(t)

	for name, err := range map[string]error{
		"Txn":       store.Txn(ctx, func(iqkvs.Tx) error { return nil }),
		"SaveImage": store.SaveImage(ctx, nil),
		"LoadImage": store.LoadImage(ctx, nil),
	} {
		var opErr *iqkvs.OpError
		switch {
		case err == nil:
			t.Errorf("%s did not refuse", name)
		case !errorsAs(err, &opErr):
			t.Errorf("%s refused with %v, which carries no classification", name, err)
		case opErr.Kind != iqkvs.KindUnsupported || opErr.Retry != iqkvs.RetryNever:
			t.Errorf("%s refused as %v/%v", name, opErr.Kind, opErr.Retry)
		}
	}
}

type resumable struct{ *kvtest.Fake }

func (r resumable) Descriptor() iqkvs.Descriptor {
	d := r.Fake.Descriptor().Clone()
	d.Scan.Resumable = true
	return d
}

// Features is this type's own method set, so that a caller reaching the
// enumeration through the feature set reaches the methods below rather than
// the fake's.
func (r resumable) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(r) }

// resume turns a cursor into the lower bound just past it.
func resume(o iqkvs.ScanOptions) iqkvs.ScanOptions {
	if o.Cursor != "" {
		o.Start, o.Cursor = o.Cursor+"\x00", ""
	}
	return o
}

func (r resumable) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return r.Fake.Scan(ctx, resume(o))
}

func (r resumable) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return r.Fake.Keys(ctx, resume(o))
}

func (r resumable) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	return r.Fake.NewIterator(ctx, resume(o))
}

// TestACursorReachesNoMember is the router refusing what its descriptor says
// it does not offer, a resumable enumeration, over members that each offer
// one. A cursor used to be passed to every member in turn, and each of these
// resumed from it in its own keys, so the answer was a concatenation of the
// members' readings of one token; it is refused now, through each of the three
// ways into an enumeration, before any member sees it. A range and a reverse
// walk are refused the same way, and a prefix scan is still answered.
func TestACursorReachesNoMember(t *testing.T) {
	clock := kvtest.NewClock()
	parts := make([]*kvtest.Faulty, 3)
	stores := make([]iqkvs.Store, len(parts))
	for i := range parts {
		parts[i] = kvtest.NewFaulty(resumable{kvtest.NewFake(kvtest.FakeOptions{Clock: clock})}, kvtest.FaultConfig{})
		stores[i] = parts[i]
	}
	store := sharded.New(stores)
	defer closeStore(t, store)
	ctx := testutil.CleanupContext(t)

	if !iqkvs.Inspect(stores[0]).Scan.Resumable {
		t.Fatal("the members do not publish a resumable enumeration, so this case cannot show the refusal")
	}
	if store.Descriptor().Scan.Resumable {
		t.Fatal("the router publishes a resumable enumeration")
	}
	for _, k := range []string{"a", "b", "c", "d", "e", "f"} {
		if err := store.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}

	reached := func() int {
		n := 0
		for _, p := range parts {
			calls, _ := p.Counts()
			n += calls[iqkvs.OpScan]
		}
		return n
	}
	before := reached()
	for name, o := range map[string]iqkvs.ScanOptions{
		"a cursor":       {Cursor: "b", Limit: 10},
		"a range":        {Start: "b", End: "d", Limit: 10},
		"a reverse walk": {Direction: iqkvs.Reverse, Limit: 10},
	} {
		for via, err := range enumerations(t, store, o) {
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("%s through %s returned %v, want it refused as unsupported", name, via, err)
			}
		}
	}
	if n := reached() - before; n != 0 {
		t.Errorf("%d refused enumerations reached a member", n)
	}

	for via, err := range enumerations(t, store, iqkvs.ScanOptions{Prefix: "a", Limit: 10}) {
		if err != nil {
			t.Errorf("a prefix scan through %s returned %v", via, err)
		}
	}
}

// enumerations runs o through each of the three ways into an enumeration and
// returns the first error each of them gave, or nil.
func enumerations(t *testing.T, store *sharded.Store, o iqkvs.ScanOptions) map[string]error {
	t.Helper()
	ctx := testutil.CleanupContext(t)
	out := map[string]error{}

	var err error
	for _, e := range store.Scan(ctx, o) {
		if e != nil {
			err = e
			break
		}
	}
	out["Scan"] = err

	err = nil
	for _, e := range store.Keys(ctx, o) {
		if e != nil {
			err = e
			break
		}
	}
	out["Keys"] = err

	it, err := store.NewIterator(ctx, o)
	if err == nil {
		for it.Next(ctx) {
		}
		err = errors.Join(it.Err(), it.Close())
	}
	out["NewIterator"] = err
	return out
}

// TestARouterSaysItsContextIsNilOrDoneBeforeItRefusesAWalk is the router's
// refusal answering in the members' place. A walk the router refuses reaches
// no member, and the memory engines at their default, asked for one, report a
// nil context and then a cancelled one before they judge it. A router that
// judged the walk first would answer a caller who passed no context, or who
// had given up, with unsupported, which tells them to change the request, and
// the portable API contract says a nil context is an invalid argument. So the router
// reports the two ahead of its refusal, in the engines' order, through Scan,
// Keys and NewIterator itself. A closed router says so first, whatever the
// context, as it does for every operation it offers.
func TestARouterSaysItsContextIsNilOrDoneBeforeItRefusesAWalk(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	var nilCtx context.Context

	clock := kvtest.NewClock()
	store := sharded.New([]iqkvs.Store{
		kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
		kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
	})
	refused := map[string]struct {
		o    iqkvs.ScanOptions
		want error // what a live context gets from an open router
	}{
		"a range":           {iqkvs.ScanOptions{Start: "b", End: "d", Limit: 10}, iqkvs.ErrUnsupported},
		"a reverse walk":    {iqkvs.ScanOptions{Direction: iqkvs.Reverse, Limit: 10}, iqkvs.ErrUnsupported},
		"a consistent scan": {iqkvs.ScanOptions{Consistent: true, Limit: 10}, iqkvs.ErrUnsupported},
		"a cursor":          {iqkvs.ScanOptions{Cursor: "b", Limit: 10}, iqkvs.ErrUnsupported},
		"no limit":          {iqkvs.ScanOptions{}, iqkvs.ErrInvalidArgument},
		// Malformed as well as unoffered: the options are refused as invalid
		// ahead of the walk.
		"a reverse walk with no limit": {iqkvs.ScanOptions{Direction: iqkvs.Reverse}, iqkvs.ErrInvalidArgument},
	}
	for name, w := range refused {
		// Refused with a live context, or the cases after it would prove
		// nothing about a refusal.
		wantEach(t, "on an open router with a live context", name, refusalOf(testutil.CleanupContext(t), store, w.o), w.want)
		wantEach(t, "on an open router with a cancelled context", name, refusalOf(cancelled, store, w.o), context.Canceled)
		wantEach(t, "on an open router with a nil context", name, refusalOf(nilCtx, store, w.o), iqkvs.ErrInvalidArgument)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	for name, w := range refused {
		wantEach(t, "after Close with a live context", name, refusalOf(testutil.CleanupContext(t), store, w.o), iqkvs.ErrClosed)
		wantEach(t, "after Close with a cancelled context", name, refusalOf(cancelled, store, w.o), iqkvs.ErrClosed)
		wantEach(t, "after Close with a nil context", name, refusalOf(nilCtx, store, w.o), iqkvs.ErrClosed)
	}
}

// wantEach requires every error in got to wrap want, and none of them to
// wrap [iqkvs.ErrUnsupported] unless want is that.
func wantEach(t *testing.T, where, name string, got map[string]error, want error) {
	t.Helper()
	for via, err := range got {
		if !errors.Is(err, want) || (!errors.Is(want, iqkvs.ErrUnsupported) && errors.Is(err, iqkvs.ErrUnsupported)) {
			t.Errorf("%s, %s through %s returned %v, want %v", where, name, via, err, want)
		}
	}
}

// refusalOf asks store for o under ctx, which may be nil or done, through
// Scan, Keys and NewIterator, and returns the error each gave: the first a
// sequence yielded, and the one NewIterator itself returned, nil where it
// created an iterator, which is closed unread.
func refusalOf(ctx context.Context, store *sharded.Store, o iqkvs.ScanOptions) map[string]error {
	out := map[string]error{"Scan": nil, "Keys": nil, "NewIterator": nil}
	for _, err := range store.Scan(ctx, o) {
		if err != nil {
			out["Scan"] = err
			break
		}
	}
	for _, err := range store.Keys(ctx, o) {
		if err != nil {
			out["Keys"] = err
			break
		}
	}
	it, err := store.NewIterator(ctx, o)
	if err == nil {
		_ = it.Close()
	}
	out["NewIterator"] = err
	return out
}
