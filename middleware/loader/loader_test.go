package loader_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/loader"
)

// counted is a load function that records how often it ran, per key, which is
// the thing every single-flight assertion here is made of: the count is kept by
// the function itself rather than inferred from the store underneath.
type counted struct {
	mu     sync.Mutex
	calls  map[string]int
	value  func(key string) ([]byte, bool, error)
	before func(key string) // runs inside the load, while callers wait
}

func newCounted(value func(string) ([]byte, bool, error)) *counted {
	return &counted{calls: map[string]int{}, value: value}
}

func (c *counted) load(_ context.Context, key string) ([]byte, bool, error) {
	c.mu.Lock()
	c.calls[key]++
	before := c.before
	c.mu.Unlock()
	if before != nil {
		before(key)
	}
	return c.value(key)
}

func (c *counted) count(key string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[key]
}

// value is the ordinary load: the key's name, as a value.
func value(key string) ([]byte, bool, error) { return []byte("loaded:" + key), true, nil }

// TestAMissIsLoadedAndKept is the plain case the rest of this file is about.
func TestAMissIsLoadedAndKept(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	load := newCounted(value)
	store := loader.Wrap(inner, load.load)
	defer closeStore(t, store)

	got, found, err := store.Get(ctx, "k")
	if err != nil || !found || string(got) != "loaded:k" {
		t.Fatalf("value=%q found=%v err=%v", got, found, err)
	}

	// The second read is the store's, not the loader's.
	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if n := load.count("k"); n != 1 {
		t.Errorf("the load function ran %d times for two reads", n)
	}

	// And what it loaded is in the store underneath, which is what makes this
	// a cache rather than a function call.
	kept, found, err := inner.Get(ctx, "k")
	if err != nil || !found || string(kept) != "loaded:k" {
		t.Errorf("the store underneath has value=%q found=%v err=%v", kept, found, err)
	}
}

// TestConcurrentMissesOnOneKeyLoadOnce is the property single-flight exists
// for. The barrier is what stops the assertion from being vacuous: goroutines
// started one at a time would pass against a wrapper with no single-flight in
// it at all.
func TestConcurrentMissesOnOneKeyLoadOnce(t *testing.T) {
	const readers = 64

	inner := kvtest.NewFake(kvtest.FakeOptions{})
	load := newCounted(value)
	// Long enough that every reader is certainly waiting on the flight rather
	// than arriving after it finished.
	load.before = func(string) { time.Sleep(20 * time.Millisecond) }

	store := loader.Wrap(inner, load.load)
	defer closeStore(t, store)

	release := make(chan struct{})
	var ready, done sync.WaitGroup
	ready.Add(readers)
	done.Add(readers)
	values := make([][]byte, readers)
	errs := make([]error, readers)

	for i := range readers {
		go func() {
			defer done.Done()
			ready.Done()
			<-release
			values[i], _, errs[i] = store.Get(testutil.CleanupContext(t), "k")
		}()
	}
	ready.Wait()
	close(release)
	done.Wait()

	if n := load.count("k"); n != 1 {
		t.Errorf("%d concurrent readers ran the load function %d times", readers, n)
	}
	for i := range readers {
		if errs[i] != nil {
			t.Errorf("reader %d: %v", i, errs[i])
		}
		if string(values[i]) != "loaded:k" {
			t.Errorf("reader %d received %q", i, values[i])
		}
	}
}

// TestConcurrentMissesOnDistinctKeysLoadOncePerKey is the other half: the
// flight is per key, so keys do not queue behind each other.
func TestConcurrentMissesOnDistinctKeysLoadOncePerKey(t *testing.T) {
	const keys = 8
	const readersPerKey = 8

	inner := kvtest.NewFake(kvtest.FakeOptions{})
	load := newCounted(value)
	load.before = func(string) { time.Sleep(10 * time.Millisecond) }
	store := loader.Wrap(inner, load.load)
	defer closeStore(t, store)

	release := make(chan struct{})
	var ready, done sync.WaitGroup
	ready.Add(keys * readersPerKey)
	done.Add(keys * readersPerKey)

	for k := range keys {
		key := string(rune('a' + k))
		for range readersPerKey {
			go func() {
				defer done.Done()
				ready.Done()
				<-release
				if _, _, err := store.Get(testutil.CleanupContext(t), key); err != nil {
					t.Error(err)
				}
			}()
		}
	}
	ready.Wait()
	close(release)
	done.Wait()

	for k := range keys {
		key := string(rune('a' + k))
		if n := load.count(key); n != 1 {
			t.Errorf("key %s was loaded %d times", key, n)
		}
	}
}

// TestAWaiterThatGivesUpDoesNotStopTheLoad is the shape this package chose:
// one caller's cancellation releases that caller and nothing else.
func TestAWaiterThatGivesUpDoesNotStopTheLoad(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	loading := make(chan struct{})
	finish := make(chan struct{})
	load := newCounted(value)
	load.before = func(string) {
		select {
		case loading <- struct{}{}:
		default:
		}
		<-finish
	}

	store := loader.Wrap(inner, load.load)
	defer closeStore(t, store)

	// The reader that starts the load and then gives up on it.
	leaving, cancel := context.WithCancel(testutil.CleanupContext(t))
	left := make(chan error, 1)
	go func() { _, _, err := store.Get(leaving, "k"); left <- err }()
	<-loading

	// The reader that stays.
	staying := make(chan []byte, 1)
	go func() { v, _, _ := store.Get(testutil.CleanupContext(t), "k"); staying <- v }()
	time.Sleep(20 * time.Millisecond)

	cancel()
	select {
	case err := <-left:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("the reader that gave up received %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the reader that gave up was not released while the load ran")
	}

	close(finish)
	select {
	case got := <-staying:
		if string(got) != "loaded:k" {
			t.Errorf("the reader that stayed received %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the load did not finish for the reader that stayed")
	}
	if n := load.count("k"); n != 1 {
		t.Errorf("the load function ran %d times", n)
	}
}

// TestALoadOutlivesEveryWaiter is what the record says happens when everybody
// gives up, asserted rather than left to whatever the implementation does: the
// load finishes and its value is in the store for the reader who comes next.
func TestALoadOutlivesEveryWaiter(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	loading := make(chan struct{}, 1)
	finish := make(chan struct{})
	load := newCounted(value)
	load.before = func(string) {
		loading <- struct{}{}
		<-finish
	}

	store := loader.Wrap(inner, load.load)
	defer closeStore(t, store)

	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	gone := make(chan error, 1)
	go func() { _, _, err := store.Get(ctx, "k"); gone <- err }()
	<-loading
	cancel()

	if err := <-gone; !errors.Is(err, context.Canceled) {
		t.Fatalf("the only reader received %v", err)
	}

	close(finish)
	// The load had nobody waiting on it and still finished, so the value is
	// there for whoever asks next.
	deadline := time.Now().Add(2 * time.Second)
	for {
		kept, found, err := inner.Get(testutil.CleanupContext(t), "k")
		if err != nil {
			t.Fatal(err)
		}
		if found {
			if string(kept) != "loaded:k" {
				t.Errorf("the abandoned load stored %q", kept)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the load stopped when its last waiter left")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestEveryWaiterSeesTheSameFailure, and the failure is not remembered: the
// next read loads again, which is the default this package's record settles.
func TestEveryWaiterSeesTheSameFailure(t *testing.T) {
	want := errors.New("the backend said no")
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	load := newCounted(func(string) ([]byte, bool, error) { return nil, false, want })
	load.before = func(string) { time.Sleep(20 * time.Millisecond) }

	store := loader.Wrap(inner, load.load)
	defer closeStore(t, store)

	release := make(chan struct{})
	var ready, done sync.WaitGroup
	ready.Add(16)
	done.Add(16)
	errs := make([]error, 16)
	for i := range errs {
		go func() {
			defer done.Done()
			ready.Done()
			<-release
			_, _, errs[i] = store.Get(testutil.CleanupContext(t), "k")
		}()
	}
	ready.Wait()
	close(release)
	done.Wait()

	for i, err := range errs {
		if !errors.Is(err, want) {
			t.Errorf("waiter %d received %v", i, err)
		}
	}
	if n := load.count("k"); n != 1 {
		t.Errorf("16 concurrent readers ran the failing load %d times", n)
	}

	// A failure is not cached, so the reader after the outage loads again.
	if _, _, err := store.Get(testutil.CleanupContext(t), "k"); !errors.Is(err, want) {
		t.Errorf("the read after the failure returned %v", err)
	}
	if n := load.count("k"); n != 2 {
		t.Errorf("the read after a failure ran the load %d times in total", n)
	}
}

// TestAFailureIsRememberedOnlyWhenAskedFor is the opt-in half, with its window
// asserted rather than assumed.
func TestAFailureIsRememberedOnlyWhenAskedFor(t *testing.T) {
	want := errors.New("the backend said no")
	clock := kvtest.NewClock()
	inner := kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
	load := newCounted(func(string) ([]byte, bool, error) { return nil, false, want })

	store := loader.Wrap(inner, load.load,
		loader.WithNegativeCache(time.Minute),
		loader.WithFailureCache(),
		loader.WithClock(clock))
	defer closeStore(t, store)

	if _, _, err := store.Get(testutil.CleanupContext(t), "k"); !errors.Is(err, want) {
		t.Fatalf("the first read returned %v", err)
	}

	// Inside the window the miss is remembered, and a remembered failure is a
	// miss rather than the error: the caller is told there is no value, which
	// is the thing the package documentation warns about.
	_, found, err := store.Get(testutil.CleanupContext(t), "k")
	if err != nil || found {
		t.Errorf("inside the window the read returned found=%v err=%v", found, err)
	}
	if n := load.count("k"); n != 1 {
		t.Errorf("inside the window the load ran %d times", n)
	}

	clock.Advance(time.Minute + time.Second)
	if _, _, err := store.Get(testutil.CleanupContext(t), "k"); !errors.Is(err, want) {
		t.Errorf("past the window the read returned %v", err)
	}
	if n := load.count("k"); n != 2 {
		t.Errorf("past the window the load ran %d times in total", n)
	}
}

// TestACachedMissIsServedWithoutAskingTheStore is the negative cache, counted
// at the store rather than inferred: Faulty reports every call it received.
func TestACachedMissIsServedWithoutAskingTheStore(t *testing.T) {
	clock := kvtest.NewClock()
	faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), kvtest.FaultConfig{})
	load := newCounted(func(string) ([]byte, bool, error) { return nil, false, nil })

	store := loader.Wrap(faulty, load.load,
		loader.WithNegativeCache(time.Minute), loader.WithClock(clock))
	defer closeStore(t, store)

	if _, found, err := store.Get(testutil.CleanupContext(t), "absent"); err != nil || found {
		t.Fatalf("found=%v err=%v", found, err)
	}
	before, _ := faulty.Counts()

	for range 5 {
		if _, found, err := store.Get(testutil.CleanupContext(t), "absent"); err != nil || found {
			t.Fatalf("found=%v err=%v", found, err)
		}
	}
	after, _ := faulty.Counts()

	if got := after[iqkvs.OpGet] - before[iqkvs.OpGet]; got != 0 {
		t.Errorf("five reads of a remembered miss reached the store %d times", got)
	}
	if n := load.count("absent"); n != 1 {
		t.Errorf("five reads of a remembered miss ran the load %d times", n)
	}

	clock.Advance(time.Minute + time.Second)
	if _, found, err := store.Get(testutil.CleanupContext(t), "absent"); err != nil || found {
		t.Fatalf("found=%v err=%v", found, err)
	}
	if n := load.count("absent"); n != 2 {
		t.Errorf("past the window the load ran %d times in total", n)
	}
}

// TestAWriteForgetsARememberedMiss is the correction that keeps the negative
// cache from lying about this caller's own write.
func TestAWriteForgetsARememberedMiss(t *testing.T) {
	clock := kvtest.NewClock()
	inner := kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
	load := newCounted(func(string) ([]byte, bool, error) { return nil, false, nil })
	store := loader.Wrap(inner, load.load,
		loader.WithNegativeCache(time.Hour), loader.WithClock(clock))
	defer closeStore(t, store)

	if _, found, _ := store.Get(testutil.CleanupContext(t), "k"); found {
		t.Fatal("a key that is not there was found")
	}
	if err := store.Set(testutil.CleanupContext(t), "k", []byte("written")); err != nil {
		t.Fatal(err)
	}

	got, found, err := store.Get(testutil.CleanupContext(t), "k")
	if err != nil || !found || string(got) != "written" {
		t.Errorf("after writing the key, the read gave value=%q found=%v err=%v", got, found, err)
	}
}

// closeStore closes a store and fails the test if it will not.
func closeStore(t *testing.T, s *loader.Store) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Errorf("closing: %v", err)
	}
}
