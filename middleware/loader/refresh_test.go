package loader_test

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"

	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/loader"
)

// generation is a load function that returns a different value every time, so
// that a test can tell a refreshed value from the one it replaced.
type generation struct {
	n       atomic.Int64
	awaited atomic.Int64
	// loaded says that n has moved, and carries nothing else.
	loaded chan struct{}
}

func newGeneration() *generation {
	return &generation{loaded: make(chan struct{}, 1)}
}

func (g *generation) load(context.Context, string) ([]byte, bool, error) {
	n := g.n.Add(1)
	select {
	case g.loaded <- struct{}{}:
	default:
	}
	return []byte("v" + string(rune('0'+n))), true, nil
}

// await waits for the next load to have finished, so that a test asserting on
// what a refresh produced is not asserting on when it ran.
func (g *generation) await(t *testing.T) {
	t.Helper()
	want := g.awaited.Add(1)
	deadline := time.After(2 * time.Second)
	for g.n.Load() < want {
		select {
		case <-g.loaded:
		case <-deadline:
			t.Fatal("no load happened")
		}
	}
}

// TestAStaleValueIsServedAtOnceAndRefreshedBehindTheCaller is
// stale-while-revalidate, driven by the clock rather than by sleeping.
func TestAStaleValueIsServedAtOnceAndRefreshedBehindTheCaller(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()
	inner := kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
	g := newGeneration()

	store := loader.Wrap(inner, g.load,
		loader.WithFresh(10*time.Second),
		loader.WithStale(5*time.Second),
		loader.WithClock(clock))
	defer closeStore(t, store)

	first, found, err := store.Get(ctx, "k")
	if err != nil || !found || string(first) != "v1" {
		t.Fatalf("value=%q found=%v err=%v", first, found, err)
	}
	g.await(t)

	// Inside the freshness window nothing is reloaded.
	clock.Advance(5 * time.Second)
	if v, _, _ := store.Get(ctx, "k"); string(v) != "v1" {
		t.Errorf("inside the freshness window the read gave %q", v)
	}
	if n := g.n.Load(); n != 1 {
		t.Fatalf("inside the freshness window the value was loaded %d times", n)
	}

	// Past it and inside the stale window, the caller is given the value that
	// is there, at once, and the refresh happens behind them.
	clock.Advance(6 * time.Second)
	stale, found, err := store.Get(ctx, "k")
	if err != nil || !found || string(stale) != "v1" {
		t.Fatalf("a stale read gave value=%q found=%v err=%v", stale, found, err)
	}
	g.await(t)

	// And the refreshed value is what the next read gets.
	//
	// What is waited for is a value that is not the stale one, rather than the
	// second generation by name. The clock has not moved, so the value stays
	// stale until a refresh lands, and every poll below is itself a stale read
	// that is entitled to start another refresh: this loop once asserted "v2"
	// and failed on "v3", which is the loader doing exactly what it says it
	// does. The property under test is that the refresh arrives, and the
	// generation that arrives first is not part of it.
	deadline := time.Now().Add(2 * time.Second)
	for {
		v, _, err := store.Get(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if string(v) != "v1" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the refreshed value never arrived; the read still gives %q", v)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestPastTheStaleWindowTheValueIsGone is the boundary on the other side: the
// expiry written covers both windows, so a value nobody read during the stale
// window is simply not there.
func TestPastTheStaleWindowTheValueIsGone(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()
	inner := kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
	g := newGeneration()

	store := loader.Wrap(inner, g.load,
		loader.WithFresh(10*time.Second), loader.WithStale(5*time.Second), loader.WithClock(clock))
	defer closeStore(t, store)

	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	g.await(t)

	clock.Advance(16 * time.Second)
	if _, found, err := inner.Get(ctx, "k"); err != nil || found {
		t.Errorf("past both windows the store underneath still has the value: found=%v err=%v", found, err)
	}

	v, found, err := store.Get(ctx, "k")
	if err != nil || !found || string(v) != "v2" {
		t.Errorf("past both windows the read gave value=%q found=%v err=%v", v, found, err)
	}
}

// TestAnEarlyRefreshHappensBeforeTheValueIsStale is the same mechanism through
// the store, with a beta large enough that the property is not a coin toss.
func TestAnEarlyRefreshHappensBeforeTheValueIsStale(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()
	inner := kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
	g := newGeneration()

	// The beta is chosen so that the first read after the clock moves refreshes
	// with a probability there is no point writing down, and the arithmetic is
	// here so that the next reader can check it rather than trust it.
	//
	// The lead is the estimated load time times beta times -log(draw), and the
	// draw is uniform, so the chance of no refresh with five seconds remaining
	// is about remaining / (estimate * beta). The load here is a channel send
	// and the estimate starts at a millisecond and moves towards what the load
	// actually costs, so at beta of a million that is about five in a thousand
	// — which is what this test was, and which is a flake that arrives once
	// every few hundred test runs and says "no load happened". At a
	// million million it is about five in a thousand million.
	store := loader.Wrap(inner, g.load,
		loader.WithFresh(10*time.Second),
		loader.WithEarlyRefresh(1e12),
		loader.WithClock(clock))
	defer closeStore(t, store)

	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	g.await(t)

	clock.Advance(5 * time.Second)
	if v, _, _ := store.Get(ctx, "k"); string(v) != "v1" {
		t.Errorf("the read gave %q, and an early refresh should not change what this caller is told", v)
	}
	g.await(t)

	if n := g.n.Load(); n < 2 {
		t.Errorf("the value was loaded %d times, so nothing was refreshed early", n)
	}
}

// TestNothingIsRefreshedWithoutBeingAskedFor is the default: a wrapper with
// neither window does no background work at all.
func TestNothingIsRefreshedWithoutBeingAskedFor(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()
	faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), kvtest.FaultConfig{})
	g := newGeneration()

	store := loader.Wrap(faulty, g.load, loader.WithFresh(time.Minute), loader.WithClock(clock))
	defer closeStore(t, store)

	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	g.await(t)

	before, _ := faulty.Counts()
	for range 5 {
		if _, _, err := store.Get(ctx, "k"); err != nil {
			t.Fatal(err)
		}
	}
	after, _ := faulty.Counts()

	// Five reads, five calls to the store underneath and nothing else: no
	// expiry lookup, because nothing this wrapper does needs one.
	if got := after[iqkvs.OpGet] - before[iqkvs.OpGet]; got != 5 {
		t.Errorf("five reads reached the store %d times", got)
	}
	if got := after[iqkvs.OpExpiration] - before[iqkvs.OpExpiration]; got != 0 {
		t.Errorf("five reads asked the store about expiry %d times", got)
	}
	if n := g.n.Load(); n != 1 {
		t.Errorf("the value was loaded %d times", n)
	}
}

// TestCloseLeavesNoGoroutineBehind is the driver report's third item pointed at a
// wrapper instead of a driver: a store that has been closed is running nothing.
func TestCloseLeavesNoGoroutineBehind(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()

	before := goroutinesSettled()

	inner := kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
	g := newGeneration()
	store := loader.Wrap(inner, g.load,
		loader.WithFresh(10*time.Second), loader.WithStale(5*time.Second), loader.WithClock(clock))

	// A hundred keys loaded, then every one of them made stale and read, so
	// that the store has started every kind of goroutine it starts. The loads
	// return at once, so whether Close waits for a refresh still running is
	// TestCloseWaitsForTheRefreshesInFlight's question, not this one's.
	var wg sync.WaitGroup
	for i := range 100 {
		key := "k" + string(rune('a'+i%26)) + string(rune('a'+i/26))
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, _, err := store.Get(ctx, key); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()

	clock.Advance(11 * time.Second)
	for i := range 100 {
		key := "k" + string(rune('a'+i%26)) + string(rune('a'+i/26))
		if _, _, err := store.Get(ctx, key); err != nil {
			t.Error(err)
		}
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	if after := goroutinesBackTo(before, 2*time.Second); after > before {
		t.Errorf("%d goroutines before the store was built and %d two seconds after it was closed", before, after)
	}
}

// TestCloseWaitsForTheRefreshesInFlight is Close's promise to wait for the loads
// already running: a refresh whose load has not returned holds Close until it
// does. Nothing held it before, because every test's load returned at once, so
// a Close that waited for nothing passed them all. Close has two waits that
// cover such a load, the count of refreshes and the flight group the refresh
// loads through, and this fails when neither holds it.
func TestCloseWaitsForTheRefreshesInFlight(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()
	inner := kvtest.NewFake(kvtest.FakeOptions{Clock: clock})

	var held atomic.Bool
	var returned atomic.Bool
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	load := func(context.Context, string) ([]byte, bool, error) {
		if held.Load() {
			// The refresh's own context is ignored: a load that does not
			// watch it is the case Close has to wait out.
			select {
			case started <- struct{}{}:
			default:
			}
			<-release
			returned.Store(true)
		}
		return []byte("v"), true, nil
	}
	store := loader.Wrap(inner, load,
		loader.WithFresh(10*time.Second), loader.WithStale(5*time.Second), loader.WithClock(clock))

	if _, found, err := store.Get(ctx, "k"); err != nil || !found {
		t.Fatalf("the first read: found=%v err=%v", found, err)
	}
	held.Store(true)
	clock.Advance(11 * time.Second)
	if _, found, err := store.Get(ctx, "k"); err != nil || !found {
		t.Fatalf("the stale read: found=%v err=%v", found, err)
	}
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("the stale read started no refresh")
	}

	closed := make(chan error, 1)
	go func() { closed <- store.Close() }()
	// Close returning here is the defect, however long it is given; a slow
	// machine can only make it pass when it should not, never fail.
	select {
	case err := <-closed:
		close(release)
		t.Fatalf("Close returned (%v) while a refresh's load was still running", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return once the refresh's load had")
	}
	if !returned.Load() {
		t.Error("Close returned before the refresh's load did")
	}
}

// goroutinesBackTo waits up to limit for the goroutine count to fall to want,
// and returns the count it last read.
//
// Refresh workers can report completion just before their goroutines return.
// Waiting for the target count rather than repeated equal samples tolerates
// that short interval while still detecting workers that never exit.
func goroutinesBackTo(want int, limit time.Duration) int {
	deadline := time.Now().Add(limit)
	for {
		n := runtime.NumGoroutine()
		if n <= want || time.Now().After(deadline) {
			return n
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// goroutinesSettled counts the goroutines once the count has stopped moving,
// because a count taken while the runtime is still tidying up is a number about
// the runtime rather than about the store.
func goroutinesSettled() int {
	previous := runtime.NumGoroutine()
	for range 100 {
		time.Sleep(2 * time.Millisecond)
		n := runtime.NumGoroutine()
		if n == previous {
			return n
		}
		previous = n
	}
	return previous
}
