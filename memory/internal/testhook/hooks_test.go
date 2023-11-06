//go:build iqkvs_testhooks

package testhook_test

import (
	"slices"
	"sync"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/testhook"
)

// TestBarrierOrdersTwoGoroutines protects the only property that makes this
// package worth having: a barrier must actually hold a goroutine at its site
// until the test lets it go. The goroutine here is started first and does no
// work before reaching the site, so without the barrier it would append its
// mark first on any ordinary run. The test asserts the opposite order, and
// asserts in between that the goroutine has not finished, so a barrier that
// released early would fail rather than merely become flaky.
func TestBarrierOrdersTwoGoroutines(t *testing.T) {
	b := testhook.NewBarrier("rm.publish")
	defer b.Close()

	var mu sync.Mutex
	order := make([]string, 0, 2)
	mark := func(name string) {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, name)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		testhook.At("rm.publish")
		mark("parked")
	}()

	b.Wait(1)

	select {
	case <-done:
		t.Fatal("the goroutine ran past the barrier before Release was called")
	default:
	}
	if got := b.Arrived(); got != 1 {
		t.Errorf("Arrived() = %d after Wait(1), want 1", got)
	}

	mark("test")
	b.Release()
	<-done

	mu.Lock()
	defer mu.Unlock()
	if want := []string{"test", "parked"}; !slices.Equal(order, want) {
		t.Errorf("order = %q, want %q: the barrier did not hold the goroutine", order, want)
	}
}

// TestBarrierWaitsForEveryArrival protects the multi-goroutine case, which is
// the one a table test needs: three writers must all be parked at the same
// point before the test can claim to have built the interleaving it wanted.
// Wait(n) returning after the first arrival would leave the other two anywhere.
func TestBarrierWaitsForEveryArrival(t *testing.T) {
	const writers = 3

	b := testhook.NewBarrier("rm.grow")
	defer b.Close()

	var wg sync.WaitGroup
	wg.Add(writers)

	for remaining := writers; remaining > 0; remaining-- {

		go func() {
			defer wg.Done()
			testhook.At("rm.grow")
		}()

	}

	b.Wait(writers)
	if got := b.Arrived(); got != writers {
		t.Errorf("Arrived() = %d after Wait(%d), want %d", got, writers, writers)
	}

	b.Release()
	wg.Wait()
}

// TestUnhookedSiteDoesNotBlock protects the property that lets a table call At
// at every interesting point without a test having to know about them: a site
// with no barrier installed passes straight through. If this blocked, adding a
// hook to a table would hang every test that did not install one.
func TestUnhookedSiteDoesNotBlock(t *testing.T) {
	if !testhook.Enabled {
		t.Fatal("Enabled is false in a build with the iqkvs_testhooks tag")
	}
	testhook.At("striped.rehash")
}

// TestCloseReleasesParkedGoroutines protects the deferred Close a test writes
// before it can fail: a failed assertion must not leave a goroutine parked for
// the rest of the run, where it would be reported as a leak or a timeout in
// some later, innocent test.
func TestCloseReleasesParkedGoroutines(t *testing.T) {
	b := testhook.NewBarrier("rm.publish")

	done := make(chan struct{})
	go func() {
		defer close(done)
		testhook.At("rm.publish")
	}()

	b.Wait(1)
	b.Close()
	<-done

	// The site is withdrawn, so a later arrival must not park on the closed
	// barrier.
	testhook.At("rm.publish")
}

// TestFailAllocFailsExactlyTheRequestedCount protects the count rather than the
// flag. The failure that finds bugs is the one on the recovery path, so a hook
// asked for two failures must give two and then stop, letting the third
// allocation succeed and the code carry on.
func TestFailAllocFailsExactlyTheRequestedCount(t *testing.T) {
	f := testhook.NewFailAlloc("rm.grow", 2)
	defer f.Close()

	got := []bool{
		testhook.AllocFails("rm.grow"),
		testhook.AllocFails("rm.grow"),
		testhook.AllocFails("rm.grow"),
	}
	if want := []bool{true, true, false}; !slices.Equal(got, want) {
		t.Errorf("AllocFails three times = %v, want %v", got, want)
	}
	if n := f.Fired(); n != 2 {
		t.Errorf("Fired() = %d, want 2", n)
	}

	f.Close()
	if testhook.AllocFails("rm.grow") {
		t.Error("AllocFails is still true after Close: the hook outlived the test that installed it")
	}
}

// TestFailAllocNegativeCountNeverStops protects the other mode: a driver whose
// every allocation fails, used to prove that a table reports exhaustion rather
// than corrupting itself part way through.
func TestFailAllocNegativeCountNeverStops(t *testing.T) {
	f := testhook.NewFailAlloc("rm.grow", -1)
	defer f.Close()

	count := 5
	for i := 0; i < count; i++ {

		if !testhook.AllocFails("rm.grow") {
			t.Fatalf("AllocFails = false on call %d, want true for an unlimited hook", i+1)
		}

	}

	if n := f.Fired(); n != 5 {
		t.Errorf("Fired() = %d, want 5", n)
	}
}

// TestUnhookedAllocSiteSucceeds protects the same property for allocations that
// At protects for barriers: an allocation site nobody has hooked never fails.
func TestUnhookedAllocSiteSucceeds(t *testing.T) {
	if testhook.AllocFails("striped.rehash") {
		t.Error("AllocFails is true at a site with no hook installed")
	}
}

// TestDuplicateBarrierPanics protects the diagnosis rather than the behaviour.
// Two barriers on one site would leave each test releasing the other's
// goroutines, which fails somewhere far away and days later; the panic names
// the site instead.
func TestDuplicateBarrierPanics(t *testing.T) {
	b := testhook.NewBarrier("rm.publish")
	defer b.Close()

	defer func() {
		if recover() == nil {
			t.Error("installing a second barrier on one site did not panic")
		}
	}()
	_ = testhook.NewBarrier("rm.publish")
}
