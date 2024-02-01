package singleflight_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/internal/singleflight"
)

// detached is the context a flight runs under in these tests: one that belongs
// to no caller, which is what the package asks of every caller of Do.
func detached() (context.Context, context.CancelFunc) {
	return context.WithCancel(context.Background())
}

// TestConcurrentCallersForOneKeyRunTheFunctionOnce is the property the package
// exists for, and the barrier is what stops the assertion from being vacuous: a
// test that started its goroutines one at a time would pass against a
// no-op implementation.
func TestConcurrentCallersForOneKeyRunTheFunctionOnce(t *testing.T) {
	const callers = 64

	var ran atomic.Int64
	release := make(chan struct{})
	var g singleflight.Group[int]

	var ready, done sync.WaitGroup
	ready.Add(callers)
	done.Add(callers)

	joined := make([]bool, callers)
	values := make([]int, callers)
	errs := make([]error, callers)

	count := callers
	for i := 0; i < count; i++ {
		i := i

		go func() {
			defer done.Done()
			ready.Done()
			<-release
			values[i], joined[i], errs[i] = g.Do(context.Background(), "k", detached,
				func(context.Context) (int, error) {
					ran.Add(1)
					// Long enough that the other callers are certainly waiting
					// rather than arriving after it finished.
					time.Sleep(20 * time.Millisecond)
					return 42, nil
				})
		}()

	}

	ready.Wait()
	close(release)
	done.Wait()

	if got := ran.Load(); got != 1 {
		t.Errorf("%d callers ran the function %d times", callers, got)
	}
	shared := 0

	count2 := callers
	for i := 0; i < count2; i++ {

		if errs[i] != nil {
			t.Errorf("caller %d: %v", i, errs[i])
		}
		if values[i] != 42 {
			t.Errorf("caller %d received %d", i, values[i])
		}
		if joined[i] {
			shared++
		}

	}

	if shared == 0 {
		t.Error("no caller reported joining a flight somebody else began")
	}
	if shared == callers {
		t.Error("every caller reported joining, so nobody began the flight")
	}
}

func TestDistinctKeysRunTheFunctionOncePerKey(t *testing.T) {
	const keys = 8
	const callersPerKey = 8

	var g singleflight.Group[string]
	var mu sync.Mutex
	ran := map[string]int{}

	release := make(chan struct{})
	var ready, done sync.WaitGroup
	ready.Add(keys * callersPerKey)
	done.Add(keys * callersPerKey)

	count3 := keys
	for k := 0; k < count3; k++ {

		key := string(rune('a' + k))

		for remaining := callersPerKey; remaining > 0; remaining-- {

			go func() {
				defer done.Done()
				ready.Done()
				<-release
				if _, _, err := g.Do(context.Background(), key, detached,
					func(context.Context) (string, error) {
						mu.Lock()
						ran[key]++
						mu.Unlock()
						time.Sleep(10 * time.Millisecond)
						return key, nil
					}); err != nil {
					t.Error(err)
				}
			}()

		}

	}

	ready.Wait()
	close(release)
	done.Wait()

	count4 := keys
	for k := 0; k < count4; k++ {

		key := string(rune('a' + k))
		if ran[key] != 1 {
			t.Errorf("key %s ran %d times", key, ran[key])
		}

	}

}

// TestAWaiterLeavesWithoutDisturbingTheFlight is the shape this package chose
// rather than fell into: one caller's cancellation releases that caller and
// nothing else, and the flight finishes for whoever is left.
func TestAWaiterLeavesWithoutDisturbingTheFlight(t *testing.T) {
	var g singleflight.Group[int]
	// A slot retains a nonblocking signal sent before the waiter receives it.
	// Without storage the send could be dropped, leaving the waiter blocked.
	started := make(chan struct{}, 1)
	finish := make(chan struct{})

	call := func(ctx context.Context) (int, bool, error) {
		return g.Do(ctx, "k", detached, func(context.Context) (int, error) {
			select {
			case started <- struct{}{}:
			default:
			}
			<-finish
			return 7, nil
		})
	}

	// The caller that begins the flight, and then gives up on it.
	leaving, cancel := context.WithCancel(context.Background())
	left := make(chan error, 1)
	go func() { _, _, err := call(leaving); left <- err }()
	<-started

	// The caller that stays.
	staying := make(chan int, 1)
	go func() { v, _, _ := call(context.Background()); staying <- v }()
	// Long enough for the second caller to have joined the flight.
	time.Sleep(20 * time.Millisecond)

	cancel()
	select {
	case err := <-left:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("the caller that gave up received %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the caller that gave up was not released")
	}

	close(finish)
	select {
	case got := <-staying:
		if got != 7 {
			t.Errorf("the caller that stayed received %d", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the flight did not finish for the caller that stayed")
	}
	g.Wait()
}

// TestAFlightFinishesWithNobodyWaiting is the other half of the same decision.
// The result of a load nobody is waiting for is still a value the caller after
// them will want, and a flight abandoned halfway is a write that half happened.
func TestAFlightFinishesWithNobodyWaiting(t *testing.T) {
	var g singleflight.Group[int]
	var ran atomic.Bool
	release := make(chan struct{})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _, _ = g.Do(ctx, "k", detached, func(context.Context) (int, error) {
			<-release
			ran.Store(true)
			return 1, nil
		})
	}()

	time.Sleep(10 * time.Millisecond)
	cancel()
	<-done

	close(release)
	g.Wait()
	if !ran.Load() {
		t.Error("the flight stopped when its last waiter left")
	}
}

// TestEveryWaiterSeesTheSameFailure is what a loader's documentation has to be
// able to say: the error a waiter receives came from a flight that was not
// theirs.
func TestEveryWaiterSeesTheSameFailure(t *testing.T) {
	want := errors.New("the backend said no")
	var g singleflight.Group[int]

	release := make(chan struct{})
	var done sync.WaitGroup
	errs := make([]error, 16)
	for i := range errs {
		i := i
		{
			done.Add(1)
			go func() {
				defer done.Done()
				_, _, errs[i] = g.Do(context.Background(), "k", detached, func(context.Context) (int, error) {
					<-release
					return 0, want
				})
			}()
		}
	}
	time.Sleep(20 * time.Millisecond)
	close(release)
	done.Wait()

	for i, err := range errs {
		if !errors.Is(err, want) {
			t.Errorf("waiter %d received %v", i, err)
		}
	}
}

// TestTheFlightsContextIsNotTheCallers is the property the package documentation
// spends most of its words on, asserted rather than described.
func TestTheFlightsContextIsNotTheCallers(t *testing.T) {
	type key struct{}

	var g singleflight.Group[bool]
	caller := context.WithValue(context.Background(), key{}, "the caller's")

	sawCallersValue, _, err := g.Do(caller, "k",
		func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), time.Minute)
		},
		func(fctx context.Context) (bool, error) {
			return fctx.Value(key{}) != nil, nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if sawCallersValue {
		t.Error("the flight ran under the caller's context, so one caller's cancellation would reach every waiter")
	}
}

// TestWaitReturnsWhenTheFlightsHaveFinished is what a Close is built on.
func TestWaitReturnsWhenTheFlightsHaveFinished(t *testing.T) {
	var g singleflight.Group[int]
	var finished atomic.Bool
	release := make(chan struct{})

	go func() {
		_, _, _ = g.Do(context.Background(), "k", detached, func(context.Context) (int, error) {
			<-release
			finished.Store(true)
			return 1, nil
		})
	}()

	// Wait for the flight to be registered before asking about it.

	for remaining2 := 100; remaining2 > 0; remaining2-- {

		if g.Len() == 1 {
			break
		}
		time.Sleep(time.Millisecond)

	}

	close(release)
	g.Wait()

	if !finished.Load() {
		t.Error("Wait returned with a flight still running")
	}
	if n := g.Len(); n != 0 {
		t.Errorf("%d flights are still registered after Wait", n)
	}
}
