package singleflight_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/internal/singleflight"
)

var errBug = errors.New("a bug in one caller's function")

// TestAPanicReachesEveryWaiter is what lets a server that recovers each
// request's panic go on serving: on the flight's own goroutine nothing could
// recover it, and it ended the program.
func TestAPanicReachesEveryWaiter(t *testing.T) {
	const callers = 8
	var g singleflight.Group[int]
	release := make(chan struct{})
	started := make(chan struct{})
	recovered := make(chan any, callers)

	call := func() {
		defer func() { recovered <- recover() }()
		_, _, _ = g.Do(context.Background(), "k", detached, func(context.Context) (int, error) {
			close(started)
			<-release
			panic(errBug)
		})
	}
	for range callers {
		go call()
	}
	<-started
	// Every caller joins this flight or, after it, would close started twice.
	time.Sleep(50 * time.Millisecond)
	close(release)

	for range callers {
		r := await(t, recovered)
		p, ok := r.(*singleflight.PanicError)
		if !ok {
			t.Fatalf("a waiter recovered %v, want the flight's panic", r)
		}
		if !errors.Is(p, errBug) || !strings.Contains(p.Error(), "panic_test.go") {
			t.Errorf("the panic lost its value or where it came from: %v", p)
		}
	}
	settles(t, &g)
	if v, _, err := g.Do(context.Background(), "k", detached, func(context.Context) (int, error) { return 1, nil }); v != 1 || err != nil {
		t.Errorf("the key is unusable after a panic: %d, %v", v, err)
	}
}

// TestAFunctionThatEndsItsGoroutineReleasesItsWaiters is runtime.Goexit, which
// a test's FailNow calls: the waiters used to wait for ever.
func TestAFunctionThatEndsItsGoroutineReleasesItsWaiters(t *testing.T) {
	var g singleflight.Group[int]
	ended := make(chan any, 1)
	go func() {
		defer func() { ended <- recover() }()
		_, _, _ = g.Do(context.Background(), "k", detached, func(context.Context) (int, error) {
			runtime.Goexit()
			return 0, nil
		})
	}()
	if r := await(t, ended); r != nil {
		t.Errorf("the waiter panicked with %v", r)
	}
	settles(t, &g)
}

const abandonedChild = "IQKVS_SINGLEFLIGHT_ABANDONED"

// TestAPanicNobodyIsWaitingForIsNotSwallowed runs the abandoned flight in a
// process of its own, because what it asserts is that the process ends.
func TestAPanicNobodyIsWaitingForIsNotSwallowed(t *testing.T) {
	if os.Getenv(abandonedChild) != "" {
		var g singleflight.Group[int]
		started, release := make(chan struct{}), make(chan struct{})
		ctx, cancel := context.WithCancel(context.Background())
		go func() { <-started; cancel() }()
		_, _, err := g.Do(ctx, "k", detached, func(context.Context) (int, error) {
			close(started)
			<-release
			panic(errBug)
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("the waiter that gave up got %v", err)
		}
		close(release)
		time.Sleep(10 * time.Second)
		return
	}

	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$")
	child.Env = append(os.Environ(), abandonedChild+"=1")
	out, err := child.CombinedOutput()
	if err == nil || !strings.Contains(string(out), errBug.Error()) {
		t.Errorf("the panic was swallowed: err=%v\n%s", err, out)
	}
}

func await(t *testing.T, c <-chan any) any {
	t.Helper()
	select {
	case v := <-c:
		return v
	case <-time.After(10 * time.Second):
		t.Fatal("a waiter was never released")
		return nil
	}
}

func settles(t *testing.T, g *singleflight.Group[int]) {
	t.Helper()
	done := make(chan any, 1)
	go func() { g.Wait(); done <- nil }()
	await(t, done)
	if n := g.Len(); n != 0 {
		t.Errorf("%d flights are still registered", n)
	}
}
