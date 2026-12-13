package generic_test

import (
	"context"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/generic"
)

// backstopWait is how long a test here waits for the collector, a cleanup and
// the goroutines it stops. A minute, for the reason memory's own backstop
// tests give: a passing test is done in milliseconds whatever it says, and the
// emulated s390x run needed more than ten seconds.
const backstopWait = time.Minute

// startedHere counts the goroutines this package and its clock started, by the
// function that started them, so that a goroutine the testing package starts
// or ends while this counts is not mistaken for a store's.
func startedHere() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	count := 0
	for g := range strings.SplitSeq(string(buf), "\n\n") {
		if strings.Contains(g, "created by github.com/iqhive/iqkvs/memory/generic.") ||
			strings.Contains(g, "created by github.com/iqhive/iqkvs/memory/internal/") ||
			strings.Contains(g, "created by github.com/iqhive/iqkvs/internal/clock.") {
			count++
		}
	}
	return count
}

// settle lets the collector take whatever an earlier test left for it before a
// test counts, so that goroutines stopping on another test's behalf are not
// subtracted from the ones this test started.
func settle() {
	for range 3 {
		runtime.GC()
	}
	time.Sleep(10 * time.Millisecond)
}

// TestAStoreNobodyClosesStopsItsGoroutinesWhenCollected is the parent
// package's test of the same name for this one: a store that has started its
// sweeper and its clock and then becomes unreachable is collected, and what it
// started stops. Some stores are closed before they are dropped, because a
// backstop that ran after Close would close a channel Close had already closed,
// on the runtime's cleanup goroutine, which is a crash.
func TestAStoreNobodyClosesStopsItsGoroutinesWhenCollected(t *testing.T) {
	exact := memory.Config{Expiration: memory.ExpirationConfig{ClockResolution: -1}}
	lazy := memory.Config{Expiration: memory.ExpirationConfig{Sweeper: "lazy"}}
	opens := []struct {
		name string
		open func() generic.Store[string, point]
	}{
		{"read-mostly", func() generic.Store[string, point] {
			return generic.NewReadMostly[string, point](generic.Config[point]{})
		}},
		{"balanced", func() generic.Store[string, point] {
			return generic.NewBalanced[string, point](generic.Config[point]{})
		}},
		{"an exact clock", func() generic.Store[string, point] {
			return generic.NewBalanced[string, point](generic.Config[point]{Memory: exact})
		}},
		{"a strategy that reclaims nothing", func() generic.Store[string, point] {
			return generic.NewReadMostly[string, point](generic.Config[point]{Memory: lazy})
		}},
	}

	const rounds = 10
	settle()
	before := startedHere()
	held := make([]generic.Store[string, point], 0, rounds*len(opens))
	for round := range rounds {
		for _, o := range opens {
			s := o.open()
			if err := s.(interface {
				SetTTL(string, point, time.Duration) error
			}).SetTTL("k", point{X: 1}, time.Minute); err != nil {
				t.Fatalf("%s: SetTTL: %v", o.name, err)
			}
			if round%2 == 1 {
				if err := s.Close(); err != nil {
					t.Fatalf("%s: Close: %v", o.name, err)
				}
			}
			held = append(held, s)
		}
	}
	started := startedHere() - before
	if want := rounds / 2 * len(opens); started < want {
		t.Fatalf("the stores left open started %d goroutines between them, fewer than the %d opened; the test is not exercising what it claims to", started, want)
	}
	// A collection while every backstop above is still registered, which is
	// what TestTheBackstopsPassTheRuntimesCleanupChecker runs this test for.
	runtime.GC()
	clear(held)
	held = nil

	left := startedHere() - before
	for deadline := time.Now().Add(backstopWait); left > 0 && time.Now().Before(deadline); {
		runtime.GC()
		time.Sleep(5 * time.Millisecond)
		left = startedHere() - before
	}
	if left > 0 {
		t.Fatalf("%d of the %d goroutines started by stores nobody closed are still running after they were collected", left, started)
	}
}

// stuckClock is a clock the test can make wait inside Now, standing for a
// program's own clock that is slow or stuck.
type stuckClock struct {
	stuck   atomic.Bool
	inside  chan struct{}
	release chan struct{}
}

func (c *stuckClock) Now() time.Time {
	if c.stuck.Load() {
		select {
		case c.inside <- struct{}{}:
		default:
		}
		<-c.release
	}
	return time.Now()
}

// stacksMention reports whether any goroutine's stack names fn, a running
// cleanup's included.
func stacksMention(fn string) bool {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Contains(string(buf[:n]), fn)
		}
		buf = make([]byte, 2*len(buf))
	}
}

// TestTheBackstopDoesNotWaitForTheStoresClock is the parent package's test of
// the same name for this one: a store collected while its clock goroutine is
// stuck inside the program's clock has its sweeper stopped by a cleanup that
// then returns, rather than waiting on the program's code.
func TestTheBackstopDoesNotWaitForTheStoresClock(t *testing.T) {
	clock := &stuckClock{inside: make(chan struct{}, 1), release: make(chan struct{})}
	var once sync.Once
	unstick := func() { once.Do(func() { close(clock.release) }) }
	defer unstick()
	before := startedHere()

	func() {
		// An hour between passes, so that the sweeper leaves only because
		// the cleanup told it to.
		s := generic.NewBalanced[string, point](generic.Config[point]{Memory: memory.Config{
			Clock:      clock,
			Expiration: memory.ExpirationConfig{SweepInterval: time.Hour},
		}})
		if err := s.SetTTL("k", point{X: 1}, time.Minute); err != nil {
			t.Fatalf("SetTTL: %v", err)
		}

		clock.stuck.Store(true)
		select {
		case <-clock.inside:
		case <-time.After(backstopWait):
			t.Fatal("the store's clock goroutine never called the clock")
		}
		runtime.KeepAlive(s)
	}()

	left := startedHere() - before
	for deadline := time.Now().Add(backstopWait); left > 1 && time.Now().Before(deadline); {
		runtime.GC()
		time.Sleep(5 * time.Millisecond)
		left = startedHere() - before
	}
	if left > 1 {
		t.Fatalf("%d goroutines of a store nobody closed are running after it was collected; the sweeper at least should have gone", left)
	}
	const cleanup = "iqkvs/memory/generic.background.stop"
	for deadline := time.Now().Add(backstopWait); stacksMention(cleanup); {
		if time.Now().After(deadline) {
			t.Fatal("the cleanup of a store nobody closed is still waiting for the store's clock, which is the program's code and is stuck")
		}
		time.Sleep(5 * time.Millisecond)
	}

	unstick()
	for deadline := time.Now().Add(backstopWait); startedHere() > before && time.Now().Before(deadline); {
		time.Sleep(5 * time.Millisecond)
	}
	if left := startedHere() - before; left > 0 {
		t.Fatalf("the clock goroutine of a store nobody closed was still running after its clock came back: %d left", left)
	}
}

// TestTheBackstopsPassTheRuntimesCleanupChecker runs the tests that register
// this package's cleanups again, in a child process with
// GODEBUG=checkfinalizers=1, under which a cleanup whose function or argument
// reaches the store it is attached to is a fatal error at the next collection:
// such a store is never collected, so its backstop could never run. It is the
// parent package's test of the same name for this one, and it has the same
// blind spot: a store here is over the size at which this Go release's checker
// looks for the wrong word, so what holds the rule for a store is that the test
// it reruns fails unless every store it drops is collected.
func TestTheBackstopsPassTheRuntimesCleanupChecker(t *testing.T) {
	if testing.Short() {
		t.Skip("runs part of this package again in a child process")
	}
	checked := []string{
		"TestAStoreNobodyClosesStopsItsGoroutinesWhenCollected",
		"TestTheBackstopDoesNotWaitForTheStoresClock",
		"TestNoGoroutineUntilExpiryIsUsed",
	}
	args := []string{
		"-test.run=^(" + strings.Join(checked, "|") + ")$",
		"-test.count=3",
		"-test.v=true",
		"-test.timeout=0",
	}
	ctx := t.Context()
	if deadline, ok := t.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-min(5*time.Second, time.Until(deadline)/10)))
		defer cancel()
	}
	cmd := exec.CommandContext(ctx, os.Args[0], args...)
	// The last GODEBUG in the environment is the one the child sees, so any
	// setting already there is carried into it.
	env := os.Environ()
	godebug := "GODEBUG=checkfinalizers=1"
	for _, kv := range env {
		if v, ok := strings.CutPrefix(kv, "GODEBUG="); ok && v != "" {
			godebug = "GODEBUG=" + v + ",checkfinalizers=1"
		}
	}
	env = append(env, godebug)
	cmd.Env = env
	raw, err := cmd.CombinedOutput()
	out := string(raw)
	if ctx.Err() != nil {
		t.Fatalf("the child running under the cleanup checker was still running near this process's deadline, so it was stopped: %v\n%s", err, lastLines(out, 30))
	}
	if err != nil {
		report := lastLines(out, 60)
		if i := strings.Index(out, "WARNING: LIKELY CLEANUP/FINALIZER ISSUES"); i >= 0 {
			report = out[i:]
			if j := strings.Index(report, "\nruntime stack:"); j >= 0 {
				report = report[:j]
			}
		}
		t.Fatalf("under GODEBUG=checkfinalizers=1 the child failed: %v\n%s", err, report)
	}
	for _, name := range checked {
		if !strings.Contains(out, "--- PASS: "+name+" ") {
			t.Fatalf("the child passed without running %s, so the checker never saw it:\n%s", name, lastLines(out, 30))
		}
	}
}

// lastLines returns the last n lines of s.
func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	return strings.Join(lines[max(0, len(lines)-n):], "\n")
}
