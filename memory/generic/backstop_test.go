package generic_test

import (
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

// lastLines returns the last n lines of s.
func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	return strings.Join(lines[max(0, len(lines)-n):], "\n")
}
