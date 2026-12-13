package memory_test

import (
	"context"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// startedHere counts the goroutines this package and its clock started, by the
// function that started them. It is the stack rather than
// [runtime.NumGoroutine], so that a goroutine the testing package or another
// test starts or ends while this one counts is not mistaken for a store's.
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
		if strings.Contains(g, "created by github.com/iqhive/iqkvs/memory.") ||
			strings.Contains(g, "created by github.com/iqhive/iqkvs/memory/internal/") ||
			strings.Contains(g, "created by github.com/iqhive/iqkvs/internal/clock.") {
			count++
		}
	}
	return count
}

// backstopWait is how long a test here gives the collector, a cleanup and the
// goroutines it stops to finish, and how long it waits for an event a store
// should produce.
//
// A minute, where it was ten seconds. A passing test is done in milliseconds
// whatever this says, because every wait ends as soon as what it waits for has
// happened, so the figure is paid only by a failure. The big-endian workflow
// runs these packages emulated on s390x, where the memory package took a
// quarter of an hour, and there ten seconds was not enough for a store nobody
// closed to be collected and its goroutines to stop.
const backstopWait = time.Minute

// collectUntil runs the collector until count reports at most want, or the
// wait runs out, and returns what count last reported.
//
// Several collections rather than one, and a wait between them, because an
// object with a cleanup is freed by one cycle and its cleanup runs on a
// goroutine of its own afterwards, and because a pool a store owns keeps it
// reachable from the runtime's list of pools for a cycle or two after its last
// use.
func collectUntil(count func() int, want int, wait time.Duration) int {
	got := count()
	for deadline := time.Now().Add(wait); got > want && time.Now().Before(deadline); {
		runtime.GC()
		time.Sleep(5 * time.Millisecond)
		got = count()
	}
	return got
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

// TestAStoreNobodyClosesStopsItsGoroutinesWhenCollected holds the backstop for
// a forgotten Close: a store that has started its background goroutines and
// then becomes unreachable is collected, and what it started stops.
//
// Every way a store here starts a goroutine is opened, used as far as starting
// it and dropped: an expiry on a key that is not there, which starts the
// sweeper and the clock just as an expiry on a key that is; each engine and
// each cache; an exact clock, which has no ticker; a strategy that wakes on its
// own schedule and one that never wakes and so starts the clock alone; and the
// managed writer's drain goroutine, with and without expiry. Before the
// backstop every one of them held its store for ever, so none of them ever
// stopped and nothing they held was ever freed.
//
// Some of the stores are closed before they are dropped, because Close takes
// the backstop down and a backstop that ran anyway would close a channel Close
// had already closed, on the runtime's cleanup goroutine, which is a crash.
func TestAStoreNobodyClosesStopsItsGoroutinesWhenCollected(t *testing.T) {
	ctx := t.Context()
	touch := func(s iqkvs.Store) {
		// Touch raises the expiry flag before it looks the key up, so an
		// expiry on a key that is absent starts everything an expiry does.
		if _, err := s.(iqkvs.Toucher).Touch(ctx, "absent", time.Minute); err != nil {
			t.Fatalf("Touch: %v", err)
		}
	}
	setTTL := func(s iqkvs.Store) {
		if err := s.(iqkvs.TTLWriter).SetTTL(ctx, "k", []byte("v"), time.Minute); err != nil {
			t.Fatalf("SetTTL: %v", err)
		}
	}
	queued := memory.WriterConfig{QueueDepth: 4}

	opens := []struct {
		name string
		open func() iqkvs.Store
	}{
		{"read-mostly", func() iqkvs.Store {
			s := memory.NewReadMostly(memory.Config{})
			touch(s)
			return s
		}},
		{"balanced", func() iqkvs.Store {
			s := memory.NewBalanced(memory.Config{})
			setTTL(s)
			return s
		}},
		{"read-mostly cache", func() iqkvs.Store {
			s := memory.NewReadMostlyCache(memory.Config{MaxEntries: 64})
			setTTL(s)
			return s
		}},
		{"balanced cache", func() iqkvs.Store {
			s := memory.NewBalancedCache(memory.Config{MaxEntries: 64})
			touch(s)
			return s
		}},
		{"an exact clock", func() iqkvs.Store {
			s := memory.NewReadMostly(memory.Config{Expiration: memory.ExpirationConfig{ClockResolution: -1}})
			touch(s)
			return s
		}},
		{"a strategy that wakes", func() iqkvs.Store {
			s := memory.NewBalanced(memory.Config{Expiration: memory.ExpirationConfig{Sweeper: "heap"}})
			setTTL(s)
			return s
		}},
		{"a strategy that never wakes", func() iqkvs.Store {
			s := memory.NewBalanced(memory.Config{Expiration: memory.ExpirationConfig{Sweeper: "lazy"}})
			setTTL(s)
			return s
		}},
		{"a managed writer and an expiry", func() iqkvs.Store {
			s := memory.NewBalanced(memory.Config{Writer: queued})
			setTTL(s)
			if err := s.Writer().SetString(ctx, "w", "v"); err != nil {
				t.Fatalf("queued write: %v", err)
			}
			return s
		}},
		{"a managed writer alone", func() iqkvs.Store {
			s := memory.NewReadMostly(memory.Config{Writer: queued})
			if err := s.Writer().SetString(ctx, "w", "v"); err != nil {
				t.Fatalf("queued write: %v", err)
			}
			return s
		}},
	}

	// A store collected before it is counted would make the count below say
	// that fewer were started than were, so every store is held until then.
	const rounds = 10
	settle()
	before := startedHere()
	held := make([]iqkvs.Store, 0, rounds*len(opens))
	for round := range rounds {
		for _, o := range opens {
			s := o.open()
			if round%2 == 1 {
				// Closed first and dropped after: the backstop must already
				// be down when the collector reaches it.
				if err := iqkvs.Close(s); err != nil {
					t.Fatalf("%s: Close: %v", o.name, err)
				}
			}
			held = append(held, s)
		}
	}
	started := startedHere() - before
	// Each open that is not closed starts one goroutine at least, so the half
	// left open started at least this many; fewer means nothing here started
	// what this test is about, and it would pass on a tree without the fix.
	if want := rounds / 2 * len(opens); started < want {
		t.Fatalf("the stores left open started %d goroutines between them, fewer than the %d opened; the test is not exercising what it claims to", started, want)
	}
	// A collection while every backstop above is still registered, which is
	// what TestTheBackstopsPassTheRuntimesCleanupChecker runs this test for:
	// under that checker, a cleanup whose argument reaches its store is fatal
	// here.
	runtime.GC()
	clear(held)
	held = nil

	left := collectUntil(func() int { return startedHere() - before }, 0, backstopWait)
	if left > 0 {
		t.Fatalf("%d of the %d goroutines started by stores nobody closed are still running after they were collected", left, started)
	}
}

// TestAWriterNobodyClosesAppliesEveryWriteItAcceptedBeforeItStops holds the
// writer's half of the backstop to losing nothing.
//
// A dropped writer's drain goroutine stops once the writer is collected, and a
// writer is not collectable while anything it accepted is still waiting: a
// write that is waiting keeps the writer reachable from the goroutine that has
// to apply it. So a writer dropped with its queue full still applies every
// write it acknowledged, and only then stops.
func TestAWriterNobodyClosesAppliesEveryWriteItAcceptedBeforeItStops(t *testing.T) {
	const writes = 16
	target := newGatedTarget(t, true)
	before := startedHere()

	func() {
		w := memory.NewWriter(target, writerConfig(writes, memory.QueueBlock))
		for i := range writes {
			mustWrite(t, w.SetString(t.Context(), "k"+strconv.Itoa(i), "v"))
		}
	}()

	// The writer is unreachable from here but for its own queue. Collect while
	// every write is still waiting behind the gate, then let them through.
	for range 3 {
		runtime.GC()
	}
	target.open()

	deadline := time.Now().Add(backstopWait)
	for len(target.applied()) < writes && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := len(target.applied()); got != writes {
		t.Fatalf("a writer nobody closed applied %d of the %d writes it accepted", got, writes)
	}
	for i := range writes {
		if _, ok := target.value(t, "k"+strconv.Itoa(i)); !ok {
			t.Fatalf("write %d of %d was acknowledged and never reached the store", i, writes)
		}
	}

	if left := collectUntil(func() int { return startedHere() - before }, 0, backstopWait); left > 0 {
		t.Fatalf("a writer nobody closed left %d goroutines running once its queue was empty and it was collected", left)
	}
}

// TestASubscriptionKeepsAStoreNobodyClosedAlive holds the backstop to firing
// only when nothing can observe the store any more.
//
// A subscription is a view of the store, and on a store with expiring entries
// the sweeper is what produces its expiry events. So a subscriber reading a
// store whose handle was dropped must go on hearing about expiries, as it did
// before there was a backstop, and the store may be collected only once the
// subscription has ended.
func TestASubscriptionKeepsAStoreNobodyClosedAlive(t *testing.T) {
	clock := kvtest.NewClock()
	ctx, cancel := context.WithCancel(t.Context())
	before := startedHere()

	expired := make(chan struct{}, 1)
	ended := make(chan struct{})
	func() {
		s := memory.NewBalanced(memory.Config{
			Clock:      clock,
			Expiration: memory.ExpirationConfig{SweepInterval: time.Millisecond},
		})
		if err := s.SetTTL(ctx, "k", []byte("v"), time.Second); err != nil {
			t.Fatalf("SetTTL: %v", err)
		}
		seq := s.Watch(ctx, iqkvs.WatchOptions{})
		go func() {
			defer close(ended)
			for e, err := range seq {
				if err != nil {
					return
				}
				if e.Type == iqkvs.EventExpire {
					select {
					case expired <- struct{}{}:
					default:
					}
				}
			}
		}()
	}()

	// Only the subscription holds the store now.
	for range 3 {
		runtime.GC()
	}
	clock.Advance(time.Minute)
	select {
	case <-expired:
	case <-time.After(backstopWait):
		cancel()
		t.Fatal("a subscriber to a store whose handle was dropped heard no expiry: the store was collected under its subscription")
	}

	cancel()
	<-ended
	if left := collectUntil(func() int { return startedHere() - before }, 0, backstopWait); left > 0 {
		t.Fatalf("%d goroutines of a store nobody closed are still running after its last subscription ended", left)
	}
}

// stuckClock is a clock the test can make wait inside Now, standing for a
// program's own clock that is slow or stuck.
type stuckClock struct {
	stuck   atomic.Bool
	inside  chan struct{}
	release chan struct{}
}

func newStuckClock() *stuckClock {
	return &stuckClock{inside: make(chan struct{}, 1), release: make(chan struct{})}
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

// stacksMention reports whether any goroutine's stack names fn. A cleanup that
// is running is included, because the runtime counts a goroutine running
// cleanups as the program's rather than its own.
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

// TestTheBackstopDoesNotWaitForTheStoresClock holds a store's cleanup to not
// blocking. The clock goroutine reads [memory.Config.Clock], which is the
// program's code and may take as long as it likes, so a cleanup that waited for
// that goroutine to exit waited on the program. Here the clock is stuck inside
// Now when the store is collected: the cleanup must stop the sweeper, leave the
// clock goroutine to go when it comes back, and return.
func TestTheBackstopDoesNotWaitForTheStoresClock(t *testing.T) {
	clock := newStuckClock()
	var once sync.Once
	unstick := func() { once.Do(func() { close(clock.release) }) }
	defer unstick()
	before := startedHere()

	func() {
		// An hour between passes, so that the sweeper leaves only because
		// the cleanup told it to, and its going says the cleanup ran.
		s := memory.NewBalanced(memory.Config{
			Clock:      clock,
			Expiration: memory.ExpirationConfig{SweepInterval: time.Hour},
		})
		if _, err := s.Touch(t.Context(), "absent", time.Minute); err != nil {
			t.Fatalf("Touch: %v", err)
		}

		clock.stuck.Store(true)
		select {
		case <-clock.inside:
		case <-time.After(backstopWait):
			t.Fatal("the store's clock goroutine never called the clock")
		}
		runtime.KeepAlive(s)
	}()

	// The clock goroutine is stuck and will stay so; the sweeper is the one
	// the cleanup can stop, so its going says the cleanup has run.
	if left := collectUntil(func() int { return startedHere() - before }, 1, backstopWait); left > 1 {
		t.Fatalf("%d goroutines of a store nobody closed are running after it was collected; the sweeper at least should have gone", left)
	}
	const cleanup = "iqkvs/memory.background.stop"
	for deadline := time.Now().Add(backstopWait); stacksMention(cleanup); {
		if time.Now().After(deadline) {
			t.Fatal("the cleanup of a store nobody closed is still waiting for the store's clock, which is the program's code and is stuck")
		}
		time.Sleep(5 * time.Millisecond)
	}

	unstick()
	if left := collectUntil(func() int { return startedHere() - before }, 0, backstopWait); left > 0 {
		t.Fatalf("the clock goroutine of a store nobody closed was still running after its clock came back: %d left", left)
	}
}

// TestAPendingWakeDoesNotTieAWriterToItsCleanup holds a writer's backstop to
// the rule every cleanup has to keep: the object must not be reachable from the
// cleanup or its argument, or the object is never collected and the cleanup
// never runs.
//
// The moment that tests it is a wake that is pending, because the wake carries
// the writer. The drain goroutine is held inside the first write by a shut
// gate, so the second write's wake stays in the channel, and a collection is
// run then. The cleanup argument must not retain the writer through that
// channel, or collection cannot make the cleanup eligible. Without the runtime
// checker, this test can establish only that the writer still drains and closes.
func TestAPendingWakeDoesNotTieAWriterToItsCleanup(t *testing.T) {
	target := newGatedTarget(t, true)
	w := memory.NewWriter(target, writerConfig(4, memory.QueueBlock))
	ctx := t.Context()

	mustWrite(t, w.SetString(ctx, "first", "v"))
	for deadline := time.Now().Add(backstopWait); w.Pending() != 0; {
		if time.Now().After(deadline) {
			t.Fatal("the drain goroutine never took the first write")
		}
		time.Sleep(time.Millisecond)
	}
	// The goroutine has the first write and is waiting at the gate with it,
	// so this one's wake cannot be taken until the gate opens.
	mustWrite(t, w.SetString(ctx, "second", "v"))
	runtime.GC()

	target.open()
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := len(target.applied()); got != 2 {
		t.Fatalf("the writer applied %d of its 2 writes", got)
	}
}

// TestTheBackstopsPassTheRuntimesCleanupChecker runs the tests that register
// this package's cleanups again, in a child process with
// GODEBUG=checkfinalizers=1. That makes every collection check every
// registered cleanup, and a cleanup whose function or argument reaches the
// object it is attached to is a fatal error: such an object is never collected,
// so the backstop it carries could never run.
//
// The child repeats them, because what the checker sees is what is reachable at
// the moment of a collection. TestAPendingWakeDoesNotTieAWriterToItsCleanup
// arranges the moment that matters for the writer; the store tests collect
// while their backstops are registered; and
// TestEveryPublicConstructorReachesACoalescingWriter is the ordinary writer
// test in which the checker first found the writer's argument reaching it.
//
// The checker sees the writer and does not see a store. An object over 512
// bytes that holds pointers starts with a header, the pointer a program holds
// is one word past the start of its allocation, and the checker of this Go
// release marks the start and looks for the mark one word on: a store's
// argument that reached it went unreported here, in a child that then failed
// on the store never being collected. That is what covers the stores. Their
// backstop can only run on a store that has been collected, and
// TestAStoreNobodyClosesStopsItsGoroutinesWhenCollected fails unless every
// store it drops is. The writer is well under the size, so the checker is what
// covers it, and the collection tests cover it as well.
func TestTheBackstopsPassTheRuntimesCleanupChecker(t *testing.T) {
	if testing.Short() {
		t.Skip("runs part of this package again in a child process")
	}
	checked := []string{
		"TestAPendingWakeDoesNotTieAWriterToItsCleanup",
		"TestAStoreNobodyClosesStopsItsGoroutinesWhenCollected",
		"TestAWriterNobodyClosesAppliesEveryWriteItAcceptedBeforeItStops",
		"TestASubscriptionKeepsAStoreNobodyClosedAlive",
		"TestTheBackstopDoesNotWaitForTheStoresClock",
		"TestEveryPublicConstructorReachesACoalescingWriter",
		"TestNoGoroutineUntilExpiryIsUsed",
	}
	out := runUnderTheCleanupChecker(t, checked, 3)
	for _, name := range checked {
		if !strings.Contains(out, "--- PASS: "+name+" ") {
			t.Fatalf("the child passed without running %s, so the checker never saw it:\n%s", name, lastLines(out, 30))
		}
	}
}

// runUnderTheCleanupChecker runs the named tests of this binary count times in
// a child process with the runtime's cleanup checker on, fails the test if the
// child fails, and returns what it printed.
//
// The child is stopped a little before this process's own deadline, since a
// child that hangs would otherwise outlive a parent whose timeout panics.
func runUnderTheCleanupChecker(t *testing.T, tests []string, count int) string {
	t.Helper()
	args := []string{
		"-test.run=^(" + strings.Join(tests, "|") + ")$",
		"-test.count=" + strconv.Itoa(count),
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
		t.Fatalf("under GODEBUG=checkfinalizers=1 the child failed: %v\n%s", err, checkerReport(out))
	}
	return out
}

// checkerReport returns the runtime checker's own report from a child's output,
// which names the type reachable from its cleanup and where the cleanup was
// registered, or the end of the output when there is no report.
func checkerReport(out string) string {
	const header = "WARNING: LIKELY CLEANUP/FINALIZER ISSUES"
	start := strings.Index(out, header)
	if start < 0 {
		return lastLines(out, 60)
	}
	report := out[start:]
	for _, after := range []string{"\nruntime stack:", "\ngoroutine "} {
		if end := strings.Index(report, after); end >= 0 {
			report = report[:end]
		}
	}
	return report
}

// lastLines returns the last n lines of s, which is as much of a child's output
// as a failure needs.
func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	return strings.Join(lines[max(0, len(lines)-n):], "\n")
}
