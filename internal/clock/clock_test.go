package clock_test

import (
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/internal/clock"
)

func TestPreciseFollowsItsClock(t *testing.T) {
	f := clock.NewFake(time.Unix(1000, 0))
	p := clock.Precise{Clock: f}

	if got := p.NowNanos(); got != time.Unix(1000, 0).UnixNano() {
		t.Errorf("NowNanos = %d", got)
	}
	f.Advance(5 * time.Second)
	if got := p.NowNanos(); got != time.Unix(1005, 0).UnixNano() {
		t.Errorf("after advancing, NowNanos = %d", got)
	}
	if p.Resolution() != 0 {
		t.Error("a precise source must report exact resolution")
	}
}

func TestPreciseWithoutAClockUsesTheSystem(t *testing.T) {
	var p clock.Precise
	before := time.Now().UnixNano()
	got := p.NowNanos()
	after := time.Now().UnixNano()
	if got < before || got > after {
		t.Errorf("NowNanos = %d, outside [%d, %d]", got, before, after)
	}
}

// The promise that matters most: a store that never uses a time-to-live starts
// no goroutine. This asserts the clock's half of it.
func TestCoarseStartsNoGoroutineUntilAsked(t *testing.T) {
	f := clock.NewFake(time.Unix(0, 0))
	c := clock.NewCoarse(f, time.Millisecond)
	t.Cleanup(c.Stop)

	if c.Started() {
		t.Fatal("a newly created coarse clock reports itself started")
	}
	before := runtime.NumGoroutine()
	for i := 0; i < 100; i++ {
		_ = c.NowNanos()
	}
	if after := runtime.NumGoroutine(); after != before {
		t.Errorf("reading the clock changed the goroutine count from %d to %d", before, after)
	}
}

func TestCoarseReadsAreImmediatelyUsable(t *testing.T) {
	f := clock.NewFake(time.Unix(500, 0))
	c := clock.NewCoarse(f, time.Millisecond)
	t.Cleanup(c.Stop)

	// Even before the ticker starts, the value must be sane, or a store that
	// reads it once before its first expiring write sees the zero time.
	if got := c.NowNanos(); got != time.Unix(500, 0).UnixNano() {
		t.Errorf("NowNanos before Start = %d", got)
	}
}

func TestCoarseFollowsItsClockWhenTicked(t *testing.T) {
	f := clock.NewFake(time.Unix(0, 0))
	c := clock.NewCoarse(f, time.Millisecond)
	t.Cleanup(c.Stop)

	f.Advance(time.Second)
	if got := c.NowNanos(); got != 0 {
		t.Errorf("the coarse clock moved without a tick: %d", got)
	}
	c.Tick()
	if got := c.NowNanos(); got != time.Second.Nanoseconds() {
		t.Errorf("after a tick, NowNanos = %d", got)
	}
}

// Fresh reads the clock underneath whether or not the word has been refreshed,
// and is never behind the word.
//
// It is what a deadline is measured from, so the first half is the whole point
// of it: the word can lag the clock underneath by any amount, and a deadline
// measured from the word was early by that much. The second half is what keeps
// a clock underneath that goes backwards from making a deadline earlier than
// one measured from the word would have been.
func TestCoarseFreshReadsTheClockUnderneathAndIsNeverBehindTheWord(t *testing.T) {
	f := clock.NewFake(time.Unix(0, 0))
	c := clock.NewCoarse(f, time.Millisecond)
	t.Cleanup(c.Stop)

	f.Advance(time.Hour)
	if got := c.Fresh(); got != time.Hour.Nanoseconds() {
		t.Errorf("an hour after the last tick, Fresh = %d, want the clock underneath at %d",
			got, time.Hour.Nanoseconds())
	}
	if got := c.NowNanos(); got != 0 {
		t.Errorf("Fresh moved the word to %d, and only a tick may", got)
	}

	c.Tick()
	f.Set(time.Unix(0, 0))
	if got := c.Fresh(); got != time.Hour.Nanoseconds() {
		t.Errorf("with the clock underneath stepped back below the word, Fresh = %d, want the word at %d",
			got, time.Hour.Nanoseconds())
	}
}

// CatchUp raises the word to a reading and never lowers it, whoever else is
// raising it at the same moment.
//
// It is what a store calls when it has answered from a fresh reading that an
// entry is gone and the word still shows it, so the word has to end at least
// as late as every such reading, or a read after one of those answers finds the
// entry again. Lowering it would do the same thing to an answer some other
// caller had already given.
func TestCoarseCatchUpOnlyEverRaisesTheWord(t *testing.T) {
	f := clock.NewFake(time.Unix(0, 0))
	c := clock.NewCoarse(f, time.Millisecond)
	t.Cleanup(c.Stop)

	f.Advance(time.Hour)
	c.CatchUp(c.Fresh())
	if got := c.NowNanos(); got != time.Hour.Nanoseconds() {
		t.Errorf("after catching up with a reading an hour on, the word is %d", got)
	}
	c.CatchUp(time.Minute.Nanoseconds())
	if got := c.NowNanos(); got != time.Hour.Nanoseconds() {
		t.Errorf("catching up with a reading behind the word moved it to %d", got)
	}

	var wg sync.WaitGroup
	const callers = 64
	for i := 0; i < callers; i++ {
		i := i // preserve per-iteration capture

		startGroup(&wg, func() { c.CatchUp(time.Hour.Nanoseconds() + int64(i)) })
	}
	wg.Wait()
	if got, want := c.NowNanos(), time.Hour.Nanoseconds()+callers-1; got != want {
		t.Errorf("after %d callers caught up at once, the word is %d, want the latest reading %d", callers, got, want)
	}
}

// The exact sources have nothing to lag, so Fresh is what NowNanos reads.
func TestExactSourcesAreFreshAlready(t *testing.T) {
	f := clock.NewFake(time.Unix(7, 0))
	if got, want := f.Fresh(), f.NowNanos(); got != want {
		t.Errorf("a fake's Fresh = %d and NowNanos = %d", got, want)
	}
	p := clock.Precise{Clock: f}
	if got, want := p.Fresh(), f.NowNanos(); got != want {
		t.Errorf("a precise source's Fresh = %d, want its clock's %d", got, want)
	}
}

// Before virtual-time testing exists, control the clock's data and wait
// for a real refresh tick. The timeout bounds failure; it is not the oracle.
func TestCoarseTicksInTheBackground(t *testing.T) {
	fake := clock.NewFake(time.Unix(100, 0))
	c := clock.NewCoarse(fake, time.Millisecond)
	defer c.Stop()
	c.Start()
	if !c.Started() {
		t.Fatal("Start did not mark the clock started")
	}
	fake.Advance(time.Second)
	wanted := time.Unix(101, 0).UnixNano()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	for c.NowNanos() != wanted {
		select {
		case <-deadline.C:
			t.Fatalf("background refresh did not observe the injected clock: got %d, want %d", c.NowNanos(), wanted)
		case <-poll.C:
		}
	}
}

func TestCoarseStartIsIdempotentAndConcurrencySafe(t *testing.T) {
	c := clock.NewCoarse(clock.System{}, time.Millisecond)
	t.Cleanup(c.Stop)

	before := runtime.NumGoroutine()
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		startGroup(&wg, c.Start)
	}
	wg.Wait()

	// WaitGroup completion can precede the goroutine epilogue on this runtime.
	// Bound that retirement period while retaining the one-ticker assertion.
	deadline := time.Now().Add(time.Second)
	for after := runtime.NumGoroutine(); after > before+2; after = runtime.NumGoroutine() {
		if time.Now().After(deadline) {
			t.Fatalf("goroutine count went from %d to %d; Start is not idempotent", before, after)
		}
		runtime.Gosched()
	}
}

func TestCoarseStopIsIdempotentAndFinal(t *testing.T) {
	c := clock.NewCoarse(clock.System{}, time.Millisecond)
	c.Start()
	c.Stop()
	c.Stop() // must not panic or block

	// A stopped clock stays stopped: restarting it would resurrect a goroutine
	// that a closed store had already accounted for.
	before := runtime.NumGoroutine()
	c.Start()
	c.Start()
	if after := runtime.NumGoroutine(); after > before {
		t.Errorf("Start restarted a stopped clock: goroutines %d -> %d", before, after)
	}
}

// stuckClock waits inside Now once told to, standing for a caller's clock that
// is slow or stuck.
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

// Halt is what a cleanup calls, and a cleanup must not block, so Halt must not
// wait for a goroutine that is inside the caller's clock. Stop after it returns
// at once too, because the clock is already stopped, and the goroutine leaves
// when the clock comes back.
func TestCoarseHaltDoesNotWaitForTheClock(t *testing.T) {
	sc := &stuckClock{inside: make(chan struct{}, 1), release: make(chan struct{})}
	c := clock.NewCoarse(sc, time.Millisecond)
	before := runtime.NumGoroutine()
	c.Start()
	sc.stuck.Store(true)
	select {
	case <-sc.inside:
	case <-time.After(10 * time.Second):
		close(sc.release)
		t.Fatal("the refresh goroutine never read the clock")
	}

	halted := make(chan struct{})
	go func() {
		c.Halt()
		c.Stop()
		close(halted)
	}()
	select {
	case <-halted:
	case <-time.After(5 * time.Second):
		close(sc.release)
		t.Fatal("Halt, or Stop after it, waited for a goroutine that is inside the caller's clock")
	}

	close(sc.release)
	deadline := time.Now().Add(10 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > before {
		t.Errorf("the refresh goroutine of a halted clock was still running after the clock came back: goroutines %d -> %d", before, after)
	}
	c.Start()
	if after := runtime.NumGoroutine(); after > before {
		t.Errorf("Start restarted a halted clock: goroutines %d -> %d", before, after)
	}
}

func TestCoarseStopWithoutStartIsSafe(t *testing.T) {
	clock.NewCoarse(clock.System{}, time.Millisecond).Stop()
}

func TestCoarseResolutionDefaults(t *testing.T) {
	if got := clock.NewCoarse(nil, 0).Resolution(); got != time.Millisecond {
		t.Errorf("a non-positive resolution became %v, want 1ms", got)
	}
	if got := clock.NewCoarse(nil, 5*time.Millisecond).Resolution(); got != 5*time.Millisecond {
		t.Errorf("Resolution = %v", got)
	}
}

func TestFakeIgnoresBackwardsTime(t *testing.T) {
	f := clock.NewFake(time.Unix(100, 0))
	f.Advance(-time.Hour)
	if got := f.Now(); !got.Equal(time.Unix(100, 0)) {
		t.Errorf("Advance moved the clock backwards to %v", got)
	}
	f.Set(time.Unix(50, 0))
	if got := f.Now(); !got.Equal(time.Unix(50, 0)) {
		t.Errorf("Set did not move the clock: %v", got)
	}
}

func TestFakeIsConcurrencySafe(t *testing.T) {
	f := clock.NewFake(time.Unix(0, 0))
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		startGroup(&wg, func() {
			for i := 0; i < 1000; i++ {
				f.Advance(time.Nanosecond)
			}
		})
		startGroup(&wg, func() {
			for i := 0; i < 1000; i++ {
				_ = f.NowNanos()
			}
		})
	}
	wg.Wait()
	if got := f.NowNanos(); got != 8000 {
		t.Errorf("NowNanos = %d, want 8000", got)
	}
}

// TestLayoutCoarseIsolatesItsAtomic pins the padding. The ticker writes to this
// value once per resolution period; if it shares a cache line with a
// neighbouring field, that write invalidates the line on every core reading the
// neighbour, and a free load becomes a coherence miss. A field reordering that
// loses the padding must fail here rather than in a scaling benchmark months
// later.
func TestLayoutCoarseIsolatesItsAtomic(t *testing.T) {
	const cacheLine = 64

	typ := reflect.TypeOf(clock.Coarse{})

	field, ok := typ.FieldByName("now")
	if !ok {
		t.Fatal("Coarse has no field named now; update this test with the layout")
	}
	if field.Offset < cacheLine {
		t.Errorf("now is at offset %d, inside the first cache line; it needs padding before it",
			field.Offset)
	}
	if typ.Size() < field.Offset+cacheLine {
		t.Errorf("Coarse is %d bytes with now at offset %d; there is no full cache line after it",
			typ.Size(), field.Offset)
	}
}

// startGroup adds to the group before launching fn, so a concurrent Wait
// cannot see the group empty.
func startGroup(wg *sync.WaitGroup, fn func()) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		fn()
	}()
}
