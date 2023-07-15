// Package clock supplies time sources for storage operations.
//
// Expiry has to be enforced exactly, but a lookup that takes a few nanoseconds
// cannot afford to read the wall clock. Three ideas from criterion 2
// resolve the tension, and they compose:
//
//   - An entry with no expiry never consults a clock at all. That is the
//     caller's branch, not this package's, but it is why the rest is
//     affordable: on a store with no time-to-live in use, the cost is zero.
//   - A coarse clock keeps the current time in one atomic, refreshed by a
//     ticker, so a read is a relaxed load instead of a system call. The
//     resolution is the tick, but the word can lag by more than a tick, so it
//     is what a deadline is compared against and never what one is measured
//     from: a write measures its deadline from [Source.Fresh], a reading of
//     the clock underneath, and a lagging comparison can then only keep an
//     entry alive too long, never remove it earlier than asked. An answer
//     about a deadline, how long an entry has left or whether one past its
//     deadline may be given a new one, is taken against a fresh reading too,
//     for the same reason.
//   - The ticker starts on first use. A store that never sets a time-to-live
//     starts no goroutine, which is what lets the engines promise that they run
//     nothing in the background unless asked to.
//
// A precise implementation is available for callers that want exactness at the
// cost of a clock read per operation, and a controllable implementation makes
// expiry tests deterministic instead of slow.
package clock

import (
	"sync"
	"sync/atomic"
	"time"
)

// Clock supplies wall-clock time. It is the injectable interface: a caller that
// wants to control time in a test supplies one of these.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
}

// Source supplies time on the hot path, as nanoseconds since the Unix epoch.
//
// It is deliberately not Clock: constructing a time.Time costs more than the
// comparison it feeds, and every hot-path use compares against a stored
// deadline that is already an integer.
type Source interface {
	// NowNanos returns the current time as nanoseconds since the Unix epoch.
	// The value may lag real time by up to the source's resolution, and by
	// more when the source is refreshed in the background and the refresh is
	// late; see [Coarse.NowNanos]. It is never later than the clock underneath
	// reads, unless that clock has gone backwards. It is what a deadline is
	// compared against.
	NowNanos() int64

	// Fresh returns the current time as nanoseconds since the Unix epoch, read
	// from the clock underneath at the call, and never earlier than NowNanos
	// reads at the same moment. It is what a deadline is measured from.
	//
	// The two differ because a deadline measured from a lagging reading is
	// early by the lag, and nothing bounds the lag; see [Coarse.NowNanos]. A
	// deadline measured from Fresh is reached by NowNanos only once the clock
	// underneath has passed it, since NowNanos is never later than that clock,
	// so the lag can keep an entry alive too long and cannot remove one early.
	Fresh() int64

	// Resolution reports how stale NowNanos may be while a source refreshed in
	// the background is refreshed on time. Zero means exact.
	Resolution() time.Duration
}

// System is the real clock.
type System struct{}

// Now returns the current time.
func (System) Now() time.Time { return time.Now() }

// Precise reads the underlying clock on every call.
//
// Use it when expiry must be exact to the nanosecond and the cost of a clock
// read per operation is acceptable. It starts no goroutine.
type Precise struct {
	// Clock supplies the time. A nil Clock means the system clock.
	Clock Clock
}

// NowNanos returns the current time.
func (p Precise) NowNanos() int64 {
	if p.Clock == nil {
		return time.Now().UnixNano()
	}
	return p.Clock.Now().UnixNano()
}

// Fresh returns the current time, which for this source is NowNanos.
func (p Precise) Fresh() int64 { return p.NowNanos() }

// Resolution reports that this source is exact.
func (Precise) Resolution() time.Duration { return 0 }

const cacheLine = 64

// Coarse holds the current time in one atomic, refreshed by a ticker.
//
// A read is a relaxed atomic load: no system call, no lock, and no write to
// shared memory, so it does not interfere with the scaling of the read paths
// that use it.
//
// The value is padded into its own cache line. Without the padding it would
// share a line with whatever the allocator placed next to it, and the ticker's
// once-per-millisecond write would invalidate that line on every core reading
// the neighbour, turning a free load into a coherence miss.
//
// The zero value is not usable; call New.
type Coarse struct {
	_   [cacheLine]byte
	now atomic.Int64
	_   [cacheLine - 8]byte

	clock      Clock
	resolution time.Duration

	mu      sync.Mutex
	ticker  *time.Ticker
	stop    chan struct{}
	done    chan struct{}
	started bool
	stopped bool
}

// NewCoarse returns a coarse clock with the given resolution, which must be
// positive. It does not start the ticker: call Start when time actually
// matters, which for a store means the first write that carries an expiry.
func NewCoarse(c Clock, resolution time.Duration) *Coarse {
	if c == nil {
		c = System{}
	}
	if resolution <= 0 {
		resolution = time.Millisecond
	}
	co := &Coarse{clock: c, resolution: resolution}
	co.now.Store(c.Now().UnixNano())
	return co
}

// NowNanos returns the time as of the most recent tick.
//
// The value lags real time by up to the resolution while the refreshing
// goroutine keeps to its ticker, by however much longer the scheduler leaves
// that goroutine waiting for a processor, since nothing else stores a newer
// time unless [Coarse.CatchUp] is asked to, and, until [Coarse.Start], by
// however long ago the clock was made or last ticked by hand. A deadline
// measured from this value is early by however far it lagged, and the entry
// carrying it disappears that much before it was asked to once the refresh
// catches up. Rounding the deadline up to the resolution does not make up for
// it: the rounding adds less than a tick, and nothing to a time to live that is
// a whole number of ticks, while the lag can be a tick or any amount more. So a
// deadline is measured from [Coarse.Fresh] and only compared against this, and
// so is an answer about how long an entry has left: the deadline less this
// value is the time to live plus the lag.
//
// A caller that needs this clock past an instant, a test waiting for an entry
// to expire for one, has to wait on this clock: the wall clock passing the
// instant says nothing about when this one will.
func (c *Coarse) NowNanos() int64 { return c.now.Load() }

// Fresh reads the clock underneath, for a deadline to be measured from and for
// an answer about a deadline to be given against.
//
// It costs a reading of the Clock, which is what a read of this clock exists to
// avoid, so it is for the write that files a deadline and the few operations
// whose answer is about one, and not for the reads that compare against one. A
// reading behind the word, which only a clock underneath that has gone
// backwards produces, is raised to the word, so that a deadline measured from
// here is never earlier than one measured from the word.
func (c *Coarse) Fresh() int64 {
	now := c.clock.Now().UnixNano()
	if last := c.now.Load(); last > now {
		return last
	}
	return now
}

// CatchUp raises the word to now, a reading [Coarse.Fresh] returned, if the
// word is behind it, and never lowers it.
//
// It is for a caller that has just answered from a fresh reading and found the
// word saying something else: an entry whose deadline the reading has passed
// and the word has not, which the caller has reported gone and a read of the
// word would still find. Raising the word to the reading is what the refresh
// would have done had it run, so it moves nothing past the clock underneath,
// and the reads after it agree with the answer. It is a write to the word that
// every read loads, so it is for that disagreement and not for every fresh
// reading; a caller that raised the word on every one would put a write to a
// line every core reads on every such operation, which is the cost the padding
// above exists to keep off the read path.
//
// The refresh stores what it read rather than raising, so a refresh that read
// the clock underneath before this ran and stores after it puts back the
// earlier reading until its next tick. That is the clock as it stands without
// this call, and no further behind than the refresh's own lag.
func (c *Coarse) CatchUp(now int64) {
	for {
		last := c.now.Load()
		if last >= now || c.now.CompareAndSwap(last, now) {
			return
		}
	}
}

// Resolution reports how stale NowNanos may be while its refresh is on time.
func (c *Coarse) Resolution() time.Duration { return c.resolution }

// Start begins refreshing the time. It is safe to call repeatedly and from
// several goroutines: only the first call starts anything.
//
// This is the only goroutine this package creates, and it exists only after a
// caller asks for it. It runs until [Coarse.Stop] or [Coarse.Halt] and holds
// the clock and nothing else, so it never keeps the clock's owner reachable,
// unless the Clock it reads refers to that owner; but it never notices that the
// owner has gone, either. An owner that may be collected without having called
// Stop, which is what a store nobody closed is, calls Halt from a cleanup of its
// own, whose argument is the clock and not the owner.
func (c *Coarse) Start() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || c.stopped {
		return
	}
	c.started = true
	c.now.Store(c.clock.Now().UnixNano())
	c.ticker = time.NewTicker(c.resolution)
	c.stop = make(chan struct{})
	c.done = make(chan struct{})

	go func(ticker *time.Ticker, stop, done chan struct{}) {
		defer close(done)
		for {
			select {
			case <-ticker.C:
				c.now.Store(c.clock.Now().UnixNano())
			case <-stop:
				return
			}
		}
	}(c.ticker, c.stop, c.done)
}

// Started reports whether the refresh goroutine is running. It exists so that
// tests can assert that a store which never used a time-to-live started
// nothing.
func (c *Coarse) Started() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.started
}

// Stop halts the refresh goroutine and waits for it to exit. It is idempotent,
// safe to call concurrently, and safe to call on a clock that was never
// started. After Stop, the clock reports the time of the last tick and Start
// does nothing: a stopped clock stays stopped.
func (c *Coarse) Stop() {
	if done := c.halt(); done != nil {
		<-done
	}
}

// Halt is Stop without the wait. It tells the refresh goroutine to exit and
// returns at once, which may be while the goroutine is still inside a call to
// the Clock it was given and before it has noticed.
//
// It exists for a caller that must not block, which is what a cleanup is. The
// goroutine reads the time from a Clock the program supplied, so waiting for
// it is waiting on code nobody here can see, and a cleanup that waits holds up
// whatever else the runtime queued behind it. Stop and Halt may be mixed and
// repeated from any goroutine; the first of them to arrive stops the clock, and
// every later one returns at once.
func (c *Coarse) Halt() { c.halt() }

// halt stops the clock and signals the refresh goroutine, and returns the
// channel the goroutine closes as it exits, or nil when this call stopped
// nothing that is running: the clock was already stopped, or never started.
// It makes no call to the Clock. It takes the mutex, which Start holds across
// its first reading of the Clock, so it can wait for a Start in progress; an
// owner halting the clock from a cleanup cannot have one, since the only Start
// is its own and it is unreachable.
func (c *Coarse) halt() <-chan struct{} {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return nil
	}
	c.stopped = true
	ticker, stop, done, started := c.ticker, c.stop, c.done, c.started
	c.mu.Unlock()

	if !started {
		return nil
	}
	ticker.Stop()
	close(stop)
	return done
}

// Tick refreshes the time once without a ticker. Tests use it to advance a
// coarse clock deterministically instead of sleeping.
func (c *Coarse) Tick() { c.now.Store(c.clock.Now().UnixNano()) }

// Fake is a controllable clock. Time advances only when a test says so, which
// makes expiry tests deterministic and immediate rather than slow and flaky.
//
// It is safe for concurrent use.
type Fake struct {
	nanos atomic.Int64
}

// NewFake returns a fake clock set to t.
func NewFake(t time.Time) *Fake {
	f := &Fake{}
	f.nanos.Store(t.UnixNano())
	return f
}

// Now returns the current fake time.
func (f *Fake) Now() time.Time { return time.Unix(0, f.nanos.Load()) }

// NowNanos returns the current fake time as nanoseconds since the epoch, so a
// Fake can be used directly as a Source.
func (f *Fake) NowNanos() int64 { return f.nanos.Load() }

// Fresh returns the current fake time, which for a fake is NowNanos.
func (f *Fake) Fresh() int64 { return f.nanos.Load() }

// Resolution reports that a fake clock is exact.
func (*Fake) Resolution() time.Duration { return 0 }

// Advance moves the clock forward. Negative durations are ignored: time in
// these tests moves forward, and a test that needs to go backwards is testing
// something this package does not model.
func (f *Fake) Advance(d time.Duration) {
	if d <= 0 {
		return
	}
	f.nanos.Add(int64(d))
}

// Set moves the clock to t.
func (f *Fake) Set(t time.Time) { f.nanos.Store(t.UnixNano()) }
