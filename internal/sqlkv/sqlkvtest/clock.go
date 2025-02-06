package sqlkvtest

import (
	"sync/atomic"
	"time"
)

// RunningClock is a clock that runs in real time from an offset a test can
// move (spike c).
//
// An engine whose server judges time, PostgreSQL here, is driven by binding
// the test clock's distance from real time, and that distance has to stay
// fixed while a statement runs on the server: a frozen clock drifts away from
// real time by however long each statement took, and spike c measured 7
// failures in 1,080 cases under load with one, and none with this.
type RunningClock struct {
	off atomic.Int64
}

// NewRunningClock returns a clock reading real time.
func NewRunningClock() *RunningClock { return &RunningClock{} }

// Now is real time plus the offset.
func (c *RunningClock) Now() time.Time { return time.Now().Add(time.Duration(c.off.Load())) }

// Advance moves the clock forward by d; a d that is not positive does
// nothing.
func (c *RunningClock) Advance(d time.Duration) {
	if d > 0 {
		c.off.Add(int64(d))
	}
}

// Set moves the clock to t, from when it is called, to the millisecond.
func (c *RunningClock) Set(t time.Time) {
	c.off.Store(int64(time.Until(t).Round(time.Millisecond)))
}
