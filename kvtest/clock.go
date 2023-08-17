package kvtest

import (
	"sync"
	"time"
)

// ClockControl is a clock a test can move.
//
// Expiry tests that sleep are slow and flaky in equal measure: slow because
// they wait for real time, flaky because the machine may not schedule them
// when they expected. A controllable clock makes them immediate and exact, and
// it is the only way to test a one-hour expiry at all.
type ClockControl interface {
	// Now returns the current time.
	Now() time.Time
	// Advance moves the clock forward.
	Advance(d time.Duration)
}

// Clock is a controllable clock, safe for concurrent use.
type Clock struct {
	mu  sync.RWMutex
	now time.Time
}

// NewClock returns a clock set to a fixed, arbitrary instant.
//
// The instant is not the current time: a test whose behaviour depends on when
// it runs is a test that will fail one day for no reason anybody can reproduce.
func NewClock() *Clock {
	return &Clock{now: time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)}
}

// NewClockAt returns a clock set to t.
func NewClockAt(t time.Time) *Clock { return &Clock{now: t} }

// Now returns the current time.
func (c *Clock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}

// Advance moves the clock forward. A non-positive duration is ignored: these
// clocks move forward, and a test that needs otherwise is testing something
// this package does not model.
func (c *Clock) Advance(d time.Duration) {
	if d <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// Set moves the clock to t.
func (c *Clock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

// realClock is the fallback for stores whose expiry cannot be controlled.
//
// Advancing it does nothing, so a test using it must wait for real time. That
// is why every store in this repository accepts an injectable clock.
type realClock struct{}

// Now returns the current time.
func (realClock) Now() time.Time { return time.Now() }

// Advance does nothing: real time cannot be moved.
func (realClock) Advance(time.Duration) {}
