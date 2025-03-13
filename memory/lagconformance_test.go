package memory

import (
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/kvtest"
)

// The portable suite over a store whose coarse clock is already running and
// lags the clock underneath it, which is the clock a default store has on a
// machine whose refreshing goroutine waits for a processor.
//
// Every other run of the suite over this package gives the store an exact
// clock, or builds a store whose clock its own first expiring write starts, and
// starting it reads the clock underneath, so the word the store compares
// deadlines against never lags when the suite asks anything. The suite could
// therefore not see the two defects that live in the lag. A write measured its
// deadline from the word, so once the refresh caught up the key was gone the
// lag before its time to live; and Expiration measured Remaining from the word,
// so it reported the time to live plus the lag, more time than the key had.
//
// The lag is set here rather than drawn from the scheduler. The store's clock
// ticks once an hour, so its own refresh never runs while the suite does, and
// every refresh is one this clock takes by hand: a store starts with its word
// several ticks behind, as a refresh that is late leaves it, and each time the
// suite moves time on the word is refreshed to a little under a tick before the
// instant the suite asked for, as a refresh that keeps time leaves it just
// before its next tick. That second lag is inside what the store publishes, so
// a store that measures its deadlines and its answers from the clock
// underneath passes every case as it does on an exact clock, while one that
// measures either from the word fails.
func TestTheSuiteOnAStoreWhoseClockIsRunningAndLags(t *testing.T) {
	const (
		tick = time.Hour
		// A refresh several ticks late, which is where every store starts.
		born = 5 * tick
		// A refresh that keeps time and is due, which is where each step
		// of the suite's clock leaves the word.
		after = tick - time.Minute
	)
	config := func(under clock.Clock) Config {
		return Config{Clock: under, Expiration: ExpirationConfig{
			ClockResolution: tick,
			SweepInterval:   100 * tick,
		}}
	}

	for _, front := range []struct {
		name  string
		build func(Config) (iqkvs.Store, *store)
	}{
		{"balanced", func(c Config) (iqkvs.Store, *store) { s := NewBalanced(c); return s, s.store }},
		{"read-mostly", func(c Config) (iqkvs.Store, *store) { s := NewReadMostly(c); return s, s.store }},
	} {
		t.Run(front.name, func(t *testing.T) {
			lc := newLaggingClock(born, after)
			kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
				st, s := front.build(config(lc.under))
				lc.adopt(tb, s)
				return st
			}, kvtest.WithClock(lc))
		})
	}

	// And under iqkvs.DefaultTTL, because the case that holds a plain write to
	// a declared default asks Expiration of every write path the store has,
	// which is where a Remaining measured from the word was first seen.
	t.Run("a default expiry", func(t *testing.T) {
		const d = 1000 * tick
		lc := newLaggingClock(born, after)
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			s := NewBalanced(config(lc.under))
			lc.adopt(tb, s.store)
			st, err := iqkvs.DefaultTTL(s, d)
			if err != nil {
				tb.Fatal(err)
			}
			return st
		}, kvtest.WithClock(lc), kvtest.WithDefaultExpiry(d))
	})
}

// laggingClock is the time a conformance run controls, under stores whose
// coarse clocks it refreshes by hand and always leaves behind it.
type laggingClock struct {
	under *clock.Fake
	// born is how far behind the clock underneath a store's word starts.
	born time.Duration
	// after is how far behind it each step of the suite's clock leaves the
	// word, unless the word is already nearer than that.
	after time.Duration

	mu     sync.Mutex
	clocks map[*clock.Coarse]struct{}
}

func newLaggingClock(born, after time.Duration) *laggingClock {
	return &laggingClock{
		under:  clock.NewFake(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)),
		born:   born,
		after:  after,
		clocks: make(map[*clock.Coarse]struct{}),
	}
}

// Now returns the time on the clock underneath.
func (c *laggingClock) Now() time.Time { return c.under.Now() }

// Advance moves the clock underneath on by d, which is all the time the suite
// asked to pass, and then refreshes every store's word to the instant that was
// c.after before it.
//
// The refresh is taken with the clock underneath set back for the moment of
// the tick and then restored. Nothing else reads it in that moment: the stores'
// own refreshes tick once an hour, and the suite asks nothing while it is
// advancing. A word that is already nearer than c.after, because the store
// raised it itself, is left where it is, since a refresh that ran later than
// this one would not move it back either.
func (c *laggingClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.under.Advance(d)
	now := c.under.Now()
	at := now.Add(-c.after)
	c.under.Set(at)
	for co := range c.clocks {
		if co.NowNanos() < at.UnixNano() {
			co.Tick()
		}
	}
	c.under.Set(now)
}

// adopt starts a store's clock with its word c.born behind the clock
// underneath, and refreshes it on every step from then on.
//
// The clock is started the way a store's first expiring write starts it, so
// the store is one that has held a deadline before and reads its clock on
// every read, and its sweeper runs on an interval the suite never reaches.
func (c *laggingClock) adopt(tb testing.TB, s *store) {
	tb.Helper()
	if s.coarse == nil {
		tb.Fatal("the store was built with an exact clock, so nothing it reads can lag")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.under.Now()
	c.under.Set(now.Add(-c.born))
	s.markExpiryInUse()
	c.under.Set(now)
	if !s.coarse.Started() {
		tb.Fatal("marking the store as holding deadlines did not start its clock")
	}
	if lag := time.Duration(c.under.NowNanos() - s.coarse.NowNanos()); lag != c.born {
		tb.Fatalf("the store's clock started %v behind the clock underneath, want %v", lag, c.born)
	}
	co := s.coarse
	c.clocks[co] = struct{}{}
	tb.Cleanup(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.clocks, co)
	})
}
