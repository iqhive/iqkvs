package memory

import (
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// markExpiryInUse records that this store now holds, or has held, an entry with
// an expiry.
//
// Two things follow from it, and both are the reason the flag exists rather
// than the store simply always running a sweeper. The read path starts
// consulting the clock, which it did not need to before. And the sweeper
// goroutine is created, which it was not before: a store that never sets an
// expiry runs nothing in the background, which is what lets the package promise
// that it starts no goroutines unless asked to.
//
// It is one-way. A store that once used expiry keeps its sweeper, because
// deciding it is no longer needed would mean proving no entry anywhere still
// has one.
func (s *store) markExpiryInUse() {
	if s.usesExpiry.Load() {
		return
	}
	s.usesExpiry.Store(true)
	s.startSweeper()
}

// startSweeper creates the reclamation goroutine, once.
func (s *store) startSweeper() {
	if s.cfg.Expiration.Disabled {
		return
	}
	s.sweeperOnce.Do(func() {
		if s.coarse != nil {
			// The coarse clock's ticker is started for the same reason and at
			// the same moment: nothing needs the time until something expires.
			s.coarse.Start()
		}
		s.sweeperStop = make(chan struct{})
		s.sweeperDone = make(chan struct{})
		go s.sweep(s.cfg.Expiration.SweepInterval, s.sweeperStop, s.sweeperDone)
	})
}

// sweep reclaims expired entries a shard at a time.
//
// Reclamation affects memory, not correctness: an expired entry is invisible
// from the moment it expires, whatever this has or has not got to. So it is
// deliberately unhurried, taking a bounded number of entries per shard per
// pass, because the alternative, reclaiming a million simultaneous expiries in
// one go, would stall every writer at once for no correctness benefit at all.
func (s *store) sweep(interval time.Duration, stop <-chan struct{}, done chan<- struct{}) {
	defer close(done)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.sweepOnce()
		case <-stop:
			return
		}
	}
}

// sweepOnce makes one pass over the shards.
func (s *store) sweepOnce() {
	now := s.clock.NowNanos()
	budget := s.cfg.Expiration.SweepBudget

	var reclaimed int
	notify := s.hub.hasSubscribers()

	count := s.table.Shards()
	for i := 0; i < count; i++ {

		n, _ := s.table.SweepShard(i, now, budget, func(key string, r engine.Record) {
			s.entries.Add(-1)
			if notify {
				// Expiry is its own event. A subscriber that saw a deletion
				// would conclude somebody removed the key, which is a different
				// thing to have happened.
				s.hub.publish(iqkvs.Event{
					Type: iqkvs.EventExpire,
					Key:  key,
					Prev: []byte(r.Val),
					Time: time.Unix(0, now),
				})
			}
		})
		reclaimed += n

	}

	s.sweepRuns.Add(1)
	if reclaimed > 0 {
		s.sweepReclaimed.Add(uint64(reclaimed))
		s.expired.Add(uint64(reclaimed))
	}
}

// stopSweeper ends the reclamation goroutine and waits for it to finish, so
// that a closed store leaves nothing running.
func (s *store) stopSweeper() {
	s.sweeperOnce.Do(func() {
		// Nothing was ever started. Consuming the Once here means a write that
		// races with Close cannot start a sweeper after it.
	})
	if s.sweeperStop == nil {
		return
	}
	select {
	case <-s.sweeperStop:
		// Already stopped.
	default:
		close(s.sweeperStop)
	}
	<-s.sweeperDone
}

// Sweep reclaims expired entries now, rather than waiting for the next pass.
//
// It exists so that a test can observe reclamation at a known moment, and so
// that a program which has just expired a great many entries can return the
// memory without waiting.
func (s *store) Sweep() { s.sweepOnce() }
