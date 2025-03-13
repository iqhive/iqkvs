package memory

import (
	"context"
	"sync"
)

// semaphore bounds how many holders hold a place at once. It is a mutex and a
// count rather than a buffered channel, because the house rules keep channels
// to signals: a waiter waits on a channel of its own, which is closed when a
// place is handed to it, and no channel ever holds more than that signal.
//
// A place given back while somebody waits goes to the longest waiter, and the
// count does not move, so a waiter queued behind the bound is never overtaken
// by an arrival that found the count below it.
type semaphore struct {
	mu      sync.Mutex
	size    int
	held    int
	waiters []chan struct{}
}

// newSemaphore returns a semaphore with size places.
func newSemaphore(size int) *semaphore { return &semaphore{size: size} }

// tryAcquire takes a place if one is free, and reports whether it did.
func (s *semaphore) tryAcquire() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.held < s.size {
		s.held++
		return true
	}
	return false
}

// acquire takes a place, waiting for one to be given back if none is free. It
// returns false, holding nothing, when ctx ends or stop is closed before a
// place is handed over.
func (s *semaphore) acquire(ctx context.Context, stop <-chan struct{}) bool {
	s.mu.Lock()
	if s.held < s.size {
		s.held++
		s.mu.Unlock()
		return true
	}
	ready := make(chan struct{})
	s.waiters = append(s.waiters, ready)
	s.mu.Unlock()

	select {
	case <-ready:
		return true
	case <-ctx.Done():
	case <-stop:
	}
	s.mu.Lock()
	for i, w := range s.waiters {
		if w == ready {
			s.waiters = append(s.waiters[:i], s.waiters[i+1:]...)
			s.mu.Unlock()
			return false
		}
	}
	s.mu.Unlock()
	// The place was handed over between the wait ending and the lock being
	// taken, so it is this caller's to give back.
	s.release()
	return false
}

// release gives a place back, to the longest waiter if there is one.
func (s *semaphore) release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.waiters) > 0 {
		ready := s.waiters[0]
		s.waiters = s.waiters[1:]
		close(ready)
		return
	}
	s.held--
}
