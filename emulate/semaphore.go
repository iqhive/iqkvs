package emulate

import (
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

// acquire takes a place, waiting for one to be given back if none is free.
func (s *semaphore) acquire() {
	s.mu.Lock()
	if s.held < s.size {
		s.held++
		s.mu.Unlock()
		return
	}
	ready := make(chan struct{})
	s.waiters = append(s.waiters, ready)
	s.mu.Unlock()
	<-ready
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
