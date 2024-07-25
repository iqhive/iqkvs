package loader

import "sync"

// semaphore bounds how many holders hold a place at once. It is a mutex and a
// count rather than a buffered channel, because the house rules keep channels
// to signals. Nobody waits for a place here: a caller that finds none free
// goes without.
type semaphore struct {
	mu   sync.Mutex
	size int
	held int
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

// release gives a place back.
func (s *semaphore) release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.held--
}
