package tiered

// HoldRecording makes fn run each time a write-back write through s begins to
// record itself as waiting, after its write to L1, so that a test can hold a
// write between the two. It must be called before s is used.
func HoldRecording(s *Store, fn func()) { s.recording = fn }

// DropNumbersKept is how many numbers of dropped writes s is keeping for
// reads that may still decide about them, which is none once every flush
// that dropped a write has returned.
func DropNumbersKept(s *Store) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.dropping)
}

// HeldWrites is how many writes s holds waiting for a flush, each key's
// newest and every write it keeps behind it.
func HeldWrites(s *Store) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, w := range s.pending {
		for cur := &w; cur != nil; cur = cur.replaced {
			n++
		}
	}
	return n
}

// ChainsMisCounted is how many keys s holds waiting writes for whose newest
// write's count is not the length of its chain, or whose chain is longer than
// a key may keep.
func ChainsMisCounted(s *Store) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	bad := 0
	for _, w := range s.pending {
		n := 0
		for cur := &w; cur != nil; cur = cur.replaced {
			n++
		}
		if n != w.n || n > s.keep {
			bad++
		}
	}
	return bad
}

// SameStripe reports whether keys a and b share one of s's key locks, and so
// one change count, so that a test can move a key's count by changing another
// key.
func SameStripe(s *Store, a, b string) bool { return s.keys.of(a) == s.keys.of(b) }
