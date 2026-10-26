package expire

// incrEntry is one key the incremental sweeper is watching.
//
// The key is a string rather than a pointer into the table because the sweeper
// must survive the entry being rewritten underneath it; a string is immutable
// and cannot become a dangling view of a replaced record.
type incrEntry struct {
	key      string
	deadline int64
}

// Incremental walks its own list of deadlines a bounded number of entries per
// step, remembering where it stopped.
//
// This is what the shipping engines do today, expressed against this interface
// so that the bake-off compares four implementations of one contract rather
// than one implementation and three imitations. The appeal is that a step costs
// the same whether ten keys or ten million have deadlines, and that a write
// costs one map operation and no reordering.
//
// The weakness is the wake-up time. Finding the true earliest deadline in an
// unordered list means walking all of it, which is precisely the work the
// bounded pass exists to avoid, so this sweeper reports a lower bound instead:
// the smallest deadline it has seen since the last complete pass. It is a lower
// bound and nothing more, even at the end of a pass, because a deadline folded
// into it by an entry that is afterwards removed is never folded back out
// again, and folding it out would mean rescanning the list. The error is always
// in the early direction, so the caller wakes for nothing rather than sleeping
// through an expiry.
type Incremental struct {
	entries []incrEntry
	// index gives Forget and a repeated Record an O(1) position, which is the
	// difference between a write costing a map operation and costing a walk.
	index map[string]int
	// cursor is where the next pass resumes, so that a step that runs out of
	// budget does not restart at the beginning and starve the tail of the list.
	cursor int
	// minExp is the reported lower bound on the earliest deadline held.
	minExp int64
	// passMin accumulates the smallest deadline seen during the pass in
	// progress, and replaces minExp when the pass completes. Every entry that
	// the pass could otherwise have missed, one appended by Record or one moved
	// backwards by a removal, is folded in at the moment it happens, so the
	// bound stays valid however the list is churned mid-pass. Nothing is ever
	// folded back out, which is why a completed pass can publish the deadline of
	// an entry that has since gone.
	passMin int64
}

// NewIncremental returns an empty incremental sweeper.
func NewIncremental() *Incremental {
	return &Incremental{index: make(map[string]int)}
}

// Name identifies the strategy.
func (s *Incremental) Name() string { return "incremental" }

// Record notes that a key gained or changed a deadline.
func (s *Incremental) Record(key string, deadline int64) {
	if !hasDeadline(deadline) {
		s.Forget(key)
		return
	}
	switch i, ok := s.index[key]; {
	case ok:
		s.entries[i].deadline = deadline
	default:
		s.index[key] = len(s.entries)
		s.entries = append(s.entries, incrEntry{key: key, deadline: deadline})
	}
	s.minExp = earlierDeadline(s.minExp, deadline)
	s.passMin = earlierDeadline(s.passMin, deadline)
}

// Forget notes that a key was removed or made persistent.
func (s *Incremental) Forget(key string) {
	if i, ok := s.index[key]; ok {
		s.removeAt(i)
	}
}

// removeAt drops the entry at i by moving the last entry into its place.
//
// Swapping rather than shifting is what keeps a removal O(1), and it is why the
// cursor does not advance after a removal at the cursor: the entry now sitting
// there has not been examined yet.
func (s *Incremental) removeAt(i int) {
	last := len(s.entries) - 1
	delete(s.index, s.entries[i].key)
	if i != last {
		moved := s.entries[last]
		s.entries[i] = moved
		s.index[moved.key] = i
		// The moved entry may have jumped backwards over the cursor into ground
		// this pass has already covered, so its deadline is folded into the
		// bound now. Without this the pass could complete having never seen the
		// smallest deadline in the list, and next would be reported later than
		// a deadline actually held.
		s.passMin = earlierDeadline(s.passMin, moved.deadline)
	}
	s.entries[last] = incrEntry{}
	s.entries = s.entries[:last]
	if s.cursor > len(s.entries) {
		s.cursor = 0
	}
}

// endPass publishes the bound the completed pass established and starts a new
// one at the head of the list.
func (s *Incremental) endPass() {
	s.minExp = s.passMin
	s.passMin = 0
	s.cursor = 0
}

// Step examines up to budget entries, continuing from where the last step
// stopped.
func (s *Incremental) Step(now int64, budget int, expire func(key string) bool) (int, int64) {
	if len(s.entries) == 0 {
		s.minExp, s.passMin, s.cursor = 0, 0, 0
		return 0, 0
	}
	if budget <= 0 {
		return 0, s.minExp
	}

	// Examining more entries than the list holds would mean walking some of
	// them twice in one step, which buys nothing: an entry that was not expired
	// a microsecond ago is not expired now.
	limit := min(budget, len(s.entries))

	reclaimed := 0
	for scanned := 0; scanned < limit && len(s.entries) > 0; scanned++ {
		if s.cursor >= len(s.entries) {
			s.endPass()
		}
		e := s.entries[s.cursor]
		if e.deadline > now {
			s.passMin = earlierDeadline(s.passMin, e.deadline)
			s.cursor++
			continue
		}
		// The entry goes whether or not the table removes the key, and it goes
		// before the callback rather than after, as it does in the heap and the
		// wheel. A refusal means the table disagrees with this record, and since
		// the caller serialises Record against Step, a disagreement can only
		// mean the key is gone or persistent and a Forget is on its way; keeping
		// a stale past-due entry would make every later step retry it forever.
		// Removing first also means the callback cannot see the sweeper still
		// holding a key it is being asked about, so a caller whose delete helper
		// forgets the key as well cannot make this removal drop the unrelated
		// entry that the forget swapped into the cursor's slot.
		s.removeAt(s.cursor)
		if expire(e.key) {
			reclaimed++
		}
	}
	if s.cursor >= len(s.entries) {
		s.endPass()
	}
	if len(s.entries) == 0 {
		s.minExp, s.passMin = 0, 0
	}
	return reclaimed, s.minExp
}

// Reset returns the sweeper to its empty state.
func (s *Incremental) Reset() {
	clear(s.entries)
	s.entries = s.entries[:0]
	clear(s.index)
	s.cursor, s.minExp, s.passMin = 0, 0, 0
}
