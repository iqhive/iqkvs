package evict

import (
	"sync"
	"sync/atomic"
)

// The queue an entry currently sits in.
const (
	s3Small uint8 = iota
	s3Main
)

// s3MaxFreq caps an entry's frequency counter.
//
// Two bits is the whole of S3-FIFO's frequency information, and that is
// deliberate: the counter exists to answer "was this read more than once", not
// "how often", and a counter that can reach a thousand takes a thousand
// eviction rounds to fall back to zero, which turns a brief burst into
// permanent residency.
const s3MaxFreq = 3

// s3SmallShare is the fraction of the capacity the small queue is allowed to
// hold, as a divisor. A tenth is the value the S3-FIFO paper settles on: large
// enough that an entry gets a fair chance to be read twice before it is judged,
// small enough that a scan of cold keys passes through without displacing much
// of the main queue.
const s3SmallShare = 10

// s3MinGhosts is the smallest number of identifiers the ghost queue remembers,
// so that a small cache still recognises a returning key.
const s3MinGhosts = 16

// s3Entry is one entry's metadata.
//
// The frequency and the queue tag pack into the tail of the two words the
// identifier and the cost occupy, so the metadata costs twenty-four bytes and
// no pointers per tracked entry. TestS3EntryLayout pins that.
type s3Entry struct {
	id   uint64
	cost int64
	freq uint32
	q    uint8
}

// S3FIFO is three queues: a small one, a main one, and a ghost.
//
// It is the design's expected winner, and the reason is the shape of
// real cache traces: most keys are requested exactly once. A new entry goes
// into the small queue, which holds about a tenth of the capacity. If it has
// been read at least twice by the time the small queue's tail reaches it, it is
// promoted to the main queue; otherwise it is discarded and only its identifier
// is kept, in the ghost queue. A key that comes back after being discarded is
// admitted straight into the main queue, because being requested twice at any
// distance is the evidence the small queue was too short to gather.
//
// Two reads and not one is the paper's threshold, and it is the whole of the
// admission decision: a scan gives every key it touches exactly one read, so
// promoting on one read would let a scan fill the main queue, which is the
// thing this policy exists to survive. Being that strict costs little, because
// the ghost queue catches the key that really was wanted: it is asked for
// again, and comes back into the main queue directly.
//
// The result approximates what LRU with an admission filter achieves, using
// three queues, a two-bit counter per entry and no ordering to maintain. Nothing
// moves on a read.
//
// A read costs one atomic add and one atomic store into a striped ring, and
// takes no lock: see [readRing]. The frequency counters are therefore brought up
// to date at eviction time, which means an entry read once just before the
// small queue's tail reaches it may be discarded anyway. It will be admitted
// again from the ghost queue the next time it is asked for, which is precisely
// the case the ghost queue exists to catch.
type S3FIFO struct {
	ring readRing

	mu      sync.Mutex
	entries map[uint64]s3Entry

	// small and main hold identifiers in insertion order. An identifier that
	// has been removed, or that has moved to the other queue, is left behind in
	// the queue it came from and skipped when it is reached, because deleting
	// from the middle of a slice is what this design exists to avoid.
	small     []uint64
	smallHead int
	main      []uint64
	mainHead  int

	// ghost remembers the identifiers of entries the small queue discarded. It
	// holds no costs and no entries, so a key in the ghost queue occupies eight
	// bytes and a map slot rather than a cache entry.
	ghost     []uint64
	ghostSet  map[uint64]struct{}
	ghostHead int

	smallCost int64
	mainCost  int64
	smallN    int
	mainN     int
	inserts   int
	capacity  int64

	cost atomic.Int64
	n    atomic.Int64
}

// NewS3FIFO returns an S3-FIFO policy. It uses cfg.Capacity to size the small
// queue and ignores cfg.Samples and cfg.Seed, having nothing to sample.
func NewS3FIFO(cfg Config) *S3FIFO {
	return &S3FIFO{
		entries:  make(map[uint64]s3Entry),
		ghostSet: make(map[uint64]struct{}),
		capacity: cfg.Capacity,
	}
}

// Insert records an entry, in the main queue if its identifier is in the ghost
// queue and in the small queue otherwise.
func (s *S3FIFO) Insert(id uint64, cost int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if e, ok := s.entries[id]; ok {
		s.addCostLocked(e.q, cost-e.cost)
		s.cost.Add(cost - e.cost)
		e.cost = cost
		s.entries[id] = e
		return
	}

	e := s3Entry{id: id, cost: cost, q: s3Small}
	if _, seen := s.ghostSet[id]; seen {
		delete(s.ghostSet, id)
		e.q = s3Main
	}

	s.entries[id] = e
	if e.q == s3Main {
		s.main = append(s.main, id)
		s.mainN++
	} else {
		s.small = append(s.small, id)
		s.smallN++
	}
	s.addCostLocked(e.q, cost)
	s.cost.Add(cost)
	s.n.Add(1)

	s.inserts++
	if s.inserts%drainEvery == 0 {
		s.drainLocked()
	}
	s.compactLocked()
}

// Access records a read into the ring and takes no lock.
func (s *S3FIFO) Access(id uint64) { s.ring.push(id) }

// Remove records a deletion or an expiry.
//
// A removed entry leaves no ghost. The ghost queue is a record of what the
// policy chose to discard, and treating a deletion as a discard would admit the
// key straight into the main queue if the caller wrote it again, which is a
// judgement about popularity that a deletion is no evidence for.
func (s *S3FIFO) Remove(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if e, ok := s.entries[id]; ok {
		s.dropLocked(e)
		s.compactLocked()
	}
}

// Evict discards from the small queue while it is over its share and from the
// main queue otherwise, until need is freed.
func (s *S3FIFO) Evict(need int64) []uint64 {
	if need <= 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.drainLocked()

	var (
		victims []uint64
		freed   int64
	)
	for freed < need && len(s.entries) > 0 {
		id, cost, ok := s.evictOneLocked()
		if !ok {
			break
		}
		freed += cost
		victims = append(victims, id)
	}
	s.trimGhostLocked()
	s.compactLocked()
	return victims
}

// evictOneLocked discards one entry and reports which.
func (s *S3FIFO) evictOneLocked() (uint64, int64, bool) {
	if s.smallN > 0 && (s.smallCost > s.smallTargetLocked() || s.mainN == 0) {
		if id, cost, ok := s.evictSmallLocked(); ok {
			return id, cost, true
		}
	}
	if id, cost, ok := s.evictMainLocked(); ok {
		return id, cost, true
	}
	// The main queue had nothing left to give, which happens when everything
	// resident is in the small queue and the small queue is under its target.
	return s.evictSmallLocked()
}

// smallTargetLocked is the cost the small queue is allowed to hold.
//
// When no capacity was configured the target follows the policy's own size, so
// that the queues keep their proportions in a store whose bound is expressed in
// entries elsewhere rather than as a cost here.
func (s *S3FIFO) smallTargetLocked() int64 {
	if s.capacity > 0 {
		return s.capacity / s3SmallShare
	}
	return (s.smallCost + s.mainCost) / s3SmallShare
}

// evictSmallLocked discards from the small queue, promoting anything that was
// read more than once to the main queue on the way past.
func (s *S3FIFO) evictSmallLocked() (uint64, int64, bool) {
	for {
		id, ok := s.popLocked(&s.small, &s.smallHead, s3Small)
		if !ok {
			return 0, 0, false
		}
		e := s.entries[id]
		if e.freq > 1 {
			e.freq = 0
			e.q = s3Main
			s.entries[id] = e
			s.main = append(s.main, id)
			s.smallCost -= e.cost
			s.mainCost += e.cost
			s.smallN--
			s.mainN++
			continue
		}
		s.dropLocked(e)
		s.pushGhostLocked(id)
		return id, e.cost, true
	}
}

// evictMainLocked discards from the main queue, giving an entry that has been
// read since it was last considered one more round for each read.
func (s *S3FIFO) evictMainLocked() (uint64, int64, bool) {
	// Each reprieve costs the entry a frequency count, so the walk is bounded
	// by the counts the main queue holds. The budget is that bound made
	// explicit, because a counting mistake elsewhere must show up as a
	// mis-eviction rather than as a store that stops answering under its lock.
	budget := (s3MaxFreq+1)*s.mainN + 8

	for remaining := budget; remaining > 0; remaining-- {

		id, ok := s.popLocked(&s.main, &s.mainHead, s3Main)
		if !ok {
			return 0, 0, false
		}
		e := s.entries[id]
		if e.freq > 0 {
			e.freq--
			s.entries[id] = e
			s.main = append(s.main, id)
			continue
		}
		s.dropLocked(e)
		return id, e.cost, true

	}

	id, ok := s.popLocked(&s.main, &s.mainHead, s3Main)
	if !ok {
		return 0, 0, false
	}
	e := s.entries[id]
	s.dropLocked(e)
	return id, e.cost, true
}

// popLocked takes the oldest live identifier from a queue, discarding the
// entries left behind by removals and promotions as it goes.
func (s *S3FIFO) popLocked(q *[]uint64, head *int, want uint8) (uint64, bool) {
	for *head < len(*q) {
		id := (*q)[*head]
		*head++
		if e, ok := s.entries[id]; ok && e.q == want {
			return id, true
		}
	}
	return 0, false
}

// dropLocked removes an entry from the policy's accounting. Its place in a
// queue is left to be skipped when the queue reaches it.
func (s *S3FIFO) dropLocked(e s3Entry) {
	delete(s.entries, e.id)
	s.addCostLocked(e.q, -e.cost)
	if e.q == s3Main {
		s.mainN--
	} else {
		s.smallN--
	}
	s.cost.Add(-e.cost)
	s.n.Add(-1)
}

// addCostLocked moves cost onto one of the queues' totals.
func (s *S3FIFO) addCostLocked(q uint8, delta int64) {
	if q == s3Main {
		s.mainCost += delta
		return
	}
	s.smallCost += delta
}

// pushGhostLocked remembers a discarded identifier.
func (s *S3FIFO) pushGhostLocked(id uint64) {
	if _, ok := s.ghostSet[id]; ok {
		return
	}
	s.ghostSet[id] = struct{}{}
	s.ghost = append(s.ghost, id)
}

// trimGhostLocked forgets the oldest identifiers once the ghost queue holds
// more of them than the cache holds entries, that being the distance over which
// a returning key is still worth recognising.
func (s *S3FIFO) trimGhostLocked() {
	limit := max(len(s.entries), s3MinGhosts)
	for len(s.ghostSet) > limit && s.ghostHead < len(s.ghost) {
		id := s.ghost[s.ghostHead]
		s.ghostHead++
		delete(s.ghostSet, id)
	}
}

// compactLocked reclaims the queue slots of entries that have left, so that a
// long-running store does not accumulate the identifiers it has finished with.
//
// It runs on every write and not only on eviction, because eviction is not the
// only way an entry leaves. A store whose entries all expire or are deleted
// never advances a queue's head at all, so the consumed prefix is empty and the
// stale identifiers are in the middle, which only the rebuild can reach. The
// prefixes are still dropped first, that being a copy where the rebuild is a
// map lookup per identifier.
func (s *S3FIFO) compactLocked() {
	s.small, s.smallHead = compact(s.small, s.smallHead)
	s.main, s.mainHead = compact(s.main, s.mainHead)
	s.ghost, s.ghostHead = compact(s.ghost, s.ghostHead)

	if crowded(len(s.small), s.smallN) {
		s.small, s.smallHead = squeeze(s.small, s.smallHead, s.smallN, queuedID, func(id uint64) bool {
			e, ok := s.entries[id]
			return ok && e.q == s3Small
		})
	}
	if crowded(len(s.main), s.mainN) {
		s.main, s.mainHead = squeeze(s.main, s.mainHead, s.mainN, queuedID, func(id uint64) bool {
			e, ok := s.entries[id]
			return ok && e.q == s3Main
		})
	}
	if crowded(len(s.ghost), len(s.ghostSet)) {
		// A ghost the queue still lists but the set has forgotten is one that
		// was trimmed or that came back as an entry, and either way it is a
		// memory the policy has finished with.
		s.ghost, s.ghostHead = squeeze(s.ghost, s.ghostHead, len(s.ghostSet), queuedID, func(id uint64) bool {
			_, ok := s.ghostSet[id]
			return ok
		})
	}
}

// drainLocked folds recorded reads into the entries' frequency counters.
func (s *S3FIFO) drainLocked() {
	s.ring.drain(func(id uint64) {
		if e, ok := s.entries[id]; ok && e.freq < s3MaxFreq {
			e.freq++
			s.entries[id] = e
		}
	})
}

// Len returns the number of entries tracked, which does not include the ghost
// queue: a ghost is a memory of an entry, not an entry.
func (s *S3FIFO) Len() int { return int(s.n.Load()) }

// Cost returns the combined cost of those entries.
func (s *S3FIFO) Cost() int64 { return s.cost.Load() }

// Name identifies the policy.
func (s *S3FIFO) Name() string { return "s3fifo" }
