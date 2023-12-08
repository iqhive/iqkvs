package evict

import (
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
)

// lfuEntry is one entry's frequency.
//
// The counter is thirty-two bits. Halving is what keeps it small, and it keeps
// it small because the same recorded reads both raise the counters and drive
// the halving, so a counter cannot climb without the halving that answers it;
// a read that arrives at the top of the range is dropped rather than wrapped,
// because the four bytes buy a bound that holds whatever a caller does and a
// wrapped counter would make the hottest entry in the store look like the
// coldest. The four bytes after the counter are tail padding that a fifth field
// would occupy for free, which is worth knowing before anyone adds one.
// TestLFUEntryLayout pins the size.
type lfuEntry struct {
	id   uint64
	cost int64
	freq uint32
}

// lfuAgingSlack is added to the entry count when deciding how many recorded
// reads pass between halvings, so that a nearly empty policy does not halve its
// counters on every drain.
const lfuAgingSlack = 16

// lfuAgingFactor sets how many reads per entry pass between halvings.
//
// Frequency without decay is a record of the past rather than a prediction of
// the future: a key that was hot for an hour this morning outranks one that is
// hot now, and the cache fills with entries that earned their place under a
// workload that has gone. Halving every counter every so often keeps the
// ordering while letting the past fade, which is the same reasoning as the
// reset in TinyLFU's sketch.
const lfuAgingFactor = 16

// SampledLFU discards the least frequently used of K entries drawn at random.
//
// It samples like [ApproxLRU] and differs in what it compares: frequency rather
// than recency. That is the right ordering for a workload whose popularity is
// stable, such as a Zipf key distribution with a fixed hot set, and the wrong
// one for a workload that moves, which is why both are measured rather than
// argued about. It is also the policy that resists a scan best without an
// admission filter, because a key read once never outranks a key read a
// thousand times.
//
// A read costs one atomic add and one atomic store into a striped ring, and
// takes no lock: see [readRing]. Counts are therefore approximate, and a burst
// of reads deeper than the ring is partly uncounted.
type SampledLFU struct {
	ring readRing

	mu      sync.Mutex
	entries []lfuEntry
	index   map[uint64]int
	inserts int
	// sinceAging counts recorded reads since the last halving.
	sinceAging int
	rng        *rand.Rand
	k          int

	cost atomic.Int64
	n    atomic.Int64
}

// NewSampledLFU returns a sampled least-frequently-used policy. It uses
// cfg.Samples and cfg.Seed, and ignores cfg.Capacity.
func NewSampledLFU(cfg Config) *SampledLFU {
	return &SampledLFU{
		index: make(map[uint64]int),
		rng:   newRand(cfg.Seed),
		k:     cfg.samples(),
	}
}

// Insert records an entry with a frequency of one, the write itself being the
// first time anyone showed an interest in the key.
//
// An overwrite updates the cost and leaves the frequency where it stood. That
// is what [Policy] requires of every policy here, this policy's ordering being
// its frequencies, and it is also the honest answer for a cache: a key that is
// written a thousand times and never read has been wanted by nobody, and a
// counter raised by writes is raised outside the aging that reads drive.
func (s *SampledLFU) Insert(id uint64, cost int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if i, ok := s.index[id]; ok {
		s.cost.Add(cost - s.entries[i].cost)
		s.entries[i].cost = cost
		return
	}

	s.entries = append(s.entries, lfuEntry{id: id, cost: cost, freq: 1})
	s.index[id] = len(s.entries) - 1
	s.cost.Add(cost)
	s.n.Add(1)

	s.inserts++
	if s.inserts%drainEvery == 0 {
		s.drainLocked()
	}
}

// Access records a read into the ring and takes no lock.
func (s *SampledLFU) Access(id uint64) { s.ring.push(id) }

// Remove records a deletion or an expiry.
func (s *SampledLFU) Remove(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if i, ok := s.index[id]; ok {
		s.dropLocked(i)
	}
}

// Evict discards the least frequently used of K sampled entries until need is
// freed.
func (s *SampledLFU) Evict(need int64) []uint64 {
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
		i := s.coldestOfSampleLocked()
		freed += s.entries[i].cost
		victims = append(victims, s.entries[i].id)
		s.dropLocked(i)
	}
	return victims
}

// coldestOfSampleLocked returns the index of the least frequently used entry
// among K drawn at random, or of the least frequently used outright when there
// are no more than K.
func (s *SampledLFU) coldestOfSampleLocked() int {
	if len(s.entries) <= s.k {
		best := 0
		for i := 1; i < len(s.entries); i++ {
			if s.entries[i].freq < s.entries[best].freq {
				best = i
			}
		}
		return best
	}

	best := s.rng.Intn(len(s.entries))

	for remaining := s.k - 1; remaining > 0; remaining-- {

		if i := s.rng.Intn(len(s.entries)); s.entries[i].freq < s.entries[best].freq {
			best = i
		}

	}

	return best
}

// drainLocked folds recorded reads into the entries' counters and ages them
// when enough reads have gone by.
func (s *SampledLFU) drainLocked() {
	s.ring.drain(func(id uint64) {
		s.sinceAging++
		if i, ok := s.index[id]; ok && s.entries[i].freq < math.MaxUint32 {
			s.entries[i].freq++
		}
	})

	if s.sinceAging < lfuAgingFactor*(len(s.entries)+lfuAgingSlack) {
		return
	}
	s.sinceAging = 0
	for i := range s.entries {
		s.entries[i].freq >>= 1
	}
}

// dropLocked removes the entry at index i by moving the last entry into its
// place, which keeps the entries contiguous so that a random index is a random
// entry.
func (s *SampledLFU) dropLocked(i int) {
	last := len(s.entries) - 1
	s.cost.Add(-s.entries[i].cost)
	s.n.Add(-1)
	delete(s.index, s.entries[i].id)

	if i != last {
		s.entries[i] = s.entries[last]
		s.index[s.entries[i].id] = i
	}
	s.entries = s.entries[:last]
}

// Len returns the number of entries tracked.
func (s *SampledLFU) Len() int { return int(s.n.Load()) }

// Cost returns the combined cost of those entries.
func (s *SampledLFU) Cost() int64 { return s.cost.Load() }

// Name identifies the policy.
func (s *SampledLFU) Name() string { return "sampledlfu" }
