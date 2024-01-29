package evict

import "testing"

// S3-FIFO is the design's expected winner for criterion 10, and what it wins on
// is admission: the queues and the counters exist only to answer which entries
// reach the main queue and which are discarded after one sighting. The tests in
// policies_test.go check that answer from outside, through the victims Evict
// returns, and that is the right place to check the behaviour a store depends
// on. These reach inside, because three things the answer rests on are not
// visible through Evict at all: which queue an entry was admitted to rather
// than merely which entries survived, how much of the capacity each queue is
// allowed, and what the ghost queue remembers.
//
// They were written because the queue rebuild that closed the unbounded-growth
// defect changed admission and nothing here could see it. The rebuild drops the
// stale ghost slot an identifier leaves behind when it is written again, and
// without that the policy used to forget a fresh ghost record early: the trim
// walked the stale slot, found the identifier in the ghost set, and forgot the
// newer record it belonged to. Measured over nine Zipf workloads the difference
// is between nine hits lost and five hits gained in two hundred thousand
// requests, which is a fiftieth of the spread between two seeds, so it does not
// move the ranking. It was still a change to the one decision this policy makes,
// and it went in with nothing watching.

// admitted reports which queue the policy put an identifier in.
func admitted(t *testing.T, s *S3FIFO, id uint64) uint8 {
	t.Helper()
	e, ok := s.entries[id]
	if !ok {
		t.Fatalf("the policy is not tracking %d at all", id)
	}
	return e.q
}

// A first sighting is not evidence of reuse, so a new identifier belongs in the
// small queue whatever else is going on. This is the admission decision at its
// simplest and it is the one a scan tests: a policy that put new entries
// straight into the main queue would let a single pass over cold keys displace
// the resident set, which is the failure S3-FIFO is chosen to survive.
func TestS3FIFOAdmitsANewEntryToTheSmallQueue(t *testing.T) {
	s := NewS3FIFO(Config{Capacity: 100})
	for id := uint64(1); id <= 5; id++ {
		s.Insert(id, 1)
		if got := admitted(t, s, id); got != s3Small {
			t.Fatalf("entry %d was admitted to queue %d, want the small queue: nobody has asked for it twice", id, got)
		}
	}
	if s.mainN != 0 || s.mainCost != 0 {
		t.Errorf("the main queue holds %d entries costing %d before anything has been read twice", s.mainN, s.mainCost)
	}
	if s.smallN != 5 || s.smallCost != 5 {
		t.Errorf("the small queue holds %d entries costing %d, want 5 costing 5", s.smallN, s.smallCost)
	}
}

// A ghost record is evidence of exactly one second request, and spending it on
// exactly one admission is what keeps that evidence honest. If the record
// survived the admission, one discard would make a key main-resident for as
// long as the process ran: every later rewrite would go straight back into the
// main queue however long ago the key was last wanted, and the ghost queue
// would stop being a record of recent second requests and become a permanent
// allow list.
func TestS3FIFOGhostAdmissionIsSpentOnce(t *testing.T) {
	s := NewS3FIFO(Config{Capacity: 100})
	for id := uint64(1); id <= 20; id++ {
		s.Insert(id, 5)
	}

	victims := s.Evict(5)
	if len(victims) != 1 {
		t.Fatalf("evicted %v, want exactly one entry", victims)
	}
	returning := victims[0]
	if _, ok := s.ghostSet[returning]; !ok {
		t.Fatalf("%d was discarded from the small queue and left no ghost", returning)
	}

	s.Insert(returning, 5)
	if got := admitted(t, s, returning); got != s3Main {
		t.Fatalf("the returning entry %d was admitted to queue %d, want the main queue", returning, got)
	}
	if _, ok := s.ghostSet[returning]; ok {
		t.Fatalf("the ghost record for %d survived the admission it paid for", returning)
	}

	// The store deletes the key and writes it again. There is no ghost record
	// left, so this is a first sighting once more.
	s.Remove(returning)
	s.Insert(returning, 5)
	if got := admitted(t, s, returning); got != s3Small {
		t.Fatalf("the rewritten entry %d was admitted to queue %d, want the small queue: its ghost record was already spent",
			returning, got)
	}
}

// Remove says a removed entry leaves no ghost, and until now nothing checked
// it. The reason it must not is a judgement about what the evidence is worth: a
// deletion or an expiry says the caller no longer wants the key, and treating
// that as the policy's own decision to discard would admit the key straight
// into the main queue the moment it was written again, on evidence of
// popularity that never existed.
func TestS3FIFORemoveLeavesNoGhost(t *testing.T) {
	s := NewS3FIFO(Config{Capacity: 100})
	for id := uint64(1); id <= 5; id++ {
		s.Insert(id, 1)
	}
	s.Remove(3)

	if _, ok := s.ghostSet[3]; ok {
		t.Fatal("removing entry 3 left a ghost: a deletion is not the policy's decision to discard")
	}
	s.Insert(3, 1)
	if got := admitted(t, s, 3); got != s3Small {
		t.Fatalf("the rewritten entry 3 was admitted to queue %d, want the small queue", got)
	}
}

// fillBounded runs the write path of a bounded store against the policy,
// reading every reused key twice so that it earns promotion. A policy's queues
// only reach the proportions it is designed around under a store that is at its
// bound and evicting, so a test about those proportions has to run one.
func fillBounded(t *testing.T, s *S3FIFO, capacity int64, keys, reuse uint64, reads int) {
	t.Helper()
	for id := uint64(1); id <= keys; id++ {
		for s.Cost() >= capacity {
			if len(s.Evict(1)) == 0 {
				t.Fatalf("the policy freed nothing while holding a cost of %d", s.Cost())
			}
		}
		s.Insert(id, 1)
		if reuse == 0 || id%reuse != 0 {
			continue
		}

		for remaining := reads; remaining > 0; remaining-- { // The small queue is held to a tenth of the capacity, and that share is the
			// whole shape of the policy: it is how long a key has to prove itself before it
			// is judged. A store at its bound with reuse in its workload must settle on
			// those proportions and stay there, so this runs the write path a bounded store
			// would run and then reads the queues.
			//
			// It is a tenth in cost and not in entries, because the store's bound is a cost
			// and a policy that counted entries would let one large value displace a
			// hundred small ones.

			s.Access(id)

		}

	}
}

func TestS3FIFOHoldsTheSmallQueueToATenthOfTheCapacity(t *testing.T) {
	const capacity = 1000

	s := NewS3FIFO(Config{Capacity: capacity})
	fillBounded(t, s, capacity, 20000, 3, 2)

	target := s.smallTargetLocked()
	if target != capacity/s3SmallShare {
		t.Fatalf("the small queue's target is %d, want %d", target, capacity/s3SmallShare)
	}
	// One entry over is the ordinary steady state: the small queue is judged
	// when eviction reaches it, which is after the insertion that pushed the
	// store over its bound rather than before.
	if s.smallCost < target || s.smallCost > target+1 {
		t.Errorf("the small queue holds a cost of %d against a target of %d", s.smallCost, target)
	}
	if want := s.Cost() - s.smallCost; s.mainCost != want {
		t.Errorf("the main queue holds a cost of %d, want %d: everything the store holds is in one queue or the other",
			s.mainCost, want)
	}
}

// A scan never reaches the main queue at all. This is the property S3-FIFO is
// chosen for and the one the two-read threshold buys: a pass over cold keys
// gives each of them exactly one sighting, so nothing is promoted, the main
// queue stays exactly as the scan found it, and the whole scan is absorbed by a
// tenth of the cache.
//
// The main queue being empty here is the honest form of that: with no reuse
// anywhere in the workload there is nothing that deserves promotion, so the
// small queue is the cache. A policy that promoted on one sighting would report
// a main queue of nine hundred entries, every one of them read once and never
// wanted again.
func TestS3FIFOKeepsAScanOutOfTheMainQueue(t *testing.T) {
	const capacity = 1000

	s := NewS3FIFO(Config{Capacity: capacity})
	// A scan reads every key it passes, once. Reading none of them would test
	// nothing: a policy that promoted on a single sighting would keep the main
	// queue empty too, because there would be no sighting to promote on.
	fillBounded(t, s, capacity, 20000, 1, 1)

	if s.mainCost != 0 || s.mainN != 0 {
		t.Errorf("the main queue holds %d entries costing %d after a scan that read each of twenty thousand keys once",
			s.mainN, s.mainCost)
	}
	if s.smallCost != s.Cost() {
		t.Errorf("the small queue holds a cost of %d of the policy's %d", s.smallCost, s.Cost())
	}
}

// With no capacity configured the share follows the policy's own size, because
// a store whose bound is expressed in entries somewhere else still needs its
// queues in proportion. Getting this wrong is invisible: a target of zero puts
// the small queue permanently over its share and the policy discards every new
// entry before anything can be read twice, which is FIFO with three queues.
func TestS3FIFOSmallShareFollowsItsOwnSizeWithNoCapacity(t *testing.T) {
	s := NewS3FIFO(Config{})
	for id := uint64(1); id <= 200; id++ {
		s.Insert(id, 1)
	}
	// A tenth, written as a tenth rather than as the constant the code divides
	// by. Restating the implementation's own expression here would keep passing
	// if the share were changed to a half, which is the number the design is
	// actually about: S3-FIFO's argument is that a small admission queue holds
	// entries long enough to see a second read, and a queue holding half the
	// cache does not.
	if got, want := s.smallTargetLocked(), int64(20); got != want {
		t.Fatalf("the small queue's target is %d for 200 entries of cost one, want %d, a tenth", got, want)
	}

	s.Evict(50)
	if got, want := s.smallTargetLocked(), int64(15); got != want {
		t.Errorf("the small queue's target is %d after evicting fifty, want %d: the share is a tenth of what the policy holds now",
			got, want)
	}
}

// Eviction takes from the small queue while it is over its share and from the
// main queue otherwise. That order is what makes the share mean anything: a
// policy that evicted from whichever queue was longer would let the small queue
// grow until it was the cache, and every entry would be judged on one sighting.
func TestS3FIFOEvictsFromTheQueueThatIsOverItsShare(t *testing.T) {
	const capacity = 100

	s := NewS3FIFO(Config{Capacity: capacity})
	fillBounded(t, s, capacity, 2000, 1, 2)

	// Clearing the small queue leaves the state this test is about, which is a
	// main queue with something in it and a small queue holding only entries
	// nobody has read. Left as the fill leaves it, the small queue holds
	// entries that were read twice and would be promoted rather than
	// discarded, which moves cost onto the main queue and says nothing about
	// which queue eviction chose.
	for id, e := range s.entries {
		if e.q == s3Small {
			s.Remove(id)
		}
	}
	if s.mainN == 0 {
		t.Fatal("the main queue is empty, so there is no choice of queue to make")
	}
	for id := uint64(1_000_001); id <= 1_000_030; id++ {
		s.Insert(id, 1)
	}

	target := s.smallTargetLocked()
	if s.smallCost <= target {
		t.Fatalf("the small queue holds a cost of %d against a target of %d, which is not the case this test is about",
			s.smallCost, target)
	}

	before := s.mainCost
	for s.smallCost > target {
		if len(s.Evict(1)) == 0 {
			t.Fatal("the policy freed nothing while the small queue was over its share")
		}
	}
	if s.mainCost != before {
		t.Errorf("the main queue went from a cost of %d to %d while the small queue was over its share",
			before, s.mainCost)
	}

	atShare := s.mainCost
	if len(s.Evict(1)) == 0 {
		t.Fatal("the policy freed nothing once the small queue was at its share")
	}
	if s.mainCost >= atShare {
		t.Errorf("the main queue still holds a cost of %d after an eviction with the small queue at its share",
			s.mainCost)
	}
}

// The ghost queue remembers as many identifiers as the cache holds entries, and
// no more. It is the only structure here that grows with what the policy has
// discarded rather than with what it holds, so an unbounded one would be a
// memory leak that Len and Cost both report as nothing.
func TestS3FIFOGhostQueueIsBoundedByWhatTheCacheHolds(t *testing.T) {
	const capacity = 200

	s := NewS3FIFO(Config{Capacity: capacity})
	for id := uint64(1); id <= 4000; id++ {
		for s.Cost() >= capacity {
			if len(s.Evict(1)) == 0 {
				t.Fatalf("the policy freed nothing while holding a cost of %d", s.Cost())
			}
		}
		s.Insert(id, 1)
	}

	limit := max(len(s.entries), s3MinGhosts)
	if len(s.ghostSet) > limit {
		t.Errorf("the ghost queue remembers %d identifiers for %d entries, want no more than %d",
			len(s.ghostSet), len(s.entries), limit)
	}
	if len(s.ghost) > 2*limit+queueSlack {
		t.Errorf("the ghost queue's slice holds %d slots for %d remembered identifiers",
			len(s.ghost), len(s.ghostSet))
	}
}

// A ghost slot for an identifier the ghost set has forgotten is not merely
// wasted space: it is the mechanism by which the policy forgot a fresh record
// early. The set forgets an identifier when the entry is written again, and the
// slot stays behind; if the entry is later discarded a second time it is
// remembered at a new slot, and the trim then walks the old one first, finds
// the identifier in the set, and forgets the newer record it did not belong to.
// The key is then not admitted to the main queue when it returns.
//
// Measured over a Zipf workload the pre-rebuild code forgot twenty-four records
// early in two hundred thousand requests and lost nine ghost admissions for it.
// The rebuild is what closes it, and this is the property the rebuild
// establishes: everything the ghost queue still lists, the ghost set still
// remembers, and it lists nothing twice.
func TestS3FIFOGhostQueueHoldsNoStaleSlots(t *testing.T) {
	const (
		capacity = 100
		keyspace = 150
	)

	s := NewS3FIFO(Config{Capacity: capacity})
	// The keyspace is half again the capacity so that almost every key the
	// small queue discards is asked for again, which is what leaves a stale
	// slot behind: the returning key comes out of the ghost set and its slot
	// stays in the ghost queue. A keyspace much larger than the cache produces
	// almost no returns, so the ghost queue never carries enough stale slots to
	// be rebuilt and this test would pass against a policy that never rebuilt
	// it at all.
	for i := uint64(1); i <= 100000; i++ {
		id := i%keyspace + 1
		for s.Cost() >= capacity {
			if len(s.Evict(1)) == 0 {
				t.Fatalf("the policy freed nothing while holding a cost of %d", s.Cost())
			}
		}
		if _, ok := s.entries[id]; !ok {
			s.Insert(id, 1)
		}
	}

	seen := make(map[uint64]int, len(s.ghost))
	for _, id := range s.ghost[s.ghostHead:] {
		seen[id]++
		if _, ok := s.ghostSet[id]; !ok {
			t.Fatalf("the ghost queue lists %d, which the ghost set has forgotten: the trim will spend that slot forgetting a record it does not belong to",
				id)
		}
		if seen[id] > 1 {
			t.Fatalf("the ghost queue lists %d twice, so the older slot will forget the newer record", id)
		}
	}
	if len(seen) != len(s.ghostSet) {
		t.Errorf("the ghost queue lists %d identifiers for a set of %d", len(seen), len(s.ghostSet))
	}
}
