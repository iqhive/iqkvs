package evict

import (
	"math"
	"testing"
)

// These tests reach inside the policies because what they protect is not
// visible from outside: a policy's queues are metadata, and a store that is
// leaking metadata still reports the right cost, the right length and the right
// victims right up until it runs out of memory. Len and Cost cannot see it, so
// the test has to.

// A store whose entries leave by deletion or by expiry never fills to its bound
// and so never evicts, which is the ordinary case for a store holding entries
// with a time to live. Nothing then consumes the queue from the front, so every
// insertion used to add sixteen bytes that were never reclaimed, for as long as
// the store ran, in a package whose entire purpose is to bound a store's
// memory.
func TestFIFOQueueDoesNotGrowWhenEntriesAreRemoved(t *testing.T) {
	const inserts = 1 << 14

	f := NewFIFO(Config{Capacity: 1 << 30})

	count := uint64(inserts)
	for id := uint64(0); id < count; id++ {

		f.Insert(id, 1)
		f.Remove(id)

	}

	if f.Len() != 0 || f.Cost() != 0 {
		t.Fatalf("tracking %d entries costing %d after removing every one", f.Len(), f.Cost())
	}
	if got := len(f.q); got > 2*queueSlack {
		t.Errorf("the queue holds %d identifiers after %d insertions and as many removals, want no more than %d",
			got, inserts, 2*queueSlack)
	}
	if got := cap(f.q); got > 8*queueSlack {
		t.Errorf("the queue's array is %d identifiers long, want no more than %d: a queue that is emptied but never shrinks leaks just as surely",
			got, 8*queueSlack)
	}
}

// S3-FIFO keeps three queues of the same shape as FIFO's and reclaims them by
// the same rule, so it fails the same way for the same store: this is the
// expected winner of the bake-off, and a winner that grows without bound on a
// store with a time to live is not one.
func TestS3FIFOQueuesDoNotGrowWhenEntriesAreRemoved(t *testing.T) {
	const inserts = 1 << 14

	s := NewS3FIFO(Config{Capacity: 1 << 30})

	count2 := uint64(inserts)
	for id := uint64(0); id < count2; id++ {

		s.Insert(id, 1)
		s.Remove(id)

	}

	if s.Len() != 0 || s.Cost() != 0 {
		t.Fatalf("tracking %d entries costing %d after removing every one", s.Len(), s.Cost())
	}
	for _, q := range []struct {
		name string
		ids  []uint64
	}{
		{"small", s.small},
		{"main", s.main},
		{"ghost", s.ghost},
	} {
		if got := len(q.ids); got > 2*queueSlack {
			t.Errorf("the %s queue holds %d identifiers after %d insertions and as many removals, want no more than %d",
				q.name, got, inserts, 2*queueSlack)
		}
		if got := cap(q.ids); got > 8*queueSlack {
			t.Errorf("the %s queue's array is %d identifiers long, want no more than %d",
				q.name, got, 8*queueSlack)
		}
	}
}

// A wrapped frequency counter does not degrade this policy, it inverts it: the
// entry the whole store is built around becomes the one entry the policy is
// certain nobody wants, and it is discarded ahead of keys that have never been
// read at all. Halving keeps a counter far from the top of its range in any
// workload with a bounded number of entries, but that is an argument about how
// many entries a caller might hold, and the counter is cheap to make safe
// whatever they hold. Reaching the boundary honestly would take four thousand
// million reads, so the counter is placed there instead.
func TestSampledLFUFrequencyDoesNotWrap(t *testing.T) {
	p := NewSampledLFU(Config{Capacity: 100, Seed: 1})
	p.Insert(1, 1)
	p.entries[p.index[1]].freq = math.MaxUint32
	for id := uint64(2); id <= 5; id++ {
		p.Insert(id, 1)
	}
	p.Access(1)

	victims := p.Evict(1)
	if len(victims) != 1 || victims[0] == 1 {
		t.Fatalf("evicted %v, want any entry but 1, which is the only one anybody has read", victims)
	}
	if got := p.entries[p.index[1]].freq; got != math.MaxUint32 {
		t.Errorf("the counter moved to %d, want it to stay at %d: past the top of the range there is nowhere to go but round",
			got, uint32(math.MaxUint32))
	}
}

// A caller that deletes a key and writes it again leaves the key's old queue
// slot behind, and the key is live, so the rebuild cannot decide that slot is
// dead by asking whether the entry is still there. Every rewrite adds a slot
// for an entry that already has one, and a store that rewrites the same
// thousand keys for a week would carry a queue of every rewrite it had ever
// done while reporting a length of a thousand.
//
// This is the case the rebuild's map exists for. With the duplicate slots left
// in, a queue comes out of a rebuild barely under the length that made it
// rebuild, so it rebuilds again almost at once: sixty-four keys rewritten eight
// thousand times took eight thousand two hundred and sixty-six rebuilds instead
// of two hundred and four, one every four writes rather than one every hundred
// and sixty, and each of them a walk of every slot the policy holds. What the
// queue must come back to is one slot per live entry, so that is what this
// asserts.
func TestQueuesDoNotGrowWhenTheSameKeysAreRewritten(t *testing.T) {
	const (
		keys     = 64
		rewrites = 1 << 14
	)

	f := NewFIFO(Config{Capacity: 1 << 30})
	s := NewS3FIFO(Config{Capacity: 1 << 30})

	count3 := uint64(rewrites)
	for i := uint64(0); i < count3; i++ {

		id := i%keys + 1
		f.Remove(id)
		f.Insert(id, 1)
		s.Remove(id)
		s.Insert(id, 1)

	}

	if f.Len() != keys || s.Len() != keys {
		t.Fatalf("FIFO tracks %d entries and S3-FIFO %d after rewriting %d keys, want %d each",
			f.Len(), s.Len(), keys, keys)
	}
	// Twice the live entries plus the slack is what the rebuild rule allows a
	// queue to reach before it rebuilds, so it is what the queue must stay
	// under afterwards.
	limit := 2*keys + queueSlack
	fifoIDs := make([]uint64, 0, len(f.q))
	for _, e := range f.q[f.head:] {
		fifoIDs = append(fifoIDs, e.id)
	}
	for _, q := range []struct {
		name string
		ids  []uint64
	}{
		{"FIFO's", fifoIDs},
		{"S3-FIFO's small", s.small[s.smallHead:]},
		{"S3-FIFO's main", s.main[s.mainHead:]},
	} {
		if len(q.ids) > limit {
			t.Errorf("%s queue holds %d slots for %d live entries after %d rewrites, want no more than %d",
				q.name, len(q.ids), keys, rewrites, limit)
		}
		seen := make(map[uint64]int, len(q.ids))
		for _, id := range q.ids {
			seen[id]++
			if seen[id] > 1 {
				t.Errorf("%s queue holds %d slots for %d live entries and lists identifier %d twice, so a rebuild will not shorten it below the length that made it rebuild",
					q.name, len(q.ids), keys, id)
				break
			}
		}
	}
}

// The rebuild has to keep every live entry, and exactly one slot for each.
// Nothing else records what the policy holds in order, so a rebuild that
// dropped a live entry would lose an entry the store never evicted and never
// deleted, and Len would go on reporting it until somebody asked for it.
//
// It runs against rewrites specifically, because a rewritten key is the one
// case where a queue holds an identifier twice and the rebuild has to choose
// which copy survives. It is also the case the map-free first pass rests on:
// that pass decides there is no duplicate to hunt for when the slots it kept
// number exactly the entries the policy is tracking, which is only sound while
// every live entry has a slot the pass can keep.
//
// What it deliberately does not assert is where a rewritten key comes back in
// the order. A key that is deleted and written again keeps its old place if its
// old slot is still there and goes to the back if a rebuild has already
// reclaimed it, so its position depends on when the rebuild happened to run.
// That is a real wrinkle in the rebuild and it is recorded rather than pinned:
// pinning it would pin the rebuild's timing, which is not a promise this
// package makes.
func TestRebuildKeepsEveryLiveEntry(t *testing.T) {
	const (
		keys     = 64
		rewrites = 1 << 12
	)

	f := NewFIFO(Config{Capacity: 1 << 30})
	s := NewS3FIFO(Config{Capacity: 1 << 30})

	count4 := uint64(rewrites)
	for i := uint64(0); i < count4; i++ {

		id := i%keys + 1
		f.Remove(id)
		f.Insert(id, 1)
		s.Remove(id)
		s.Insert(id, 1)

	}

	// Churning keys that are not the ones under test forces further rebuilds
	// while the sixty-four sit still. Without this the test could not tell a
	// rebuild that drops a live entry from one that keeps it, because the next
	// rewrite of that key would put it back.
	for id := uint64(1_000_001); id <= 1_000_500; id++ {
		f.Insert(id, 1)
		f.Remove(id)
		s.Insert(id, 1)
		s.Remove(id)
	}

	for _, p := range []struct {
		name   string
		policy Policy
	}{{"FIFO", f}, {"S3-FIFO", s}} {
		victims := p.policy.Evict(1 << 30)
		seen := make(map[uint64]int, keys)
		for _, id := range victims {
			seen[id]++
		}
		if len(victims) != keys || len(seen) != keys {
			t.Errorf("%s evicted %d entries covering %d identifiers, want %d of each: a rebuild must not lose a live entry or hand one back twice",
				p.name, len(victims), len(seen), keys)
		}
		for id := uint64(1); id <= keys; id++ {
			if seen[id] != 1 {
				t.Errorf("%s handed back entry %d %d times, want once", p.name, id, seen[id])
			}
		}
		if p.policy.Len() != 0 || p.policy.Cost() != 0 {
			t.Errorf("%s is tracking %d entries costing %d after evicting every one",
				p.name, p.policy.Len(), p.policy.Cost())
		}
	}
}
