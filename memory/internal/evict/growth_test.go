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
