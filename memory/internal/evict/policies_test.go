package evict_test

import (
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/evict"
)

// FIFO must ignore reads. It is the bake-off's baseline, and a baseline that
// quietly took recency into account would make every recency-aware policy look
// worth less than it is.
func TestFIFOIgnoresReads(t *testing.T) {
	p := evict.NewFIFO(evict.Config{Capacity: 10})

	count := uint64(5)
	for id := uint64(0); id < count; id++ {

		p.Insert(id, 1)

	}

	for remaining := 100; remaining > 0; remaining-- {

		p.Access(0)

	}

	victims := p.Evict(1)
	if len(victims) != 1 || victims[0] != 0 {
		t.Fatalf("evicted %v, want the oldest entry regardless of reads", victims)
	}
}

// The exact policy must evict exactly the least recently read entry. It is the
// reference the sampled policies' hit ratios are quoted against, so an error
// here would not look like a bug, it would look like the sampled policies being
// unexpectedly good.
func TestLRUEvictsTheLeastRecentlyRead(t *testing.T) {
	p := evict.NewLRU(evict.Config{Capacity: 10})

	count2 := uint64(5)
	for id := uint64(0); id < count2; id++ {

		p.Insert(id, 1)

	}

	p.Access(0)

	victims := p.Evict(1)
	if len(victims) != 1 || victims[0] != 1 {
		t.Fatalf("evicted %v, want entry 1: entry 0 was read after it", victims)
	}
	if victims = p.Evict(3); len(victims) != 3 || victims[2] != 4 {
		t.Fatalf("evicted %v, want 2, 3 then 4 in that order", victims)
	}
	if victims = p.Evict(1); len(victims) != 1 || victims[0] != 0 {
		t.Fatalf("evicted %v, want the entry that was read to survive longest", victims)
	}
}

// CLOCK's reference bit buys an entry one pass of the hand, and that is the
// whole of its approximation to recency: without it the policy is FIFO with
// extra metadata.
func TestCLOCKSparesAReferencedEntry(t *testing.T) {
	p := evict.NewCLOCK(evict.Config{Capacity: 10})

	count3 := uint64(4)
	for id := uint64(0); id < count3; id++ {

		p.Insert(id, 1)

	}

	p.Access(0)

	victims := p.Evict(1)
	if len(victims) != 1 || victims[0] == 0 {
		t.Fatalf("evicted %v, want an entry other than the one that was read", victims)
	}
	// The hand cleared entry 0's bit on the way past, so a second sweep with no
	// further reads must reach it.
	rest := p.Evict(3)
	if !slices.Contains(rest, 0) {
		t.Fatalf("evicted %v, want the reference bit to have been cleared by the first sweep", rest)
	}
}

// Sampled recency must actually be recency: the reads recorded into the ring
// have to reach the entries' timestamps, or the policy is random replacement
// with a sampling cost. The seed is fixed, so this is a statement about the
// policy and not about the day's luck.
func TestApproxLRUPrefersEntriesNobodyReads(t *testing.T) {
	const (
		entries = 200
		hot     = 20
	)

	p := evict.NewApproxLRU(evict.Config{Capacity: entries, Seed: 42})

	count4 := uint64(entries)
	for id := uint64(0);

	// The most recently inserted entries are also the most recently read, which
	// is the case sampling should find easiest.
	id < count4; id++ {

		p.Insert(id, 1)

	}

	for remaining2 := 3; remaining2 > 0; remaining2-- {

		for id := uint64(entries - hot); id < entries; id++ {
			p.Access(id)
		}

	}

	victims := p.Evict(20)
	for _, id := range victims {
		if id >= entries-hot {
			t.Errorf("evicted %d, which was read after every other entry", id)
		}
	}

	var old int
	for _, id := range victims {
		if id < entries/2 {
			old++
		}
	}
	if old < 15 {
		t.Errorf("only %d of %d victims came from the older half; sampling is not seeing recency", old, len(victims))
	}
}

// Sampled frequency must protect what is read often, which is the property that
// makes this policy resist a scan without an admission filter in front of it.
func TestSampledLFUKeepsWhatIsReadOften(t *testing.T) {
	const (
		entries = 100
		hot     = 10
	)

	p := evict.NewSampledLFU(evict.Config{Capacity: entries, Seed: 42})

	count5 := uint64(entries)
	for id := uint64(0); id < count5; id++ {

		p.Insert(id, 1)

	}

	for remaining3 := 8; remaining3 > 0; remaining3-- {

		count6 := uint64(hot)
		for id := uint64(0); id < count6; id++ {

			p.Access(id)

		}

	}

	for _, id := range p.Evict(20) {
		if id < hot {
			t.Errorf("evicted %d, which was read eight times while the others were read none", id)
		}
	}
}

// drainSmallQueue evicts from a full S3-FIFO until everything the small queue
// held has been judged, and reports what was discarded.
func drainSmallQueue(p *evict.S3FIFO) []uint64 {
	victims := make([]uint64, 0, 10)

	for remaining4 := 10; remaining4 > 0; remaining4-- {

		victims = append(victims, p.Evict(5)...)

	}

	return victims
}

// An entry read twice while it sits in the small queue is promoted rather than
// discarded. This is the mechanism that separates S3-FIFO from FIFO, and the
// one the ring's delayed accounting could silently break: if the reads never
// reach the counters, every entry looks unread and the policy degenerates.
func TestS3FIFOPromotesEntriesReadTwice(t *testing.T) {
	p := evict.NewS3FIFO(evict.Config{Capacity: 100})

	count7 := uint64(20)
	for id := uint64(0); id < count7; id++ {

		p.Insert(id, 5)

	}

	p.Access(3)
	p.Access(3)

	if victims := drainSmallQueue(p); slices.Contains(victims, 3) {
		t.Fatalf("evicted %v: entry 3 was read twice and should have moved to the main queue", victims)
	}
}

// One read is not enough to promote, and that threshold is the whole of
// S3-FIFO's admission decision: a scan touches every key it passes exactly
// once, so a policy that promoted on one read would let a scan fill the main
// queue, which is the failure this policy is chosen to survive. The key that
// really is wanted is caught by the ghost queue instead, which
// TestS3FIFOAdmitsAReturningKeyToTheMainQueue covers.
//
// This test exists because promoting on one read passes every other test in
// this file: it is a strictly more generous policy, so nothing that asserts an
// entry survived can see it.
func TestS3FIFOKeepsEntriesReadOnceOutOfTheMainQueue(t *testing.T) {
	p := evict.NewS3FIFO(evict.Config{Capacity: 100})

	count8 := uint64(20)
	for id := uint64(0); id < count8; id++ {

		p.Insert(id, 5)

	}

	p.Access(3)

	if victims := drainSmallQueue(p); !slices.Contains(victims, 3) {
		t.Fatalf("evicted %v: entry 3 was read once, which the small queue must not treat as evidence of reuse", victims)
	}
}

// A key discarded from the small queue and asked for again is admitted straight
// to the main queue. That is what the ghost queue is for: proof of a second
// request at a distance the small queue is too short to observe.
func TestS3FIFOAdmitsAReturningKeyToTheMainQueue(t *testing.T) {
	p := evict.NewS3FIFO(evict.Config{Capacity: 100})

	count9 := uint64(20)
	for id := uint64(0); id < count9; id++ {

		p.Insert(id, 5)

	}

	first := p.Evict(5)
	if len(first) != 1 {
		t.Fatalf("evicted %v, want exactly one entry", first)
	}
	returning := first[0]

	// The store misses, fetches and writes the key again. The ghost queue
	// remembers it, so it must not go back to the small queue where it would be
	// the next thing discarded.
	p.Insert(returning, 5)

	victims := make([]uint64, 0, 10)

	for remaining5 := 10; remaining5 > 0; remaining5-- {

		victims = append(victims, p.Evict(5)...)

	}

	if slices.Contains(victims, returning) {
		t.Fatalf("evicted %v: %d returned from the ghost queue and belongs in the main queue",
			victims, returning)
	}
}

// A ghost is a memory of an entry, not an entry: counting one would make the
// store believe it holds data it has already discarded, and a cost-bounded
// store would then evict live entries to make room for memories.
func TestS3FIFOGhostsAreNotEntries(t *testing.T) {
	p := evict.NewS3FIFO(evict.Config{Capacity: 100})

	count10 := uint64(20)
	for id := uint64(0); id < count10; id++ {

		p.Insert(id, 5)

	}

	if got := len(p.Evict(50)); got == 0 {
		t.Fatal("evicted nothing from a full policy")
	}
	if p.Len() != 10 || p.Cost() != 50 {
		t.Fatalf("holding %d entries costing %d after evicting half, want 10 costing 50", p.Len(), p.Cost())
	}
}

// The store that chooses this policy is one that cannot afford to lose an
// entry, so it must never lose one, whatever it is asked.
func TestRejectNeverEvicts(t *testing.T) {
	p := evict.NewReject(evict.Config{Capacity: 10})

	count11 := uint64(10)
	for id := uint64(0); id < count11; id++ {

		p.Insert(id, 1)
		p.Access(id)

	}

	if victims := p.Evict(1 << 20); victims != nil {
		t.Fatalf("evicted %v", victims)
	}
	if p.Len() != 10 || p.Cost() != 10 {
		t.Fatalf("holding %d entries costing %d, want 10 costing 10", p.Len(), p.Cost())
	}

	p.Remove(4)
	if p.Len() != 9 || p.Cost() != 9 {
		t.Fatalf("holding %d entries costing %d after a deletion, want 9 costing 9", p.Len(), p.Cost())
	}
}

// An overwrite is not a new entry and must not look like one: [evict.Policy]
// says so, and the bake-off depends on it, because a benchmark cell that
// rewrites existing keys is comparing eviction strategies only if every policy
// treats the rewrite alike. Two policies used to move a rewritten entry, one to
// the front of its recency ordering and one up its frequency ordering, and
// nothing here noticed, because no test inserted an identifier twice and then
// asked who was evicted.
func TestOverwriteUpdatesCostAndKeepsPosition(t *testing.T) {
	for _, f := range factories() {
		f := f
		{
			if f.name == "reject" {
				// The policy that never evicts has no ordering to disturb.
				continue
			}
			t.Run(f.name, func(t *testing.T) {
				p := f.make(evict.Config{Capacity: 100, Seed: 3})

				count12 := uint64(3)
				for id := uint64(0); id < count12; id++ {

					p.Insert(id, 1)

				}

				p.Insert(0, 2)

				if p.Len() != 3 || p.Cost() != 4 {
					t.Fatalf("holding %d entries costing %d after rewriting one of three at twice the cost, want 3 costing 4",
						p.Len(), p.Cost())
				}
				victims := p.Evict(1)
				if len(victims) != 1 || victims[0] != 0 {
					t.Fatalf("evicted %v, want entry 0: rewriting it changed its cost and nothing else", victims)
				}
				if p.Cost() != 2 {
					t.Fatalf("holding a cost of %d after discarding the rewritten entry, want 2", p.Cost())
				}
			})
		}
	}
}

// FIFO's only promise is insertion order, and the order lives entirely in one
// slice that is rebuilt whenever the entries that have left outnumber the ones
// that remain. A rebuild that reordered or dropped a live entry would be
// invisible: the policy has nothing else that records the order to disagree
// with it.
func TestFIFOKeepsInsertionOrderAcrossARebuild(t *testing.T) {
	const entries = 300

	p := evict.NewFIFO(evict.Config{Capacity: 1 << 20})

	count13 := uint64(entries)
	for id := uint64(0);

	// Removing two entries in three leaves the queue holding far more
	// identifiers than the policy tracks, which is what makes it rebuild.
	id < count13; id++ {

		p.Insert(id, 1)

	}

	want := make([]uint64, 0, entries/3)

	count14 := uint64(entries)
	for id := uint64(0); id < count14; id++ {

		if id%3 == 0 {
			want = append(want, id)
			continue
		}
		p.Remove(id)

	}

	if got := p.Evict(1 << 20); !slices.Equal(got, want) {
		t.Fatalf("evicted %v, want %v: the survivors must come back in the order they went in", got, want)
	}
}

// Access is called from the store's read path, which is concurrent by
// definition and is the path the whole engine is tuned for. This test runs it
// against the write path under the race detector, because a policy that records
// reads without a lock is only correct if the recording is actually atomic, and
// nothing in the type system says it is.
func TestAccessIsSafeAlongsideWrites(t *testing.T) {
	for _, f := range factories() {
		f := f
		{
			t.Run(f.name, func(t *testing.T) {
				t.Parallel()

				const (
					readers = 4
					steps   = 2000
				)
				p := f.make(evict.Config{Capacity: 200, Seed: 5})

				var (
					wg   sync.WaitGroup
					stop atomic.Bool
				)

				count15 := uint64(readers)
				for r := uint64(0); r < count15; r++ {
					r := r
					wg.Add(1)
					go func() {
						defer wg.Done()
						rng := rand.New(rand.NewSource(int64(r + 1)))
						for !stop.Load() {
							p.Access(uint64(rng.Intn(64)))
						}
					}()

				}

				rng := rand.New(rand.NewSource(int64(99)))

				for remaining6 := steps; remaining6 > 0; remaining6-- {

					id := uint64(rng.Intn(64))
					p.Insert(id, int64(rng.Intn(4))+1)
					if p.Cost() > 200 {
						p.Evict(p.Cost() - 200)
					}
					if rng.Intn(8) == 0 {
						p.Remove(uint64(rng.Intn(64)))
					}

				}

				stop.Store(true)
				wg.Wait()

				if p.Cost() < 0 || p.Len() < 0 {
					t.Fatalf("accounting went negative: %d entries costing %d", p.Len(), p.Cost())
				}
			})
		}
	}
}
