package evict

import "sync/atomic"

// cacheLine is the size of a cache line on every architecture this library
// targets. Two fields on one line are one field as far as the coherence
// protocol is concerned.
const cacheLine = 64

// The read ring's shape. Sixteen stripes is enough that unrelated keys rarely
// share a counter, and sixteen slots per stripe is enough that a burst of reads
// between two evictions is not wholly lost while keeping a drain short: a drain
// reads at most one slot per read that actually happened, capped at the stripe
// depth, so a policy never pays for reads that did not occur.
const (
	ringStripes    = 16
	ringPerStripe  = 16
	ringStripeMask = ringStripes - 1
	ringSlotMask   = ringPerStripe - 1
)

// ringPos is one stripe's position counter, alone on its cache line.
//
// Without the padding, sixteen counters share one line and every read in the
// store contends for it, which is exactly the serialisation the ring exists to
// avoid. TestRingPosOwnsACacheLine keeps the arithmetic honest.
type ringPos struct {
	// n counts the reads pushed into this stripe. It only ever increases; the
	// slot a read lands in is n modulo the stripe depth.
	n atomic.Uint64
	_ [cacheLine - 8]byte
}

// readRing is a lossy record of recent reads.
//
// This is the mechanism the design calls sampled recency recording: a
// read writes its identifier into a striped ring and returns, and the metadata
// that decides eviction is brought up to date later, under the lock a write was
// going to take in any case. A read therefore costs one atomic add and one
// atomic store to a line chosen by the identifier, and no read ever waits for
// another read or for a writer.
//
// It is lossy on purpose. If more than a stripe's depth of reads arrive between
// two drains, the oldest are overwritten and never seen. That loses accuracy in
// a policy's ordering, which costs hit ratio, and it can never lose correctness,
// because the ring holds hints and nothing else: an identifier that is dropped
// is simply an entry that looks colder than it is.
type readRing struct {
	pos   [ringStripes]ringPos
	slots [ringStripes * ringPerStripe]atomic.Uint64
	// drained is the position each stripe had reached when it was last folded
	// into the policy's metadata. It is only ever touched under the policy's
	// lock, so it needs no atomics.
	drained [ringStripes]uint64
}

// mix scatters an identifier so that consecutive identifiers land on different
// stripes. Store identifiers are frequently sequential, and a stripe index
// taken from the low bits of a sequence would put a scanning workload on one
// counter at a time.
func mix(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	return x
}

// push records a read. It is safe to call concurrently with anything.
//
// An identifier of zero is not recorded, because zero is the ring's empty slot
// marker. That costs one entry out of eighteen quintillion the accuracy of its
// recency, which is not worth a second word per slot to avoid.
func (r *readRing) push(id uint64) {
	if id == 0 {
		return
	}
	s := mix(id) & ringStripeMask
	i := r.pos[s].n.Add(1) - 1
	r.slots[s*ringPerStripe+(i&ringSlotMask)].Store(id)
}

// drain calls fn for every read recorded since the last drain, oldest first
// within a stripe, and must be called with the owning policy's lock held.
//
// A stripe whose counter has not moved is skipped after a single atomic load,
// which is what makes draining affordable on a store whose reads are rare or
// concentrated.
func (r *readRing) drain(fn func(id uint64)) {
	for s := range r.pos {
		s := s
		{
			n := r.pos[s].n.Load()
			last := r.drained[s]
			if n == last {
				continue
			}
			// More reads arrived than the stripe can hold, so the oldest are gone
			// and only the last stripeful is still there to be read.
			if n-last > ringPerStripe {
				last = n - ringPerStripe
			}
			for i := last; i < n; i++ {
				if id := r.slots[s*ringPerStripe+int(i&ringSlotMask)].Load(); id != 0 {
					fn(id)
				}
			}
			r.drained[s] = n
		}
	}
}
