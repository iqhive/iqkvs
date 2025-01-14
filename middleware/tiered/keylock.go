package tiered

import (
	"hash/maphash"
	"sync"
	"sync/atomic"
)

// This file is the lock a key's L1 entry is changed under.
//
// A read that misses L1 fills it with what L2 returned, and anything that
// changes the key's L1 entry while L2 is being read makes that value older
// than what L1 should hold: a write through the store, a removal after an
// operation on L2, an invalidation. A fill that landed after the change put
// the older value back, and L1 served it until the entry went. Under
// write-back it was worse, because until the flush L1's copy of a write is
// what a read consults about it: the fill wrote over a waiting write, a
// removal took one out, and the pending map then said the write was waiting
// for a value L1 did not have, so a read took it to be gone.
//
// So a change this store makes to one key's L1 entry is made under a lock for
// the key, and every such change but a fill is counted. A read takes the count
// before it looks at L1, and the fill it starts writes L1 only if, under the
// lock, the count has not moved and write-back is holding no write for the key;
// a read that joins a fill another read began takes what the fill read only if
// its own count is no higher than that read's (see [Store.fillFromL2]);
// GetAndTouch takes the count before it flushes what write-back is holding, and
// so before it asks L2, and refills L1 on the same terms. A write-through write
// takes the count before it writes L2, and copies its value into L1 only if,
// under the lock, the count has not moved; where it has, a change to the key
// may have been made after the write reached L2, and the write takes the key
// out of L1 instead (see [Store.copyToL1]). A write-back write holds the lock
// from its L1 write to its record in the pending map, and a read that finds a
// write waiting asks L1 again under it.
//
// A change to L1 for keys nobody can name, emptying it or deleting a prefix
// from it, takes no key's lock for the change itself. It counts a change in
// every stripe first (changedEach), or, for a write-back DeletePrefix over an
// L1 that cannot delete by prefix, holds every stripe and counts each as it
// lets go (lockAll and unlockChangedAll).
//
// The locks are striped rather than one for the store, so that a change to one
// key waits on another's L1 round trip only when their keys share a stripe.
// The changes to keys nobody can name are the exception: changedEach waits for
// each stripe in turn, and that write-back DeletePrefix holds every stripe
// while it runs, so that every change to L1 waits for it.

// stripeCount is how many locks the keys share. A power of two, so that a hash
// picks one with a mask.
const stripeCount = 256

// stripe is one lock and a count of the L1 changes made under it.
type stripe struct {
	mu sync.Mutex
	// changes counts the changes to L1 made under mu, for any key in the
	// stripe. It is written under mu and read without it: a read of L1
	// takes it before it looks, and the fill that read starts compares it
	// under mu before writing, so a change made in between is seen; a
	// write-through write takes it before it writes L2, and compares it
	// under mu before copying its value into L1.
	changes atomic.Uint64
}

// changed records a change to L1 for a key in the stripe. The caller holds mu
// and calls it once the change is made, just before releasing mu: a read that
// took the count while the change was being made then sees it move.
func (st *stripe) changed() { st.changes.Add(1) }

// keyLocks is the stripes and the seed that spreads keys over them.
type keyLocks struct {
	seed    maphash.Seed
	stripes [stripeCount]stripe
}

func newKeyLocks() *keyLocks {
	return &keyLocks{seed: maphash.MakeSeed()}
}

// of is the stripe key belongs to.
func (k *keyLocks) of(key string) *stripe {
	return &k.stripes[maphash.String(k.seed, key)&(stripeCount-1)]
}

// lockAll takes every stripe's lock, in order, so that two callers of it
// cannot each hold what the other waits for. A caller holds all of them to
// change L1 for keys it cannot name one by one.
func (k *keyLocks) lockAll() {
	for i := range k.stripes {
		k.stripes[i].mu.Lock()
	}
}

// changedEach counts a change in every stripe, taking each stripe's lock in
// turn rather than all of them at once.
//
// It is for a change to L1 for keys nobody can name, made after it: a fill that
// has already checked the count holds its stripe's lock until it has written,
// so it writes before the count moves and before the change, and one that
// checks afterwards sees the count moved.
func (k *keyLocks) changedEach() {
	for i := range k.stripes {
		st := &k.stripes[i]
		st.mu.Lock()
		st.changed()
		st.mu.Unlock()
	}
}

// unlockChangedAll counts a change in every stripe and releases what lockAll
// took.
func (k *keyLocks) unlockChangedAll() {
	for i := range k.stripes {
		k.stripes[i].changed()
		k.stripes[i].mu.Unlock()
	}
}
