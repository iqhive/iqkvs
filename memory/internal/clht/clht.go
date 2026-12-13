// Package clht implements the cache-line hash table: B-D in the
// design's register.
//
// The balanced baseline, B-A, locks a whole shard to write one key. Its write
// throughput is therefore bounded by the shard count and not by the core count:
// sixty-four shards will not scale past sixty-four writers however many cores
// are available, and raising the shard count raises the memory and the sweep
// cost without ever removing the bound. This table moves the lock into the
// bucket. There are as many buckets as the table is large, so two writes to
// different keys almost never contend, and the granularity grows with the store
// rather than being chosen in advance.
//
// # The bucket
//
// A bucket is exactly one cache line, so a probe touches one line and never
// straddles two. Sixty-four bytes buy one eight-byte metadata word, one
// eight-byte overflow pointer and forty-eight bytes of entry references at
// eight bytes each. That is six entries per bucket. Six is not a round number
// and the design is not padded to make it one: it is what is left when the lock
// and the chain pointer have been paid for. TestBucketIsOneCacheLine pins it.
//
// The metadata word carries a one-byte tag per slot in its low forty-eight
// bits, the lock in bit forty-eight and the moved marker in bit forty-nine. A
// tag is the fingerprint the hash package derives from bits twenty-four to
// thirty-one of the key's hash: the bucket index takes the low bits and the
// accounting stripe takes fewer still, so the three uses of one hash carry
// different information until a table reaches sixteen million buckets. A tag is
// never zero, so zero means an empty slot and no separate occupancy bitmap is
// needed, and a probe loads one word and rejects about two hundred and
// fifty-four of every two hundred and fifty-five non-matching slots without
// touching a key.
//
// # The lock is an atomic bit, not a mutex
//
// A [sync.Mutex] is eight bytes, and eight bytes is one entry reference. Putting
// a mutex in the bucket would leave forty bytes for references and cost the
// design a sixth of its capacity per line, permanently, on every bucket in the
// table. The lock is therefore a single bit of the metadata word, which is a
// word the operation has to load anyway, so it costs nothing at all.
//
// What that gives up is real and is stated here rather than discovered later.
// The bit is a spin lock: a waiter burns processor time instead of parking, and
// a waiter cannot inherit priority or be handed the lock fairly. That is the
// right trade only because the critical section is short and bounded, which is
// itself a contract the seam imposes: [engine.UpdateFunc] must not block. A
// waiter yields its processor after a short spin so that a lock holder which has
// been descheduled still makes progress on one core, but a caller that violates
// the seam's contract and blocks inside an update will burn a core here where it
// would have parked under B-A.
//
// # What a read costs
//
// A read takes no lock and performs no read-modify-write on shared memory,
// which is the whole point: B-A's read lock is an atomic increment on a line
// every reader on every core writes to, so B-A's readers slow each other down in
// proportion to the read rate. Here a read is plain loads.
//
// Concretely a read loads the metadata word, which pulls in the bucket's cache
// line; masks the six tags against the key's fingerprint; for each match loads
// the slot's entry pointer, which is in the line already loaded; and follows it
// to the entry, which is a second line. There it compares the cached hash before
// the key, so the key's own bytes, a third line, are touched only when the full
// hash already agreed.
//
// So a miss whose bucket holds no matching tag costs one line, a hit costs two
// plus the key, and neither costs a single atomic read-modify-write or any
// write to shared memory. The second line is the price of the indirection, and
// the indirection is not optional: a key and a record are forty-eight bytes, so
// storing them in the line would leave room for exactly one entry per bucket.
//
// # Publication
//
// An entry is immutable once published. A write allocates a new entry and
// installs the pointer; it never modifies one a reader might be holding. That is
// what makes the lock-free read sound: a reader that loads a slot pointer holds
// a value that cannot change under it, so there is no need for a sequence lock,
// a version counter or a retry.
//
// The slot pointer alone decides whether an entry is there, and the tag is only
// a hint about where to look. An insert stores the tag first and the pointer
// second; a delete clears the pointer first and the tag second. A tag whose
// pointer is nil is therefore an ordinary state, and everything that follows a
// tag must treat it as an empty slot.
//
// The tag cannot be the deciding store, because a reader loads the metadata word
// once and then works from that copy. One that loaded it before a delete still
// holds the key's tag when the key is created again in the same slot. Were the
// pointer stored first, that reader would return the new entry while a read
// starting later found no tag and missed it: a write seen and then unseen.
//
// With the pointer deciding, every miss has an instant to belong to. A reader
// whose copy lacks the tag loaded it before the pointer was stored, or after a
// delete had already removed the pointer. A key deleted from one slot and
// created in another, in the same bucket or further along the chain, can be
// missed in both, but only by a reader that passed the new slot before the
// create and reached the old one after the delete, and the key was absent in
// between. That holds when one atomic batch deletes and creates the key too,
// because readers are not isolated from a batch.
//
// Go's sync/atomic operations are sequentially consistent, so store order is all
// the ordering this needs.
//
// An entry never moves within its chain while it is live. There is no
// compaction and no backward shift, because either would let a reader that has
// already passed a slot miss a key that was present throughout. A deleted slot
// simply becomes empty, and an empty slot stops nothing: the probe scans the
// whole chain. That is why this table has no tombstones to reclaim, unlike an
// open-addressed one.
//
// # Cooperative resize and the MOVED marker
//
// A generation is a power-of-two array of buckets. When one generation runs out
// of room it publishes a successor and the entries move across cooperatively,
// bucket by bucket, driven by the writers that are already there.
//
// The protocol is:
//
//  1. A writer that had to allocate an overflow bucket checks the generation's
//     overflow count. Past one overflow bucket per four buckets the generation
//     is judged full, and the writer publishes a successor of twice the size in
//     the generation's next pointer. Only one generation change may be in
//     flight, which is what resizeMu serialises; a writer that cannot take it
//     immediately does not wait, because a resize one write later is as good.
//  2. Migration is claimed in chunks. Any writer that sees a successor migrates
//     a few buckets before returning, so the move is paid for by write traffic
//     in bounded pieces rather than by one unlucky writer stalling for the
//     length of the table.
//  3. Migrating a bucket takes its lock, copies every entry in its chain into
//     the successor under the successor bucket's lock, sets the moved bit while
//     still holding the lock, and releases. Because the marker is set after the
//     copy and under the lock, a writer either got the lock first, in which case
//     its write is in the bucket and is copied, or gets it after, in which case
//     it sees the marker and retries in the successor. No write can be lost
//     between the two.
//  4. Once the marker is set the bucket is immutable for ever. No writer
//     touches it again, which is what lets a reader trust what it finds there.
//  5. When the last bucket has been migrated the successor becomes the current
//     generation. The old array stays reachable only through readers still
//     walking it, and is collected when they finish.
//
// A writer that meets a moved bucket releases the lock, helps with a chunk of
// the migration and retries in the successor. A single-key reader that meets a
// moved bucket follows the successor pointer and starts again there, and
// because the marker means the bucket is frozen, no read is ever served from a
// bucket that a writer may still change after the read observed it unmoved.
//
// A reader that meets a moved bucket mid-walk, which is to say Range, does
// something different, and this is the part of the protocol worth stating
// plainly. It cannot simply keep reading the old bucket, because writes for
// those keys have gone to the successor since the freeze and Range would report
// values that have been superseded and miss keys that were added. It cannot
// restart, because it has already yielded entries. So it descends: bucket i of a
// moved generation is replaced in the walk by the successor buckets that bucket
// i's keys can have gone to, which for a doubling are i and i plus the old
// bucket count, and the descent repeats if those are moved too. The mapping is
// exact, so the walk still visits every entry exactly once, and a key that was
// present throughout is found either in the old bucket, which is frozen with the
// key still in it, or in the successor. This is why the walk never takes a lock
// and never blocks a resize.
//
// # What this design gives up
//
// An allocation and an indirection per write. Every write allocates a
// fifty-six-byte entry, which Go rounds to a sixty-four-byte size class, and
// every read that reaches a key follows a pointer to it. B-A stores its records
// inside the map's own buckets and pays neither. This design cannot: a bucket is
// a cache line and a key with its record is forty-eight bytes of it.
//
// Ordering. Keys come back from Range in bucket order, which is hash order,
// which is no order at all.
//
// A consistent Range. The walk holds nothing, so a write to a bucket it has
// already passed is invisible to it and a write to one it has not reached yet is
// not. It observes many instants, and Traits says so.
//
// Snapshots. There is no published immutable generation to hand out. The
// buckets are mutated in place under their own locks, so a snapshot would have
// to copy the whole table, and this engine does not claim a capability it would
// have to fake.
//
// Fair waiting. See the note on the lock above: a contended bucket is spun on,
// not queued for.
//
// A shared line per write, for the accounting the seam requires. Len, Bytes and
// the revision are all counters, and a counter is an atomic read-modify-write on
// a line other writers touch, so two writes to different buckets do not contend
// for a lock but do contend for an accounting stripe. The stripes are therefore
// spread over at least sixty-four cache lines, which is the baseline's default
// shard count, so this design's residual write contention is at worst what B-A
// pays for its locking alone. It is not zero, and a design free to omit Len
// would be faster than this one.
//
// Memory when the table is sparse. A bucket costs sixty-four bytes whether it
// holds six entries or none, and the table grows to keep the overflow rate
// down, so a table at a quarter occupancy is spending about eighty-five bytes
// of index per entry. B-A's Go maps shrink their overhead as they fill and this
// does not.
//
// Batch atomicity across a resize. An atomic batch takes every bucket lock it
// needs, in ascending bucket order so that two batches cannot deadlock, and it
// must find all of them unmoved. If any has been migrated it releases
// everything, migrates the rest of its own buckets itself so that all of its
// keys are on the same side of the marker, and retries in the successor. So a
// batch racing a resize is retried, pays for a bounded piece of that resize,
// and a pathological write rate could in principle retry it more than once. It
// cannot livelock: a generation change is serialised and finite, so the retry
// always ends.
//
// Isolation of a batch from a reader. Holding every bucket lock keeps other
// writers out for the length of the batch, and a reader takes no lock at all,
// which is the design's whole premise. So a reader can see one of the batch's
// keys after it was written and another before: the batch is indivisible to
// writers and not to readers, and a reader can observe it half applied. The
// seam's wording, that the whole batch is invisible until it completes, is
// stronger than this table provides. Providing it would mean either stopping
// readers on the batch's buckets or publishing the batch behind a single
// pointer every read has to load first, and that is the read cost this design
// exists to remove, so the cost is stated here instead of being paid.
package clht

import (
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/testhook"
)

// cacheLine is the line size this layout packs against. A bucket is built to
// fill exactly one, so a probe of six slots touches exactly one line.
const cacheLine = 64

// slotsPerBucket is how many entries share a bucket.
//
// Sixty-four bytes, less the eight-byte metadata word and the eight-byte
// overflow pointer, leaves forty-eight bytes for eight-byte entry references.
// The answer is six. It is not rounded up, because rounding it up would mean
// giving up either the lock or the chain, and it is not rounded down, because
// the eight bytes would be padding.
const slotsPerBucket = 6

// entryBytes is the size of one heap-allocated entry.
//
// It is stated as a constant because it is what a write costs beyond the value
// itself, and because the layout test holds the constant to the struct. Go
// rounds the allocation up to its sixty-four-byte size class, so a write
// actually reserves sixty-four.
const entryBytes = 56

// gcPointersPerEntry is how many pointers the collector traces per live entry.
//
// One slot reference in the bucket, and the entry's two string headers, the key
// and the value. The record's version and expiry are integers and the cached
// hash is an integer, so they are invisible to the collector. The number is
// derived from the layout by TestGCPointersPerEntryMatchesTheLayout, which
// counts the pointer words in the structures rather than trusting this line.
//
// It excludes the bucket array's own pointer words, which are seven per bucket
// and are nil wherever a slot is empty: they are scanned but not traced, and
// they are a cost of the index rather than of an entry. The package
// documentation says what they amount to.
const gcPointersPerEntry = 3

// The metadata word packs the six tags, the lock and the moved marker.
const (
	// tagBits is how many bits one slot's tag occupies.
	tagBits = 8
	// tagMaskAll covers the six tags, which are the low forty-eight bits.
	tagMaskAll = uint64(1)<<(tagBits*slotsPerBucket) - 1
	// lockBit is the bucket's lock. It is a bit rather than a mutex because a
	// mutex would cost this design one entry per cache line.
	lockBit = uint64(1) << 48
	// movedBit says the bucket has been migrated and is frozen for ever.
	movedBit = uint64(1) << 49
)

// spinMask is how many failed acquisitions a waiter makes before yielding.
//
// Yielding matters more than spinning does. Without it a waiter on a
// single-processor run can spin against a lock holder that the scheduler has
// descheduled, and neither makes progress; with it the holder is rescheduled
// and finishes. Sixteen is short enough that an uncontended handover is not
// delayed and long enough that an ordinary critical section is not paid for
// with a scheduler round trip.
const spinMask = 15

// migrateChunk is how many buckets one helper moves before returning to its own
// work.
//
// The whole point of a cooperative resize is that no single operation pays for
// the table. Eight buckets is at most forty-eight entries rehashed, which is
// bounded work an ordinary writer can absorb, and a table of any size is
// finished by the write traffic that is already flowing.
const migrateChunk = 8

// growAt is the overflow density that declares a generation full.
//
// Growth is triggered by overflow pressure rather than by an entry count,
// deliberately. An entry count means a single shared counter incremented by
// every insert, which is exactly the contended cache line this design exists to
// remove. Overflow buckets are allocated rarely, so counting them is cold, and
// they measure the thing that actually hurts: a chain that a probe has to walk.
// One overflow bucket per four is reached at about eight tenths of capacity for
// six-slot buckets.
const growAt = 4

// minBuckets is the smallest generation, so that a tiny table still spreads its
// keys over several locks.
const minBuckets = 8

// minStripes is the smallest number of accounting stripes.
//
// It is deliberately larger than a small shard count. The point of a per-bucket
// lock is that two writers to different keys do not touch the same line, and a
// single shared counter would undo that whatever the lock granularity was.
// Sixty-four is the baseline's default shard count, so this design's accounting
// is at worst as contended as B-A's locking, and its locking is far better.
const minStripes = 64

// entry is one published key and record.
//
// It is immutable once its pointer is installed. That is what makes a read
// lock-free: a reader holding this pointer holds a value nothing will change.
// The hash is cached so that a migration places every entry again without
// hashing a key, and so that a tag match is confirmed by an integer comparison
// before a string comparison.
type entry struct {
	key  string
	rec  engine.Record
	hash uint64
}

// bucket is one cache line: six entry references, a chain pointer and the word
// that carries the tags, the lock and the moved marker.
//
// Only the head of a chain is locked or marked. An overflow bucket's metadata
// word carries tags alone, because the head's lock covers the whole chain.
type bucket struct {
	meta  atomic.Uint64
	next  atomic.Pointer[bucket]
	slots [slotsPerBucket]atomic.Pointer[entry]
}

// tagAt returns the tag metadata word m holds for slot i.
//
//nolint:gosec // the shift selects one byte and the conversion keeps exactly that byte, which is the whole point of a tag.
func tagAt(m uint64, i int) uint8 { return uint8(m >> (tagBits * i)) }

// withTag returns m with slot i's tag replaced by t.
func withTag(m uint64, i int, t uint8) uint64 {
	return m&^(uint64(0xff)<<(tagBits*i)) | uint64(t)<<(tagBits*i)
}

// lock takes the bucket's lock, counting a contention against c if it has to
// wait.
//
// Writers waiting for a lock is this design's failure mode, as it is B-A's, and
// it is counted rather than left to be inferred from tail latency. The count is
// per stripe so that counting it does not create a contended line of its own.
func (b *bucket) lock(c *counters) {
	counted := false
	for spins := 0; ; spins++ {
		m := b.meta.Load()
		if m&lockBit == 0 {
			if b.meta.CompareAndSwap(m, m|lockBit) {
				return
			}
			continue
		}
		if !counted {
			c.contentions.Add(1)
			counted = true
		}
		if spins&spinMask == spinMask {
			runtime.Gosched()
		}
	}
}

// unlock releases the bucket.
//
// A plain store is enough because only the holder writes the metadata word:
// every other writer is trying to compare-and-swap from an unlocked value,
// which cannot succeed while the lock bit is set, and readers only load.
func (b *bucket) unlock() { b.meta.Store(b.meta.Load() &^ lockBit) }

// moved reports whether the bucket has been migrated.
func (b *bucket) moved() bool { return b.meta.Load()&movedBit != 0 }

// counters holds one accounting stripe's totals on a cache line of its own.
//
// A stripe is not a lock and it is not a sweep partition. It exists because the
// seam demands Len, Bytes and a revision per write, and a counter is an atomic
// read-modify-write on a shared line: the very cost this design removes from the
// baseline's read path would come straight back on its write path if every
// writer in the table incremented the same one. There are therefore at least
// [minStripes] of them, independently of how many sweep partitions the caller
// asked for.
//
// A key's stripe is the low bits of its hash, so it never changes when the table
// doubles, and it never changes when a key moves between generations either.
// That is what makes the totals correct across a resize without the migration
// having to touch them.
type counters struct {
	n atomic.Int64
	// keyBytes and valBytes are the bytes of keys and of values this stripe
	// holds, counted apart because the front end reports them as two numbers;
	// see [engine.Engine.Bytes]. An overwrite moves only the second of them.
	keyBytes atomic.Int64
	valBytes atomic.Int64
	rev      atomic.Uint64
	// minExp is the earliest expiry the stripe is known to hold, or zero for a
	// stripe the sweeper can skip entirely.
	minExp atomic.Int64
	// raced is the mailbox a writer leaves its expiry in for a sweep that is
	// already walking, and it is what makes minExp safe to zero at all. It holds
	// the earliest expiry recorded since a sweep last drained it, or zero. See
	// noteExpiry and publishExpiry.
	raced       atomic.Int64
	probes      atomic.Uint64
	contentions atomic.Uint64
	// There is no trailing padding because the eight words above fill exactly
	// one cache line, so the next stripe's counters already start on a fresh
	// one; TestCountersAreOneCacheLine is what says so. A ninth counter here
	// would put two stripes' accounting on one line, and then counting a
	// contention would create one.
}

// noteExpiry records that this stripe now holds an entry due at exp, so that
// the sweeper knows to come back for it.
//
// The mailbox is written before the hint, and that order is the whole defence
// against a sweep that is already walking. A sweep decides what the hint should
// be from what its walk saw, and it cannot have seen an entry written into a
// bucket it has already passed. The hint alone gives it nothing to notice,
// because a writer whose expiry is not earlier than the hint leaves the hint
// exactly as the walk found it, so the walk's compare-and-swap still succeeds
// and zeroes a stripe that holds a pending entry: the partition then reports
// nothing due for ever and the entry is never reclaimed.
//
// Writing the mailbox first closes that. Either the sweep reads this expiry out
// of the mailbox after its walk, or it read the mailbox before this writer
// touched it, in which case it had already published its answer to the hint and
// the lowering below is applied to that answer rather than to a value the sweep
// is about to overwrite.
func (c *counters) noteExpiry(exp int64) {
	for {
		r := c.raced.Load()
		if r != 0 && r <= exp {
			// An earlier expiry is already in the mailbox, so it covers this one
			// too and this writer has nothing to add. The mailbox only ever
			// falls between one sweep and the next, which is what lets a writer
			// stop here rather than announcing itself.
			break
		}
		if c.raced.CompareAndSwap(r, exp) {
			break
		}
	}
	c.lowerExpiry(exp)
}

// lowerExpiry lowers the stripe's earliest pending expiry to exp if exp is
// earlier, so that the sweeper can skip stripes with nothing to do.
func (c *counters) lowerExpiry(exp int64) {
	for {
		cur := c.minExp.Load()
		if cur != 0 && cur <= exp {
			return
		}
		if c.minExp.CompareAndSwap(cur, exp) {
			return
		}
	}
}

// generation is one bucket array.
//
// The read-mostly half comes first and is padded away from the resize
// bookkeeping, because a resize writes claimed and done from every helper at
// once and a reader loads the bucket slice and the mask on every operation.
// Sharing a line would make a resize slow down every read in the table.
type generation struct {
	buckets []bucket
	mask    uint64
	// discard says a migration into this generation drops entries instead of
	// copying them, which is how Clear reuses the move protocol: every bucket
	// is frozen, nothing arrives, and in-flight operations retry into an empty
	// table rather than into an orphan.
	discard bool
	_       [cacheLine - 33]byte

	next      atomic.Pointer[generation]
	claimed   atomic.Int64
	done      atomic.Int64
	overflows atomic.Int64
	_         [cacheLine - 32]byte
}

// newGeneration returns an empty generation of n buckets.
func newGeneration(n int, discard bool) *generation {
	//nolint:gosec // n is a power of two at least minBuckets, so n-1 is positive and fits.
	return &generation{buckets: make([]bucket, n), mask: uint64(n - 1), discard: discard}
}

// Config configures a cache-line hash table.
type Config struct {
	// Shards is the number of sweep partitions, rounded up to a power of two.
	//
	// It is not the write concurrency: that is the bucket count, which grows
	// with the store rather than being chosen here. Nor is it the number of
	// accounting lines, which is at least [minStripes] however few partitions
	// are asked for. All it decides is how finely the sweeper can reclaim.
	Shards int
	// Hasher supplies the hash. A nil hasher means a randomly seeded one.
	Hasher ihash.Hasher
	// ExpectedEntries sizes the first generation, so that a store whose size is
	// known does not pay for the resizes on the way up.
	ExpectedEntries int
}

// Table is a hash table whose lock granularity is one cache line.
type Table struct {
	cur    atomic.Pointer[generation]
	hasher ihash.Hasher
	// stripes are the accounting lines, at least minStripes of them.
	stripes []counters
	// stripeMask selects a stripe from a hash.
	stripeMask uint64
	// shards is the number of sweep partitions the caller asked for. A stripe
	// belongs to the sweep partition its low bits name, and a bucket does too,
	// because both are the low bits of the same hash.
	shards  int
	resizes atomic.Uint64
	// resizeMu serialises the publication of a successor generation, so that at
	// most one move is ever in flight. It is not on any operation's path: a
	// writer that cannot take it immediately declines to start a resize.
	resizeMu sync.Mutex

	// onChange is the front end's publication hook. It is called from inside
	// the section a change is applied in, because the order a subscriber needs
	// only exists in there; see [engine.ChangeHook]. Nil when nothing is
	// subscribed to the table, which is a plain field rather than an atomic
	// because it is installed before the table is shared.
	onChange engine.ChangeHook
}

// New returns a cache-line hash table.
func New(cfg Config) *Table {
	shards := roundUpPow2(max(cfg.Shards, 1))
	h := cfg.Hasher
	if h == nil {
		h = ihash.NewMaphash()
	}

	buckets := minBuckets
	if cfg.ExpectedEntries > 0 {
		// Sized so that the first generation is about as full as the growth
		// rule would let it become, rather than resizing immediately.
		buckets = roundUpPow2(cfg.ExpectedEntries/slotsPerBucket + 1)
	}
	buckets = max(buckets, shards, minBuckets)
	stripes := max(shards, minStripes)

	t := &Table{
		hasher:     h,
		stripes:    make([]counters, stripes),
		stripeMask: uint64(stripes - 1),
		shards:     shards,
	}
	t.cur.Store(newGeneration(buckets, false))
	return t
}

// roundUpPow2 returns the smallest power of two at least n.
func roundUpPow2(n int) int {
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

// Hash returns the hash of a key.
func (t *Table) Hash(key string) uint64 { return t.hasher.String(key) }

// stripeFor returns the accounting stripe for a hash.
func (t *Table) stripeFor(h uint64) *counters { return &t.stripes[h&t.stripeMask] }

// stripeAt returns an accounting stripe for a bucket index, for the paths that
// have a bucket rather than a key: a migration and a batch. It only has to be
// spread, not exact, because a contention count is summed over every stripe.
func (t *Table) stripeAt(idx int) *counters { return &t.stripes[idx&(len(t.stripes)-1)] }

// Get returns the record for a key.
//
// It takes no lock and writes nothing. See the package documentation for what
// it costs.
func (t *Table) Get(h uint64, key string, now int64) (engine.Record, bool) {
	tag := ihash.Fingerprint(h)

	for g := t.cur.Load(); g != nil; {
		head := &g.buckets[h&g.mask]
		m := head.meta.Load()
		if m&movedBit != 0 {
			// The bucket is frozen and every later write for this key went to
			// the successor, so reading here would serve a superseded value.
			g = g.next.Load()
			continue
		}
		// Where a test parks a reader holding a metadata word that is about to
		// go stale. It compiles to nothing without the test-hook build tag.
		testhook.At("clht.get.tags")
		for b := head; b != nil; {
			for i := range slotsPerBucket {
				if tagAt(m, i) != tag {
					continue
				}
				e := b.slots[i].Load()
				if e != nil && e.hash == h && e.key == key {
					if e.rec.Expired(now) {
						return engine.Record{}, false
					}
					return e.rec, true
				}
			}
			b = b.next.Load()
			if b != nil {
				m = b.meta.Load()
			}
		}
		return engine.Record{}, false
	}
	return engine.Record{}, false
}

// findLocked returns the bucket and slot holding key, and the entry there.
//
// The caller must hold the head bucket's lock. It reports how many slots it
// examined, which is what Stats sums as the probe length.
func findLocked(head *bucket, h uint64, key string, tag uint8) (holder *bucket, slot int, e *entry, probes uint64) {
	for b := head; b != nil; b = b.next.Load() {
		m := b.meta.Load()
		for i := range slotsPerBucket {
			probes++
			if tagAt(m, i) != tag {
				continue
			}
			cand := b.slots[i].Load()
			if cand != nil && cand.hash == h && cand.key == key {
				return b, i, cand, probes
			}
		}
	}
	return nil, 0, nil, probes
}

// placeLocked stores e in the first free slot of the chain, extending it if
// every slot is taken. The caller must hold the head bucket's lock.
//
// The pointer goes last because it is the store that makes the entry visible: a
// reader may already hold this slot's tag from an entry since deleted, and would
// otherwise return the new one before a later reader could find it. A new
// overflow bucket is reachable only through its link, so there the link is the
// store that decides, and the order in which the bucket is filled does not
// matter as long as it is filled first.
func placeLocked(g *generation, head *bucket, e *entry) {
	tag := ihash.Fingerprint(e.hash)
	for b := head; ; {
		m := b.meta.Load()
		for i := range slotsPerBucket {
			if tagAt(m, i) == 0 {
				b.meta.Store(withTag(m, i, tag))
				// Where a test parks a writer between the two stores.
				testhook.At("clht.place")
				b.slots[i].Store(e)
				return
			}
		}
		next := b.next.Load()
		if next == nil {
			fresh := &bucket{}
			fresh.slots[0].Store(e)
			fresh.meta.Store(uint64(tag))
			b.next.Store(fresh)
			g.overflows.Add(1)
			return
		}
		b = next
	}
}

// clearLocked empties a slot. The caller must hold the head bucket's lock.
//
// The pointer goes first so that it decides a delete as it decides an insert:
// from that store on every reader misses, whether or not it still holds the tag.
// Clearing the tag afterwards only frees the slot. The slot is left empty rather
// than tombstoned, and the entry is not moved, because moving a live entry within
// a chain is how a reader loses a key that was present throughout.
func clearLocked(b *bucket, slot int) {
	b.slots[slot].Store(nil)
	b.meta.Store(withTag(b.meta.Load(), slot, 0))
}

// Update applies fn to a key under the bucket's own lock.
func (t *Table) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	g := t.cur.Load()
	for {
		head := &g.buckets[h&g.mask]
		head.lock(t.stripeFor(h))
		if head.moved() {
			head.unlock()
			g = t.advance(g)
			continue
		}
		res, err := t.applyLocked(g, head, h, key, now, fn)
		head.unlock()

		// Help the move along afterwards, outside the bucket lock, so that the
		// migration is paid for by the write traffic in bounded pieces.
		if g.next.Load() != nil {
			t.migrateSome(g)
		}
		return res, err
	}
}

// applyLocked performs one update with the head bucket's lock held.
func (t *Table) applyLocked(g *generation, head *bucket, h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	st := t.stripeFor(h)
	tag := ihash.Fingerprint(h)
	holder, slot, old, probes := findLocked(head, h, key, tag)
	st.probes.Add(probes)

	// Two views of the same entry. One whose expiry has passed and which no
	// sweep has reached is absent to every operation and is still occupying
	// space: old and present are what is physically there and drive the removal
	// and the byte accounting, cur and found are what an operation can see and
	// drive the callback and the result. Collapsing them counts a key twice on
	// every overwrite of an expired entry and skips the deletion of one
	// entirely.
	present := old != nil
	var prev engine.Record
	if present {
		prev = old.rec
	}
	cur, found := prev, present
	if found && cur.Expired(now) {
		cur, found = engine.Record{}, false
	}

	next, action, err := fn(cur, found, present)
	if err != nil {
		return engine.Result{}, err
	}

	res := engine.Result{Action: action, Prev: cur, PrevFound: found, PrevPresent: present}
	switch action {
	case engine.ActionSet:
		next.Ver = st.rev.Add(1)
		fresh := &entry{key: key, rec: next, hash: h}
		switch {
		case present:
			// The key is already there, so the tag is already right and the
			// slot is simply repointed at a new immutable entry. Keeping the
			// stored key string means an overwrite does not change which string
			// the table retains.
			fresh.key = old.key
			holder.slots[slot].Store(fresh)
		default:
			placeLocked(g, head, fresh)
			st.n.Add(1)
			st.keyBytes.Add(int64(len(key)))
		}
		st.valBytes.Add(int64(len(next.Val)) - int64(len(prev.Val)))
		res.Next = next
		if next.Exp != 0 {
			st.noteExpiry(next.Exp)
		}
		t.maybeGrow(g)

	case engine.ActionDelete:
		if present {
			clearLocked(holder, slot)
			st.n.Add(-1)
			st.keyBytes.Add(-int64(len(old.key)))
			st.valBytes.Add(-int64(len(prev.Val)))
		}

	case engine.ActionNone:
	}
	// Published before the stripe is released, so that this change and every
	// other change to this key reach a subscriber in the order the stripe
	// applied them; see [engine.ChangeHook].
	t.publishChangeLocked(key, res)
	return res, nil
}

// maybeGrow publishes a successor generation when this one has grown too many
// overflow buckets.
//
// It declines rather than waits when another generation change is in flight,
// because a resize one write later is as good and blocking a writer here would
// put the resize on the write path.
func (t *Table) maybeGrow(g *generation) {
	if g.next.Load() != nil || g.overflows.Load() < int64(len(g.buckets)/growAt) {
		return
	}
	if !t.resizeMu.TryLock() {
		return
	}
	defer t.resizeMu.Unlock()
	if t.cur.Load() != g || g.next.Load() != nil {
		return
	}
	g.next.Store(newGeneration(len(g.buckets)*2, false))
}

// advance helps with the move out of g and returns the generation to retry in.
func (t *Table) advance(g *generation) *generation {
	t.migrateSome(g)
	if next := g.next.Load(); next != nil {
		return next
	}
	return g
}

// migrateSome claims a chunk of buckets, moves them, and installs the successor
// once the last one is done.
func (t *Table) migrateSome(g *generation) {
	next := g.next.Load()
	if next == nil {
		return
	}
	n := int64(len(g.buckets))
	for range migrateChunk {
		if g.claimed.Load() >= n {
			return
		}
		i := g.claimed.Add(1) - 1
		if i >= n {
			return
		}
		t.migrateBucket(g, next, int(i))
		if g.done.Add(1) == n {
			t.cur.CompareAndSwap(g, next)
			if !next.discard {
				// Clear moves generations too, and counting it as a resize
				// would tell an operator the table is growing when it is not.
				t.resizes.Add(1)
			}
			return
		}
	}
}

// migrateBucket moves one bucket's chain into the successor and freezes it.
//
// The marker is set after every entry has been copied and while the lock is
// still held, which is the whole safety argument: a writer either takes the lock
// before this does and has its write copied, or takes it afterwards, sees the
// marker and retries in the successor.
func (t *Table) migrateBucket(g, next *generation, i int) {
	head := &g.buckets[i]
	head.lock(t.stripeAt(i))
	defer head.unlock()

	if head.moved() {
		return
	}
	for b := head; b != nil; b = b.next.Load() {
		m := b.meta.Load()
		for s := range slotsPerBucket {
			if tagAt(m, s) == 0 {
				continue
			}
			e := b.slots[s].Load()
			if e == nil {
				continue
			}
			if next.discard {
				// Clear reuses this move, and the entries it drops are
				// subtracted here rather than by zeroing the totals when it
				// finishes. Zeroing would also erase whatever a writer that had
				// already retried into the new generation had counted, and that
				// writer's entry is still there.
				st := t.stripeFor(e.hash)
				st.n.Add(-1)
				st.keyBytes.Add(-int64(len(e.key)))
				st.valBytes.Add(-int64(len(e.rec.Val)))
				continue
			}
			t.reinsert(next, e)
		}
	}
	head.meta.Store(head.meta.Load() | movedBit)
}

// reinsert places an already-published entry in the successor generation.
//
// Nothing is counted here: a move changes where an entry is, not how many there
// are or how many bytes they hold.
func (t *Table) reinsert(next *generation, e *entry) {
	head := &next.buckets[e.hash&next.mask]
	head.lock(t.stripeFor(e.hash))
	placeLocked(next, head, e)
	head.unlock()
}

// UpdateMany applies fn to several keys.
//
// An atomic batch is indivisible with respect to other writers, and not with
// respect to readers: reads take no lock here, so one can fall between two of
// the batch's stores and see it half applied. See the package documentation.
func (t *Table) UpdateMany(hs []uint64, keys []string, now int64, fn engine.BatchFunc, atomicBatch bool) ([]engine.Result, error) {
	results := make([]engine.Result, len(keys))

	if !atomicBatch {
		for i, k := range keys {
			r, err := t.Update(hs[i], k, now, func(cur engine.Record, found, present bool) (engine.Record, engine.Action, error) {
				return fn(i, cur, found, present)
			})
			if err != nil {
				return results, err
			}
			results[i] = r
		}
		return results, nil
	}

	g := t.cur.Load()
	for {
		order := lockOrder(g, hs)
		for _, idx := range order {
			g.buckets[idx].lock(t.stripeAt(idx))
		}

		moved := false
		for _, idx := range order {
			if g.buckets[idx].moved() {
				moved = true
				break
			}
		}
		if moved {
			// Released in reverse order, mirroring acquisition.
			for _, idx := range slices.Backward(order) {
				g.buckets[idx].unlock()
			}
			// The marker is per bucket and the retry is per batch, so retrying
			// in the successor with only some of these buckets migrated would
			// carry a key whose own bucket is still live: the batch would insert
			// it into the successor while its old entry is still there and still
			// what every read returns, which is two entries for one key, a lost
			// write and totals that are over by one for ever. So the batch
			// migrates the rest of its own buckets before it retries, and every
			// one of its keys is then on the same side of the marker. That is at
			// most one bucket per distinct bucket the batch touches, which is
			// bounded work in the same way a helper's chunk is.
			if next := g.next.Load(); next != nil {
				for _, idx := range order {
					t.migrateBucket(g, next, idx)
				}
			}
			g = t.advance(g)
			continue
		}

		err := t.applyBatchLocked(g, hs, keys, now, fn, results)
		for _, idx := range slices.Backward(order) {
			g.buckets[idx].unlock()
		}
		// A batch fills buckets exactly as single writes do, so it has to be
		// able to declare the generation full; a store written only in batches
		// would otherwise never grow.
		t.maybeGrow(g)
		if g.next.Load() != nil {
			t.migrateSome(g)
		}
		return results, err
	}
}

// lockOrder returns the distinct bucket indices a batch touches, ascending.
//
// Ascending is what makes two concurrent batches safe: a cycle needs two
// holders each waiting on a bucket the other holds, and a common order makes
// that impossible. A migration takes an old bucket and then a successor bucket,
// never the other way round, so it cannot close a cycle with a batch either.
func lockOrder(g *generation, hs []uint64) []int {
	order := make([]int, 0, len(hs))
	for _, h := range hs {
		//nolint:gosec // the mask is the bucket count less one, and the bucket count is the length of a slice.
		idx := int(h & g.mask)
		if !slices.Contains(order, idx) {
			order = append(order, idx)
		}
	}
	slices.Sort(order)
	return order
}

// applyBatchLocked decides every update before making any of them, so that a
// rejected batch leaves no trace and no reader sees a partial one.
func (t *Table) applyBatchLocked(g *generation, hs []uint64, keys []string, now int64, fn engine.BatchFunc, results []engine.Result) error {
	type planned struct {
		cur   engine.Record
		next  engine.Record
		found bool
		// present is what is physically in the slot, which the batch plans
		// alongside the visible view for the reason the single-key path does.
		present bool
		action  engine.Action
	}
	plan := make([]planned, len(keys))

	for i, k := range keys {
		head := &g.buckets[hs[i]&g.mask]
		_, _, old, _ := findLocked(head, hs[i], k, ihash.Fingerprint(hs[i]))

		var cur engine.Record
		present := old != nil
		found := present
		if found {
			cur = old.rec
		}
		if found && cur.Expired(now) {
			cur, found = engine.Record{}, false
		}
		// A batch sees its own earlier writes, so the state fn is shown is the
		// state after everything already planned for this key.
		for j := range i {
			if keys[j] != k {
				continue
			}
			switch plan[j].action {
			case engine.ActionSet:
				cur, found, present = plan[j].next, true, true
			case engine.ActionDelete:
				cur, found, present = engine.Record{}, false, false
			case engine.ActionNone:
			}
		}

		next, action, err := fn(i, cur, found, present)
		if err != nil {
			return err
		}
		plan[i] = planned{cur: cur, next: next, found: found, present: present, action: action}
	}

	for i, k := range keys {
		h := hs[i]
		st := t.stripeFor(h)
		head := &g.buckets[h&g.mask]
		results[i] = engine.Result{Action: plan[i].action, Prev: plan[i].cur, PrevFound: plan[i].found, PrevPresent: plan[i].present}

		switch plan[i].action {
		case engine.ActionSet:
			// Looked up again rather than remembered, because an earlier entry
			// in this batch may have created or removed this very key.
			holder, slot, old, _ := findLocked(head, h, k, ihash.Fingerprint(h))
			rec := plan[i].next
			rec.Ver = st.rev.Add(1)
			fresh := &entry{key: k, rec: rec, hash: h}
			switch {
			case old != nil:
				fresh.key = old.key
				holder.slots[slot].Store(fresh)
				st.valBytes.Add(int64(len(rec.Val)) - int64(len(old.rec.Val)))
			default:
				placeLocked(g, head, fresh)
				st.n.Add(1)
				st.keyBytes.Add(int64(len(k)))
				st.valBytes.Add(int64(len(rec.Val)))
			}
			results[i].Next = rec
			if rec.Exp != 0 {
				st.noteExpiry(rec.Exp)
			}

		case engine.ActionDelete:
			holder, slot, old, _ := findLocked(head, h, k, ihash.Fingerprint(h))
			if old != nil {
				clearLocked(holder, slot)
				st.n.Add(-1)
				st.keyBytes.Add(-int64(len(old.key)))
				st.valBytes.Add(-int64(len(old.rec.Val)))
			}

		case engine.ActionNone:
		}
		// Inside the batch's own locks, for the reason the single-key path
		// publishes inside the stripe's: a key changed by a batch is a key
		// changed, and a subscriber that saw batch and single writes in an
		// order nothing decided would have no ordering at all.
		t.publishChangeLocked(k, results[i])
	}
	return nil
}

// Range visits every live entry.
//
// It takes no lock at all, so it never blocks a writer, a writer never blocks
// it, and the callback may touch the store without deadlocking against the walk.
// What it gives up for that is consistency: it observes each bucket at a
// different instant, so a write to a bucket it has passed is invisible and a
// write to one it has not reached is not. It does not miss a key that was
// present throughout, because a bucket is frozen when it is migrated and the
// walk descends into the successor when it meets a frozen one.
func (t *Table) Range(now int64, fn func(string, engine.Record) bool) {
	g := t.cur.Load()
	for i := range g.buckets {
		if !t.rangeBucket(g, i, now, fn) {
			return
		}
	}
}

// rangeBucket yields one bucket's chain, descending into the successor
// generation if the bucket has been migrated. It reports whether to continue.
//
// The descent is exact rather than approximate. A doubling sends bucket i's keys
// to successor buckets i and i plus the old bucket count, and nowhere else,
// because the bucket index is the low bits of the hash and the successor's mask
// is the old mask with one more bit. Walking exactly those buckets therefore
// visits every entry that was in bucket i once, and no entry from any other
// bucket at all.
func (t *Table) rangeBucket(g *generation, i int, now int64, fn func(string, engine.Record) bool) bool {
	head := &g.buckets[i]
	if head.moved() {
		next := g.next.Load()
		if next == nil {
			return true
		}
		for j := i; j < len(next.buckets); j += len(g.buckets) {
			if !t.rangeBucket(next, j, now, fn) {
				return false
			}
		}
		return true
	}

	for b := head; b != nil; b = b.next.Load() {
		m := b.meta.Load()
		for s := range slotsPerBucket {
			if tagAt(m, s) == 0 {
				continue
			}
			e := b.slots[s].Load()
			if e == nil || e.rec.Expired(now) {
				continue
			}
			if !fn(e.key, e.rec) {
				return false
			}
		}
	}
	return true
}

// Len returns the number of entries, including any that have expired but not
// yet been reclaimed.
func (t *Table) Len() int64 {
	var n int64
	for i := range t.stripes {
		n += t.stripes[i].n.Load()
	}
	return n
}

// Bytes returns the bytes of keys and of values held, counted apart.
//
// The counters are loaded one after another with no lock, so the pair describes
// no single instant of the whole table, which is the looseness [Table.Len]
// already has.
func (t *Table) Bytes() (keys, values int64) {
	for i := range t.stripes {
		keys += t.stripes[i].keyBytes.Load()
		values += t.stripes[i].valBytes.Load()
	}
	return keys, values
}

// Clear removes every entry.
//
// It reuses the move protocol rather than swapping the bucket array out from
// under whoever is in it: a successor that discards is published, every bucket
// is frozen, and an operation already inside the old generation finds the marker
// and retries in the empty table instead of writing into an orphan nobody will
// ever read.
//
// The totals are decremented entry by entry as the buckets are discarded rather
// than zeroed at the end, so that a writer which retried into the new generation
// while this ran keeps its entry counted. What is left behind is a stale
// earliest-expiry hint on a stripe whose entries have gone, which costs one
// sweep that finds nothing and then corrects itself.
func (t *Table) Clear() {
	t.resizeMu.Lock()
	defer t.resizeMu.Unlock()

	g := t.drainLocked()
	g.next.Store(newGeneration(len(g.buckets), true))
	for t.cur.Load() == g {
		t.migrateSome(g)
		runtime.Gosched()
	}
}

// drainLocked finishes any move already in flight and returns the settled
// generation. The caller must hold resizeMu, which is what makes it terminate:
// no new move can start while it runs.
func (t *Table) drainLocked() *generation {
	g := t.cur.Load()
	for g.next.Load() != nil {
		t.migrateSome(g)
		runtime.Gosched()
		g = t.cur.Load()
	}
	return g
}

// Shards returns the number of sweep partitions.
//
// It is not the write concurrency and it is not the number of accounting lines.
// Writes are serialised per bucket, and there are as many buckets as the table
// is large, which is the point of this design.
func (t *Table) Shards() int { return t.shards }

// Fence waits for the writes already inside this table to finish publishing.
//
// One pass over the bucket locks, and not over the sweep partitions, because a
// bucket is where this table's critical section is. A partition here is a
// stride over the bucket array, so a partition holds as many buckets as the
// table is large divided by the partition count, and a fence that entered one
// section per partition would leave every other bucket of that partition
// unvisited. The front end used to do exactly that, by probing one key per
// value of the hash's shard function, and this table was the one it did not
// reach: a store bounded at a few thousand, loaded with an image of exactly
// its bound while writers created keys, settled above the bound, because the
// writes in the buckets no probe reached were still in flight when the load
// took its count. Which is why the question is asked of the table and not of
// the hash; see
// [engine.Engine.Fence].
//
// Every generation from the current one forward is covered, because a write
// that entered an older one holds that bucket's lock and a migration cannot
// finish while it does: a bucket is migrated under its own lock, and the
// successor is published only once every bucket has been. So a write in a
// generation this pass no longer starts from has already been copied into one
// it does reach.
//
// Nothing is held when this returns, and no key is disturbed: a lock taken and
// released changes no entry, no count and no revision.
func (t *Table) Fence() {
	for g := t.cur.Load(); g != nil; g = g.next.Load() {
		for i := range g.buckets {
			b := &g.buckets[i]
			b.lock(t.stripeAt(i))
			b.unlock()
		}
	}
}

// SweepShard reclaims expired entries from one shard.
//
// A shard's buckets and a shard's stripes are both a fixed stride through their
// arrays, because a bucket index, a stripe index and a shard index are all the
// low bits of the same hash and all three counts are powers of two with the
// shard count the smallest. So one partition is swept without looking at any
// other partition's buckets or disturbing any other partition's totals.
//
// A partition is swept by one goroutine at a time, which is how the front end
// drives it. Two sweeps of one partition at once would each consume the mailbox
// the other needs to see, and an entry written behind both walks would then wait
// for the next write on its stripe rather than for the next sweep.
func (t *Table) SweepShard(idx int, now int64, budget int, onExpire func(string, engine.Record)) (int, int64) {
	// Snapshotted before the walk, not after, so that publishExpiry can tell a
	// stripe nobody touched from one a writer lowered while the walk ran. That
	// is only half of what stops an expiry being lost, because a writer whose
	// expiry is not earlier than the hint leaves no trace in it at all; the
	// mailbox publishExpiry folds in is the other half. An expiry that is lost
	// is an entry that is never reclaimed, and nothing in the store would ever
	// explain the space.
	before := make([]int64, 0, len(t.stripes)/t.shards)
	var earliest int64
	for j := idx; j < len(t.stripes); j += t.shards {
		e := t.stripes[j].minExp.Load()
		before = append(before, e)
		if e != 0 && (earliest == 0 || e < earliest) {
			earliest = e
		}
	}
	if earliest == 0 || earliest > now {
		return 0, earliest
	}

	s := sweep{now: now, budget: budget, onExpire: onExpire, stripes: t.stripes, mask: t.stripeMask}
	g := t.cur.Load()
	for i := idx; i < len(g.buckets); i += t.shards {
		s.bucket(g, i)
	}

	return s.reclaimed, publishExpiry(t.stripes, idx, t.shards, before, s.next)
}

// ExpireKeys removes the named entries whose deadline has really passed.
//
// The shard index is ignored. This table's partitions are strides over a bucket
// array that is rebuilt when the table grows, so a key does not stay in the
// partition the front end filed it under and the hint would send a lookup to
// the wrong one; see [engine.Engine.ExpireKeys]. Each key is located from its
// own hash instead, which is what every other path here does.
//
// A key at a time under its own head bucket's lock, which is the granularity
// this table locks at anyway.
func (t *Table) ExpireKeys(_ int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	reclaimed := 0
	for _, k := range keys {
		if t.expireOne(t.hasher.String(k), k, now, onExpire) {
			reclaimed++
		}
	}
	return reclaimed
}

// expireOne removes one entry if its deadline has really passed, and reports
// whether it did.
//
// It follows a moved bucket into the successor generation exactly as
// [Table.Update] does, because a reclamation that gave up on a bucket the
// resize had frozen would leave the entry for ever.
func (t *Table) expireOne(h uint64, key string, now int64, onExpire func(string, engine.Record)) bool {
	g := t.cur.Load()
	for {
		head := &g.buckets[h&g.mask]
		st := t.stripeFor(h)
		head.lock(st)
		if head.moved() {
			head.unlock()
			g = t.advance(g)
			continue
		}

		holder, slot, old, probes := findLocked(head, h, key, ihash.Fingerprint(h))
		st.probes.Add(probes)
		if old == nil || !old.rec.Expired(now) {
			head.unlock()
			return false
		}
		if onExpire != nil {
			onExpire(old.key, old.rec)
		}
		clearLocked(holder, slot)
		// Charged back to the entry's own stripe, which is the one that counted
		// it when it was written.
		st.n.Add(-1)
		st.keyBytes.Add(-int64(len(old.key)))
		st.valBytes.Add(-int64(len(old.rec.Val)))
		head.unlock()
		return true
	}
}

// publishExpiry records what a completed walk found as the partition's earliest
// pending expiry, and returns it.
//
// The walk covered the whole partition, so what it found supersedes what was
// there. What it did not see is a writer that arrived behind it, and losing
// that writer's expiry is how an entry stops being reclaimable: the partition
// reports nothing pending, the sweeper never comes back, and the space is held
// by an entry no operation can see. There are two ways such a writer shows
// itself and both are honoured here.
//
// A writer whose expiry was earlier than the hint lowered the hint, so the
// compare-and-swap fails and the writer's value is kept and reported instead.
//
// A writer whose expiry was not earlier left the hint exactly as the walk found
// it, so the compare-and-swap succeeds and there is nothing in the hint to
// notice. That writer is in the mailbox, which is why the mailbox is folded in
// whether the compare-and-swap succeeded or not, and drained with a
// compare-and-swap of its own so that a writer arriving between the reading and
// the draining keeps its place in it.
//
// Conservative in the safe direction: the mailbox may hold the expiry of an
// entry the walk did reclaim, and the worst case of that is a partition swept
// once more than it needed to be.
func publishExpiry(stripes []counters, idx, stride int, before []int64, found int64) int64 {
	next := found
	for k, j := 0, idx; j < len(stripes); k, j = k+1, j+stride {
		s := &stripes[j]
		s.minExp.CompareAndSwap(before[k], found)
		if r := s.raced.Load(); r != 0 {
			s.lowerExpiry(r)
			s.raced.CompareAndSwap(r, 0)
		}
		if e := s.minExp.Load(); e != 0 && (next == 0 || e < next) {
			next = e
		}
	}
	return next
}

// sweep is one SweepShard call's running state, gathered so that the recursion
// through migrated buckets does not need six parameters.
type sweep struct {
	stripes   []counters
	onExpire  func(string, engine.Record)
	mask      uint64
	now       int64
	budget    int
	reclaimed int
	next      int64
}

// note records an expiry that was not reclaimed, so the sweeper comes back.
func (s *sweep) note(exp int64) {
	if s.next == 0 || exp < s.next {
		s.next = exp
	}
}

// bucket reclaims from one bucket's chain, descending into the successor
// generation if the bucket has been migrated.
func (s *sweep) bucket(g *generation, i int) {
	head := &g.buckets[i]
	head.lock(&s.stripes[i&(len(s.stripes)-1)])
	if head.moved() {
		head.unlock()
		next := g.next.Load()
		if next == nil {
			return
		}
		for j := i; j < len(next.buckets); j += len(g.buckets) {
			s.bucket(next, j)
		}
		return
	}
	defer head.unlock()

	for b := head; b != nil; b = b.next.Load() {
		m := b.meta.Load()
		for slot := range slotsPerBucket {
			if tagAt(m, slot) == 0 {
				continue
			}
			e := b.slots[slot].Load()
			if e == nil || e.rec.Exp == 0 {
				continue
			}
			if !e.rec.Expired(s.now) || s.reclaimed >= s.budget {
				s.note(e.rec.Exp)
				continue
			}
			if s.onExpire != nil {
				s.onExpire(e.key, e.rec)
			}
			clearLocked(b, slot)
			m = b.meta.Load()
			// Charged back to the entry's own stripe, which is the one that
			// counted it when it was written.
			st := &s.stripes[e.hash&s.mask]
			st.n.Add(-1)
			st.keyBytes.Add(-int64(len(e.key)))
			st.valBytes.Add(-int64(len(e.rec.Val)))
			s.reclaimed++
		}
	}
}

// SetChangeHook installs the front end's publication hook.
func (t *Table) SetChangeHook(fn engine.ChangeHook) { t.onChange = fn }

// publishChangeLocked hands the front end a change this table has just applied,
// while the section that applied it is still held.
//
// An update that decided nothing changed nothing, so it is not a change and is
// not published: a subscriber told about a compare-and-swap that did not swap
// would record a write that never happened.
func (t *Table) publishChangeLocked(key string, res engine.Result) {
	if t.onChange != nil && res.Action != engine.ActionNone {
		t.onChange(key, res)
	}
}

// Traits describes this table.
func (t *Table) Traits() engine.Traits {
	return engine.Traits{
		Name:    "cache-line hash table with cooperative resize",
		Ordered: false,
		// Snapshots would mean copying the whole table, because the buckets are
		// mutated in place. The capability is not claimed, and there is no
		// Snapshotter method to claim it with.
		Snapshot: false,
		// The walk holds no lock, so it sees one instant per bucket rather than
		// one instant overall.
		RangeIsConsistent: false,
		// This table publishes one partition at a time, so a reader walking
		// between two publications sees the earlier ones changed and the
		// later ones not. The batch is still indivisible against other
		// writers; it is readers it is not isolated from.
		BatchIsolated:      false,
		GCPointersPerEntry: gcPointersPerEntry,
	}
}

// Stats adds this table's counters to a snapshot.
//
// Read-side probes are deliberately not counted. Counting them would put an
// atomic increment on a shared line into the read path, which is exactly the
// cost this design removes from B-A, so ProbeLengthSum here is the write path's
// probes alone and says so.
func (t *Table) Stats(dst *iqkvs.Stats) {
	var contentions, probes uint64
	for i := range t.stripes {
		contentions += t.stripes[i].contentions.Load()
		probes += t.stripes[i].probes.Load()
	}
	dst.ShardLockContentions = contentions
	dst.ProbeLengthSum = probes
	dst.Resizes = t.resizes.Load()
	//nolint:gosec // a count of allocated overflow buckets is never negative.
	dst.OverflowBuckets = uint64(t.cur.Load().overflows.Load())
	dst.IndexBytes = int64(len(t.cur.Load().buckets)) * cacheLine
	dst.GCPointersPerEntry = gcPointersPerEntry
}

// Close releases the table.
func (t *Table) Close() {}

var _ engine.Engine = (*Table)(nil)
