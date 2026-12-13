// Package engine is the seam every in-memory table implementation plugs into.
//
// The design proposes eleven structures for the read-dominated engine
// and eight for the balanced one, to be measured against each other rather than
// chosen. That is only affordable if they share everything except the table:
// one front end handling validation, expiry, statistics and notifications, and
// one narrow interface beneath it. Otherwise each candidate is a separate store
// with its own bugs, and the comparison measures the implementations' maturity
// rather than their designs.
//
// The interface is therefore as small as it can be while still letting the
// front end express every operation in the portable contract. In particular it
// has no Increment, no CompareAndSwap and no Create: all of those are
// read-modify-write under whatever lock or publication protocol the table uses,
// and [Engine.Update] expresses that once.
package engine

import (
	"sync"

	"github.com/iqhive/iqkvs"
)

// Record is one stored entry.
//
// The value is a string rather than a byte slice because stored values are
// immutable: a string cannot be modified by anyone holding it, which is what
// makes it safe to hand out without copying, and it costs one word less than a
// slice header per entry.
type Record struct {
	// Val is the stored value.
	Val string
	// Ver is the entry's revision, increasing with every change to this key.
	Ver uint64
	// Exp is the expiry as nanoseconds since the Unix epoch, or zero for an
	// entry that does not expire.
	//
	// Testing it against zero before consulting a clock is what makes a store
	// with no expiring entries pay nothing for the feature.
	Exp int64
}

// Expired reports whether the record has passed its expiry at time now.
func (r Record) Expired(now int64) bool { return r.Exp != 0 && now >= r.Exp }

// Action says what an update does.
type Action uint8

// The actions an update can take.
const (
	// ActionNone leaves the entry as it is.
	ActionNone Action = iota
	// ActionSet writes the returned record.
	ActionSet
	// ActionDelete removes the entry.
	ActionDelete
)

// UpdateFunc decides what an update does, given the entry's current state.
//
// It runs inside the table's own critical section, so it must be short, must
// not block, and must not call back into the store. Everything a conditional
// write needs is here: whether the key exists, its value and its version. The
// front end builds one of these per operation, so create, replace,
// compare-and-swap, increment and swap are all one code path in the table.
//
// It is given two views of the same slot, and the difference between them is
// why this has three parameters rather than two. cur and found are what an
// operation can see, and are what every condition a caller wrote is evaluated
// against. present is whether the slot is physically occupied, expired entries
// included, and is what a decision about space is taken on: whether this write
// needs a place under a bound, and whether the entry count moves. An entry
// whose deadline has passed and which no sweep has reached is absent to every
// operation and is still holding its slot, so it is the one entry where the two
// answers differ, and it is not rare: it is the state every key in a store with
// a short expiry passes through.
//
// It carries the same pair [Result.PrevPresent] reports afterwards, and it
// carries it here because afterwards is too late for the one decision that has
// to be taken inside the section. A front end that can only see found refuses a
// write that would have reused a slot and needs no room at all, and then has to
// reclaim and try again to get to the answer it should have had first time.
//
// The version of the returned record is assigned by the table, not by this
// function: revisions are the table's to allocate.
type UpdateFunc func(cur Record, found, present bool) (next Record, action Action, err error)

// BatchFunc is [UpdateFunc] for one position of a batch.
//
// It carries the same two views for the same reason, and it carries them per
// key rather than per batch because a batch that names one key twice reaches
// its second occurrence with the slot already filled, or already freed, by its
// first. A table that plans a batch against the state it started from and
// replays only the visible half hands the second occurrence a physical view
// that was true before the batch began, and the front end then counts one
// slot twice or gives one slot back twice; see [Result.PrevPresent].
type BatchFunc func(i int, cur Record, found, present bool) (next Record, action Action, err error)

// ChangeHook is told that a table has applied one change, from inside the
// table's own critical section and before it is released.
//
// It exists because the order a subscriber sees changes in cannot be recovered
// once the lock is gone. A front end that publishes after the table returns is
// racing every other writer of the same key, so two writes to one key reach a
// subscriber in whichever order their publishing goroutines happen to be
// scheduled, and a removal the table published from inside the lock, which is
// what an eviction is, can arrive before the write that created the entry. A
// subscriber rebuilding state from such a stream deletes keys it has never
// seen and keeps values the store has already replaced. Calling this from
// inside the section that serialises the mutations puts the publications in
// the same order as the mutations, which is the only place that order still
// exists.
//
// Implementations call it exactly once for every change they apply, with the
// key and the finished result, and never for an update that decided
// [ActionNone] or that failed. It is called after the change is committed, so
// the result carries the revision the table assigned, which is the thing a
// front end publishing from outside cannot know in time.
//
// It must not block and must not call back into the table. The front end's is
// an append to a bounded ring per subscriber, which is why holding a shard
// across it is affordable; anything that waits would turn subscribing to a
// store into a way of stalling its writers.
type ChangeHook func(key string, res Result)

// Result reports what an update did.
type Result struct {
	// Action is what the update actually did.
	Action Action
	// Prev is the entry as it was, when PrevFound.
	Prev Record
	// PrevFound reports whether the entry existed, and had not expired, before
	// the update.
	PrevFound bool
	// PrevPresent reports whether the slot was physically occupied before the
	// update, expired entries included.
	//
	// It is [UpdateFunc]'s present, reported back out for the front end that
	// has to move a counter by it once the critical section is over. An
	// entry whose deadline has passed and which no sweep has reached is absent
	// to every operation and is still holding its slot, so PrevFound is false
	// for it and this is true. A front end that accounts for occupancy from
	// PrevFound counts such an entry a second time every time it is overwritten
	// and never gives its slot back when it is deleted, and a bound kept
	// against that count refuses writes on room nobody is using.
	//
	// Every table here already knows this: it is what decides whether a set
	// adds the key's bytes and whether a delete removes anything, so reporting
	// it costs a field and no work. enginetest.Run requires it, because a table
	// that left it false would leave a front end's count climbing with no error
	// anywhere to say so.
	PrevPresent bool
	// Next is the entry as it now is, when Action is ActionSet.
	Next Record
}

// Traits describe what a table can do and what it costs, so that the front end
// can build an honest descriptor without knowing which table it has.
type Traits struct {
	// Name identifies the table, for the descriptor's implementation string.
	Name string
	// Ordered means every walk of this table visits keys in bytewise order:
	// Range, and a snapshot's walk where the table has snapshots. It holds
	// after single writes, after deletions, after a plain batch and after an
	// atomic one, and it holds while other goroutines are writing, so there is
	// no arrangement of keys, of partitions or of concurrent operations under
	// which a walk hands back a key smaller than one it has already handed
	// back.
	//
	// It says nothing about time. Whether a walk observes one instant is
	// RangeIsConsistent, which is a separate promise, so a key written while a
	// walk runs may or may not appear in that walk; what it may not do is
	// appear out of order. A table that sets this is held to all of the above
	// by enginetest.Run, which is where the author of the next ordered table
	// finds out what the field committed them to.
	Ordered bool
	// Snapshot means the table is a [Snapshotter], with everything that
	// promises.
	Snapshot bool
	// RangeIsConsistent means Range observes one instant rather than walking a
	// structure that changes underneath it.
	RangeIsConsistent bool
	// BatchIsolated means a concurrent reader never observes an atomic batch
	// half applied.
	//
	// It is false for every table that partitions its data and publishes one
	// partition at a time, which is most of them: the batch is indivisible
	// against other writers, and a reader walking between two publications
	// sees the earlier partitions changed and the later ones not. The
	// descriptor's atomicity is built from this, because a caller who is told
	// several keys change indivisibly will assume they cannot read half of
	// them.
	BatchIsolated bool
	// GCPointersPerEntry is how many pointers the garbage collector traces per
	// entry with this layout.
	//
	// It is computed from the layout rather than measured, because Go exposes
	// no way to count them at run time, and it is reported because it decides
	// how mark time scales with the number of entries.
	GCPointersPerEntry float64
	// MaxEntries is the largest number of entries this table can hold, or zero
	// for no structural limit.
	MaxEntries int64
}

// Engine is a concurrent map from string keys to records.
//
// Implementations are responsible for concurrency, for allocating revisions and
// for whatever publication protocol they use. They are not responsible for
// expiry policy, statistics, notifications, validation or contexts: those live
// once in the front end, so that a new table does not have to reimplement them
// and cannot get them subtly different.
type Engine interface {
	// Hash returns the hash of a key. The front end computes it once and passes
	// it back in, so that a single operation hashes a key exactly once however
	// many table lookups it needs.
	Hash(key string) uint64

	// Get returns the record for a key, or reports that it is absent.
	//
	// It filters expired entries against now but never removes them: a read
	// must not write. An entry whose expiry has passed is invisible from the
	// moment it passes, whatever a background reclaimer has yet to do.
	Get(h uint64, key string, now int64) (Record, bool)

	// Update applies fn to a key under the table's own critical section.
	Update(h uint64, key string, now int64, fn UpdateFunc) (Result, error)

	// UpdateMany applies fn to several keys.
	//
	// When atomic is true, either every update is applied or none is: no
	// concurrent writer can interleave with it, and a failure part way through
	// leaves the table as it was.
	//
	// Whether a concurrent READER can observe the batch half applied is a
	// separate question and is answered per table by Traits.BatchIsolated.
	// Every table here that partitions its data publishes one partition at a
	// time, so a batch spanning two of them is visible in pieces to a reader
	// walking between the publications. The single-lock tables are not. This
	// used to be stated as though every implementation isolated a batch from
	// readers, which was a promise that reached a caller through the
	// descriptor's atomicity field and was not true of the shipping engine.
	//
	// Implementations acquire their locks in a deterministic order so that two
	// concurrent batches cannot deadlock.
	UpdateMany(hs []uint64, keys []string, now int64, fn BatchFunc, atomic bool) ([]Result, error)

	// Range visits every live entry until fn returns false.
	Range(now int64, fn func(key string, r Record) bool)

	// Len returns the number of entries, including any that have expired but
	// not yet been reclaimed.
	Len() int64

	// Bytes returns the bytes of keys held and the bytes of values held,
	// counted apart.
	//
	// They are two numbers rather than one because the front end reports them
	// as two fields, [iqkvs.Stats.KeyBytes] and [iqkvs.Stats.ValueBytes], and a
	// single total can only be put in one of them. It went into the value
	// field, so a caller sizing a value cache was handed the keys as well and a
	// caller reading the key field was handed nothing at all. Every table here
	// already has both numbers in hand at the moment it changes them, since a
	// write knows the key it is writing and the value it is replacing, so
	// counting them apart costs a write that adds or removes a key one more
	// addition and costs an overwrite, which is the common write, nothing.
	//
	// They are returned together rather than by two methods so that the pair a
	// caller reports is one table's answer. A table that keeps its counters per
	// shard sums them here without holding every shard still, so two calls
	// would let a write land between them and let the difference between them
	// come out negative, and the difference is what a caller subtracting one
	// from the other computes.
	//
	// Both take the physical view, which is the view [Engine.Len] takes. An
	// entry whose deadline has passed and which no sweep has reached is
	// invisible to every operation and its key and value are still held, so its
	// bytes are counted here until something reclaims them: the accounting of
	// space follows what is physically there.
	Bytes() (keys, values int64)

	// Clear removes every entry.
	Clear()

	// Fence returns once every change that had already entered this table's
	// critical section has finished publishing its entry where Range can find
	// it.
	//
	// It exists because a claim and the entry it is for are one event to the
	// front end and two events to the table. A front end that keeps a bound
	// claims a place from inside the update callback, which runs in the
	// table's critical section, and the table publishes the entry after that
	// callback returns and before it lets the section go. A whole-store
	// replacement that bars new claims and then walks the table has therefore
	// closed the door on new writes and not on that gap: the walk does not
	// take the section, so it misses the entry, the entry is neither
	// enumerated for removal nor left alone deliberately, and the store
	// finishes over its bound by one place per write that was in the gap.
	//
	// It is a method here rather than a loop in the front end because only a
	// table knows what its sections are. The front end used to probe one key
	// per value of the hash's shard function, which reaches every table that
	// locks per shard and does not reach one that locks per bucket: the
	// bucket-locked table's partitions are a stride over a bucket array that
	// the hash's shard function says nothing about, so a probe per shard left
	// writes to the other buckets of that shard in flight and unseen. A store
	// loaded with an image of exactly its bound while writers created keys
	// settled above that bound on the bucket-locked table and held it on every
	// other kind, which is the difference this method exists to remove.
	// TestALoadWaitsForTheWritesInsideTheTableBeforeItWalks is where that is
	// held for every registered kind.
	//
	// A table that locks per shard implements it as a pass over its shard
	// locks. A table that locks at some other granularity covers that
	// granularity instead. Either way what is promised is the whole table and
	// not the part a shard function happens to name.
	//
	// It makes no change and disturbs no key, and it holds nothing when it
	// returns: what is wanted is each section entered once, not all of them
	// held together, and holding a whole table still for the length of the
	// walk that follows would stall every writer. It is called once per
	// whole-store replacement, which is a lifecycle operation, so a pass over
	// the locks costs nothing worth measuring against the walk it precedes.
	Fence()

	// Shards returns the number of independently locked partitions, which the
	// sweeper uses to reclaim a little at a time rather than stalling
	// everything at once.
	Shards() int

	// SweepShard removes up to budget expired entries from one shard, and
	// reports how many it removed and the earliest expiry still pending in that
	// shard, or zero if none.
	//
	// The pending expiry lets the sweeper skip shards with nothing to do, which
	// is what makes sweeping affordable when most entries never expire.
	//
	// One goroutine at a time per shard. Sweeping runs concurrently with reads
	// and writes, and implementations are built for that, but two sweeps of the
	// same shard at once are not supported: a table that reconciles the pending
	// expiry against writers who moved it during the walk does so with state
	// that one sweeper consumes, and a second sweeper holding the same snapshot
	// finds that state already spent and can publish a hint that strands an
	// entry for ever. The front end runs a single sweeper over the shards in
	// turn, and this says so rather than leaving it as something a caller has
	// to infer from one implementation's comment.
	SweepShard(shard int, now int64, budget int, onExpire func(key string, r Record)) (reclaimed int, next int64)

	// ExpireKeys removes the named entries, and only those of them whose
	// deadline has really passed at now, and reports how many it removed.
	//
	// It is the targeted half of reclamation, and the reason it exists is that
	// SweepShard is the untargeted half. A sweep of a shard finds expired
	// entries by walking every entry in it, so what it costs is decided by how
	// many entries the shard holds and not by how many of them have expired.
	// Something that already knows which keys are due, which is what a
	// reclamation strategy that is told a deadline when the write happens
	// knows, can only spend that knowledge if the table will act on a key. That
	// is what this is for, and without it every strategy reclaims by the same
	// walk and differs from every other only in when it asks for one.
	//
	// A key is removed only when the table itself finds it expired. The caller
	// names keys it believes are due from a record kept outside the table's
	// critical section, so between the belief and this call the entry may have
	// been rewritten with a later deadline, made permanent, deleted or evicted.
	// Every one of those is ordinary, and every one of them leaves the entry
	// exactly as it is rather than removing it.
	//
	// onExpire is called with the record as it was, from inside the section
	// that removes it, exactly as SweepShard's is, so an entry reclaimed this
	// way reaches a subscriber in the same order as one the walk found.
	//
	// shard is the partition the front end filed the keys under, which it
	// computes the way every table here computes its own: hash.Shard of the
	// key's hash over Shards(). A table partitioned that way may therefore take
	// that one partition's lock and look no further, which is what keeps a
	// copy-on-write table to one republication per pass instead of one per key.
	// A table whose partitions are something else, a stride over buckets that
	// move when it resizes say, ignores it and looks each key up. Either way
	// what decides whether a key goes is the table finding it and finding it
	// expired, so a table that ignores the hint is correct and merely slower.
	//
	// It does not update the earliest pending expiry a shard reports. That hint
	// is a lower bound that every table here is already willing to leave too
	// early, and correcting it after a targeted removal would mean the walk
	// this exists to avoid. Leaving it early costs a later sweep one pass that
	// finds nothing; raising it would strand an entry for ever.
	ExpireKeys(shard int, now int64, keys []string, onExpire func(key string, r Record)) (reclaimed int)

	// SetChangeHook installs the front end's publication hook, or removes it
	// when fn is nil.
	//
	// It is called once, before the table is shared with anything else, so
	// implementations store it in a plain field rather than paying for an
	// atomic on every write. Calling it on a table that is already in use is a
	// data race.
	//
	// Every table has to implement it rather than only the ones a caller
	// watches, because which table a store runs on is a configuration choice
	// and the order a subscriber sees changes in must not be one. A table that
	// accepts the hook and never calls it is the same defect as one that never
	// took it, and it is the harder one to notice.
	SetChangeHook(fn ChangeHook)

	// Traits describes the table.
	Traits() Traits

	// Stats adds the table's own counters to a snapshot.
	Stats(dst *iqkvs.Stats)

	// Close releases whatever the table holds.
	Close()
}

// Fence enters and leaves one critical section, which is what a table whose
// partitions each have a lock does for each of them to implement
// [Engine.Fence].
//
// The section is empty because entering it is the whole of the work. A writer
// that held this lock when the caller barred new writes has let it go by the
// time this returns, and a writer that takes it afterwards is barred, so the
// partition holds nothing unpublished either way. The lock is released before
// the next one is taken, because what is wanted is each section entered once
// and not all of them held together; holding a whole table still for the
// length of the walk that follows would stall every writer on it.
//
// It is a function here rather than a line repeated in every table so that the
// reason the section is empty is written down once.
func Fence(mu sync.Locker) {
	mu.Lock()
	mu.Unlock() //nolint:staticcheck // SA2001: an empty section is the point, and the paragraph above says why.
}

// Snapshotter is implemented by tables that can produce a point-in-time view.
//
// Not every table can. A copy-on-write table gets it almost free, because a
// published generation is already immutable; a table that mutates in place
// cannot offer it without copying everything. The capability is advertised only
// where it is real.
type Snapshotter interface {
	// Snapshot returns a view of the table as it is now. The view is unaffected
	// by later writes, and must be released when it is no longer needed.
	//
	// The view is one state the table was in, across every partition: it never
	// holds a write without one that completed before that write began, nor
	// part of an atomic batch. A table that publishes per partition has to hold
	// every writer off while it collects them, because a collection that runs
	// beside the writers joins partitions from different moments. Writer locks
	// are taken in ascending order, which is the order an atomic batch takes
	// them in, so the two cannot deadlock.
	//
	// Those locks rule out calling it from anything a table runs inside a critical
	// section: an [UpdateFunc], a [BatchFunc], a [ChangeHook] or a
	// reclamation's callback.
	Snapshot() Snapshot
}

// Snapshot is a point-in-time view of a table.
type Snapshot interface {
	// Get returns the record for a key as of the snapshot.
	Get(h uint64, key string, now int64) (Record, bool)
	// Range visits every live entry as of the snapshot.
	Range(now int64, fn func(key string, r Record) bool)
	// Len returns the number of entries in the snapshot.
	Len() int64
	// Release drops the view.
	//
	// A snapshot keeps whatever it was taken from alive. Holding one for a long
	// time on a store that is being written to keeps every superseded
	// generation in memory, which is the retention hazard the documentation
	// warns about, seen from the other side.
	Release()
}
