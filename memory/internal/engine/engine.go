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
// The version of the returned record is assigned by the table, not by this
// function: revisions are the table's to allocate.
type UpdateFunc func(cur Record, found bool) (next Record, action Action, err error)

// Result reports what an update did.
type Result struct {
	// Action is what the update actually did.
	Action Action
	// Prev is the entry as it was, when PrevFound.
	Prev Record
	// PrevFound reports whether the entry existed, and had not expired, before
	// the update.
	PrevFound bool
	// Next is the entry as it now is, when Action is ActionSet.
	Next Record
}

// Traits describe what a table can do and what it costs, so that the front end
// can build an honest descriptor without knowing which table it has.
type Traits struct {
	// Name identifies the table, for the descriptor's implementation string.
	Name string
	// Ordered means Range visits keys in bytewise order.
	Ordered bool
	// Snapshot means the table can produce a point-in-time view.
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
	UpdateMany(hs []uint64, keys []string, now int64, fn func(i int, cur Record, found bool) (Record, Action, error), atomic bool) ([]Result, error)

	// Range visits every live entry until fn returns false.
	Range(now int64, fn func(key string, r Record) bool)

	// Len returns the number of entries, including any that have expired but
	// not yet been reclaimed.
	Len() int64

	// Bytes returns the number of bytes of keys and values held.
	Bytes() int64

	// Clear removes every entry.
	Clear()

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

	// Traits describes the table.
	Traits() Traits

	// Stats adds the table's own counters to a snapshot.
	Stats(dst *iqkvs.Stats)

	// Close releases whatever the table holds.
	Close()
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
