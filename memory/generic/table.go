package generic

import "github.com/iqhive/iqkvs"

// cacheLine is the padding unit the shard layouts are built from. A shard that
// shares a line with its neighbour makes two goroutines working on unrelated
// keys contend for that line as surely as if they shared a lock.
const cacheLine = 64

// entry is one stored item.
//
// The value is held as a V rather than as bytes, which is the whole point of
// the package and the whole of its cost: whatever K and V contain is traced by
// the collector once per entry. There is no revision field, because this store
// offers no versions and an eight-byte revision nothing reads is eight bytes
// per entry nobody asked for.
type entry[V any] struct {
	val V
	// exp is the expiry as nanoseconds since the Unix epoch, or zero for an
	// entry that does not expire. Testing it against zero before consulting a
	// clock is what makes a store with no expiring entries pay nothing.
	exp int64
}

// expired reports whether the entry has passed its expiry at time now.
func (e entry[V]) expired(now int64) bool { return e.exp != 0 && now >= e.exp }

// action says what an update does.
type action uint8

const (
	// actionNone leaves the entry as it is.
	actionNone action = iota
	// actionSet writes the returned entry.
	actionSet
	// actionDelete removes the entry.
	actionDelete
)

// updateFunc decides what an update does, given the entry's current state.
//
// It runs inside the table's critical section, so it must be short and must not
// call back into the store.
//
// It is given two views of the same slot, and the difference between them is
// why this signature has three parameters instead of two. An entry whose expiry
// has passed and which no sweep has reached is absent to every operation and is
// still occupying space. cur and found are what an operation can see, and are
// what a caller's result is built from; present is what is physically there,
// and is what admission and the entry count must use. A capacity check made on
// found rejects a write that would have reused a slot, and an entry count kept
// on found drifts upwards for ever every time an expired entry is overwritten.
type updateFunc[V any] func(cur entry[V], found, present bool) (entry[V], action, error)

// result reports what an update did.
type result[V any] struct {
	action action
	// prev and prevFound are what the operation could see beforehand.
	prev      entry[V]
	prevFound bool
	// prevPresent is whether the slot was physically occupied beforehand,
	// which is what the entry count and the removal are decided from.
	prevPresent bool
}

// traits describe what a table structure can do, so that the store can describe
// itself without knowing which one it has.
type traits struct {
	// name identifies the structure, for the descriptor.
	name string
	// snapshot means the table can produce a point-in-time view.
	snapshot bool
	// ordered means walking visits keys in a defined order. Neither structure
	// here does; the field exists so that a candidate which did would have
	// somewhere honest to say so.
	ordered bool
}

// table is the seam the two structures plug into.
//
// It mirrors the byte engines' interface, minus everything a typed store does
// not offer: no batch, no versions, no byte accounting. What remains is the
// same shape, so that the reasoning about expiry, admission and sweeping is
// written once in the store and not once per structure.
type table[K comparable, V any] interface {
	// hash returns the hash of a key, computed once per operation and passed
	// back in.
	hash(key K) uint64

	// get returns the entry for a key, filtering anything expired at now
	// without removing it: a read must not write.
	get(h uint64, key K, now int64) (entry[V], bool)

	// update applies fn to a key under the table's own critical section.
	update(h uint64, key K, now int64, fn updateFunc[V]) (result[V], error)

	// walk visits every entry that is live at now until fn returns false.
	//
	// The callback may write to the store, so a structure that cannot yield
	// from inside its own critical section has to copy a shard before it
	// yields. That is what count exists to avoid paying.
	walk(now int64, fn func(K, entry[V]) bool)

	// count returns how many entries are live at now. It is walk's answer for
	// a caller that wants the number rather than the entries, and it is a
	// method of its own because it neither needs a callback nor has to protect
	// one.
	count(now int64) int64

	// occupied returns the number of slots in use, expired-but-unreclaimed
	// entries included, because those are occupying space whatever they are
	// invisible to.
	occupied() int64

	// earliestExpiry returns the earliest deadline any shard still holds, or
	// zero when none of them holds one.
	//
	// It answers, without touching an entry or taking a lock, whether a sweep
	// could reclaim anything at all. That is what a write about to be refused
	// by a capacity bound asks, and asking it by sweeping instead costs a
	// refusal that has nothing to reclaim a walk of every shard.
	//
	// It is never later than a deadline the store really holds, which is the
	// only thing a caller may rely on: a shard keeps its own earliest deadline
	// under the same lock as the writes that change it, so no write can slip
	// past. It may be earlier, after a deletion or a rewrite, which costs a
	// wasted sweep and never a missed one.
	earliestExpiry() int64

	// clear removes every entry.
	clear()

	// shards returns the number of independently locked partitions.
	shards() int

	// sweepShard removes up to budget expired entries from one shard and
	// reports how many it removed and the earliest expiry still pending there,
	// or zero if none.
	//
	// Several goroutines may call it on one shard at once, and a structure has
	// to remove under the same lock its writes take rather than assume it is
	// alone. Three callers reach it: the background pass on its ticker, a
	// caller asking for the memory back through Sweep, and a write that a
	// capacity bound is about to refuse. Two that overlap take at most the
	// budget each and otherwise duplicate a walk that finds nothing.
	sweepShard(idx int, now int64, budget int, onExpire func(K, entry[V])) (int, int64)

	// traits describes the structure.
	traits() traits

	// stats adds the structure's own counters to a snapshot.
	stats(dst *iqkvs.Stats)
}

// snapshotter is implemented by tables that can produce a point-in-time view.
// Only the copy-on-write structure can: its published generations are already
// immutable, so a view is a collected set of pointers.
type snapshotter[K comparable, V any] interface {
	snapshot() view[K, V]
}

// view is a point-in-time view of a table.
type view[K comparable, V any] interface {
	get(h uint64, key K, now int64) (entry[V], bool)
	walk(now int64, fn func(K, entry[V]) bool)

	// count returns how many entries are live at now, and is here for the same
	// reason [table] has one: a caller that wants the number rather than the
	// entries should not have to allocate a callback to be handed them. Without
	// it a snapshot's count is the only counting path in the package that still
	// goes through a walk.
	count(now int64) int64

	release()
}
