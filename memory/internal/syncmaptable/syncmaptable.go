// Package syncmaptable puts the standard library's sync.Map behind the engine
// interface: RM-I in the design's register, and the baseline every
// custom table has to beat.
//
// It exists to be honest rather than to win. sync.Map is in the standard
// library, it is what most people reach for, and a bake-off that leaves it out
// cannot say whether any of the elaborate candidates is worth its complexity.
// The wrapper is therefore kept as thin as the interface allows, because the
// number this candidate contributes is what sync.Map costs, not what a clever
// wrapper around sync.Map costs.
// The generation pointer adds a read-path load so Clear can replace the map
// without mutating the generation a reader already holds.
//
// # What this design gives up
//
// Writes do not scale. Every mutation is serialised by one mutex, because
// sync.Map offers no way to run a caller's read-modify-write function
// atomically: Update has to read the current record, hand it to the front end's
// function and write the result, and the only alternative to a lock is a
// compare-and-swap retry loop that runs the caller's function more than once
// and still cannot give an atomic batch any meaning. Readers never take that
// mutex, so the read path is sync.Map's own; the write path is sync.Map's store
// plus a global lock, and the write numbers must be read with that in mind.
// Striping the write lock was rejected deliberately: it would measure the
// striping rather than sync.Map.
//
// There is no snapshot. sync.Map has no consistent view of itself at any
// instant, so [Table] does not implement engine.Snapshotter and its traits say
// so. Range is not consistent either, for the same reason: it walks a structure
// that is changing underneath it. It does visit every key that was present for
// the whole call, which is the property Range users actually depend on, but a
// key written during the walk may be reported with either value and a key
// inserted during the walk may not be reported at all.
//
// An atomic batch is atomic against other writers, and a rejected batch leaves
// no trace because the whole batch is decided before any of it is applied. It
// is not invisible to readers while it runs: the keys are published to sync.Map
// one at a time, so a concurrent reader can see a batch half applied. No
// wrapper can fix that without putting a lock back on the read path, which
// would defeat the purpose of using sync.Map at all.
//
// Len and Bytes are maintained by this wrapper, not by sync.Map. sync.Map
// cannot count without walking itself, and a store whose Len is a full walk is
// unusable, so every write adjusts an atomic counter. That costs one or two
// atomic adds on the write path, which is already serialised, and it buys a
// constant-time Len and Bytes. The counters are exact rather than sampled: they
// are only ever changed under the write mutex.
//
// Shards reports 1. This compiler uses read-only and dirty map views;
// existing entries can be updated independently, while new entries share
// the internal mutex. Neither view exposes partitions this interface can name.
//
// Every key and every record is boxed into an interface, which is where the
// garbage-collector cost comes from. See [Table.Traits] for the count.
package syncmaptable

import (
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// Config configures a sync.Map table.
type Config struct {
	// Shards is accepted so that this engine can be built from the same
	// configuration as the others, and ignored: sync.Map decides its own
	// partitioning and offers no way to ask for a different one.
	Shards int
	// Hasher supplies the hash. A nil hasher means a randomly seeded one.
	//
	// This table never uses the hash it computes, because sync.Map hashes the
	// key again with its own seed. It is computed anyway because the front end
	// owns the meaning of that value, and because every other candidate pays
	// for it, so leaving it out would flatter this one.
	Hasher ihash.Hasher
	// ExpectedEntries is accepted for the same reason as Shards and ignored:
	// sync.Map cannot be presized, so a store that knows how large it will
	// become cannot say so here.
	ExpectedEntries int
}

const cacheLine = 64

// writeState is everything a writer changes.
//
// It is padded with a whole cache line on each side. Without the padding these
// counters share a line with the sync.Map header, which every read loads, and
// each write would then invalidate that line on every core that was reading:
// the read path would pay for the write path through the hardware rather than
// through a lock. The padding guarantees that no other field of the table and
// no neighbouring allocation lies within a line of these fields. It cannot
// guarantee that they occupy a single line, because Go gives a heap object no
// cache-line alignment; TestWriteStateIsPaddedAwayFromTheReadPath pins what can
// be pinned.
type writeState struct {
	_ [cacheLine]byte

	// mu serialises every mutation. Readers never take it.
	mu sync.Mutex

	// rev allocates revisions. One counter for the whole table is enough: the
	// contract is that a key's revision increases with every change to it, and
	// a single monotonic sequence satisfies that for every key at once.
	rev atomic.Uint64

	// entries and the two byte totals are the counts sync.Map cannot keep for
	// itself. The bytes are counted apart, keys from values, because the front
	// end reports them as two numbers; see [engine.Engine.Bytes]. An overwrite
	// moves only the second of them.
	entries  atomic.Int64
	keyBytes atomic.Int64
	valBytes atomic.Int64

	// minExp is the earliest expiry written since the last complete sweep, or
	// zero if nothing expires. It is what lets a store with no expiring entries
	// skip the sweep without walking the map.
	minExp atomic.Int64

	// onChange is the front end's publication hook. It is called from inside
	// the section a change is applied in, because the order a subscriber needs
	// only exists in there; see [engine.ChangeHook]. Nil when nothing is
	// subscribed to the table, which is a plain field rather than an atomic
	// because it is installed before the table is shared.
	//
	// Placed ahead of the contention counter rather than after it so that the
	// writer's fields still fit inside one cache line, which is what
	// TestWriteStateIsPaddedAwayFromTheReadPath measures.
	onChange engine.ChangeHook

	// contentions counts the writers that had to wait for mu. It is the number
	// that makes this design's one weakness visible before it becomes a
	// tail-latency problem.
	contentions atomic.Uint64

	_ [cacheLine]byte
}

// Table is the standard library's sync.Map behind the engine interface.
type Table struct {
	// m holds engine.Record values under string keys. Records are immutable
	// once stored: a write replaces the whole record, so a reader either sees
	// the old one or the new one and never a half-written value.
	m atomic.Pointer[sync.Map]

	// hasher answers Hash. Nothing in this table consults the result.
	hasher ihash.Hasher

	w writeState
}

// New returns a sync.Map table. The configuration's shard count and expected
// size are ignored, for the reasons [Config] gives.
func New(cfg Config) *Table {
	h := cfg.Hasher
	if h == nil {
		h = ihash.NewMaphash()
	}
	t := &Table{hasher: h}
	t.generation()
	return t
}

// Hash returns the hash of a key.
//
// The value is computed and then thrown away: sync.Map hashes the key again
// inside itself, so every operation on this table hashes twice. That is a real
// cost of putting sync.Map behind an interface designed for tables that own
// their own hashing, and it is paid rather than dodged so that the front end
// keeps a hash it can rely on.
func (t *Table) Hash(key string) uint64 { return t.hasher.String(key) }

// Get returns the record for a key.
//
// This is the whole read path: one sync.Map load, one type assertion and one
// comparison against the expiry. It takes no lock of this table's own, and it
// never writes, so an expired entry stays where it is until a sweep removes it.
// The hash is ignored, because sync.Map computes its own.
func (t *Table) Get(_ uint64, key string, now int64) (engine.Record, bool) {
	v, ok := t.generation().Load(key)
	if !ok {
		return engine.Record{}, false
	}
	r := v.(engine.Record)
	if r.Expired(now) {
		return engine.Record{}, false
	}
	return r, true
}

// lockWrite takes the write mutex, counting the writers that had to wait.
//
// The count is taken with TryLock rather than by timing the wait, so an
// uncontended write pays one extra atomic operation that has already been paid
// by the lock itself.
func (t *Table) lockWrite() {
	if !t.w.mu.TryLock() {
		t.w.contentions.Add(1)
		t.w.mu.Lock()
	}
}

// Update applies fn to a key.
func (t *Table) Update(_ uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	t.lockWrite()
	defer t.w.mu.Unlock()
	return t.applyLocked(key, now, fn)
}

// applyLocked runs one update with the write mutex held.
func (t *Table) applyLocked(key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	// The lookup goes through Get, with a zero hash because this table has no
	// use for one, so that the expiry filter exists in exactly one place.
	cur, found := t.Get(0, key, now)

	// Whether the entry is physically there, which is a different question
	// from whether an operation can see it: an entry whose expiry has passed
	// and which no sweep has reached is absent to the caller and still
	// occupying space. The removal uses this; the callback and the result use
	// what the caller saw.
	_, present := t.generation().Load(key)

	next, action, err := fn(cur, found, present)
	if err != nil {
		return engine.Result{}, err
	}

	res := engine.Result{Action: action, Prev: cur, PrevFound: found, PrevPresent: present}
	switch action {
	case engine.ActionSet:
		res.Next = t.storeLocked(key, next)
	case engine.ActionDelete:
		// The test is on physical presence rather than on what the caller saw.
		// An entry whose expiry has passed and which no sweep has reached is
		// absent to the caller and still occupying space, and declining to
		// remove it kept it counted in Len until the sweeper arrived.
		if present {
			t.deleteLocked(key)
		}
	case engine.ActionNone:
	}
	// Published before the write mutex is released, so that this change and
	// every other change to this key reach a subscriber in the order they were
	// applied; see [engine.ChangeHook].
	t.publishChangeLocked(key, res)
	return res, nil
}

// storeLocked writes rec under key, assigns its revision and keeps the counters
// and the expiry hint right. The caller holds the write mutex.
func (t *Table) storeLocked(key string, rec engine.Record) engine.Record {
	rec.Ver = t.w.rev.Add(1)

	// Swap rather than a load followed by a store, so that the accounting and
	// the write are one pass over sync.Map rather than two.
	prev, loaded := t.generation().Swap(key, rec)
	if loaded {
		t.w.valBytes.Add(int64(len(rec.Val)) - int64(len(prev.(engine.Record).Val)))
	} else {
		t.w.keyBytes.Add(int64(len(key)))
		t.w.valBytes.Add(int64(len(rec.Val)))
		t.w.entries.Add(1)
	}

	if rec.Exp != 0 {
		if cur := t.w.minExp.Load(); cur == 0 || rec.Exp < cur {
			t.w.minExp.Store(rec.Exp)
		}
	}
	return rec
}

// deleteLocked removes key and reports whether it was there. The caller holds
// the write mutex.
func (t *Table) deleteLocked(key string) bool {
	prev, loaded := t.generation().LoadAndDelete(key)
	if !loaded {
		return false
	}
	t.w.keyBytes.Add(-int64(len(key)))
	t.w.valBytes.Add(-int64(len(prev.(engine.Record).Val)))
	t.w.entries.Add(-1)
	return true
}

// UpdateMany applies fn to several keys.
//
// An atomic batch holds the one write mutex for its whole duration, so no other
// writer can interleave with it, and it decides every key before it changes
// any, so a rejected batch leaves nothing behind. A reader can still see it
// half applied, because the keys reach sync.Map one at a time and this table
// has no way to publish several at once.
func (t *Table) UpdateMany(_ []uint64, keys []string, now int64, fn engine.BatchFunc, atomicBatch bool) ([]engine.Result, error) {
	results := make([]engine.Result, len(keys))

	if !atomicBatch {
		for i, k := range keys {
			r, err := t.Update(0, k, now, func(cur engine.Record, found, present bool) (engine.Record, engine.Action, error) {
				return fn(i, cur, found, present)
			})
			if err != nil {
				return results, err
			}
			results[i] = r
		}
		return results, nil
	}

	t.lockWrite()
	defer t.w.mu.Unlock()

	// One lock for the whole table means there is no lock order to get right
	// and no deadlock between two batches to reason about. That simplicity is
	// most of what this candidate has to offer against the sharded tables.
	type planned struct {
		key   string
		cur   engine.Record
		found bool
		// present is whether the entry is physically there, which differs from
		// found for one whose expiry has passed and which no sweep has
		// reached. The removal uses this; the callback and the result use what
		// the caller saw.
		present bool
		next    engine.Record
		action  engine.Action
	}
	plan := make([]planned, len(keys))

	for i, k := range keys {
		cur, found := t.Get(0, k, now)
		_, present := t.generation().Load(k)
		// A batch that names the same key twice must see its own earlier
		// decision, not the stored record, or the second write would be based
		// on a state that never existed.
		for j := range i {
			if plan[j].key == k {
				switch plan[j].action {
				case engine.ActionSet:
					cur, found = plan[j].next, true
					present = true
				case engine.ActionDelete:
					cur, found = engine.Record{}, false
					present = false
				case engine.ActionNone:
				}
			}
		}
		next, action, err := fn(i, cur, found, present)
		if err != nil {
			return results, err
		}
		plan[i] = planned{key: k, cur: cur, found: found, present: present, next: next, action: action}
	}

	for i, p := range plan {
		results[i] = engine.Result{Action: p.action, Prev: p.cur, PrevFound: p.found, PrevPresent: p.present}
		switch p.action {
		case engine.ActionSet:
			results[i].Next = t.storeLocked(p.key, p.next)
		case engine.ActionDelete:
			if p.present {
				t.deleteLocked(p.key)
			}
		case engine.ActionNone:
		}
		// Inside the batch's own lock, for the reason the single-key path
		// publishes inside it: a key changed by a batch is a key changed, and a
		// subscriber that saw batch and single writes in an order nothing
		// decided would have no ordering at all.
		t.publishChangeLocked(p.key, results[i])
	}
	return results, nil
}

// Range visits every live entry.
//
// The callback is called from inside sync.Map's own walk, which holds no lock
// while it yields, so a callback that reads or writes this table cannot
// deadlock against the walk. sync.Map's walk is not a snapshot: every key that
// is present for the whole call is visited exactly once, but a key written
// during the call may be reported with either value, and a key inserted during
// the call may be missed. That is why the traits do not claim a consistent
// range.
func (t *Table) Range(now int64, fn func(string, engine.Record) bool) {
	t.generation().Range(func(k, v any) bool {
		r := v.(engine.Record)
		if r.Expired(now) {
			return true
		}
		return fn(k.(string), r)
	})
}

// Len returns the number of entries, including any that have expired but not
// yet been reclaimed. It reads the counter this wrapper maintains, because
// sync.Map cannot count without walking itself.
func (t *Table) Len() int64 { return t.w.entries.Load() }

// Bytes returns the bytes of keys and of values held, counted apart, from the
// same counter discipline as [Table.Len].
//
// The two are loaded one after the other rather than under the write mutex, so
// a write between the loads is in one number and not the other; taking the
// mutex would make a question about sizes wait behind every writer.
func (t *Table) Bytes() (keys, values int64) {
	return t.w.keyBytes.Load(), t.w.valBytes.Load()
}

// Clear removes every entry.
//
// The revision counter is deliberately not reset. A key created after a Clear
// gets a higher revision than the entry it replaces, so a client holding an old
// revision cannot be fooled into thinking its copy is current.
func (t *Table) Clear() {
	t.lockWrite()
	defer t.w.mu.Unlock()

	t.m.Store(new(sync.Map))
	t.w.entries.Store(0)
	t.w.keyBytes.Store(0)
	t.w.valBytes.Store(0)
	t.w.minExp.Store(0)
}

// Shards returns 1.
//
// This compiler uses read-only and dirty views internally. Existing entries
// can be updated independently, while new keys share the internal mutex.
// It has no partition this interface can name,
// so the sweeper treats the table as one piece and this number is not
// comparable with the sharded tables' shard counts.
func (t *Table) Shards() int { return 1 }

// Fence waits for the write already inside this table to finish publishing.
//
// One pass over the one lock, which is what this table's section is: every
// mutation takes it before it calls the caller's function and has stored the
// record before it lets it go, so a lock taken once since the caller barred
// new writes leaves nothing a walk would miss. That the map beneath partitions
// itself does not matter here, because no writer reaches it without this lock.
// Nothing is held when this returns; see [engine.Engine.Fence].
func (t *Table) Fence() { engine.Fence(&t.w.mu) }

// SweepShard removes up to budget expired entries.
//
// Bounding the work is the awkward part of this design. sync.Map's Range can
// only be stopped by returning false from the callback, and it always walks in
// the same order from the same place, so the walk cannot be resumed where the
// last one stopped. The sweep therefore stops as soon as it has spent its
// budget, which bounds the deletions and, when expired entries are common,
// bounds the walk as well: the entries just removed are gone from the next
// walk, so successive sweeps make progress from the front instead of repeating
// work. What it does not bound is the walk over live entries when expiring
// entries are rare and scattered, because reaching the budget then means
// examining much of the table. Capping the number of entries examined was
// rejected: with an unresumable walk that always starts in the same place, a
// cap would strand every expired entry beyond it, and an entry that is never
// reclaimed is a leak rather than a slow sweep.
func (t *Table) SweepShard(_ int, now int64, budget int, onExpire func(string, engine.Record)) (int, int64) {
	// The cheap answer first, without the lock: a table where nothing expires,
	// or where nothing has expired yet, must not pay for the sweeper at all.
	if minExp := t.w.minExp.Load(); minExp == 0 || minExp > now {
		return 0, minExp
	}

	t.lockWrite()
	defer t.w.mu.Unlock()

	if minExp := t.w.minExp.Load(); minExp == 0 || minExp > now {
		return 0, minExp
	}

	var (
		reclaimed int
		earliest  int64
	)
	t.generation().Range(func(k, v any) bool {
		r := v.(engine.Record)
		if r.Exp == 0 {
			return true
		}
		if !r.Expired(now) {
			if earliest == 0 || r.Exp < earliest {
				earliest = r.Exp
			}
			return true
		}
		if reclaimed >= budget {
			// Work is being left behind, so the hint must bring the sweeper
			// straight back rather than let it skip this table. This entry's
			// expiry has already passed, and it is no later than anything else
			// seen so far, so reporting it says exactly that.
			earliest = r.Exp
			return false
		}
		key := k.(string)
		if onExpire != nil {
			onExpire(key, r)
		}
		if t.deleteLocked(key) {
			reclaimed++
		}
		return true
	})

	t.w.minExp.Store(earliest)
	return reclaimed, earliest
}

// ExpireKeys removes the named entries whose deadline has really passed.
//
// There is one partition, so the index names it and nothing else, and the whole
// batch runs under the one write mutex this table has.
//
// The earliest pending expiry is deliberately left alone; see
// [engine.Engine.ExpireKeys] for why an early hint is the safe direction.
func (t *Table) ExpireKeys(_ int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	t.lockWrite()
	defer t.w.mu.Unlock()

	reclaimed := 0
	for _, k := range keys {
		v, ok := t.generation().Load(k)
		if !ok {
			continue
		}
		r := v.(engine.Record)
		if !r.Expired(now) {
			continue
		}
		if onExpire != nil {
			onExpire(k, r)
		}
		if t.deleteLocked(k) {
			reclaimed++
		}
	}
	return reclaimed
}

// SetChangeHook installs the front end's publication hook.
func (t *Table) SetChangeHook(fn engine.ChangeHook) { t.w.onChange = fn }

// publishChangeLocked hands the front end a change this table has just applied,
// while the section that applied it is still held.
//
// An update that decided nothing changed nothing, so it is not a change and is
// not published: a subscriber told about a compare-and-swap that did not swap
// would record a write that never happened.
func (t *Table) publishChangeLocked(key string, res engine.Result) {
	if t.w.onChange != nil && res.Action != engine.ActionNone {
		t.w.onChange(key, res)
	}
}

// Traits describes this table.
func (t *Table) Traits() engine.Traits {
	return engine.Traits{
		Name:    "standard library sync.Map",
		Ordered: false,
		// sync.Map has no instant at which it can be copied cheaply, so this
		// table does not implement engine.Snapshotter and must not claim the
		// capability the descriptor would build from it.
		Snapshot:          false,
		RangeIsConsistent: false,
		// This table publishes one partition at a time, so a reader walking
		// between two publications sees the earlier ones changed and the
		// later ones not. The batch is still indivisible against other
		// writers; it is readers it is not isolated from.
		BatchIsolated: false,
		// Eight pointer words per entry in this compiler's read-only map:
		// two in its key interface, the entry pointer, the entry's value
		// pointer, two in that boxed interface, and the pointers in the
		// boxed string header and record. Dirty-view duplication is
		// structural overhead, not included in this per-entry count.
		GCPointersPerEntry: 8,
	}
}

// Stats adds this table's counters to a snapshot.
func (t *Table) Stats(dst *iqkvs.Stats) {
	// Writers waiting for the single write mutex is this design's one failure
	// mode, so it is reported through the field the sharded tables use for the
	// same thing.
	dst.ShardLockContentions = t.w.contentions.Load()
	dst.GCPointersPerEntry = t.Traits().GCPointersPerEntry
}

// Close releases the table. There is nothing to release.
func (t *Table) Close() {}

var _ engine.Engine = (*Table)(nil)

// generation pins the map so Clear can replace it without mutating a view
// that a concurrent reader is traversing.
func (t *Table) generation() *sync.Map {
	if current := t.m.Load(); current != nil {
		return current
	}
	current := new(sync.Map)
	if t.m.CompareAndSwap(nil, current) {
		return current
	}
	return t.m.Load()
}
