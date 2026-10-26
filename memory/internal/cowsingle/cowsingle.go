// Package cowsingle implements the unsharded copy-on-write table: RM-A in the
// design's register, and the control against which sharding is measured.
//
// One atomic pointer addresses one immutable map. A read is one atomic load and
// one map lookup, with no lock and no write to shared memory, so readers never
// interfere with each other or with a writer. A write takes the single mutex,
// clones the whole map, applies the change and publishes the clone.
//
// # What this gives up
//
// Everything sharding buys. A write copies every entry in the store rather than
// a shard's worth, so write cost is linear in the whole store and a write to a
// million-entry table copies a million entries to change one; the store
// transiently holds two complete maps, so peak memory is double the resident
// set; and one mutex serialises every writer, so write throughput does not
// improve with cores however many are writing disjoint keys. It also forgets
// the hash the front end computed, because with one map there is nothing to
// select with.
//
// # What it buys
//
// The read path is the shortest of any candidate here: no shard index, no
// multiply-shift reduction, no second indirection through a directory. The
// fixed cost is one pointer rather than an array of padded shards, which
// matters on a store holding a handful of entries, where the sharded table's
// directory outweighs its contents. And because the whole store is one
// immutable value, a snapshot is a single pointer load and [Table.Range] walks
// one instant rather than stitching shards together; RM-B can offer neither,
// and that is the one thing this design is unambiguously best at.
//
// It is here to measure both halves of that trade rather than to assume either.
package cowsingle

import (
	"maps"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// Config configures an unsharded copy-on-write table.
type Config struct {
	// Shards is ignored. This table has exactly one map by definition, and
	// [Table.Shards] reports one. The field exists so that every candidate in
	// the bake-off is built through the same shape of constructor, because a
	// harness that has to special-case one engine's configuration is a harness
	// that will eventually special-case its measurements too.
	Shards int
	// Hasher supplies the hash. A nil hasher means a randomly seeded one.
	Hasher ihash.Hasher
	// ExpectedEntries sizes the initial map, to avoid growing it repeatedly
	// while a store is being filled.
	ExpectedEntries int
}

const (
	cacheLine = 64

	// readerBytes is what the fields readers touch occupy: the published
	// pointer and the hasher interface.
	readerBytes = 8 + 16

	// writerBytes is what the fields only writers touch occupy: the mutex, five
	// counters and the front end's publication hook. The fifth counter is the
	// second half of the byte total, which is reported as bytes of keys and
	// bytes of values rather than as one number; see [engine.Engine.Bytes].
	writerBytes = 8 + 8 + 8 + 8 + 8 + 8 + 8
)

// Table is an unsharded copy-on-write map.
//
// The layout is the whole reason this type is not four loose fields. The
// pointer readers load lives on a cache line of its own, alongside the hasher,
// which is written once at construction and never again. Everything a writer
// touches lives on the next line. Were they mixed, every write would invalidate
// the line every reading core is spinning on, and the read path's freedom from
// shared writes would be lost to a neighbouring field rather than to anything
// in the design. TestLayoutTableIsolatesThePublishedPointer keeps it so.
type Table struct {
	// A whole line of padding first, so that whatever the allocator placed
	// before this table cannot share a line with the published pointer.
	_ [cacheLine]byte

	// entries is the published generation. Readers load it and nothing else.
	entries atomic.Pointer[map[string]engine.Record]

	// hasher is fixed at construction, so it is read-only and belongs on the
	// readers' line.
	hasher ihash.Hasher

	_ [cacheLine - readerBytes]byte

	// mu serialises writers. Readers never take it. There is one of these for
	// the whole store, which is the cost this engine exists to quantify.
	mu sync.Mutex

	// minExp is the earliest expiry in the table, or zero if nothing expires.
	// It lets the sweeper decide it has nothing to do without locking or
	// walking, which is what makes sweeping affordable when most entries are
	// permanent. It is atomic because the sweeper reads it before locking;
	// every write to it happens under mu.
	minExp atomic.Int64

	// keyBytes and valBytes are the bytes of keys and of values held, counted
	// apart because the front end reports them as two numbers; see
	// [engine.Engine.Bytes]. An overwrite moves only the second of them.
	keyBytes atomic.Int64
	valBytes atomic.Int64

	// rev allocates revisions. One counter for the whole store means revisions
	// are globally ordered here, which the sharded tables do not promise.
	rev atomic.Uint64

	// publications counts how many times the map has been replaced, which is
	// the cost of this design made visible.
	publications atomic.Uint64

	// onChange is the front end's publication hook. It is called from inside
	// the section a change is applied in, because the order a subscriber needs
	// only exists in there; see [engine.ChangeHook]. Nil when nothing is
	// subscribed to the table, which is a plain field rather than an atomic
	// because it is installed before the table is shared.
	onChange engine.ChangeHook

	// Trailing padding, so that the table occupies whole cache lines and cannot
	// share its last one with whatever the allocator places after it.
	_ [cacheLine - writerBytes]byte
}

// New returns an unsharded copy-on-write table.
func New(cfg Config) *Table {
	h := cfg.Hasher
	if h == nil {
		h = ihash.NewMaphash()
	}

	t := &Table{hasher: h}
	m := make(map[string]engine.Record, max(cfg.ExpectedEntries, 0))
	t.entries.Store(&m)
	return t
}

// Hash returns the hash of a key.
//
// This table does not use the result: with one map there is no shard to select
// and no bucket the caller could help with. It is computed because the front
// end asks for it, and reporting the cost honestly is part of what the control
// is for.
func (t *Table) Hash(key string) uint64 { return t.hasher.String(key) }

// Get returns the record for a key.
//
// This is the whole read path: one atomic load, one map lookup, one comparison
// against the expiry. Nothing is written, nothing is locked, and no clock is
// consulted for an entry that does not expire.
func (t *Table) Get(_ uint64, key string, now int64) (engine.Record, bool) {
	m := *t.entries.Load()
	r, ok := m[key]
	if !ok || r.Expired(now) {
		return engine.Record{}, false
	}
	return r, true
}

// publish installs a new generation. The caller holds mu.
func (t *Table) publish(m map[string]engine.Record) {
	t.entries.Store(&m)
	t.publications.Add(1)
}

// noteExpiry widens the sweeper's hint to cover a newly written expiry. The
// caller holds mu, so a plain load and store suffice where a lock-free writer
// would need a compare-and-swap loop.
//
// The hint is only ever early, never late: a deletion can leave it pointing at
// an expiry that no longer exists, which costs one wasted sweep and never a
// missed entry.
func (t *Table) noteExpiry(exp int64) {
	if exp == 0 {
		return
	}
	if cur := t.minExp.Load(); cur == 0 || exp < cur {
		t.minExp.Store(exp)
	}
}

// Update applies fn to a key.
func (t *Table) Update(_ uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	current := *t.entries.Load()

	// Two views of the same entry. One whose expiry has passed and which no
	// sweep has reached is absent to every operation and is still occupying
	// space: prev and present are what is physically there and drive the
	// removal and the accounting, cur and found are what an operation sees and
	// drive the callback and the result. Collapsing them counts a key twice on
	// every overwrite of an expired entry and skips the deletion of one.
	prev, present := current[key]
	cur, found := prev, present
	if found && cur.Expired(now) {
		// An expired entry is absent as far as any operation is concerned, even
		// though it is still occupying space.
		cur, found = engine.Record{}, false
	}

	next, action, err := fn(cur, found, present)
	if err != nil {
		return engine.Result{}, err
	}

	res := engine.Result{Action: action, Prev: cur, PrevFound: found, PrevPresent: present}
	if action == engine.ActionNone {
		return res, nil
	}

	// Clone, change, publish. A reader either sees the old map or the new one,
	// never a map being modified. This is the clone that copies the entire
	// store, and the reason the sharded table exists.
	updated := maps.Clone(current)

	switch action {
	case engine.ActionSet:
		next.Ver = t.rev.Add(1)
		updated[key] = next
		res.Next = next

		t.valBytes.Add(int64(len(next.Val)) - int64(len(prev.Val)))
		if !present {
			t.keyBytes.Add(int64(len(key)))
		}
		t.noteExpiry(next.Exp)

	case engine.ActionDelete:
		if present {
			delete(updated, key)
			t.keyBytes.Add(-int64(len(key)))
			t.valBytes.Add(-int64(len(prev.Val)))
		}

	case engine.ActionNone:
	}

	t.publish(updated)
	// Published before the writer's lock is released, so that this change and
	// every other change to this key reach a subscriber in the order they were
	// applied; see [engine.ChangeHook].
	t.publishChangeLocked(key, res)
	return res, nil
}

// planned is one decided but not yet applied change within a batch.
type planned struct {
	key string
	// cur and found are what the callback saw; prev and present are what is
	// physically there. They differ for an entry whose expiry has passed and
	// which no sweep has reached, and the accounting and the removal must use
	// the physical pair.
	cur     engine.Record
	found   bool
	prev    engine.Record
	present bool
	next    engine.Record
	action  engine.Action
}

// UpdateMany applies fn to several keys.
//
// Both batch modes take the one lock, decide everything, then clone the map
// once and publish once. An atomic batch therefore costs a non-atomic one
// nothing extra here, which is not true of any sharded engine and is worth
// knowing when comparing them: the only difference the flag makes is what
// happens to the changes already decided when a later key is refused.
func (t *Table) UpdateMany(_ []uint64, keys []string, now int64, fn engine.BatchFunc, atomicBatch bool) ([]engine.Result, error) {
	results := make([]engine.Result, len(keys))
	if len(keys) == 0 {
		return results, nil
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	current := *t.entries.Load()

	// Decide first, apply second, so that a rejected atomic batch has changed
	// nothing. Applying as we go and unwinding afterwards would be visible to
	// readers in between, which is not atomicity.
	plan := make([]planned, 0, len(keys))
	var failure error
	for i, k := range keys {
		prev, present := current[k]
		cur, found := prev, present
		if found && cur.Expired(now) {
			cur, found = engine.Record{}, false
		}
		// A later key in the batch must see what an earlier one did, or a batch
		// touching the same key twice behaves differently from two writes. Both
		// views are replayed and not just the visible one. The physical view is
		// what says whether this occurrence is filling a slot the earlier one
		// already filled or freeing one it already freed, and taking it from
		// the pre-batch map instead answered for the state before the batch
		// began, however many times the key had already been decided: one batch
		// naming a key twice then reported two fresh slots taken for the one it
		// really took, and two slots freed for the one delete that really
		// happened. The bytes were counted the same way and drifted with it.
		for j := range plan {
			if plan[j].key != k {
				continue
			}
			switch plan[j].action {
			case engine.ActionSet:
				cur, found = plan[j].next, true
				prev, present = plan[j].next, true
			case engine.ActionDelete:
				cur, found = engine.Record{}, false
				prev, present = engine.Record{}, false
			case engine.ActionNone:
			}
		}

		next, action, err := fn(i, cur, found, present)
		if err != nil {
			failure = err
			break
		}
		plan = append(plan, planned{key: k, cur: cur, found: found, prev: prev, present: present, next: next, action: action})
	}

	if failure != nil && atomicBatch {
		return results, failure
	}

	changed := false
	for i := range plan {
		if plan[i].action != engine.ActionNone {
			changed = true
			break
		}
	}
	if !changed {
		for i := range plan {
			results[i] = engine.Result{Action: plan[i].action, Prev: plan[i].cur, PrevFound: plan[i].found, PrevPresent: plan[i].present}
		}
		return results, failure
	}

	// One clone for the whole batch, however many keys it touches.
	updated := maps.Clone(current)
	for i := range plan {
		p := &plan[i]
		results[i] = engine.Result{Action: p.action, Prev: p.cur, PrevFound: p.found, PrevPresent: p.present}
		switch p.action {
		case engine.ActionSet:
			p.next.Ver = t.rev.Add(1)
			updated[p.key] = p.next
			results[i].Next = p.next

			t.valBytes.Add(int64(len(p.next.Val)) - int64(len(p.prev.Val)))
			if !p.present {
				t.keyBytes.Add(int64(len(p.key)))
			}
			t.noteExpiry(p.next.Exp)

		case engine.ActionDelete:
			if p.present {
				delete(updated, p.key)
				t.keyBytes.Add(-int64(len(p.key)))
				t.valBytes.Add(-int64(len(p.prev.Val)))
			}

		case engine.ActionNone:
		}
	}

	t.publish(updated)

	// After the generation is published and before the lock is released. A key
	// changed by a batch is a key changed, so a subscriber has to see it in the
	// same order as a single write of that key; see [engine.ChangeHook].
	for i := range plan {
		t.publishChangeLocked(plan[i].key, results[i])
	}
	return results, failure
}

// Range visits every live entry.
//
// The generation is loaded once, and a published generation is immutable, so
// this walks one instant of the whole store. A key present throughout cannot be
// missed, and a write that lands halfway through cannot be half seen. The
// sharded table cannot say that, because it loads one pointer per shard.
func (t *Table) Range(now int64, fn func(string, engine.Record) bool) {
	for k, r := range *t.entries.Load() {
		if r.Expired(now) {
			continue
		}
		if !fn(k, r) {
			return
		}
	}
}

// Len returns the number of entries.
func (t *Table) Len() int64 { return int64(len(*t.entries.Load())) }

// Bytes returns the bytes of keys and of values held, counted apart.
//
// The two are loaded one after the other rather than under the writer's lock,
// so a write between the loads is in one number and not the other. Taking the
// lock would make a question about sizes wait behind every writer of the whole
// table, which is the one thing this table has none of to spare.
func (t *Table) Bytes() (keys, values int64) {
	return t.keyBytes.Load(), t.valBytes.Load()
}

// Clear removes every entry.
func (t *Table) Clear() {
	t.mu.Lock()
	defer t.mu.Unlock()

	empty := map[string]engine.Record{}
	t.keyBytes.Store(0)
	t.valBytes.Store(0)
	t.minExp.Store(0)
	t.publish(empty)
}

// Shards returns the number of partitions, which is one.
//
// The sweeper divides its work by this, so reporting one is also reporting that
// a sweep of this table cannot be spread out: it rebuilds everything or
// nothing.
func (t *Table) Shards() int { return 1 }

// Fence waits for the write already inside this table to finish publishing.
//
// One pass over the one lock, which is what this table's section is: a write
// takes it before it calls the caller's function and has published the new map
// before it lets it go, so a lock taken once since the caller barred new
// writes leaves nothing a walk would miss. Nothing is held when this returns;
// see [engine.Engine.Fence].
func (t *Table) Fence() { engine.Fence(&t.mu) }

// SweepShard reclaims expired entries.
//
// The shard index is ignored because there is one map. A caller that loops over
// [Table.Shards] passes zero and sweeps it once, which is the intended use.
func (t *Table) SweepShard(_ int, now int64, budget int, onExpire func(string, engine.Record)) (int, int64) {
	// The cheap path: nothing expires, or nothing has expired yet, so there is
	// no need to lock or to walk. On a store with no expiring entries this is
	// the entire cost of the sweeper.
	if minExp := t.minExp.Load(); minExp == 0 || minExp > now {
		return 0, minExp
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	current := *t.entries.Load()
	var (
		expired          []string
		next             int64
		keyGone, valGone int64
	)
	for k, r := range current {
		if r.Exp == 0 {
			continue
		}
		if r.Expired(now) {
			switch {
			case len(expired) < budget:
				expired = append(expired, k)
				keyGone += int64(len(k))
				valGone += int64(len(r.Val))
			default:
				if next == 0 || r.Exp < next {
					// Beyond the budget: remember it so the next sweep comes back.
					next = r.Exp
				}
			}
			continue
		}
		if next == 0 || r.Exp < next {
			next = r.Exp
		}
	}

	if len(expired) == 0 {
		t.minExp.Store(next)
		return 0, next
	}

	updated := maps.Clone(current)
	for _, k := range expired {
		if onExpire != nil {
			onExpire(k, updated[k])
		}
		delete(updated, k)
	}
	t.keyBytes.Add(-keyGone)
	t.valBytes.Add(-valGone)
	t.minExp.Store(next)
	t.publish(updated)
	return len(expired), next
}

// ExpireKeys removes the named entries whose deadline has really passed.
//
// There is one partition, so the index names it and nothing else. One
// republication for the batch rather than one per key, because this table pays
// a clone of everything it holds every time it publishes.
//
// The earliest pending expiry is deliberately left alone; see
// [engine.Engine.ExpireKeys] for why an early hint is the safe direction.
func (t *Table) ExpireKeys(_ int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	t.mu.Lock()
	defer t.mu.Unlock()

	current := *t.entries.Load()
	var (
		expired          []string
		keyGone, valGone int64
	)
	for _, k := range keys {
		r, ok := current[k]
		if !ok || !r.Expired(now) {
			continue
		}
		expired = append(expired, k)
		keyGone += int64(len(k))
		valGone += int64(len(r.Val))
	}
	if len(expired) == 0 {
		return 0
	}

	updated := maps.Clone(current)
	for _, k := range expired {
		if onExpire != nil {
			onExpire(k, updated[k])
		}
		delete(updated, k)
	}
	t.keyBytes.Add(-keyGone)
	t.valBytes.Add(-valGone)
	t.publish(updated)
	return len(expired)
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
		Name:    "copy-on-write unsharded map",
		Ordered: false,
		// The whole store is one immutable value, so a snapshot is one pointer.
		Snapshot: true,
		// Range loads that one pointer once, so it observes a single instant.
		// This is the property sharding costs RM-B and the reason this control
		// is worth shipping rather than only measuring.
		RangeIsConsistent: true,
		// One publication point for the whole table, so a batch becomes
		// visible in a single atomic store and a reader sees all of it or
		// none.
		BatchIsolated: true,
		// A map entry with a string key and a record holding a string: the
		// key's data pointer and the value's data pointer. The record's other
		// two fields are integers, which the collector does not trace.
		GCPointersPerEntry: 2,
	}
}

// Stats adds this table's counters to a snapshot.
func (t *Table) Stats(dst *iqkvs.Stats) {
	publications := t.publications.Load()
	dst.Publications = publications
	// Every write here replaces the entire store, so every publication is
	// structural. There is no such thing as a payload-only publication in this
	// design, and the counter says so rather than flattering it.
	dst.StructuralPublications = publications
	dst.GCPointersPerEntry = t.Traits().GCPointersPerEntry
}

// Close releases the table.
func (t *Table) Close() {}

// Snapshot returns a point-in-time view.
//
// It is one pointer load. Nothing is copied, nothing is locked, and the view is
// consistent across the whole store rather than across a shard, because there
// is only one generation to capture.
func (t *Table) Snapshot() engine.Snapshot {
	return &snapshot{entries: t.entries.Load()}
}

// snapshot is a captured generation.
type snapshot struct {
	entries *map[string]engine.Record
}

// Get returns the record for a key as of the snapshot.
func (s *snapshot) Get(_ uint64, key string, now int64) (engine.Record, bool) {
	if s.entries == nil {
		return engine.Record{}, false
	}
	r, ok := (*s.entries)[key]
	if !ok || r.Expired(now) {
		return engine.Record{}, false
	}
	return r, true
}

// Range visits every live entry as of the snapshot.
func (s *snapshot) Range(now int64, fn func(string, engine.Record) bool) {
	if s.entries == nil {
		return
	}
	for k, r := range *s.entries {
		if r.Expired(now) {
			continue
		}
		if !fn(k, r) {
			return
		}
	}
}

// Len returns the number of entries in the snapshot.
func (s *snapshot) Len() int64 {
	if s.entries == nil {
		return 0
	}
	return int64(len(*s.entries))
}

// Release drops the view, so that the generation it pinned can be collected.
//
// Holding one across many writes keeps a whole superseded store alive here, not
// a shard of one, which makes this engine the easiest of the candidates to leak
// memory with and the reason releasing is not optional.
func (s *snapshot) Release() { s.entries = nil }

var (
	_ engine.Engine      = (*Table)(nil)
	_ engine.Snapshotter = (*Table)(nil)
)
