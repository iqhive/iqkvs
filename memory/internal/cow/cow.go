// Package cow implements the copy-on-write table: RM-B in the design's
// register, and the read-dominated engine's default.
//
// Each shard holds an immutable map behind an atomic pointer. A read is one
// atomic load and one map lookup, with no lock, no reference count and no write
// to shared memory, so readers do not interfere with each other at all: the
// cache line holding the pointer stays shared and clean however many cores read
// it. A write clones its shard's map, applies the change and publishes the
// clone, so writes cost the size of a shard and readers never see a partial
// change.
//
// That trade is the whole design. At a hundred thousand reads per write it is
// close to free; at ten reads per write it is ruinous, which is why the
// balanced engine exists and why the documentation states the crossover instead
// of leaving people to find it.
//
// This is the baseline the more elaborate candidates must beat, and the
// design requires that it keep shipping whatever wins, because it is the
// one whose correctness argument fits in a paragraph.
package cow

import (
	"maps"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// Config configures a copy-on-write table.
type Config struct {
	// Shards is the number of independently written partitions. A write clones
	// one shard, so more shards mean cheaper writes and more directory memory.
	Shards int
	// Hasher supplies the hash. A nil hasher means a randomly seeded one.
	Hasher ihash.Hasher
	// ExpectedEntries sizes the initial maps, to avoid growing them repeatedly
	// while a store is being filled.
	ExpectedEntries int
}

// shard is one independently written partition.
//
// The atomic pointer sits alone on its cache line. Readers load it constantly;
// if it shared a line with the writer's mutex, every write would invalidate
// that line on every core that was reading, and the read path's freedom from
// shared writes would be lost to a neighbour.
const cacheLine = 64

type shard struct {
	// A whole line of padding before the pointer, so that whatever the
	// allocator placed before this shard cannot share a line with it.
	_ [cacheLine]byte

	// entries is the published generation. Readers load it and nothing else.
	entries atomic.Pointer[map[string]engine.Record]
	_       [cacheLine - 8]byte

	// The writer's fields, together on their own line. They are written only
	// under mu, and grouping them means one line is invalidated per write
	// rather than several.

	// mu serialises writers. Readers never take it.
	mu sync.Mutex

	// minExp is the earliest expiry in this shard, or zero if nothing expires.
	// It lets the sweeper skip a shard without walking it, which is what makes
	// sweeping affordable when most entries are permanent.
	minExp atomic.Int64

	// keyBytes and valBytes are the bytes of keys and of values held, counted
	// apart because the front end reports them as two numbers; see
	// [engine.Engine.Bytes]. An overwrite moves only the second of them.
	keyBytes atomic.Int64
	valBytes atomic.Int64

	// rev allocates revisions for this shard's keys.
	rev atomic.Uint64

	// publications counts how many times this shard has been replaced, which is
	// the cost of this design made visible.
	publications atomic.Uint64

	// Trailing padding, so that a shard occupies whole cache lines and the next
	// shard in the array starts on a fresh one. Without it two shards share a
	// line and two goroutines working on unrelated keys contend for it as
	// surely as if they shared a lock. TestShardFitsWholeCacheLines is what
	// keeps this correct: it caught the missing 24 bytes here.
	_ [cacheLine - (8 + 8 + 8 + 8 + 8 + 8)]byte
}

// Table is a copy-on-write map.
type Table struct {
	shards []shard
	hasher ihash.Hasher

	// onChange is the front end's publication hook. It is called from inside
	// the section a change is applied in, because the order a subscriber needs
	// only exists in there; see [engine.ChangeHook]. Nil when nothing is
	// subscribed to the table, which is a plain field rather than an atomic
	// because it is installed before the table is shared.
	onChange engine.ChangeHook
}

// New returns a copy-on-write table.
func New(cfg Config) *Table {
	shards := cfg.Shards
	if shards <= 0 {
		shards = 64
	}
	h := cfg.Hasher
	if h == nil {
		h = ihash.NewMaphash()
	}

	t := &Table{shards: make([]shard, shards), hasher: h}
	perShard := 0
	if cfg.ExpectedEntries > 0 {
		perShard = cfg.ExpectedEntries/shards + 1
	}
	for i := range t.shards {
		m := make(map[string]engine.Record, perShard)
		t.shards[i].entries.Store(&m)
	}
	return t
}

// Hash returns the hash of a key.
func (t *Table) Hash(key string) uint64 { return t.hasher.String(key) }

func (t *Table) shardFor(h uint64) *shard { return &t.shards[ihash.Shard(h, len(t.shards))] }

// Get returns the record for a key.
//
// This is the whole read path: one atomic load, one map lookup, one comparison
// against the expiry. Nothing is written, nothing is locked, and no clock is
// consulted for an entry that does not expire.
func (t *Table) Get(h uint64, key string, now int64) (engine.Record, bool) {
	m := *t.shardFor(h).entries.Load()
	r, ok := m[key]
	if !ok || r.Expired(now) {
		return engine.Record{}, false
	}
	return r, true
}

// Update applies fn to a key.
func (t *Table) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	s := t.shardFor(h)
	s.mu.Lock()
	defer s.mu.Unlock()
	return t.updateLocked(s, key, now, fn)
}

// updateLocked performs an update with the shard's writer lock already held.
func (t *Table) updateLocked(s *shard, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	current := *s.entries.Load()

	// Two views of the same entry, and the difference between them is the
	// whole of this comment. An entry whose expiry has passed and which no
	// sweep has reached is absent to every operation and is still occupying
	// space. prev and present are what is physically there, and are what the
	// removal and the accounting use. cur and found are what an operation
	// sees, and are what the callback and the result use.
	//
	// Collapsing the two leaks: a write over an expired entry counts its key a
	// second time and never gives it back, and a delete of one is skipped
	// entirely because the entry looks absent, leaving it in the map and in
	// Len until a sweep reaches it.
	prev, present := current[key]
	cur, found := prev, present
	if found && cur.Expired(now) {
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
	// never a map being modified.
	updated := maps.Clone(current)

	switch action {
	case engine.ActionSet:
		next.Ver = s.rev.Add(1)
		updated[key] = next
		res.Next = next

		s.valBytes.Add(int64(len(next.Val)) - int64(len(prev.Val)))
		if !present {
			s.keyBytes.Add(int64(len(key)))
		}

		if next.Exp != 0 {
			// Widen the shard's expiry hint. It is only a hint: it may be
			// earlier than the true minimum after a deletion, which costs a
			// wasted sweep, never a missed one.
			for {
				cur := s.minExp.Load()
				if cur != 0 && cur <= next.Exp {
					break
				}
				if s.minExp.CompareAndSwap(cur, next.Exp) {
					break
				}
			}
		}

	case engine.ActionDelete:
		if present {
			delete(updated, key)
			s.keyBytes.Add(-int64(len(key)))
			s.valBytes.Add(-int64(len(prev.Val)))
		}

	case engine.ActionNone:
	}

	s.entries.Store(&updated)
	s.publications.Add(1)
	// Published before the shard is released, so that this change and every
	// other change to this key reach a subscriber in the order the shard
	// applied them; see [engine.ChangeHook].
	t.publishChangeLocked(key, res)
	return res, nil
}

// UpdateMany applies fn to several keys.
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

	// Every shard the batch touches, locked in index order. A deterministic
	// order is what stops two concurrent batches from each holding what the
	// other needs.
	order := t.lockOrder(hs)
	for _, idx := range order {
		t.shards[idx].mu.Lock()
	}
	defer func() {
		// Released in reverse order, mirroring acquisition.
		for _, idx := range slices.Backward(order) {
			t.shards[idx].mu.Unlock()
		}
	}()

	// Two passes: decide everything first, so that a rejected batch has changed
	// nothing. Applying as we go and unwinding afterwards would be visible to
	// readers in between, which is not atomicity.
	type planned struct {
		key string
		s   *shard
		// cur and found are what the callback saw; prev and present are what
		// is physically in the map. They differ for an entry whose expiry has
		// passed and which no sweep has reached, and the accounting and the
		// removal must use the physical pair.
		cur     engine.Record
		found   bool
		prev    engine.Record
		present bool
		next    engine.Record
		action  engine.Action
	}
	plan := make([]planned, len(keys))

	for i, k := range keys {
		s := t.shardFor(hs[i])
		m := *s.entries.Load()
		prev, present := m[k]
		cur, found := prev, present
		if found && cur.Expired(now) {
			cur, found = engine.Record{}, false
		}
		// A later key in the batch must see what an earlier one did, or a batch
		// touching the same key twice behaves differently from two writes.
		for j := range i {
			if plan[j].key == k {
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
		}

		next, action, err := fn(i, cur, found, present)
		if err != nil {
			return results, err
		}
		plan[i] = planned{
			key: k, s: s, cur: cur, found: found,
			prev: prev, present: present, next: next, action: action,
		}
	}

	// One clone per touched shard, however many keys land in it.
	clones := map[*shard]map[string]engine.Record{}
	for _, p := range plan {
		if p.action == engine.ActionNone {
			continue
		}
		if _, ok := clones[p.s]; !ok {
			clones[p.s] = maps.Clone(*p.s.entries.Load())
		}
	}

	for i, p := range plan {
		results[i] = engine.Result{Action: p.action, Prev: p.cur, PrevFound: p.found, PrevPresent: p.present}
		m := clones[p.s]
		switch p.action {
		case engine.ActionSet:
			p.next.Ver = p.s.rev.Add(1)
			m[p.key] = p.next
			results[i].Next = p.next
			p.s.valBytes.Add(int64(len(p.next.Val)) - int64(len(p.prev.Val)))
			if !p.present {
				p.s.keyBytes.Add(int64(len(p.key)))
			}
			if p.next.Exp != 0 {
				for {
					cur := p.s.minExp.Load()
					if cur != 0 && cur <= p.next.Exp {
						break
					}
					if p.s.minExp.CompareAndSwap(cur, p.next.Exp) {
						break
					}
				}
			}
		case engine.ActionDelete:
			if p.present {
				delete(m, p.key)
				p.s.keyBytes.Add(-int64(len(p.key)))
				p.s.valBytes.Add(-int64(len(p.prev.Val)))
			}
		case engine.ActionNone:
		}
	}

	for s, m := range clones {
		s.entries.Store(&m)
		s.publications.Add(1)
	}

	// After the generations are published and before any lock is released. A
	// key changed by a batch is a key changed, so a subscriber has to see it in
	// the same order as a single write of that key; see [engine.ChangeHook].
	for i, p := range plan {
		t.publishChangeLocked(p.key, results[i])
	}
	return results, nil
}

// lockOrder returns the distinct shard indexes a batch touches, in ascending
// order.
func (t *Table) lockOrder(hs []uint64) []int {
	seen := make(map[int]struct{}, len(hs))
	order := make([]int, 0, len(hs))
	for _, h := range hs {
		idx := ihash.Shard(h, len(t.shards))
		if _, ok := seen[idx]; !ok {
			seen[idx] = struct{}{}
			order = append(order, idx)
		}
	}
	sort.Ints(order)
	return order
}

// Range visits every live entry.
func (t *Table) Range(now int64, fn func(string, engine.Record) bool) {
	for i := range t.shards {
		// Each shard's map is immutable once published, so this walks a fixed
		// snapshot of that shard even while it is being written.
		for k, r := range *t.shards[i].entries.Load() {
			if r.Expired(now) {
				continue
			}
			if !fn(k, r) {
				return
			}
		}
	}
}

// Len returns the number of entries.
func (t *Table) Len() int64 {
	var n int64
	for i := range t.shards {
		n += int64(len(*t.shards[i].entries.Load()))
	}
	return n
}

// Bytes returns the bytes of keys and of values held, counted apart.
//
// The two counters of a shard are loaded one after the other and no lock is
// taken, so a write landing between them is included in one of the numbers and
// not the other. That is the same looseness [Table.Len] has, and it is the
// reason the pair is returned from one call: a caller could not subtract one of
// two separate calls from the other without sometimes getting a negative.
func (t *Table) Bytes() (keys, values int64) {
	for i := range t.shards {
		keys += t.shards[i].keyBytes.Load()
		values += t.shards[i].valBytes.Load()
	}
	return keys, values
}

// Clear removes every entry.
func (t *Table) Clear() {
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.Lock()
		empty := map[string]engine.Record{}
		s.entries.Store(&empty)
		s.keyBytes.Store(0)
		s.valBytes.Store(0)
		s.minExp.Store(0)
		s.publications.Add(1)
		s.mu.Unlock()
	}
}

// Shards returns the number of partitions.
func (t *Table) Shards() int { return len(t.shards) }

// Fence waits for the writes already inside this table to finish publishing.
//
// One pass over the shard locks, which is what this table's sections are: a
// write takes its shard's lock before it calls the caller's function and
// publishes the shard's new generation before it lets the lock go, so a shard
// whose lock has been taken once since the caller barred new writes holds
// nothing in flight. Nothing is held when this returns; see
// [engine.Engine.Fence].
func (t *Table) Fence() {
	for i := range t.shards {
		engine.Fence(&t.shards[i].mu)
	}
}

// SweepShard reclaims expired entries from one shard.
func (t *Table) SweepShard(idx int, now int64, budget int, onExpire func(string, engine.Record)) (int, int64) {
	s := &t.shards[idx]

	// The cheap path: nothing in this shard expires, or nothing has expired
	// yet, so there is no need to lock it or walk it.
	if minExp := s.minExp.Load(); minExp == 0 || minExp > now {
		return 0, minExp
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	current := *s.entries.Load()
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
		s.minExp.Store(next)
		return 0, next
	}

	updated := maps.Clone(current)
	for _, k := range expired {
		if onExpire != nil {
			onExpire(k, updated[k])
		}
		delete(updated, k)
	}
	s.entries.Store(&updated)
	s.publications.Add(1)
	s.keyBytes.Add(-keyGone)
	s.valBytes.Add(-valGone)
	s.minExp.Store(next)
	return len(expired), next
}

// ExpireKeys removes the named entries whose deadline has really passed.
//
// One republication for the batch rather than one per key, which is the whole
// reason the shard is named rather than worked out per key: a copy-on-write
// shard pays a clone of everything it holds every time it publishes, so a pass
// that published per reclaimed key would cost the shard's whole size per key.
//
// The shard's earliest pending expiry is deliberately left alone; see
// [engine.Engine.ExpireKeys] for why an early hint is the safe direction.
func (t *Table) ExpireKeys(shard int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	s := &t.shards[shard]

	s.mu.Lock()
	defer s.mu.Unlock()

	current := *s.entries.Load()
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
	s.entries.Store(&updated)
	s.publications.Add(1)
	s.keyBytes.Add(-keyGone)
	s.valBytes.Add(-valGone)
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
		Name:    "copy-on-write sharded map",
		Ordered: false,
		// Each shard's published map is immutable, so a snapshot is a set of
		// pointers, collected with the writers held off.
		Snapshot: true,
		// Range walks shard by shard, and a write to a shard it has already
		// passed will not be seen. That is not one instant.
		RangeIsConsistent: false,
		// This table publishes one partition at a time, so a reader walking
		// between two publications sees the earlier ones changed and the
		// later ones not. The batch is still indivisible against other
		// writers; it is readers it is not isolated from.
		BatchIsolated: false,
		// A map entry with a string key and a record holding a string: the
		// key's data pointer, the value's data pointer, and the map's own
		// bucket overhead, which the collector traces per entry.
		GCPointersPerEntry: 2,
	}
}

// Stats adds this table's counters to a snapshot.
func (t *Table) Stats(dst *iqkvs.Stats) {
	var publications uint64
	for i := range t.shards {
		publications += t.shards[i].publications.Load()
	}
	dst.Publications = publications
	// Every write to this table replaces a whole shard, so every publication is
	// structural. Making that visible is the point: it is the cost of the
	// design, and a store whose publication count tracks its write count is a
	// store using the wrong engine.
	dst.StructuralPublications = publications
	dst.GCPointersPerEntry = t.Traits().GCPointersPerEntry
}

// Close releases the table.
func (t *Table) Close() {}

// Snapshot returns a point-in-time view.
//
// Every shard's writer lock is held until the last pointer is in hand, as
// [engine.Snapshotter] requires. A writer can therefore wait on shards it is
// not writing to; readers take no lock and wait for nothing.
func (t *Table) Snapshot() engine.Snapshot {
	published := make([]*map[string]engine.Record, len(t.shards))
	for i := range t.shards {
		t.shards[i].mu.Lock()
		published[i] = t.shards[i].entries.Load()
	}
	for i := range t.shards {
		t.shards[i].mu.Unlock()
	}
	return &snapshot{maps: published, shards: len(t.shards)}
}

type snapshot struct {
	maps   []*map[string]engine.Record
	shards int
}

// Get returns the record for a key as of the snapshot.
func (s *snapshot) Get(h uint64, key string, now int64) (engine.Record, bool) {
	if s.maps == nil {
		return engine.Record{}, false
	}
	m := *s.maps[ihash.Shard(h, s.shards)]
	r, ok := m[key]
	if !ok || r.Expired(now) {
		return engine.Record{}, false
	}
	return r, true
}

// Range visits every live entry as of the snapshot.
func (s *snapshot) Range(now int64, fn func(string, engine.Record) bool) {
	for _, mp := range s.maps {
		for k, r := range *mp {
			if r.Expired(now) {
				continue
			}
			if !fn(k, r) {
				return
			}
		}
	}
}

// Len returns the number of entries in the snapshot.
func (s *snapshot) Len() int64 {
	var n int64
	for _, mp := range s.maps {
		n += int64(len(*mp))
	}
	return n
}

// Release drops the view, so that the generations it held can be collected.
func (s *snapshot) Release() { s.maps = nil }

var (
	_ engine.Engine      = (*Table)(nil)
	_ engine.Snapshotter = (*Table)(nil)
)
