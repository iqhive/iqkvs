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

	// bytes is the size of the keys and values held.
	bytes atomic.Int64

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
	_ [cacheLine - (8 + 8 + 8 + 8 + 8)]byte
}

// Table is a copy-on-write map.
type Table struct {
	shards []shard
	hasher ihash.Hasher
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
		i := i
		{
			m := make(map[string]engine.Record, perShard)
			t.shards[i].entries.Store(&m)
		}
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

	next, action, err := fn(cur, found)
	if err != nil {
		return engine.Result{}, err
	}

	res := engine.Result{Action: action, Prev: cur, PrevFound: found}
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

		delta := int64(len(next.Val)) - int64(len(prev.Val))
		if !present {
			delta += int64(len(key))
		}
		s.bytes.Add(delta)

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
			s.bytes.Add(-int64(len(key) + len(prev.Val)))
		}

	case engine.ActionNone:
	}

	s.entries.Store(&updated)
	s.publications.Add(1)
	return res, nil
}

// UpdateMany applies fn to several keys.
func (t *Table) UpdateMany(hs []uint64, keys []string, now int64, fn func(int, engine.Record, bool) (engine.Record, engine.Action, error), atomicBatch bool) ([]engine.Result, error) {
	results := make([]engine.Result, len(keys))

	if !atomicBatch {
		for i, k := range keys {
			i := i
			{
				r, err := t.Update(hs[i], k, now, func(cur engine.Record, found bool) (engine.Record, engine.Action, error) {
					return fn(i, cur, found)
				})
				if err != nil {
					return results, err
				}
				results[i] = r
			}
		}
		return results, nil
	}

	// Every shard the batch touches, locked in index order. A deterministic
	// order is what stops two concurrent batches from each holding what the
	// other needs.
	order := t.lockOrder(hs)
	for _, idx := range order {
		idx := idx
		{
			t.shards[idx].mu.Lock()
		}
	}
	defer func() {
		items :=

			// Released in reverse order, mirroring acquisition.

			order

		for position := len(items) - 1; position >= 0; position-- {

			// Two passes: decide everything first, so that a rejected batch has changed
			// nothing. Applying as we go and unwinding afterwards would be visible to
			// readers in between, which is not atomicity.

			idx := items[position]
			{
				t.shards[idx].mu.Unlock()
			}
		}

	}()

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

		count :=
			// A later key in the batch must see what an earlier one did, or a batch
			// touching the same key twice behaves differently from two writes.
			i
		for j := 0; j < count; j++ {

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

		next, action, err := fn(i, cur, found)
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
		p := p
		{
			if p.action == engine.ActionNone {
				continue
			}
			if _, ok := clones[p.s]; !ok {
				clones[p.s] = maps.Clone(*p.s.entries.Load())
			}
		}
	}

	for i, p := range plan {
		p := p
		{
			results[i] = engine.Result{Action: p.action, Prev: p.cur, PrevFound: p.found}
			m := clones[p.s]
			switch p.action {
			case engine.ActionSet:
				p.next.Ver = p.s.rev.Add(1)
				m[p.key] = p.next
				results[i].Next = p.next
				delta := int64(len(p.next.Val)) - int64(len(p.prev.Val))
				if !p.present {
					delta += int64(len(p.key))
				}
				p.s.bytes.Add(delta)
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
					p.s.bytes.Add(-int64(len(p.key) + len(p.prev.Val)))
				}
			case engine.ActionNone:
			}
		}
	}

	for s, m := range clones {
		s, m := s, m
		{
			s.entries.Store(&m)
			s.publications.Add(1)
		}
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
		i := i
		{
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
}

// Len returns the number of entries.
func (t *Table) Len() int64 {
	var n int64
	for i := range t.shards {
		i := i
		{
			n += int64(len(*t.shards[i].entries.Load()))
		}
	}
	return n
}

// Bytes returns the size of the keys and values held.
func (t *Table) Bytes() int64 {
	var n int64
	for i := range t.shards {
		i := i
		{
			n += t.shards[i].bytes.Load()
		}
	}
	return n
}

// Clear removes every entry.
func (t *Table) Clear() {
	for i := range t.shards {
		i := i
		{
			s := &t.shards[i]
			s.mu.Lock()
			empty := map[string]engine.Record{}
			s.entries.Store(&empty)
			s.bytes.Store(0)
			s.minExp.Store(0)
			s.publications.Add(1)
			s.mu.Unlock()
		}
	}
}

// Shards returns the number of partitions.
func (t *Table) Shards() int { return len(t.shards) }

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
		expired []string
		next    int64
		bytes   int64
	)
	for k, r := range current {
		if r.Exp == 0 {
			continue
		}
		if r.Expired(now) {
			if len(expired) < budget {
				expired = append(expired, k)
				bytes += int64(len(k) + len(r.Val))
			} else if next == 0 || r.Exp < next {
				// Beyond the budget: remember it so the next sweep comes back.
				next = r.Exp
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
	s.bytes.Add(-bytes)
	s.minExp.Store(next)
	return len(expired), next
}

// Traits describes this table.
func (t *Table) Traits() engine.Traits {
	return engine.Traits{
		Name:    "copy-on-write sharded map",
		Ordered: false,
		// Each shard's published map is immutable, so a snapshot is just a
		// collected set of pointers.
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
		i := i
		{
			publications += t.shards[i].publications.Load()
		}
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
func (t *Table) Snapshot() engine.Snapshot {
	published := make([]*map[string]engine.Record, len(t.shards))
	for i := range t.shards {
		i := i
		{
			published[i] = t.shards[i].entries.Load()
		}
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
