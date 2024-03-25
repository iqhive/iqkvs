// Package striped implements the sharded read-write-mutex table: B-A in the
// design's register, and the balanced engine's default.
//
// Each shard is an ordinary map behind its own read-write mutex. A read takes a
// read lock and looks the key up; a write takes the write lock and modifies the
// map in place. Nothing is cloned, so a write costs the same whether the store
// holds a hundred entries or ten million, which is the property the
// copy-on-write table lacks and the reason this one exists.
//
// The cost is on the read path. Acquiring a read lock is a read-modify-write on
// a shared cache line, so readers do interfere with one another: the line
// holding the lock bounces between cores in proportion to the read rate. That
// is invisible on one core and clearly visible on thirty-two, and it is why the
// design requires the scaling measurement rather than a throughput
// number.
//
// This is the baseline the more elaborate candidates must beat. Whether a plain
// mutex would be faster than a read-write one at this read share is itself a
// criterion, which is why the alternative exists rather than being argued
// about.
package striped

import (
	"sort"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"

	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// Config configures a striped table.
type Config struct {
	// Shards is the number of independently locked partitions. More shards mean
	// less contention and more memory.
	Shards int
	// Hasher supplies the hash. A nil hasher means a randomly seeded one.
	Hasher ihash.Hasher
	// ExpectedEntries sizes the initial maps.
	ExpectedEntries int
}

const cacheLine = 64

// shard is one independently locked partition.
//
// The padding is not decoration. Without it several shards share a cache line,
// and two goroutines working on unrelated keys contend for that line as surely
// as if they shared a lock. The mutex comes first so that the padding lands
// after the fields that are written.
type shard struct {
	mu      sync.RWMutex // 24 bytes
	entries map[string]engine.Record

	rev uint64
	// keyBytes and valBytes are the bytes of keys and of values this shard
	// holds, counted apart because the front end reports them as two numbers;
	// see [engine.Engine.Bytes]. An overwrite touches only the second, which is
	// why the split costs the common write nothing.
	keyBytes int64
	valBytes int64
	minExp   int64

	contentions atomic.Uint64

	// Padding to a whole number of cache lines, so that the next shard in the
	// array starts on a fresh one. Without it two shards share a line and two
	// goroutines working on unrelated keys contend for it as surely as if they
	// shared a lock, which is precisely what sharding exists to prevent.
	// TestShardFitsWholeCacheLines keeps the arithmetic honest.
	_ [cacheLine - (24+8+8+8+8+8+8)%cacheLine]byte
}

// Table is a sharded map under read-write mutexes.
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

// New returns a striped table.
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
		t.shards[i].entries = make(map[string]engine.Record, perShard)
	}
	return t
}

// Hash returns the hash of a key.
func (t *Table) Hash(key string) uint64 { return t.hasher.String(key) }

func (t *Table) shardFor(h uint64) *shard { return &t.shards[ihash.Shard(h, len(t.shards))] }

// Get returns the record for a key.
func (t *Table) Get(h uint64, key string, now int64) (engine.Record, bool) {
	s := t.shardFor(h)
	s.mu.RLock()
	r, ok := s.entries[key]
	s.mu.RUnlock()

	if !ok || r.Expired(now) {
		return engine.Record{}, false
	}
	return r, true
}

// Update applies fn to a key.
func (t *Table) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	s := t.shardFor(h)
	if !s.mu.TryLock() {
		s.contentions.Add(1)
		s.mu.Lock()
	}
	defer s.mu.Unlock()
	return t.applyLocked(s, key, now, fn)
}

func (t *Table) applyLocked(s *shard, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	// Two views of the same entry. One whose expiry has passed and which no
	// sweep has reached is absent to every operation and is still occupying
	// space: prev and present are what is physically there and drive the
	// removal and the accounting, cur and found are what an operation sees and
	// drive the callback and the result. Collapsing them counts a key twice on
	// every overwrite of an expired entry and skips the deletion of one
	// entirely.
	prev, present := s.entries[key]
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
		s.rev++
		next.Ver = s.rev
		// The record is replaced wholesale rather than modified, so a reader
		// holding the read lock sees one state or the other and never a value
		// half written.
		s.entries[key] = next
		res.Next = next

		s.valBytes += int64(len(next.Val)) - int64(len(prev.Val))
		if !present {
			s.keyBytes += int64(len(key))
		}
		if next.Exp != 0 && (s.minExp == 0 || next.Exp < s.minExp) {
			s.minExp = next.Exp
		}

	case engine.ActionDelete:
		if present {
			delete(s.entries, key)
			s.keyBytes -= int64(len(key))
			s.valBytes -= int64(len(prev.Val))
		}

	case engine.ActionNone:
	}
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

	order := t.lockOrder(hs)
	for _, idx := range order {
		t.shards[idx].mu.Lock()
	}
	defer func() {
		items :=

			// Released in reverse order, mirroring acquisition.

			order

		for position := len(items) - 1; position >= 0; position-- {

			// Decide everything before changing anything, so a rejected batch leaves no
			// trace. This table mutates in place, so there is no clone to discard.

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
		// is physically there. They differ for an entry whose expiry has
		// passed and which no sweep has reached, and the accounting and the
		// removal must use the physical pair. Collapsing them here counts a
		// key twice on every batch overwrite of an expired entry and skips the
		// batch deletion of one, which is the same defect the single-key path
		// had and which the shared suite now covers on both.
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
		prev, present := s.entries[k]
		cur, found := prev, present
		if found && cur.Expired(now) {
			cur, found = engine.Record{}, false
		}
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

	for i, p := range plan {
		results[i] = engine.Result{Action: p.action, Prev: p.cur, PrevFound: p.found, PrevPresent: p.present}
		switch p.action {
		case engine.ActionSet:
			p.s.rev++
			p.next.Ver = p.s.rev
			p.s.entries[p.key] = p.next
			results[i].Next = p.next
			p.s.valBytes += int64(len(p.next.Val)) - int64(len(p.prev.Val))
			if !p.present {
				p.s.keyBytes += int64(len(p.key))
			}
			if p.next.Exp != 0 && (p.s.minExp == 0 || p.next.Exp < p.s.minExp) {
				p.s.minExp = p.next.Exp
			}
		case engine.ActionDelete:
			if p.present {
				delete(p.s.entries, p.key)
				p.s.keyBytes -= int64(len(p.key))
				p.s.valBytes -= int64(len(p.prev.Val))
			}
		case engine.ActionNone:
		}
		// Inside the batch's own locks, for the reason the single-key path
		// publishes inside the shard's: a batch is where a key changes just as
		// much as a Set is, and a subscriber that could see the two in the
		// wrong order would have no ordering at all.
		t.publishChangeLocked(p.key, results[i])
	}
	return results, nil
}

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
//
// It holds one shard's read lock at a time, so a writer is blocked only while
// the walk is inside its shard, and a change to a shard already passed is not
// seen. That is why this table does not claim a consistent range.
func (t *Table) Range(now int64, fn func(string, engine.Record) bool) {
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.RLock()
		// Collected under the lock and yielded outside it, so that a callback
		// which touches the store cannot deadlock against the walk.
		type kv struct {
			k string
			r engine.Record
		}
		batch := make([]kv, 0, len(s.entries))
		for k, r := range s.entries {
			if !r.Expired(now) {
				batch = append(batch, kv{k, r})
			}
		}
		s.mu.RUnlock()

		for _, e := range batch {
			if !fn(e.k, e.r) {
				return
			}
		}
	}
}

// Len returns the number of entries.
func (t *Table) Len() int64 {
	var n int64
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.RLock()
		n += int64(len(s.entries))
		s.mu.RUnlock()
	}
	return n
}

// Bytes returns the bytes of keys and of values held, counted apart.
//
// Each shard is read under its own lock, so the pair describes no single
// instant of the whole table, which is what [Table.Len] already does and for
// the same reason: holding every shard still to count them would stop every
// writer to answer a question about sizes.
func (t *Table) Bytes() (keys, values int64) {
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.RLock()
		keys += s.keyBytes
		values += s.valBytes
		s.mu.RUnlock()
	}
	return keys, values
}

// Clear removes every entry.
func (t *Table) Clear() {
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.Lock()
		s.entries = make(map[string]engine.Record)
		s.keyBytes = 0
		s.valBytes = 0
		s.minExp = 0
		s.mu.Unlock()
	}
}

// Shards returns the number of partitions.
func (t *Table) Shards() int { return len(t.shards) }

// Fence waits for the writes already inside this table to finish publishing.
//
// One pass over the shard locks, which is what this table's sections are: a
// write takes its shard's lock before it calls the caller's function and has
// published its entry before it lets the lock go, so a shard whose lock has
// been taken once since the caller barred new writes holds nothing a walk
// would miss. Nothing is held when this returns; see [engine.Engine.Fence].
func (t *Table) Fence() {
	for i := range t.shards {
		engine.Fence(&t.shards[i].mu)
	}
}

// SweepShard reclaims expired entries from one shard.
func (t *Table) SweepShard(idx int, now int64, budget int, onExpire func(string, engine.Record)) (int, int64) {
	s := &t.shards[idx]

	s.mu.RLock()
	minExp := s.minExp
	s.mu.RUnlock()
	if minExp == 0 || minExp > now {
		return 0, minExp
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	var (
		reclaimed int
		next      int64
	)
	for k, r := range s.entries {
		if r.Exp == 0 {
			continue
		}
		if r.Expired(now) {
			if reclaimed < budget {
				if onExpire != nil {
					onExpire(k, r)
				}
				delete(s.entries, k)
				s.keyBytes -= int64(len(k))
				s.valBytes -= int64(len(r.Val))
				reclaimed++
				continue
			}
			if next == 0 || r.Exp < next {
				next = r.Exp
			}
			continue
		}
		if next == 0 || r.Exp < next {
			next = r.Exp
		}
	}
	s.minExp = next
	return reclaimed, next
}

// ExpireKeys removes the named entries whose deadline has really passed.
//
// One section over the batch rather than one per key, because the front end
// files a key under the partition this table puts it in, so a batch belongs to
// one shard and taking its lock once is taking it once.
//
// The shard's earliest pending expiry is deliberately left alone; see
// [engine.Engine.ExpireKeys] for why an early hint is the safe direction.
func (t *Table) ExpireKeys(shard int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	s := &t.shards[shard]

	s.mu.Lock()
	defer s.mu.Unlock()

	reclaimed := 0
	for _, k := range keys {
		r, ok := s.entries[k]
		if !ok || !r.Expired(now) {
			continue
		}
		if onExpire != nil {
			onExpire(k, r)
		}
		delete(s.entries, k)
		s.keyBytes -= int64(len(k))
		s.valBytes -= int64(len(r.Val))
		reclaimed++
	}
	return reclaimed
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
		Name:              "striped map under read-write mutexes",
		Ordered:           false,
		Snapshot:          false,
		RangeIsConsistent: false,
		// This table publishes one partition at a time, so a reader walking
		// between two publications sees the earlier ones changed and the
		// later ones not. The batch is still indivisible against other
		// writers; it is readers it is not isolated from.
		BatchIsolated: false,
		// As for the copy-on-write table: a string key and a record holding a
		// string, plus the map's own per-entry overhead.
		GCPointersPerEntry: 2,
	}
}

// Stats adds this table's counters to a snapshot.
func (t *Table) Stats(dst *iqkvs.Stats) {
	var contentions uint64
	for i := range t.shards {
		contentions += t.shards[i].contentions.Load()
	}
	// The number that says whether the shard count is right: writers waiting
	// for a shard lock is the failure mode this design has, and counting it is
	// how an operator sees it before it becomes a tail-latency problem.
	dst.ShardLockContentions = contentions
	dst.GCPointersPerEntry = t.Traits().GCPointersPerEntry
}

// Close releases the table.
func (t *Table) Close() {}

var _ engine.Engine = (*Table)(nil)
