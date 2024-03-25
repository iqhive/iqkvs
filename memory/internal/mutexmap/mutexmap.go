// Package mutexmap implements the sharded plain-mutex table: B-B in the
// design's register, and the control for a question about B-A that
// nobody here has measured.
//
// It is [github.com/iqhive/iqkvs/memory/internal/striped] with sync.RWMutex
// replaced by sync.Mutex and nothing else changed. That is the whole design.
// The value of a control is that the diff is the hypothesis: if the two tables
// differ in the bake-off, the lock type is the only thing the difference can be
// attributed to, and the received wisdom about read-write locks either survives
// this workload or does not.
//
// # What this gives up
//
// Concurrent readers. Under a read-write mutex two goroutines reading
// different keys in the same shard overlap in the critical section and
// serialise only on the lock word; under a plain mutex they serialise on the
// map lookup as well. Read scaling is therefore bounded by the shard count
// rather than by the core count, and the only remedy is more shards. Nothing
// else is lost: the accounting, the batch protocol, the sweep and the range
// semantics are identical to B-A, including B-A's admission that a range is not
// consistent.
//
// # What it gets back, and what it costs
//
// Two things, and both are structural rather than hoped for. A write is
// cheaper: sync.RWMutex.Lock is sync.Mutex.Lock plus an atomic subtraction on
// the reader counter and, when readers are present, a wait for them to drain,
// so the exclusive path here does strictly less work. And a shard is smaller:
// sync.Mutex is 8 bytes against sync.RWMutex's 24, so the same seven fields
// come to 56 bytes rather than 72, and B-A's padding expression rounds 72 up to
// a second whole line where it rounds 56 up to one. A shard is therefore 64 bytes
// here against 128 there, half of that from the lock and half from the
// rounding, and TestShardIsOneCacheLine measures both numbers rather than
// asserting them. The shard array is consequently half the size, which only
// matters at shard counts high enough to push it out of L1.
//
// The cost is the read path. Both locks make a reader do two atomic
// read-modify-writes on one word the whole shard shares, so the uncontended
// read costs the same in either table; what differs is what happens once a
// second reader arrives. Under a read-write mutex the second reader's map
// lookup overlaps the first's, so the shard's read throughput tends to one
// operation per lock-word transfer. Under this one it tends to one operation
// per lock-word transfer plus one map lookup, and a map lookup on a table too
// large for cache is not a short critical section at all: it is a hash, a group
// probe and a dependent load that misses.
//
// # The prediction
//
// Written before the measurement, because one written afterwards is worth
// nothing.
//
// The contention that decides this is per shard, not per table, so the variable
// is the ratio of goroutines to shards rather than the goroutine count on its
// own. With uniformly distributed keys, G goroutines and S shards, the expected
// number of goroutines inside one shard is G/S.
//
//   - At G/S below one, which is the default configuration of 64 shards on any
//     machine the bake-off will run on, the two tables should be within noise on
//     reads, because an uncontended sync.Mutex.Lock and an uncontended
//     RWMutex.RLock are each one atomic instruction on a line nobody else wants.
//     B-B should win the mixed workloads outright by 5 to 15 per cent of lock
//     cost, on the strength of the cheaper exclusive acquisition alone.
//   - The crossover is at roughly G/S = 2. Below it B-B wins at every read
//     ratio; above it B-A's overlapping readers start to pay for its heavier
//     writes.
//   - Above the crossover the second variable appears. At G/S of 8 or more I
//     expect B-A to win above about 90 per cent reads and to lose below it,
//     because every write under a read-write mutex waits for the readers to
//     drain and pays two more atomics for the privilege, and one write in ten is
//     enough to spend the readers' winnings.
//   - At 100 per cent reads on a single shard with 32 goroutines, which is the
//     corner where this table has nowhere left to hide, I expect B-A to be ahead
//     by something between 1.5x and 2x, that being one plus the ratio of the map
//     lookup to the lock-word transfer.
//
// The honest summary of the prediction is that B-A is the better table only
// where sharding has already failed, and that if the bake-off shows B-B ahead
// at the shard counts this store actually uses, the read-write mutex is a cost
// paid for a case the striping was supposed to prevent.
package mutexmap

import (
	"sort"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"

	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// Config configures a plain-mutex table.
type Config struct {
	// Shards is the number of independently locked partitions. More shards mean
	// less contention and more memory, and this table is more sensitive to the
	// choice than B-A is, because its readers contend with one another.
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
//
// The field order is B-A's, so that the two shards can be compared field by
// field. The arithmetic differs only because sync.Mutex is 8 bytes where
// sync.RWMutex is 24, which is what brings this shard to a single line.
type shard struct {
	mu      sync.Mutex // 8 bytes, against 24 for a sync.RWMutex
	entries map[string]engine.Record

	rev uint64
	// keyBytes and valBytes are the bytes of keys and of values this shard
	// holds, counted apart because the front end reports them as two numbers;
	// see [engine.Engine.Bytes]. An overwrite touches only the second.
	keyBytes int64
	valBytes int64
	minExp   int64

	contentions atomic.Uint64

	// Padding to a whole number of cache lines, so that the next shard in the
	// array starts on a fresh one. Without it two shards share a line and two
	// goroutines working on unrelated keys contend for it as surely as if they
	// shared a lock, which is precisely what sharding exists to prevent.
	// TestShardIsOneCacheLine keeps the arithmetic honest.
	_ [cacheLine - (8+8+8+8+8+8+8)%cacheLine]byte
}

// Table is a sharded map under plain mutexes.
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

// New returns a plain-mutex table.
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
//
// This is the line the whole candidate turns on: the lookup runs under the one
// exclusive lock the shard has, so a concurrent reader of an unrelated key in
// this shard waits for it. The expiry test is deliberately outside the critical
// section, as it is in B-A, because holding an exclusive lock across work that
// does not touch the map would make the comparison measure that instead of the
// lock.
//
// No contention counter is taken here, even though a plain mutex is the one
// lock type where readers can contend. Instrumenting the read path would be a
// second difference from B-A, and the bake-off could then no longer attribute a
// difference in the numbers to the lock type. The counter stays where B-A puts
// it, which keeps the two figures comparable and means this table's read
// contention has to be read off the throughput curve rather than off a counter.
func (t *Table) Get(h uint64, key string, now int64) (engine.Record, bool) {
	s := t.shardFor(h)
	s.mu.Lock()
	r, ok := s.entries[key]
	s.mu.Unlock()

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
		// The record is replaced wholesale rather than modified. Under this
		// lock no reader can be inside the map at all, but the property is kept
		// because it is B-A's, and a table that relied on exclusion here would
		// no longer be one lock type away from B-A.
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
		// publishes inside the shard's: a key changed by a batch is a key
		// changed, and a subscriber that saw batch and single writes in an
		// order nothing decided would have no ordering at all.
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
// It holds one shard's lock at a time, so the rest of the table stays open
// while the walk is inside a shard, and a change to a shard already passed is
// not seen. That is why this table does not claim a consistent range.
func (t *Table) Range(now int64, fn func(string, engine.Record) bool) {
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.Lock()
		// Collected under the lock and yielded outside it, so that a callback
		// which touches the store cannot deadlock against the walk. B-A needs
		// this for its writers; here it also matters for readers, since under
		// one exclusive lock a callback that read from this shard would
		// deadlock rather than merely wait.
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
		s.mu.Unlock()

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
		s.mu.Lock()
		n += int64(len(s.entries))
		s.mu.Unlock()
	}
	return n
}

// Bytes returns the bytes of keys and of values held, counted apart.
//
// Each shard is read under its own lock, so the pair describes no single
// instant of the whole table, exactly as [Table.Len] does not.
func (t *Table) Bytes() (keys, values int64) {
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.Lock()
		keys += s.keyBytes
		values += s.valBytes
		s.mu.Unlock()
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
//
// The cheap look at the pending expiry stays a separate acquisition rather than
// being folded into the sweep, because the point of the hint is that a shard
// with nothing to do is left alone. Under a plain mutex that first acquisition
// is exclusive where B-A's was shared, so a sweeper ticking over a store with
// no expiring entries briefly locks every shard in turn. It holds each for two
// loads, which is why it is still worth doing rather than sweeping blind.
func (t *Table) SweepShard(idx int, now int64, budget int, onExpire func(string, engine.Record)) (int, int64) {
	s := &t.shards[idx]

	s.mu.Lock()
	minExp := s.minExp
	s.mu.Unlock()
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
		Name:    "striped map under plain mutexes",
		Ordered: false,
		// A table mutated in place cannot hand out a moment without copying
		// everything, so no snapshot is claimed and none is implemented.
		Snapshot: false,
		// Range walks one shard at a time and releases each lock before taking
		// the next, so it observes as many instants as there are shards.
		RangeIsConsistent: false,
		// This table publishes one partition at a time, so a reader walking
		// between two publications sees the earlier ones changed and the
		// later ones not. The batch is still indivisible against other
		// writers; it is readers it is not isolated from.
		BatchIsolated: false,
		// Counted from this table's own layout rather than taken from B-A's,
		// even though the two layouts agree: the entry is a map from a string
		// key to an engine.Record, so the collector traces the key's data
		// pointer and the record's value pointer, and nothing else in the
		// record is a pointer. TestGCPointersPerEntryMatchesTheLayout counts
		// the fields rather than asserting the number.
		GCPointersPerEntry: 2,
		// A Go map has no structural limit this table would hit first.
		MaxEntries: 0,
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
	// how an operator sees it before it becomes a tail-latency problem. It is
	// an undercount here in a way it is not in B-A, because readers of this
	// table wait for the same lock and are not counted; see Get for why that is
	// deliberate.
	dst.ShardLockContentions = contentions
	dst.GCPointersPerEntry = t.Traits().GCPointersPerEntry
}

// Close releases the table.
func (t *Table) Close() {}

var _ engine.Engine = (*Table)(nil)
