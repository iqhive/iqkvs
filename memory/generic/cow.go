package generic

import (
	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"iter"
	"maps"
	"sync"
	"sync/atomic"
)

// cowShard is one independently written partition of the copy-on-write table.
//
// The atomic pointer sits alone on its cache line. Readers load it constantly;
// if it shared a line with the writer's mutex, every write would invalidate
// that line on every core that was reading, and the read path's freedom from
// shared writes would be lost to a neighbour. cowShardFitsWholeCacheLines is
// what keeps the arithmetic honest, and the padding is independent of K and V
// because nothing here holds either of them inline.
type cowShard[K comparable, V any] struct {
	// A whole line of padding, so that whatever the allocator placed before
	// this shard cannot share a line with it.
	_ [cacheLine]byte

	// entries is the published generation. Readers load it and nothing else.
	entries atomic.Pointer[map[K]entry[V]]
	_       [cacheLine - 8]byte

	// The writer's fields, together on their own line.

	// mu serialises writers. Readers never take it.
	mu sync.Mutex

	// minExp is the earliest expiry in this shard, or zero if nothing expires.
	// It lets the sweeper skip a shard without walking it, which is what makes
	// sweeping affordable when most entries are permanent. It is a hint: it may
	// be earlier than the true minimum after a deletion, which costs a wasted
	// sweep and never a missed one.
	minExp atomic.Int64

	// publications counts how many times this shard has been replaced, which is
	// the cost of this design made visible.
	publications atomic.Uint64

	_ [cacheLine - (8 + 8 + 8)]byte
}

// cowTable is the copy-on-write structure, holding K and V instead of a string
// and a record.
//
// A read is one atomic load and one map lookup: no lock, no reference count and
// no write to shared memory, so readers do not interfere with one another. A
// write clones its shard's map, changes the clone and publishes it, so a write
// costs the size of a shard and a reader never sees a partial change.
type cowTable[K comparable, V any] struct {
	parts []cowShard[K, V]
	// hasher is the route a K takes to its hash, settled by [keyHasher] at
	// construction. The table holds the function rather than a seed because
	// which hash a store takes is the store's decision and not the
	// structure's: both tables hash the same way from the same configuration.
	hasher func(K) uint64
}

// newCOW returns a copy-on-write table hashing its keys with hasher.
func newCOW[K comparable, V any](shards, expected int, hasher func(K) uint64) *cowTable[K, V] {
	t := &cowTable[K, V]{
		parts:  make([]cowShard[K, V], shards),
		hasher: hasher,
	}
	perShard := 0
	if expected > 0 {
		perShard = expected/shards + 1
	}
	for i := range t.parts {
		m := make(map[K]entry[V], perShard)
		t.parts[i].entries.Store(&m)
	}
	return t
}

func (t *cowTable[K, V]) hash(key K) uint64 { return t.hasher(key) }

func (t *cowTable[K, V]) shardFor(h uint64) *cowShard[K, V] {
	return &t.parts[ihash.Shard(h, len(t.parts))]
}

// get returns the entry for a key. This is the whole read path: one atomic
// load, one map lookup, one comparison against the expiry.
func (t *cowTable[K, V]) get(h uint64, key K, now int64) (entry[V], bool) {
	m := *t.shardFor(h).entries.Load()
	e, ok := m[key]
	if !ok || e.expired(now) {
		return entry[V]{}, false
	}
	return e, true
}

// update applies fn to a key.
func (t *cowTable[K, V]) update(h uint64, key K, now int64, fn updateFunc[V]) (result[V], error) {
	s := t.shardFor(h)
	s.mu.Lock()
	defer s.mu.Unlock()

	current := *s.entries.Load()

	// Two views of the same slot: prev and present are what is physically
	// there, cur and found are what an operation can see. See updateFunc for
	// why they are not the same thing.
	prev, present := current[key]
	cur, found := prev, present
	if found && cur.expired(now) {
		cur, found = entry[V]{}, false
	}

	next, act, err := fn(cur, found, present)
	if err != nil {
		return result[V]{}, err
	}

	res := result[V]{action: act, prev: cur, prevFound: found, prevPresent: present}
	switch act {
	case actionNone:
		return res, nil
	case actionDelete:
		if !present {
			// Nothing to remove. Publishing an identical clone would cost a
			// whole shard copy to change nothing.
			return res, nil
		}
	case actionSet:
	}

	// Clone, change, publish. A reader sees the old map or the new one, never
	// a map being modified.
	updated := maps.Clone(current)
	switch act {
	case actionSet:
		updated[key] = next
		if next.exp != 0 {
			widenExpiry(&s.minExp, next.exp)
		}
	case actionDelete:
		delete(updated, key)
	case actionNone:
	}
	s.entries.Store(&updated)
	s.publications.Add(1)
	return res, nil
}

// widenExpiry moves a shard's expiry hint earlier, never later.
func widenExpiry(hint *atomic.Int64, exp int64) {
	for {
		cur := hint.Load()
		if cur != 0 && cur <= exp {
			return
		}
		if hint.CompareAndSwap(cur, exp) {
			return
		}
	}
}

// walk visits every live entry.
func (t *cowTable[K, V]) walk(now int64, fn func(K, entry[V]) bool) {
	for i := range t.parts {
		// Each shard's map is immutable once published, so this walks a fixed
		// generation of that shard even while it is being written.
		for k, e := range *t.parts[i].entries.Load() {
			if e.expired(now) {
				continue
			}
			if !fn(k, e) {
				return
			}
		}
	}
}

// count returns how many entries are live at now.
//
// Each published generation is immutable, so this reads it directly instead of
// going through walk, which would need a callback and would allocate one on
// every call to produce a single number.
func (t *cowTable[K, V]) count(now int64) int64 {
	var n int64
	for i := range t.parts {
		m := *t.parts[i].entries.Load()
		if now == 0 {
			// The store has never held an entry with an expiry, so no entry in
			// here can have passed one and the map's own length is the answer.
			n += int64(len(m))
			continue
		}
		for _, e := range m {
			if !e.expired(now) {
				n++
			}
		}
	}
	return n
}

// occupied returns the number of slots in use.
func (t *cowTable[K, V]) occupied() int64 {
	var n int64
	for i := range t.parts {
		n += int64(len(*t.parts[i].entries.Load()))
	}
	return n
}

// earliestExpiry returns the earliest deadline any shard still holds. It reads
// the shard hints and nothing else, for the reason the striped table's does.
func (t *cowTable[K, V]) earliestExpiry() int64 {
	var earliest int64
	for i := range t.parts {
		if exp := t.parts[i].minExp.Load(); exp != 0 && (earliest == 0 || exp < earliest) {
			earliest = exp
		}
	}
	return earliest
}

// clear removes every entry.
func (t *cowTable[K, V]) clear() {
	for i := range t.parts {
		s := &t.parts[i]
		s.mu.Lock()
		empty := map[K]entry[V]{}
		s.entries.Store(&empty)
		s.minExp.Store(0)
		s.publications.Add(1)
		s.mu.Unlock()
	}
}

func (t *cowTable[K, V]) shards() int { return len(t.parts) }

// sweepShard reclaims expired entries from one shard.
func (t *cowTable[K, V]) sweepShard(idx int, now int64, budget int, onExpire func(K, entry[V])) (int, int64) {
	s := &t.parts[idx]

	// The cheap path: nothing in this shard expires, or nothing has expired
	// yet, so there is no need to lock it or walk it.
	if minExp := s.minExp.Load(); minExp == 0 || minExp > now {
		return 0, minExp
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	current := *s.entries.Load()
	var (
		expired []K
		next    int64
	)
	for k, e := range current {
		if e.exp == 0 {
			continue
		}
		if e.expired(now) && len(expired) < budget {
			expired = append(expired, k)
			continue
		}
		// Either still live, or expired and beyond this pass's budget: either
		// way the next sweep must come back for it.
		if next == 0 || e.exp < next {
			next = e.exp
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
	s.minExp.Store(next)
	return len(expired), next
}

func (t *cowTable[K, V]) traits() traits {
	return traits{name: "copy-on-write sharded map", snapshot: true, ordered: false}
}

// stats adds this structure's counters to a snapshot.
func (t *cowTable[K, V]) stats(dst *iqkvs.Stats) {
	var publications uint64
	for i := range t.parts {
		publications += t.parts[i].publications.Load()
	}
	dst.Publications = publications
	// Every write to this table replaces a whole shard, so every publication
	// is structural. Making that visible is the point: a store whose
	// publication count tracks its write count is a store using the wrong
	// engine.
	dst.StructuralPublications = publications
}

// snapshot returns a point-in-time view: one pointer per shard, to generations
// that are immutable already.
//
// Every writer's mutex is held while the pointers are collected, and that is
// what makes the view an instant rather than a smear. Collecting them one at a
// time with the writers running admits this: a write lands in a shard the
// collection has not reached yet and is included, while an earlier write to a
// shard it has already passed is not, so the view shows the second of two
// ordered writes without the first. No instant of the store ever looked like
// that, and a caller told they hold a point in time would have no way to tell.
//
// What that costs a writer is not one atomic load per shard, and saying so is
// worth the space because this is the only place in the structure where a
// writer waits on a shard it is not writing to. The locks are taken in order
// and every one is held until the last is in hand, so a writer whose shard was
// taken first is held for the whole collection rather than for its own shard's
// turn. Each acquisition can queue behind a write that is part way through
// cloning its shard, which is the size of a shard and not the length of a load.
// The wait therefore accumulates along the shards instead of summing loads
// across them, and under concurrent writing both the collection and the writes
// it blocks cost a great deal more than an uncontended snapshot suggests.
//
// The shard count pulls both ways and is not worth guessing at: more shards
// mean more acquisitions and so more places to queue, while each shard is
// smaller and so each clone that might be queued behind is shorter.
//
// No figure is quoted here because this repository has none it can stand
// behind. BenchmarkSnapshot measures the uncontended collection, which is a
// floor rather than a bound; BenchmarkSnapshotUnderWrites measures what a
// writer pays while somebody is taking snapshots; and the B-RM suites named in
// the read-mostly engine selection are where either becomes authoritative, on a machine that is named
// and quiet.
//
// Readers pay nothing at all: they never take these locks.
//
// The slice is allocated first so that the allocator is not called while every
// writer in the store is waiting.
func (t *cowTable[K, V]) snapshot() view[K, V] {
	published := make([]*map[K]entry[V], len(t.parts))
	// Ascending order, which is the only order anything here takes more than
	// one of these locks in, so there is no pair of goroutines that can hold
	// what the other one wants.
	for i := range t.parts {
		t.parts[i].mu.Lock()
	}
	for i := range t.parts {
		published[i] = t.parts[i].entries.Load()
	}
	for i := range t.parts {
		t.parts[i].mu.Unlock()
	}
	return &cowView[K, V]{maps: published}
}

type cowView[K comparable, V any] struct {
	maps []*map[K]entry[V]
}

func (v *cowView[K, V]) get(h uint64, key K, now int64) (entry[V], bool) {
	if v.maps == nil {
		return entry[V]{}, false
	}
	e, ok := (*v.maps[ihash.Shard(h, len(v.maps))])[key]
	if !ok || e.expired(now) {
		return entry[V]{}, false
	}
	return e, true
}

func (v *cowView[K, V]) walk(now int64, fn func(K, entry[V]) bool) {
	for _, mp := range v.maps {
		for k, e := range *mp {
			if e.expired(now) {
				continue
			}
			if !fn(k, e) {
				return
			}
		}
	}
}

// count returns how many entries in the view are live at now.
//
// The generations this holds were immutable when they were published and are
// still immutable now, so this reads their lengths rather than going through
// walk, which would allocate a callback on every call to arrive at a single
// number. A released view has no generations and counts nothing.
func (v *cowView[K, V]) count(now int64) int64 {
	var n int64
	for _, mp := range v.maps {
		if now == 0 {
			// The store has never held an entry with an expiry, so no entry in
			// here can have passed one and the map's own length is the answer.
			n += int64(len(*mp))
			continue
		}
		for _, e := range *mp {
			if !e.expired(now) {
				n++
			}
		}
	}
	return n
}

// release drops the view, so that the generations it held can be collected.
func (v *cowView[K, V]) release() { v.maps = nil }

// stripedShard is one independently locked partition.
//
// The padding is not decoration. Without it several shards share a cache line,
// and two goroutines working on unrelated keys contend for that line as surely
// as if they shared a lock. The mutex comes first so that the padding lands
// after the fields that are written, and the arithmetic is independent of K and
// V because nothing here holds either of them inline.
type stripedShard[K comparable, V any] struct {
	mu      sync.RWMutex // 24 bytes
	entries map[K]entry[V]

	// minExp is the earliest expiry in this shard, or zero if nothing expires.
	// It lets a sweep skip a shard without walking it, and it is atomic rather
	// than held under mu so that the skip needs no lock at all. That matters
	// because a write a bound is about to refuse takes a pass over every shard
	// to look for room, and sixty-four read locks taken to read sixty-four
	// numbers is most of what such a refusal would cost.
	//
	// It is written only under mu, by the write that files a deadline and by
	// the sweep that clears one, so the two cannot lose each other's update.
	// It is a hint: it may be earlier than the true minimum after a deletion,
	// which costs a wasted sweep and never a missed one.
	minExp atomic.Int64

	// contentions counts writers that had to wait for the shard lock, which is
	// the failure mode this design has and the number that says whether the
	// shard count is right.
	contentions atomic.Uint64

	_ [cacheLine - (24+8+8+8)%cacheLine]byte
}

// stripedTable is the read-write-mutex structure, holding K and V instead of a
// string and a record.
//
// A write modifies the map in place, so it costs the same whether the store
// holds a hundred entries or ten million, which is the property the
// copy-on-write structure lacks. The cost is on the read path: taking a read
// lock is a read-modify-write on a shared cache line, so readers do interfere
// with one another as the core count rises.
type stripedTable[K comparable, V any] struct {
	parts []stripedShard[K, V]
	// hasher is the route a K takes to its hash, settled by [keyHasher] at
	// construction, for the reason the copy-on-write table holds one.
	hasher func(K) uint64
}

// newStriped returns a striped table hashing its keys with hasher.
func newStriped[K comparable, V any](shards, expected int, hasher func(K) uint64) *stripedTable[K, V] {
	t := &stripedTable[K, V]{
		parts:  make([]stripedShard[K, V], shards),
		hasher: hasher,
	}
	perShard := 0
	if expected > 0 {
		perShard = expected/shards + 1
	}
	for i := range t.parts {
		t.parts[i].entries = make(map[K]entry[V], perShard)
	}
	return t
}

func (t *stripedTable[K, V]) hash(key K) uint64 { return t.hasher(key) }

func (t *stripedTable[K, V]) shardFor(h uint64) *stripedShard[K, V] {
	return &t.parts[ihash.Shard(h, len(t.parts))]
}

// get returns the entry for a key.
func (t *stripedTable[K, V]) get(h uint64, key K, now int64) (entry[V], bool) {
	s := t.shardFor(h)
	s.mu.RLock()
	e, ok := s.entries[key]
	s.mu.RUnlock()

	if !ok || e.expired(now) {
		return entry[V]{}, false
	}
	return e, true
}

// update applies fn to a key.
func (t *stripedTable[K, V]) update(h uint64, key K, now int64, fn updateFunc[V]) (result[V], error) {
	s := t.shardFor(h)
	if !s.mu.TryLock() {
		s.contentions.Add(1)
		s.mu.Lock()
	}
	defer s.mu.Unlock()

	// Two views of the same slot: prev and present are what is physically
	// there, cur and found are what an operation can see. See updateFunc for
	// why they are not the same thing.
	prev, present := s.entries[key]
	cur, found := prev, present
	if found && cur.expired(now) {
		cur, found = entry[V]{}, false
	}

	next, act, err := fn(cur, found, present)
	if err != nil {
		return result[V]{}, err
	}

	res := result[V]{action: act, prev: cur, prevFound: found, prevPresent: present}
	switch act {
	case actionSet:
		// The entry is replaced wholesale rather than modified, so a reader
		// holding the read lock sees one state or the other and never a value
		// half written.
		s.entries[key] = next
		if next.exp != 0 {
			widenExpiry(&s.minExp, next.exp)
		}
	case actionDelete:
		if present {
			delete(s.entries, key)
		}
	case actionNone:
	}
	return res, nil
}

// walk visits every live entry.
//
// It holds one shard's read lock at a time, so a writer is blocked only while
// the walk is inside its shard, and a change to a shard already passed is not
// seen. That is why this structure does not claim a consistent walk.
func (t *stripedTable[K, V]) walk(now int64, fn func(K, entry[V]) bool) {
	type item struct {
		k K
		e entry[V]
	}
	for i := range t.parts {
		s := &t.parts[i]
		s.mu.RLock()
		// Collected under the lock and yielded outside it, so that a callback
		// which touches the store cannot deadlock against the walk.
		batch := make([]item, 0, len(s.entries))
		for k, e := range s.entries {
			if !e.expired(now) {
				batch = append(batch, item{k, e})
			}
		}
		s.mu.RUnlock()

		for _, it := range batch {
			if !fn(it.k, it.e) {
				return
			}
		}
	}
}

// count returns how many entries are live at now.
//
// It counts inside the read lock rather than going through walk, and the
// difference is the whole reason it exists. walk copies a shard's live entries
// out before yielding any of them, so that a callback which writes to the store
// cannot deadlock against the lock the walk is holding. A count has no callback
// to protect and so should not buy that copy: on a store of a hundred thousand
// entries it was megabytes of it, allocated afresh every time anybody asked how
// many entries there were. How much of the time that copy was is a question for
// BenchmarkLen, which times both structures against both expiry cases, and no
// ratio is quoted here because none has been taken on a machine quiet enough to
// stand behind.
func (t *stripedTable[K, V]) count(now int64) int64 {
	var n int64
	for i := range t.parts {
		s := &t.parts[i]
		s.mu.RLock()
		switch now {
		case 0:
			// The store has never held an entry with an expiry, so no entry in
			// here can have passed one and the map's own length is the answer.
			n += int64(len(s.entries))
		default:
			for _, e := range s.entries {
				if !e.expired(now) {
					n++
				}
			}
		}
		s.mu.RUnlock()
	}
	return n
}

// occupied returns the number of slots in use.
func (t *stripedTable[K, V]) occupied() int64 {
	var n int64
	for i := range t.parts {
		s := &t.parts[i]
		s.mu.RLock()
		n += int64(len(s.entries))
		s.mu.RUnlock()
	}
	return n
}

// earliestExpiry returns the earliest deadline any shard still holds.
//
// The shard hints are read without their locks, which is what they are atomic
// for. A hint that changes while this is running belongs to a write or a sweep
// that this pass could not have seen anyway, and the answer stays no later than
// a deadline the table holds because a hint only ever moves earlier except
// under the lock of the sweep that has just removed what it named.
func (t *stripedTable[K, V]) earliestExpiry() int64 {
	var earliest int64
	for i := range t.parts {
		if exp := t.parts[i].minExp.Load(); exp != 0 && (earliest == 0 || exp < earliest) {
			earliest = exp
		}
	}
	return earliest
}

// clear removes every entry.
func (t *stripedTable[K, V]) clear() {
	for i := range t.parts {
		s := &t.parts[i]
		s.mu.Lock()
		s.entries = make(map[K]entry[V])
		s.minExp.Store(0)
		s.mu.Unlock()
	}
}

func (t *stripedTable[K, V]) shards() int { return len(t.parts) }

// sweepShard reclaims expired entries from one shard.
func (t *stripedTable[K, V]) sweepShard(idx int, now int64, budget int, onExpire func(K, entry[V])) (int, int64) {
	s := &t.parts[idx]

	// The cheap path: nothing in this shard expires, or nothing has expired yet,
	// so there is no need to lock it or walk it.
	if minExp := s.minExp.Load(); minExp == 0 || minExp > now {
		return 0, minExp
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	var (
		reclaimed int
		next      int64
	)
	for k, e := range s.entries {
		if e.exp == 0 {
			continue
		}
		if e.expired(now) && reclaimed < budget {
			if onExpire != nil {
				onExpire(k, e)
			}
			delete(s.entries, k)
			reclaimed++
			continue
		}
		// Either still live, or expired and beyond this pass's budget: either
		// way the next sweep must come back for it.
		if next == 0 || e.exp < next {
			next = e.exp
		}
	}
	s.minExp.Store(next)
	return reclaimed, next
}

func (t *stripedTable[K, V]) traits() traits {
	return traits{name: "striped map under read-write mutexes", snapshot: false, ordered: false}
}

// stats adds this structure's counters to a snapshot.
func (t *stripedTable[K, V]) stats(dst *iqkvs.Stats) {
	var contentions uint64
	for i := range t.parts {
		contentions += t.parts[i].contentions.Load()
	}
	dst.ShardLockContentions = contentions
}

// Snapshot returns a point-in-time view of the store.
//
// The view is unaffected by later writes. It holds the generations it was taken
// from alive, so a long-lived snapshot of a store that is being written to
// keeps every superseded generation in memory, and with it every K and V those
// generations held: release it when done.
//
// It is on [ReadMostly] alone because only the copy-on-write structure has
// published generations to hand out. A structure that mutates in place would
// have to copy everything, and a method that quietly cost that much would be a
// trap.
//
// This one copies nothing, which is not the same as costing nothing. Taking it
// holds every shard's writer lock at once, so writers are stalled for as long
// as the whole collection takes rather than for a shard of it, and a caller who
// takes snapshots in a loop will be felt by every writer in the store. Readers
// never take those locks and are unaffected.
func (r *ReadMostly[K, V]) Snapshot() *Snapshot[K, V] {
	sn, ok := r.tbl.(snapshotter[K, V])
	if !ok {
		return nil
	}
	return &Snapshot[K, V]{view: sn.snapshot(), store: r.genericStore}
}

// Snapshot is a point-in-time view of a [ReadMostly] store.
//
// It answers from the generations that were published when it was taken.
// Expiry still applies: an entry whose deadline passes after the snapshot was
// taken becomes invisible in the snapshot too, because an expiry is a property
// of the entry rather than of the view.
type Snapshot[K comparable, V any] struct {
	view  view[K, V]
	store *genericStore[K, V]
}

// Get returns the value stored under key as of the snapshot.
func (s *Snapshot[K, V]) Get(key K) (V, bool) {
	var zero V
	if s == nil || s.view == nil {
		return zero, false
	}
	e, ok := s.view.get(s.store.tbl.hash(key), key, s.store.nowIfNeeded())
	if !ok {
		return zero, false
	}
	return s.store.out(e.val), true
}

// Len returns how many entries are visible in the snapshot.
//
// It asks the view to count rather than walking it, for the reason
// [genericStore.Len] asks the table: a walk exists to hand every entry to a
// callback, and a caller who wants a number should not allocate one to be given
// it.
//
// Counting is not the same as the size of the generations the view holds.
// Expiry belongs to the entry rather than to the view, so an entry whose
// deadline has passed since the snapshot was taken is invisible here and is not
// counted, exactly as [Snapshot.Get] will not return it.
func (s *Snapshot[K, V]) Len() int64 {
	if s == nil || s.view == nil {
		return 0
	}
	return s.view.count(s.store.nowIfNeeded())
}

// All returns an iterator over every visible entry in the snapshot.
//
// Unlike the store's walk this one is a single instant, and it is one because
// the shards' generations were collected with every writer held off rather than
// one at a time while writing continued. What that buys is an order: the view
// cannot show the later of two ordered writes without the earlier one, which a
// view assembled from several moments can.
func (s *Snapshot[K, V]) All() iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		if s == nil || s.view == nil {
			return
		}
		s.view.walk(s.store.nowIfNeeded(), func(k K, e entry[V]) bool {
			return yield(k, s.store.out(e.val))
		})
	}
}

// Release drops the view, so that the generations it holds can be collected.
//
// Forgetting to call it is how a snapshot becomes a memory leak: it keeps every
// generation it was taken from alive for as long as it exists.
func (s *Snapshot[K, V]) Release() {
	if s != nil && s.view != nil {
		s.view.release()
		s.view = nil
	}
}
