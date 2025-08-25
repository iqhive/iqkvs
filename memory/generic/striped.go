package generic

import (
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
)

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
