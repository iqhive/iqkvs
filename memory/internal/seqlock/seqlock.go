package seqlock

import (
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"

	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/testhook"
)

// Config configures a sequence-lock table.
type Config struct {
	// Shards is the number of independently written partitions. A shard is the
	// unit a sequence counter covers, so more shards mean that a writer
	// invalidates fewer readers as well as that writers contend less.
	Shards int
	// Hasher supplies the hash. A nil hasher means a randomly seeded one.
	Hasher ihash.Hasher
	// ExpectedEntries sizes the initial slot arrays, so that a store told how
	// big it will be does not pay for the rebuilds on the way there.
	ExpectedEntries int
}

const (
	cacheLine = 64

	// slotBytes is the size of one slot, which [Table.Stats] reports as index
	// memory. It is a constant rather than an expression because production
	// code may not use unsafe; TestSlotIsTheSizeTheStatsClaim holds it to the
	// structure.
	slotBytes = 48

	// minSlots is the smallest slot array. Eight slots is one cache line of
	// hashes and keeps an empty shard cheap, which matters because a store with
	// many shards and few keys has mostly empty shards.
	minSlots = 8

	// loadNum and loadDen are the load factor as a fraction. Linear probing
	// degrades sharply as an array fills, and seven tenths is the point past
	// which the average probe run starts to grow faster than the memory saved.
	loadNum, loadDen = 7, 10

	// minTombs is how many dead slots a shard tolerates before a deletion or a
	// sweep rebuilds it, however few live entries it holds.
	//
	// A floor is needed because the other half of the rule compares the dead
	// against the live, and a shard holding one entry would otherwise rebuild
	// on every second deletion for the sake of one key string. Eight is one
	// cache line of hashes, which is the same reason minSlots is eight, and it
	// is what a shard emptied entirely is left holding until it is used again.
	minTombs = 8

	// optimisticAttempts is how many times a read tries the lock-free protocol
	// before it gives up and takes the shard's read lock.
	//
	// A window contains a handful of stores, so a reader that meets one is
	// usually through on its next attempt. Four attempts ride out a short
	// window without burning a core against a writer that is not going to stop,
	// and the lock behind them is what makes a read terminate at all.
	optimisticAttempts = 4
)

// slot is one key's home in the open-addressed array.
//
// The fields are split the way they are because of what each one is allowed to
// do while a reader is looking at it. The key never changes once published, so
// it can be a plain string and cost one word rather than two. The hash is the
// publication point, so it must be atomic and must be stored last. The
// revision and the expiry change on every write and are read by every reader,
// so they must be atomic, and they are inline so that an expired entry can be
// rejected without touching the value. The value changes too and is two words,
// which no atomic can carry, so it is a pointer to an immutable string.
type slot struct {
	// key is written once, before hash is stored, and never again while this
	// array is live. A deleted slot keeps its key so that the same key can
	// reuse it without anyone rewriting the field under a reader.
	key string
	// hash is zero until the slot is claimed, which is what ends a probe run,
	// and the stamped hash afterwards.
	hash atomic.Uint64
	// val is nil for a slot whose key has been deleted.
	val atomic.Pointer[string]
	ver atomic.Uint64
	exp atomic.Int64
}

// table is one shard's slot array.
//
// The mask is stored beside the slice because the length is always a power of
// two and the index is therefore a mask rather than a division, and because
// recomputing it per probe step would read a second field anyway.
type table struct {
	slots []slot
	mask  uint64
}

// newTable returns an array of exactly n slots, which the caller has already
// rounded to a power of two.
func newTable(n int) *table {
	//nolint:gosec // n is a power of two of at least minSlots, so n-1 is positive and fits.
	return &table{slots: make([]slot, n), mask: uint64(n - 1)}
}

// stamp turns a hash into the non-zero value a claimed slot stores, because
// zero has to mean never claimed for a probe run to know where it ends.
//
// Forcing the low bit costs one bit of discrimination when comparing hashes and
// saves a whole word of state per slot. It cannot cost correctness, because a
// slot is a match only when its key compares equal as well.
func stamp(h uint64) uint64 { return h | 1 }

// bucket is where a probe run for h begins.
//
// It deliberately skips bit zero, which [stamp] overwrites. A rebuild probes
// the new array with the stamp it read out of the old slot rather than with the
// key's hash, which it no longer has, and those two must land in the same
// bucket or a rebuilt key becomes unreachable. Bit zero is the only bit the two
// differ in, so leaving it out of the index makes them agree. The shard index
// is taken from the top thirty-two bits, so the two uses of one hash still
// carry different information.
func bucket(h, mask uint64) uint64 { return (h >> 1) & mask }

// probe returns the slot holding key, or the first never-claimed slot in the
// probe run when the key is absent, so that one walk serves both a lookup and
// an insertion.
//
// It is the only place a slot's plain key field is read. The hash is loaded
// first and the key is read only when it is non-zero, which is what orders the
// read after the write that placed the key there.
func (tb *table) probe(h uint64, key string) (found, free *slot) {
	i := bucket(h, tb.mask)
	want := stamp(h)
	// Bounded by the array's length rather than trusting the load factor to
	// leave a hole. A reader walks concurrently with writers claiming slots,
	// and a loop that can only be left by finding one would be unbounded if
	// that invariant were ever broken.
	for range len(tb.slots) {
		c := &tb.slots[i]
		got := c.hash.Load()
		if got == 0 {
			return nil, c
		}
		if got == want && c.key == key {
			return c, nil
		}
		i = (i + 1) & tb.mask
	}
	return nil, nil
}

// shard is one independently written partition.
//
// The field order is the design. The sequence counter and the table pointer are
// the only two words a successful read touches, so they get a cache line to
// themselves: putting the entry count next to them would let every write
// invalidate the line every reader is loading, which is the sharing this design
// exists to remove. The retry counters sit apart from the writer's fields for
// the same reason in reverse, since they are written only by readers that are
// already contending.
type shard struct {
	// seq is even when the shard is stable and odd while a writer is inside its
	// window.
	seq atomic.Uint64
	// tab is the current slot array. A replaced array is never written again,
	// so a reader holding one reads frozen memory.
	tab atomic.Pointer[table]

	_ [cacheLine - 16]byte

	// mu serialises writers against each other and against the readers that
	// have given up on the lock-free protocol. It is a read-write mutex rather
	// than a plain one so that a fallback costs a reader what a read costs on
	// the striped table and no more: several readers that have fallen back can
	// still proceed together, and a shard under a writer heavy enough to defeat
	// the counter degrades to the baseline rather than past it.
	mu   sync.RWMutex
	live atomic.Int64
	// keyBytes and valBytes are the bytes of keys and of values held, counted
	// apart because the front end reports them as two numbers; see
	// [engine.Engine.Bytes]. An overwrite moves only the second of them.
	keyBytes    atomic.Int64
	valBytes    atomic.Int64
	tombs       atomic.Int64
	resizes     atomic.Uint64
	contentions atomic.Uint64
	// rev allocates revisions and minExp is the earliest expiry in the shard.
	// Both are read and written only under mu held for writing, so neither
	// needs to be atomic and neither is on the read path.
	rev    uint64
	minExp int64

	_ [2*cacheLine - 88]byte

	retriesOdd     atomic.Uint64
	retriesChanged atomic.Uint64
	fallbacks      atomic.Uint64

	_ [cacheLine - 24]byte
}

// begin opens the shard's write window by making the counter odd. The caller
// holds mu, so no other writer can be inside a window at the same time.
func (s *shard) begin() { s.seq.Add(1) }

// end closes the window by making the counter even again.
func (s *shard) end() { s.seq.Add(1) }

// Table is a striped open-addressed map whose reads are protected by a sequence
// counter rather than by a lock.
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

// New returns a sequence-lock table.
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
	perShard := minSlots
	if cfg.ExpectedEntries > 0 {
		// Twice the entries per shard, which is what a rebuild would have
		// chosen, so that a store told how big it will be does not rebuild on
		// its way to the size it was told.
		perShard = roundUpPow2((int64(cfg.ExpectedEntries)/int64(shards) + 1) * 2)
	}
	for i := range t.shards {
		t.shards[i].tab.Store(newTable(perShard))
	}
	return t
}

// roundUpPow2 returns the smallest power of two that is at least n and at least
// minSlots, because the index is a mask and a mask needs a power of two.
func roundUpPow2(n int64) int {
	if n <= minSlots {
		return minSlots
	}
	return 1 << bits.Len64(uint64(n-1))
}

// Hash returns the hash of a key.
func (t *Table) Hash(key string) uint64 { return t.hasher.String(key) }

func (t *Table) shardFor(h uint64) *shard { return &t.shards[ihash.Shard(h, len(t.shards))] }

// Get returns the record for a key.
//
// This is the whole point of the design, so the order of the steps matters and
// each one is here for a reason. The counter is read first, and an odd value
// means a writer is midway through changing this shard, so there is nothing
// worth reading yet. The table pointer is read after it, so that a rebuild that
// happened before this attempt started is either wholly visible or wholly
// rejected. The record's parts are copied into locals and nothing is done with
// them. The counter is read again, and only if it is the same value can the
// parts have come from a single state of the shard, at which point the value
// pointer may be dereferenced, the expiry may be judged and the record may be
// returned.
func (t *Table) Get(h uint64, key string, now int64) (engine.Record, bool) {
	s := t.shardFor(h)

	for range optimisticAttempts {
		seq := s.seq.Load()
		if seq&1 != 0 {
			s.retriesOdd.Add(1)
			continue
		}

		var (
			val *string
			ver uint64
			exp int64
		)
		if sl, _ := s.tab.Load().probe(h, key); sl != nil {
			val = sl.val.Load()
			ver = sl.ver.Load()
			exp = sl.exp.Load()
		}

		// The site a test parks a reader at, to make a write land between the
		// two counter reads on purpose rather than by luck. It compiles to
		// nothing without the test-hook build tag.
		testhook.At("seqlock.read")

		if s.seq.Load() != seq {
			s.retriesChanged.Add(1)
			continue
		}

		// Confirmed. From here the parts are known to have come from one state
		// of the shard, so acting on them is safe.
		if val == nil {
			return engine.Record{}, false
		}
		r := engine.Record{Val: *val, Ver: ver, Exp: exp}
		if r.Expired(now) {
			return engine.Record{}, false
		}
		return r, true
	}

	// Spinning against a writer that is not going to stop wastes a core and
	// might never finish, so a read that has failed this often stops being
	// lock-free and waits. This is the design's cost showing up, so it is
	// counted where an operator can see it. Taking the lock for reading rather
	// than for writing is what keeps the failure mode at the striped table's
	// cost instead of past it.
	s.fallbacks.Add(1)
	s.mu.RLock()
	defer s.mu.RUnlock()

	_, r, present := s.currentLocked(h, key)
	if !present || r.Expired(now) {
		return engine.Record{}, false
	}
	return r, true
}

// currentLocked returns the slot key occupies, the record physically in it and
// whether that record is present, for a caller holding mu.
//
// Present means physically there, not visible: an entry whose expiry has passed
// and which no sweep has reached is still occupying a slot and still owns its
// bytes, and the caller is the one that decides which of the two questions it
// is asking.
func (s *shard) currentLocked(h uint64, key string) (*slot, engine.Record, bool) {
	sl, _ := s.tab.Load().probe(h, key)
	if sl == nil {
		return nil, engine.Record{}, false
	}
	val := sl.val.Load()
	if val == nil {
		return sl, engine.Record{}, false
	}
	return sl, engine.Record{Val: *val, Ver: sl.ver.Load(), Exp: sl.exp.Load()}, true
}

// Update applies fn to a key.
func (t *Table) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	s := t.shardFor(h)
	if !s.mu.TryLock() {
		s.contentions.Add(1)
		s.mu.Lock()
	}
	defer s.mu.Unlock()

	// Two views of the same entry. One whose expiry has passed and which no
	// sweep has reached is absent to every operation and is still occupying
	// space: prev and present are what is physically there and drive the
	// removal and the accounting, cur and found are what the caller sees and
	// drive the callback and the result. Collapsing them counts a key twice on
	// every overwrite of an expired entry and skips the deletion of one
	// entirely.
	sl, prev, present := s.currentLocked(h, key)
	cur, found := prev, present
	if found && cur.Expired(now) {
		cur, found = engine.Record{}, false
	}

	next, action, err := fn(cur, found, present)
	if err != nil {
		return engine.Result{}, err
	}

	res := engine.Result{Action: action, Prev: cur, PrevFound: found, PrevPresent: present}
	if action == engine.ActionNone || (action == engine.ActionDelete && !present) {
		// Nothing is going to change, so no window is opened and no reader is
		// made to retry for an update that did nothing.
		//
		// A subscriber is still told about the delete of a key that was not
		// there, because that is what every table here reports and what the
		// front end has always turned into an event. Skipping it only on this
		// table would make the stream depend on which engine was configured.
		t.publishChangeLocked(key, res)
		return res, nil
	}

	// Growing publishes a new array in a window of its own, so it has to happen
	// before this one opens: windows do not nest, and a rebuild is far too long
	// to hold readers off for anyway.
	if action == engine.ActionSet && sl == nil {
		s.ensureRoomLocked(1)
	}

	s.begin()
	s.applyLocked(h, key, action, prev, present, &next)
	s.end()

	if action == engine.ActionDelete {
		// The tombstone the line above just made may be the one that tips the
		// shard into a rebuild. Outside the window rather than inside it, for
		// the reason growth is: a rebuild opens a window of its own and windows
		// do not nest.
		s.compactLocked()
	}

	if action == engine.ActionSet {
		res.Next = next
	}
	// Published before the shard is released, so that this change and every
	// other change to this key reach a subscriber in the order the shard
	// applied them; see [engine.ChangeHook].
	t.publishChangeLocked(key, res)
	return res, nil
}

// applyLocked performs one decided action, with mu held and the window open.
//
// prev and present describe what is physically in the slot, so that the byte
// and entry totals count what the shard is actually holding rather than what an
// operation could see.
func (s *shard) applyLocked(h uint64, key string, action engine.Action, prev engine.Record, present bool, next *engine.Record) {
	sl, free := s.tab.Load().probe(h, key)

	switch action {
	case engine.ActionSet:
		// Revisions are the table's to allocate, so whatever the callback put
		// in the record is overwritten here.
		s.rev++
		next.Ver = s.rev

		// A local, so that the string the stored pointer leads to is one
		// nothing else holds a way to change. This is the allocation the design
		// pays per write.
		val := next.Val

		if sl == nil {
			// Guaranteed non-nil: the caller called ensureRoomLocked, which
			// leaves the array below its load factor, and an array below its
			// load factor has a hole in every probe run.
			sl = free
			sl.key = key
			sl.val.Store(&val)
			sl.ver.Store(next.Ver)
			sl.exp.Store(next.Exp)
			// Last, and this is the ordering the whole slot depends on. A
			// reader reads the key only after loading a non-zero hash, so
			// storing the hash here is what makes the key, the value, the
			// revision and the expiry visible together.
			sl.hash.Store(stamp(h))
			s.live.Add(1)
			s.keyBytes.Add(int64(len(key)))
		} else {
			if !present {
				// Reusing the tombstone this key left behind. The key is
				// already in the slot and must not be written again.
				s.tombs.Add(-1)
				s.live.Add(1)
				s.keyBytes.Add(int64(len(key)))
			}
			sl.ver.Store(next.Ver)
			sl.exp.Store(next.Exp)
			sl.val.Store(&val)
		}

		s.valBytes.Add(int64(len(next.Val)) - int64(len(prev.Val)))
		if next.Exp != 0 && (s.minExp == 0 || next.Exp < s.minExp) {
			s.minExp = next.Exp
		}

	case engine.ActionDelete:
		if present {
			s.removeLocked(sl, key, prev)
		}

	case engine.ActionNone:
	}
}

// removeLocked turns a live slot into a tombstone, with mu held and the window
// open.
//
// The slot keeps its key and its hash so that the probe runs passing through it
// stay intact and so that no reader ever sees a key field being rewritten. The
// next rebuild is what reclaims it. prev is what is physically in the slot, so
// that the bytes given back are the ones that were taken.
func (s *shard) removeLocked(sl *slot, key string, prev engine.Record) {
	sl.val.Store(nil)
	s.live.Add(-1)
	s.tombs.Add(1)
	s.keyBytes.Add(-int64(len(key)))
	s.valBytes.Add(-int64(len(prev.Val)))
}

// ensureRoomLocked grows the slot array when taking n more entries would push
// it past the load factor.
func (s *shard) ensureRoomLocked(n int64) {
	tb := s.tab.Load()
	if (s.live.Load()+s.tombs.Load()+n)*loadDen <= int64(len(tb.slots))*loadNum {
		return
	}
	s.rebuildLocked(tb, n)
}

// compactLocked rebuilds the shard when its dead slots have caught up with its
// live entries, with mu held and no window open.
//
// This is what bounds how long a tombstone's key string stays resident, and it
// exists because growth cannot bound it. Growth is reached only by a write that
// needs a slot the shard does not already have, so a shard that fills, expires
// and then stops taking new keys would hold every key string it ever had for
// the life of the process while reporting a length of zero. Deletion and
// sweeping are the two operations that make tombstones, so they are the two
// that have to be able to reach a rebuild.
//
// Comparing the dead against the live rather than against the array is what
// makes an emptied shard empty. A share of the array cannot: the load factor
// keeps live plus dead below seven tenths, and a shard that has just grown
// holds fewer than half the array live, so deleting every entry in it would
// leave a heap of tombstones that never reached any fixed share and never gave
// their keys back. The cost of the stronger rule is that a shard falling from
// full to empty rebuilds a handful of times rather than once, each rebuild on
// an array half the size of the last, which is a constant number of slots
// copied per deletion rather than a growing one.
func (s *shard) compactLocked() {
	tombs := s.tombs.Load()
	if tombs < minTombs || tombs < s.live.Load() {
		return
	}
	s.rebuildLocked(s.tab.Load(), 0)
}

// rebuildLocked replaces tb with an array holding only the live entries, with
// mu held and no window open. n is how many entries the caller is about to add,
// which the new array is sized to take without growing again.
func (s *shard) rebuildLocked(tb *table, n int64) {
	// Sized for twice the live entries, so that the tombstones this rebuild
	// drops do not immediately bring the next one on, and so that a shard that
	// keeps growing doubles rather than creeping.
	nt := newTable(roundUpPow2((s.live.Load() + n) * 2))
	for i := range tb.slots {
		c := &tb.slots[i]
		st := c.hash.Load()
		if st == 0 {
			continue
		}
		val := c.val.Load()
		if val == nil {
			// A tombstone, and dropping it here is the only thing that ever
			// reclaims one.
			continue
		}
		// Probed with the stamp rather than the hash, which this rebuild does
		// not have and will not recompute: hashing every key again would make
		// a rebuild cost far more than the copy it is. [bucket] is what makes
		// the two equivalent.
		//
		// No reader can see this array yet, so the stores below are ordered for
		// readers by the store of the table pointer that publishes it.
		_, free := nt.probe(st, c.key)
		free.key = c.key
		free.val.Store(val)
		free.ver.Store(c.ver.Load())
		free.exp.Store(c.exp.Load())
		free.hash.Store(st)
	}

	// The window covers the publication and nothing else. Building the array
	// outside it is what keeps a rebuild of a large shard from stalling every
	// reader on it for the length of the copy.
	s.begin()
	s.tab.Store(nt)
	s.end()

	s.tombs.Store(0)
	s.resizes.Add(1)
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
		s := &t.shards[idx]
		// Counted the way the single-key path counts it, because a batch that
		// waited for a shard is the same contention as a write that waited for
		// it, and taking the lock outright instead made every contention a
		// batch met invisible in the statistic the comparison ranks lock
		// behaviour on.
		if !s.mu.TryLock() {
			s.contentions.Add(1)
			s.mu.Lock()
		}
	}
	defer func() {
		items2 := order

		for position2 := len(items2) - 1; position2 >= 0; position2-- {

			// Decide everything before changing anything, so that a rejected batch
			// leaves no trace and no window is ever opened for a batch that fails.

			idx := items2[position2]
			{
				t.shards[idx].mu.Unlock()
			}
		}

	}()

	type planned struct {
		key    string
		s      *shard
		h      uint64
		cur    engine.Record
		found  bool
		next   engine.Record
		action engine.Action
		// live is whether the key was physically in a slot before the batch
		// started, and needsSlot is whether this entry is the one that has to
		// claim a slot the shard has not got. They are what the batch prices
		// its growth from and what decides which shards it opens a window on.
		live      bool
		needsSlot bool
	}
	plan := make([]planned, len(keys))

	for i, k := range keys {
		s := t.shardFor(hs[i])
		// What the plan holds is what the callback is shown. What the result
		// reports about the slot is read again when the batch is applied,
		// because an earlier key in the same batch may have changed it since.
		_, cur, live := s.currentLocked(hs[i], k)
		found := live
		if found && cur.Expired(now) {
			cur, found = engine.Record{}, false
		}
		// A batch sees its own earlier writes, which the table has not applied
		// yet, so they are replayed here. The same walk records whether an
		// earlier entry has already set this key, which is what stops the
		// growth below counting one slot per set rather than one per key.
		//
		// A replayed write is taken as visible without its expiry being tested
		// against now, so a batch that writes an expiry already in the past and
		// then reads the same key back sees an entry no reader could see. The
		// striped table replays a batch the same way, and the front end never
		// produces such a write because it builds every expiry by adding a
		// positive duration to the clock, so this is left alone rather than
		// made to differ from the engine the candidates are measured against.
		//
		// present is the physical view the callback is handed, replayed
		// alongside the visible one. It starts at live and moves with the
		// batch's own decisions, where live is kept at what the shard held
		// before the batch began because that is the question the room and the
		// window pricing below ask.
		earlierSet := false
		present := live
		for j := range i {
			if plan[j].key == k {
				switch plan[j].action {
				case engine.ActionSet:
					cur, found = plan[j].next, true
					present = true
					earlierSet = true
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
		// Whether this entry is the one that has to claim a slot the shard does
		// not already have, which is what the single-key path asks growth for
		// and what this asked it for every set, however many of them the shard
		// already held keys for.
		//
		// The single-key path does not ask for room to reuse a tombstone,
		// because reusing one changes neither the live count nor the dead one.
		// Here a key in a tombstone is counted anyway, because a rebuild this
		// batch triggers for some other key drops every tombstone in the shard,
		// after which the key needs a slot of its own after all.
		needsSlot := action == engine.ActionSet && !live && !earlierSet
		plan[i] = planned{
			key: k, s: s, h: hs[i],
			cur: cur, found: found, next: next, action: action,
			live: live, needsSlot: needsSlot,
		}
	}

	// Rooms first, then windows. A rebuild opens a window of its own, and a
	// window opened inside another would let a reader through in the middle of
	// the batch.
	//
	// The same pass decides which shards this batch is going to store anything
	// in. A shard whose every entry is a no-op is left alone entirely, for the
	// reason the single-key path returns before opening a window for an update
	// that did nothing: a window makes every read in flight on that shard
	// retry, and a batch spreads over as many shards as it has keys.
	changes := make([]bool, len(order))
	for oi, idx := range order {
		s := &t.shards[idx]
		var extra int64
		for _, p := range plan {
			if p.s != s {
				continue
			}
			if p.needsSlot {
				extra++
			}
			// A delete of a key that is not there stores nothing, and the only
			// thing that could put the key there between now and the apply is
			// a set in this same batch, which is on this same shard and has
			// already marked it.
			if p.action == engine.ActionSet || (p.action == engine.ActionDelete && p.live) {
				changes[oi] = true
			}
		}
		s.ensureRoomLocked(extra)
	}

	// Every shard the batch changes is in its window before any of it is
	// applied, so a reader of any of those shards either retries or sees the
	// whole batch.
	for oi, idx := range order {
		if changes[oi] {
			t.shards[idx].begin()
		}
	}
	for i := range plan {
		p := &plan[i]
		// The plan's view of what is physically there can be stale for a
		// repeated key, so the accounting is taken from the slot as it is now.
		_, prev, present := p.s.currentLocked(p.h, p.key)
		p.s.applyLocked(p.h, p.key, p.action, prev, present, &p.next)

		results[i] = engine.Result{Action: p.action, Prev: p.cur, PrevFound: p.found, PrevPresent: present}
		if p.action == engine.ActionSet {
			results[i].Next = p.next
		}
	}
	items := order

	for position := len(items) - 1; position >=

		// After every window is closed and before any lock is released. A key
		// changed by a batch is a key changed, so a subscriber has to see it in the
		// same order as a single write of that key; see [engine.ChangeHook].
		0; position-- {
		oi, idx := position, items[position]

		if changes[oi] {
			t.shards[idx].end()
		}

	}

	for i := range plan {
		t.publishChangeLocked(plan[i].key, results[i])
	}

	// A batch that deleted enough of a shard rebuilds it here, once every
	// window it opened has been closed, so that a deletion made in a batch
	// gives its key strings back on the same terms as one made on its own.
	for _, idx := range order {
		t.shards[idx].compactLocked()
	}
	return results, nil
}

// lockOrder returns the distinct shards a batch touches, in ascending order, so
// that two batches cannot each hold what the other is waiting for.
func (t *Table) lockOrder(hs []uint64) []int {
	order := make([]int, 0, len(hs))
	for _, h := range hs {
		idx := ihash.Shard(h, len(t.shards))
		if !slices.Contains(order, idx) {
			order = append(order, idx)
		}
	}
	slices.Sort(order)
	return order
}

// Range visits every live entry.
//
// It copies a shard under the writer's mutex rather than optimistically. An
// optimistic walk would have to be abandoned and restarted whenever any key in
// the shard changed, and the chance of that over a whole shard is far higher
// than over a single key, so the retry that pays for itself on a lookup does
// not pay for itself here.
func (t *Table) Range(now int64, fn func(string, engine.Record) bool) {
	type kv struct {
		k string
		r engine.Record
	}

	for i := range t.shards {
		s := &t.shards[i]
		// The read lock, because a walk changes nothing: two walks, or a walk
		// and a reader that has fallen back, do not have to wait for each
		// other, and only a writer does.
		s.mu.RLock()
		tb := s.tab.Load()
		// Collected under the lock and yielded outside it, so that a callback
		// which touches the store cannot deadlock against the walk.
		batch := make([]kv, 0, s.live.Load())
		for j := range tb.slots {
			c := &tb.slots[j]
			val := c.val.Load()
			if val == nil {
				continue
			}
			r := engine.Record{Val: *val, Ver: c.ver.Load(), Exp: c.exp.Load()}
			if r.Expired(now) {
				continue
			}
			batch = append(batch, kv{c.key, r})
		}
		s.mu.RUnlock()

		for _, e := range batch {
			if !fn(e.k, e.r) {
				return
			}
		}
	}
}

// Len returns the number of entries, including any that have expired but not
// yet been reclaimed.
func (t *Table) Len() int64 {
	var n int64
	for i := range t.shards {
		n += t.shards[i].live.Load()
	}
	return n
}

// Bytes returns the bytes of keys and of values held, counted apart.
//
// A deleted key's bytes are given back here as soon as the deletion happens,
// although the slot keeps the key string until the next rebuild. Reporting the
// logical size is what makes the numbers comparable with the other engines'.
//
// The counters are loaded one after another with no lock, so the pair describes
// no single instant of the whole table, which is the looseness [Table.Len]
// already has.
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
		// A fresh array rather than a walk clearing slots, because the
		// tombstones a walk would leave behind are exactly what a caller
		// clearing a store wants rid of. Revisions carry on where they were:
		// they say a key changed, and clearing changed every key.
		s.begin()
		s.tab.Store(newTable(minSlots))
		s.end()
		s.live.Store(0)
		s.keyBytes.Store(0)
		s.valBytes.Store(0)
		s.tombs.Store(0)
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

	s.mu.Lock()
	defer s.mu.Unlock()

	// The cheap way out for a shard with nothing expiring, which is what makes
	// a store that never sets an expiry pay nothing for the sweeper.
	if s.minExp == 0 || s.minExp > now {
		return 0, s.minExp
	}

	type doom struct {
		sl *slot
		k  string
		r  engine.Record
	}
	var (
		doomed []doom
		next   int64
	)
	tb := s.tab.Load()
	for i := range tb.slots {
		c := &tb.slots[i]
		val := c.val.Load()
		if val == nil {
			continue
		}
		exp := c.exp.Load()
		if exp == 0 {
			continue
		}
		if exp <= now && len(doomed) < budget {
			doomed = append(doomed, doom{c, c.key, engine.Record{Val: *val, Ver: c.ver.Load(), Exp: exp}})
			continue
		}
		// Anything still here after this pass, expired or not, decides when the
		// sweeper should come back.
		if next == 0 || exp < next {
			next = exp
		}
	}

	if len(doomed) > 0 {
		s.begin()
		for _, e := range doomed {
			// The slot is already in hand, so the deletion does not walk a
			// probe run again to find what the scan just passed.
			s.removeLocked(e.sl, e.k, e.r)
		}
		s.end()
		// A sweep is what makes tombstones in a store that expires rather than
		// deletes, which is the store this table is meant for, so it is the
		// path that most needs to be able to reach a rebuild. Outside the
		// window above, because a rebuild opens one of its own.
		s.compactLocked()
	}
	s.minExp = next

	// The callbacks run after the window has closed, and still under mu. They
	// are the front end's code, and holding every reader of this shard off
	// while it runs would make the length of a window depend on what a caller
	// does in a notification.
	if onExpire != nil {
		for _, e := range doomed {
			onExpire(e.k, e.r)
		}
	}
	return len(doomed), next
}

// ExpireKeys removes the named entries whose deadline has really passed.
//
// One window over the batch rather than one per key, which is why the shard is
// named rather than worked out per key: a window holds every reader of the
// shard off, so a pass that opened one per reclaimed key would stall readers
// once per key instead of once per pass.
//
// The shard's earliest pending expiry is deliberately left alone; see
// [engine.Engine.ExpireKeys] for why an early hint is the safe direction.
func (t *Table) ExpireKeys(shard int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	s := &t.shards[shard]

	s.mu.Lock()
	defer s.mu.Unlock()

	type doom struct {
		sl *slot
		k  string
		r  engine.Record
	}
	var doomed []doom
	for _, k := range keys {
		sl, prev, present := s.currentLocked(t.hasher.String(k), k)
		if !present || !prev.Expired(now) {
			continue
		}
		doomed = append(doomed, doom{sl, k, prev})
	}
	if len(doomed) == 0 {
		return 0
	}

	s.begin()
	for _, e := range doomed {
		s.removeLocked(e.sl, e.k, e.r)
	}
	s.end()
	// Reclamation is what makes tombstones in a store that expires rather than
	// deletes, so it is the path that most needs to be able to reach a rebuild.
	// Outside the window above, because a rebuild opens one of its own.
	s.compactLocked()

	// The callbacks run after the window has closed, and still under mu, for the
	// reason [Table.SweepShard] gives.
	if onExpire != nil {
		for _, e := range doomed {
			onExpire(e.k, e.r)
		}
	}
	return len(doomed)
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
		Name:    "striped open-addressed table with sequence-lock reads",
		Ordered: false,
		// Mutated in place, so a point-in-time view would mean copying
		// everything, and the counter says nothing about a walk that spans many
		// windows.
		Snapshot:          false,
		RangeIsConsistent: false,
		// This table publishes one partition at a time, so a reader walking
		// between two publications sees the earlier ones changed and the
		// later ones not. The batch is still indivisible against other
		// writers; it is readers it is not isolated from.
		BatchIsolated: false,
		// The slot's key, the slot's value pointer and the string that pointer
		// leads to. TestGCPointersPerEntry counts them from the structure
		// rather than trusting this number.
		GCPointersPerEntry: 3,
		MaxEntries:         0,
	}
}

// Stats adds this table's counters to a snapshot.
func (t *Table) Stats(dst *iqkvs.Stats) {
	var (
		contentions, resizes uint64
		tombs, index         int64
	)
	for i := range t.shards {
		s := &t.shards[i]
		contentions += s.contentions.Load()
		resizes += s.resizes.Load()
		tombs += s.tombs.Load()
		index += int64(len(s.tab.Load().slots)) * slotBytes
	}

	dst.ShardLockContentions = contentions
	dst.Resizes = resizes
	dst.Tombstones = uint64(tombs)
	dst.IndexBytes = index
	dst.GCPointersPerEntry = t.Traits().GCPointersPerEntry
}

// Retries returns how many read attempts had to be made again because a writer
// was inside the shard's window or had finished one during the attempt.
//
// It is not in [iqkvs.Stats] because no field there means this, and it is
// exported because it is the number that decides whether this engine suits a
// workload: a read costs two loads and a comparison only for as long as this
// stays small next to the read count.
func (t *Table) Retries() uint64 {
	var n uint64
	for i := range t.shards {
		s := &t.shards[i]
		n += s.retriesOdd.Load() + s.retriesChanged.Load()
	}
	return n
}

// Fallbacks returns how many reads gave up on the lock-free protocol and took
// the shard's read lock.
//
// Every one of them is a read that did the shared write this design exists to
// avoid, so a store with many of them is being asked to do something this
// engine is the wrong choice for.
func (t *Table) Fallbacks() uint64 {
	var n uint64
	for i := range t.shards {
		n += t.shards[i].fallbacks.Load()
	}
	return n
}

// Close releases the table.
func (t *Table) Close() {}

var _ engine.Engine = (*Table)(nil)
