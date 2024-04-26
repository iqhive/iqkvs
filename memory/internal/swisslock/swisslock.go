// Package swisslock implements the sharded open-addressed table: B-C in the
// design's register, and with it criterion 12a.
//
// Each shard is a [swiss.Table] behind its own read-write mutex. A read takes
// the read lock and probes; a write takes the write lock and modifies the table
// in place. Structurally that is B-A with the Go map replaced, so the two of
// them together measure exactly one thing: what an open-addressed table with
// SWAR group probing is worth against the runtime's map when both are under the
// same lock and everything else about the engine is held equal.
//
// What the swiss table buys is on the read path. A probe loads one control word
// and rejects seven of eight slots out of a register, so the common lookup
// touches one cache line of index and one entry, and a key is compared only
// when seven bits of its hash already matched. What it costs is the write path
// and the resize, because a Go map grows itself incrementally and quietly while
// an open-addressed table must be rebuilt in one piece.
//
// # The four resize strategies
//
// How a table grows is a decision in its own right, so all four alternatives
// are here and [Config.Resize] chooses between them. Each is selectable, each
// passes the shared engine suite, and each states what it costs.
//
//   - [StopTheShard] lets the swiss table grow itself. Its rebuild happens
//     inside [swiss.Table.Put], under the write lock this package already
//     holds, and it rehashes nothing because every entry carries its hash. One
//     write in every power of two therefore costs the whole shard, and that
//     write blocks every reader and writer of the shard for the length of the
//     rebuild. It is the cheapest strategy in memory, because it is the only
//     one that runs the table at the load factor the table was designed for,
//     and the worst in tail latency.
//
//   - [Incremental] owns the growth instead. When the shard passes its bound
//     the new table is allocated empty, the old one is kept beside it, and each
//     later write moves at most [Config.MigrationBudget] entries across. No
//     single write pays for the shard. While the migration is in flight a
//     reader that misses in the new table probes the old one as well, so a miss
//     costs two probes and a hit costs one or two depending on which table
//     holds the key; a writer pays the same lookup plus the budget's worth of
//     moves, and a move rehashes the key.
//
//   - [Cooperative] is [Incremental] with the readers helping: a read that
//     finds its key in the old table promotes it. That finishes the migration
//     sooner, and in the limit it finishes it without any writes at all, but it
//     turns that read into a write. The read drops its read lock, takes the
//     write lock, re-checks and moves, so on a store whose reads are spread
//     over the whole keyspace every read during a migration serialises against
//     every other. This is the strategy that trades away the property the whole
//     read-mostly family exists to have, and it is here to be measured rather
//     than because it is expected to win.
//
//   - [Fixed] never resizes. The table is sized from [Config.ExpectedEntries]
//     at construction, and a write that would take a shard past its bound
//     returns [iqkvs.ErrCapacity] rather than growing. It is not a joke
//     candidate: a store whose size is known need not pay for growth at all,
//     and it gives the bake-off a floor to read the other three against. What
//     it gives up is elasticity, and it gives it up per shard rather than in
//     total, so a hash that lands unevenly refuses writes while the store as a
//     whole still has room.
//
// # What this design gives up
//
// Half the load factor, on three of the four strategies. The swiss table grows
// itself when the slots in use pass seven eighths of capacity, and it doubles
// when the live entries alone are past half of that bound. A strategy that owns
// its own growth must never let that happen underneath it, or an [Incremental]
// migration would find the table it is migrating into rebuilt in one piece by
// the very write that was trying not to do that. The bound this package holds
// itself to, half of the swiss table's own, is what makes the doubling
// arithmetically unreachable, and it costs about twice the index bytes per
// entry. [StopTheShard] does not pay it, because for [StopTheShard] the swiss
// table's rebuild is the strategy. TestOwnedGrowthIsNeverPreemptedByTheTable is
// what holds that claim to account, and Stats reports the two kinds of rebuild
// separately so that the difference is visible rather than argued.
//
// A rehash per migrated entry. The swiss table caches every key's hash and
// rebuilds without touching a key, but it hands entries back through Range
// without their hashes, so an entry moved between two tables must be hashed
// again. The alternative, storing the hash beside the record, costs eight bytes
// on every entry of every strategy, and would make the memory column measure a
// choice made for two of the four. Rehashing is therefore what [Incremental]
// and [Cooperative] pay for their smooth write latency.
//
// Marker reclamation is not incremental. Deleting a key leaves a marker behind
// when the backward shift runs out of budget, and enough markers make the swiss
// table rebuild itself in place at the same size. That rebuild is a pause of
// the same shape as [StopTheShard]'s, it happens under every strategy including
// [Fixed], and no strategy here spreads it out. A delete-heavy workload
// therefore keeps a tail that growth no longer has.
//
// Ordering and consistency. Range walks one shard at a time, so a write to a
// shard it has already passed is invisible to it and Traits reports no
// consistent range. Within a shard it collects both tables under one read lock,
// which is why a resize in flight can neither hide a key from a walk nor show
// one twice. Keys come back in no order at all.
//
// What it does not give up: a value handed out may be kept, because stored
// values are immutable strings; a write is visible to every later read, because
// both are under the same lock; and Range cannot miss a key that was present
// throughout, because the pair of tables it collects is stable for as long as
// it holds the shard's read lock.
package swisslock

import (
	"sort"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"

	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/swiss"
)

// ResizeStrategy selects how a shard grows, which is criterion 12a.
type ResizeStrategy uint8

// The four resize strategies. The zero value is [StopTheShard], because it is
// the simplest and the one the others have to justify themselves against.
const (
	// StopTheShard rebuilds the whole table in one piece, under the write lock,
	// on the write that fills it.
	StopTheShard ResizeStrategy = iota
	// Incremental allocates the new table and moves a bounded number of entries
	// on each subsequent write, reading from both until the move is done.
	Incremental
	// Cooperative is Incremental with readers helping: a read that finds its
	// key in the old table takes the write lock and promotes it.
	Cooperative
	// Fixed never resizes. A write past the configured capacity returns
	// [iqkvs.ErrCapacity].
	Fixed
)

// DefaultMigrationBudget is how many entries one write moves while a migration
// is in flight.
//
// It is the whole trade of the incremental strategies in one number. A larger
// budget finishes the migration in fewer writes, so fewer reads pay the second
// probe, and makes each of those writes longer: at eight, a write during a
// migration costs about eight extra inserts and a hash each, which is a tail of
// a few ordinary writes rather than the whole shard. A smaller budget flattens
// the write latency further and leaves the shard reading from two tables for
// longer, and how much longer is not a small effect. Filling a shard one key at
// a time, the share of writes that leave a migration in flight is about two
// thirds at a budget of two, a third at four, a sixth at eight and a twelfth at
// sixteen;
// TestTheBudgetDecidesHowLongAShardReadsFromTwoTables measures it rather than
// asserting it. Eight is where that share is small while the write is still
// short. It is a starting point for the bake-off to move rather than a decided
// answer, which is why it is a named constant and an option.
const DefaultMigrationBudget = 8

// MinMigrationBudget is the smallest budget an incremental migration is allowed
// to run at.
//
// One is not a smaller setting, it is a different engine. A workload that only
// inserts adds one entry per write, and a shard whose bound has just doubled
// has room for about as many more entries as it already holds, so the next
// resize arrives after about that many writes. A budget of one moves one entry
// per write, so the migration finishes on the very write that starts the next
// one: measured over twenty thousand inserts, a budget of one leaves a
// migration in flight after 99.9 per cent of them, so the shard reads from two
// tables for the whole life of a growing store and every miss costs two probes
// for ever. That is not an incremental resize with a small budget, it is a
// permanently split table, and it is worth refusing rather than documenting.
// Two brings the share to about two thirds and is the smallest budget at which
// the migration finishes with room to spare.
// TestTheBudgetDecidesHowLongAShardReadsFromTwoTables is the measurement.
const MinMigrationBudget = 2

// DefaultShards is the shard count a zero configuration gets, matching B-A so
// that the two are comparable without configuring either.
const DefaultShards = 64

// DefaultFixedEntries is the capacity [Fixed] assumes when the caller names
// none.
//
// A fixed-size table with no expected size is a contradiction, so this exists
// only to keep an unconfigured [Fixed] usable rather than to be a sensible
// production setting. It is stated rather than silent because a store that
// starts returning [iqkvs.ErrCapacity] at an unexplained size is far worse than
// one that does so at a documented one.
const DefaultFixedEntries = 1024

// cacheLine is the line size this package packs its shards against.
const cacheLine = 64

// Config configures a swiss table under shard locks.
type Config struct {
	// Shards is the number of independently locked partitions. Writers to
	// different shards never wait for each other, and a shard is the unit the
	// sweeper reclaims. Zero means [DefaultShards].
	Shards int
	// Hasher supplies the hash. A nil hasher means a randomly seeded one.
	Hasher ihash.Hasher
	// ExpectedEntries sizes the tables at construction. For [Fixed] it is also
	// the capacity, and a write past it is refused.
	ExpectedEntries int
	// Resize selects the growth strategy, which is criterion 12a.
	Resize ResizeStrategy
	// MigrationBudget is how many entries one write moves while a migration is
	// in flight, under [Incremental] and [Cooperative]. Zero means
	// [DefaultMigrationBudget], and anything below [MinMigrationBudget] is
	// raised to it; the other two strategies ignore it.
	MigrationBudget int
}

// shard is one independently locked partition.
//
// The two table pointers are the resize protocol. Outside a migration old is
// nil and cur holds everything; during one, every key is in exactly one of the
// two, which is what lets a walk collect both without seeing a key twice or
// missing one. Everything below the mutex is written only under it.
type shard struct {
	mu sync.RWMutex // 24 bytes

	// cur is the table writes go to, and the only table outside a migration.
	cur *swiss.Table[engine.Record]
	// old is the table a migration is draining, or nil when none is in flight.
	old *swiss.Table[engine.Record]

	// limit is how many live entries cur may hold before this strategy must
	// act, or zero when the strategy leaves growth to the table itself.
	limit int64

	rev uint64
	// keyBytes and valBytes are the bytes of keys and of values held, counted
	// apart because the front end reports them as two numbers; see
	// [engine.Engine.Bytes]. An overwrite moves only the second of them.
	keyBytes int64
	valBytes int64
	minExp   int64

	// resizes counts the rebuilds this package decided on, and rebuilds counts
	// the ones it did not: a table that grew itself, or a migration that had to
	// be finished on the spot. They are counted apart because the difference is
	// the claim the load bound rests on, and under every strategy but
	// StopTheShard the second must stay at zero. Stats reports their sum,
	// because a caller comparing strategies wants to know how often a shard was
	// rebuilt at all; the split is kept here so a test can insist on the zero.
	resizes  uint64
	rebuilds uint64

	contentions atomic.Uint64

	// Padding to a whole number of cache lines, so that the next shard in the
	// array starts on a fresh one. Without it two shards share a line and two
	// goroutines working on unrelated keys contend for it as surely as if they
	// shared a lock, which is what sharding exists to prevent.
	// TestShardFitsWholeCacheLines keeps the arithmetic honest.
	_ [cacheLine - (24+8+8+8+8+8+8+8+8+8+8)%cacheLine]byte
}

// Table is a sharded swiss table under read-write mutexes.
type Table struct {
	shards []shard
	hasher ihash.Hasher

	// onChange is the front end's publication hook. It is called from inside
	// the section a change is applied in, because the order a subscriber needs
	// only exists in there; see [engine.ChangeHook]. Nil when nothing is
	// subscribed to the table, which is a plain field rather than an atomic
	// because it is installed before the table is shared.
	onChange engine.ChangeHook
	strategy ResizeStrategy
	// budget is how many entries a write moves during a migration.
	budget int
	// perShard is the entry count each shard was built for, which Clear
	// restores.
	perShard int64
	// capacity is what one shard's table actually admits, which is at least
	// perShard and is usually more, because a table's size is a power of two
	// groups and a request lands inside one. Fixed refuses writes past it, so
	// it is the number Traits reports rather than the one that was asked for.
	capacity int64
	// name is built once, because Traits is asked for it per descriptor and
	// building a string on that path would allocate for nothing.
	name string
}

// New returns a swiss table under shard locks, with the configured resize
// strategy.
func New(cfg Config) *Table {
	shards := cfg.Shards
	if shards <= 0 {
		shards = DefaultShards
	}
	h := cfg.Hasher
	if h == nil {
		h = ihash.NewMaphash()
	}
	budget := cfg.MigrationBudget
	if budget <= 0 {
		budget = DefaultMigrationBudget
	}
	budget = max(budget, MinMigrationBudget)

	expected := cfg.ExpectedEntries
	if expected <= 0 && cfg.Resize == Fixed {
		expected = DefaultFixedEntries
	}
	perShard := int64(0)
	if expected > 0 {
		perShard = int64(expected)/int64(shards) + 1
	}

	t := &Table{
		shards:   make([]shard, shards),
		hasher:   h,
		strategy: cfg.Resize,
		budget:   budget,
		perShard: perShard,
		name:     strategyName(cfg.Resize),
	}
	for i := range t.shards {
		t.reset(&t.shards[i])
	}
	t.capacity = t.shards[0].limit
	return t
}

// strategyName is a switch rather than a table because a package-level table
// would be package-level mutable state, and because a switch tells the compiler
// the set is closed.
func strategyName(s ResizeStrategy) string {
	const base = "swiss table under read-write mutexes"
	switch s {
	case Incremental:
		return base + ", incremental resize"
	case Cooperative:
		return base + ", cooperative resize"
	case Fixed:
		return base + ", fixed size"
	case StopTheShard:
		return base + ", stop-the-shard resize"
	default:
		return base
	}
}

// reset puts a shard back into its just-constructed state. It is the
// constructor and Clear in one place, so that the two cannot drift.
func (t *Table) reset(s *shard) {
	s.cur = t.newTable(t.perShard)
	s.old = nil
	s.limit = t.limitFor(s.cur)
	s.keyBytes = 0
	s.valBytes = 0
	s.minExp = 0
}

// limitFor returns how many live entries a table may hold before this strategy
// must act, or zero when the strategy leaves growth to the table itself.
func (t *Table) limitFor(tbl *swiss.Table[engine.Record]) int64 {
	if t.strategy == StopTheShard {
		return 0
	}
	return ownedLimit(tbl)
}

// Hash returns the hash of a key.
func (t *Table) Hash(key string) uint64 { return t.hasher.String(key) }

func (t *Table) shardFor(h uint64) *shard { return &t.shards[ihash.Shard(h, len(t.shards))] }

// lookup returns the record physically stored under key and which of the
// shard's two tables holds it.
//
// It is the physical view, expiry included: an entry whose expiry has passed
// and which no sweep has reached is still occupying a slot, and the caller
// decides separately what an operation is allowed to see.
func (s *shard) lookup(h uint64, key string) (r engine.Record, present, inOld bool) {
	if r, ok := s.cur.Get(h, key); ok {
		return r, true, false
	}
	if s.old != nil {
		if r, ok := s.old.Get(h, key); ok {
			return r, true, true
		}
	}
	return engine.Record{}, false, false
}

// Get returns the record for a key.
//
// Under [Cooperative] a read that found its key in the table being drained goes
// on to promote it, which means dropping the read lock and taking the write
// lock. That is the whole cost of that strategy, and it is paid here.
func (t *Table) Get(h uint64, key string, now int64) (engine.Record, bool) {
	s := t.shardFor(h)
	s.mu.RLock()
	r, present, inOld := s.lookup(h, key)
	s.mu.RUnlock()

	if !present || r.Expired(now) {
		return engine.Record{}, false
	}
	if inOld && t.strategy == Cooperative {
		t.promote(s, h, key)
	}
	return r, true
}

// promote moves one key from the table being drained into the live one.
//
// The read that called this observed the record without the write lock, so
// everything is checked again here: the key may have been written, deleted or
// already moved in between. The record this returns to the caller is the one
// the read saw, because that is the instant the read happened at.
func (t *Table) promote(s *shard, h uint64, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.old == nil {
		return
	}
	r, ok := s.old.Get(h, key)
	if !ok {
		return
	}
	// Room is not in question: the live table was sized to hold everything the
	// drained one holds, and a promotion moves an entry rather than adding one.
	s.old.Delete(h, key)
	s.insert(h, key, r)
	s.retire()
}

// insert puts a key into the live table and notices if the table grew itself.
//
// The notice is the point. Under every strategy but StopTheShard the load bound
// this package holds itself to makes a self-inflicted doubling arithmetically
// impossible, and counting it separately is how that claim is tested rather
// than asserted.
func (s *shard) insert(h uint64, key string, r engine.Record) {
	before := slotsOf(s.cur)
	s.cur.Put(h, key, r)
	if slotsOf(s.cur) != before {
		s.rebuilds++
	}
}

// retire drops the drained table once it is empty, which ends the migration and
// puts reads back on one probe.
func (s *shard) retire() {
	if s.old != nil && s.old.Len() == 0 {
		s.old = nil
	}
}

// Update applies fn to a key.
func (t *Table) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	s := t.shardFor(h)
	if !s.mu.TryLock() {
		s.contentions.Add(1)
		s.mu.Lock()
	}
	defer s.mu.Unlock()

	res, err := t.applyLocked(s, h, key, now, fn)
	if err != nil {
		return engine.Result{}, err
	}
	// Every call that got this far has already paid for the write lock, which
	// is the expensive part of a move, so the migration advances whatever the
	// update decided to do.
	t.advance(s)
	return res, nil
}

func (t *Table) applyLocked(s *shard, h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	// Two views of the same entry. One whose expiry has passed and which no
	// sweep has reached is absent to every operation and is still occupying
	// space: prev, present and inOld are what is physically there and drive the
	// removal and the accounting, cur and found are what an operation sees and
	// drive the callback and the result. Collapsing them counts a key twice on
	// every overwrite of an expired entry and skips the deletion of one
	// entirely.
	prev, present, inOld := s.lookup(h, key)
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
		// Only a key that is in neither table needs room made for it. A key
		// being moved out of the table that is draining takes a slot in the
		// live one, but the shard is holding it either way, and the live
		// table's bound already covers everything the drained one still has.
		if !present {
			if cerr := t.ensureRoom(s, 1); cerr != nil {
				return engine.Result{}, cerr
			}
		}

		s.rev++
		next.Ver = s.rev
		if inOld {
			s.old.Delete(h, key)
		}
		// The record is replaced wholesale rather than modified, so a reader
		// holding the read lock sees one state or the other and never a value
		// half written.
		s.insert(h, key, next)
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
			if inOld {
				s.old.Delete(h, key)
			} else {
				s.cur.Delete(h, key)
			}
			s.keyBytes -= int64(len(key))
			s.valBytes -= int64(len(prev.Val))
		}

	case engine.ActionNone:
	}
	s.retire()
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

			// Room for the whole batch is taken before anything is decided, so that a
			// batch which cannot fit fails having changed nothing, and so that no table
			// is replaced between deciding and applying, which would leave the plan
			// holding stale answers.
			//
			// The reservation is an upper bound. A key already in the shard needs no
			// room, so it is not counted, but a key that turns out to be deleted rather
			// than written is, because which is which is only known once the callback
			// has run and running it before there is room would mean running it twice.
			// The consequence is that a full [Fixed] shard refuses a batch of deletions
			// as well as a batch of insertions.

			idx := items[position]
			{
				t.shards[idx].mu.Unlock()
			}
		}

	}()

	need := make(map[int]int64, len(order))
	for i, h := range hs {
		if _, present, _ := t.shardFor(h).lookup(h, keys[i]); !present {
			need[ihash.Shard(h, len(t.shards))]++
		}
	}
	for _, idx := range order {
		if err := t.ensureRoom(&t.shards[idx], need[idx]); err != nil {
			return results, err
		}
	}

	// Decide everything before changing anything, so a rejected batch leaves no
	// trace. This table mutates in place, so there is no clone to discard.
	type planned struct {
		key    string
		s      *shard
		h      uint64
		cur    engine.Record
		found  bool
		next   engine.Record
		action engine.Action
	}
	plan := make([]planned, len(keys))

	for i, k := range keys {
		s := t.shardFor(hs[i])
		cur, present, _ := s.lookup(hs[i], k)
		found := present
		if found && cur.Expired(now) {
			cur, found = engine.Record{}, false
		}
		// Both views are replayed. The visible one is what the callback's
		// condition is evaluated against; the physical one is what a decision
		// about space is taken on, and a second occurrence of one key would
		// otherwise be handed the state the batch started from and be told to
		// find room for a slot the first occurrence already filled.
		for j := range i {
			if plan[j].key == k {
				switch plan[j].action {
				case engine.ActionSet:
					cur, found, present = plan[j].next, true, true
				case engine.ActionDelete:
					cur, found, present = engine.Record{}, false, false
				case engine.ActionNone:
				}
			}
		}
		next, action, err := fn(i, cur, found, present)
		if err != nil {
			return results, err
		}
		plan[i] = planned{key: k, s: s, h: hs[i], cur: cur, found: found, next: next, action: action}
	}

	for i, p := range plan {
		results[i] = engine.Result{Action: p.action, Prev: p.cur, PrevFound: p.found}
		// The physical view again, read afresh because an earlier key of this
		// same batch may have written or removed this one. The result reports
		// what the batch saw; the accounting reports what is there, and reports
		// it in the result too, because the front end's occupancy is the
		// accounting's question and not the caller's.
		prev, present, inOld := p.s.lookup(p.h, p.key)
		results[i].PrevPresent = present
		switch p.action {
		case engine.ActionSet:
			p.s.rev++
			p.next.Ver = p.s.rev
			if inOld {
				p.s.old.Delete(p.h, p.key)
			}
			p.s.insert(p.h, p.key, p.next)
			results[i].Next = p.next
			p.s.valBytes += int64(len(p.next.Val)) - int64(len(prev.Val))
			if !present {
				p.s.keyBytes += int64(len(p.key))
			}
			if p.next.Exp != 0 && (p.s.minExp == 0 || p.next.Exp < p.s.minExp) {
				p.s.minExp = p.next.Exp
			}
		case engine.ActionDelete:
			if present {
				if inOld {
					p.s.old.Delete(p.h, p.key)
				} else {
					p.s.cur.Delete(p.h, p.key)
				}
				p.s.keyBytes -= int64(len(p.key))
				p.s.valBytes -= int64(len(prev.Val))
			}
		case engine.ActionNone:
		}
		p.s.retire()
		// Inside the batch's own locks, for the reason the single-key path
		// publishes inside the shard's: a key changed by a batch is a key
		// changed, and a subscriber that saw batch and single writes in an
		// order nothing decided would have no ordering at all.
		t.publishChangeLocked(p.key, results[i])
	}
	// The batch has paid for every one of these locks, so each shard it touched
	// moves its budget's worth. Without this a store written only through
	// batches would keep a migration open for ever.
	for _, idx := range order {
		t.advance(&t.shards[idx])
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
//
// Both of a shard's tables are collected under the one lock. A migration moves
// entries only under the write lock and only between those two tables, so a key
// present throughout is in exactly one of them at that instant: it can be
// neither missed because it is between tables nor yielded twice.
func (t *Table) Range(now int64, fn func(string, engine.Record) bool) {
	type kv struct {
		k string
		r engine.Record
	}

	for i := range t.shards {
		s := &t.shards[i]
		s.mu.RLock()
		// Collected under the lock and yielded outside it, so that a callback
		// which touches the store cannot deadlock against the walk. Under
		// Cooperative that is not a nicety: a callback that reads would take
		// the write lock to promote, on a shard this walk was still holding.
		batch := make([]kv, 0, s.entryCount())
		collect := func(k string, r engine.Record) bool {
			if !r.Expired(now) {
				batch = append(batch, kv{k, r})
			}
			return true
		}
		s.cur.Range(collect)
		if s.old != nil {
			s.old.Range(collect)
		}
		s.mu.RUnlock()

		for _, e := range batch {
			if !fn(e.k, e.r) {
				return
			}
		}
	}
}

// entryCount returns the entries in both of a shard's tables. The caller holds
// the lock.
func (s *shard) entryCount() int {
	n := s.cur.Len()
	if s.old != nil {
		n += s.old.Len()
	}
	return n
}

// Len returns the number of entries.
func (t *Table) Len() int64 {
	var n int64
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.RLock()
		n += int64(s.entryCount())
		s.mu.RUnlock()
	}
	return n
}

// Bytes returns the bytes of keys and of values held, counted apart.
//
// Each shard is read under its own lock, so the pair describes no single
// instant of the whole table, which is what [Table.Len] already does.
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
		t.reset(s)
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
// The entries are found before any of them is removed, because removing from an
// open-addressed table shifts other entries along their probe path and a walk
// that was in progress would then be walking a structure that had moved under
// it.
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

	type victim struct {
		key   string
		rec   engine.Record
		inOld bool
	}
	victims := make([]victim, 0, budget)
	var next int64

	scan := func(inOld bool) func(string, engine.Record) bool {
		return func(k string, r engine.Record) bool {
			if r.Exp == 0 {
				return true
			}
			if r.Expired(now) && len(victims) < budget {
				victims = append(victims, victim{key: k, rec: r, inOld: inOld})
				return true
			}
			// Anything still expiring, whether it is past its time and over
			// budget or simply not due yet, sets the hint the sweeper uses to
			// decide when to come back.
			if next == 0 || r.Exp < next {
				next = r.Exp
			}
			return true
		}
	}
	s.cur.Range(scan(false))
	if s.old != nil {
		s.old.Range(scan(true))
	}

	for _, v := range victims {
		if onExpire != nil {
			onExpire(v.key, v.rec)
		}
		// The hash has to be computed again: the table does not hand back the
		// one it holds. The sweeper is a background path, so a hash per
		// reclaimed entry is affordable where one per read would not be.
		h := t.hasher.String(v.key)
		if v.inOld {
			s.old.Delete(h, v.key)
		} else {
			s.cur.Delete(h, v.key)
		}
		s.keyBytes -= int64(len(v.key))
		s.valBytes -= int64(len(v.rec.Val))
	}
	s.retire()
	s.minExp = next
	return len(victims), next
}

// ExpireKeys removes the named entries whose deadline has really passed.
//
// One section over the batch rather than one per key, because the front end
// files a key under the partition this table puts it in, so a batch belongs to
// one shard and taking its lock once is taking it once. One retirement check
// afterwards for the same reason.
//
// The shard's earliest pending expiry is deliberately left alone; see
// [engine.Engine.ExpireKeys] for why an early hint is the safe direction.
func (t *Table) ExpireKeys(shard int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	s := &t.shards[shard]

	s.mu.Lock()
	defer s.mu.Unlock()

	reclaimed := 0
	for _, k := range keys {
		h := t.hasher.String(k)
		r, present, inOld := s.lookup(h, k)
		if !present || !r.Expired(now) {
			continue
		}
		if onExpire != nil {
			onExpire(k, r)
		}
		if inOld {
			s.old.Delete(h, k)
		} else {
			s.cur.Delete(h, k)
		}
		s.keyBytes -= int64(len(k))
		s.valBytes -= int64(len(r.Val))
		reclaimed++
	}
	if reclaimed > 0 {
		s.retire()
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
		Name: t.name,
		// The entry vector is in insertion-and-swap order, which is neither
		// insertion order nor key order.
		Ordered: false,
		// The table is mutated in place under a lock, so there is no published
		// generation to hand out and a snapshot would have to copy everything.
		Snapshot: false,
		// Range walks one shard at a time, so a write to a shard it has passed
		// is invisible to it.
		RangeIsConsistent: false,
		// This table publishes one partition at a time, so a reader walking
		// between two publications sees the earlier ones changed and the
		// later ones not. The batch is still indivisible against other
		// writers; it is readers it is not isolated from.
		BatchIsolated: false,
		// Counted from the layout rather than borrowed. What the collector
		// traces per entry is the entry vector's element: the key's data
		// pointer and the record's value pointer, two words. The record's
		// version and expiry are integers, and the entry's cached hash and slot
		// position are integers, so they are traced through nothing. The index
		// itself is invisible to the collector: a control group is one uint64
		// and eight uint32s, with no pointer in it, so however many groups a
		// shard has they cost mark time nothing. That is the one place this
		// layout is cheaper for the collector than a Go map, whose overflow
		// buckets are pointers it must follow.
		// TestGCPointersPerEntryMatchesTheLayout counts the structure.
		GCPointersPerEntry: 2,
		MaxEntries:         t.maxEntries(),
	}
}

// maxEntries reports the structural limit, which only [Fixed] has.
//
// The growing strategies do have one, because a slot reference is a uint32 and
// so a shard tops out at [swiss.MaxEntries], but multiplying that by the shard
// count would report a number no store can reach: keys land where their hash
// puts them, so a store fails when one shard fills and not when the sum does.
// Zero, meaning no structural limit, is the honest answer for those.
func (t *Table) maxEntries() int64 {
	if t.strategy != Fixed {
		return 0
	}
	return t.capacity * int64(len(t.shards))
}

// Stats adds this table's counters to a snapshot.
func (t *Table) Stats(dst *iqkvs.Stats) {
	var (
		contentions uint64
		resizes     uint64
		index       int64
	)
	for i := range t.shards {
		s := &t.shards[i]
		contentions += s.contentions.Load()
		s.mu.RLock()
		// Both kinds of rebuild are reported, because a caller comparing
		// strategies wants the number of times a shard was rebuilt at all, not
		// the number of times this package chose to.
		resizes += s.resizes + s.rebuilds
		index += s.cur.IndexBytes()
		if s.old != nil {
			index += s.old.IndexBytes()
		}
		s.mu.RUnlock()
	}
	// The number that says whether the shard count is right: writers waiting
	// for a shard lock is the failure mode this design has, and counting it is
	// how an operator sees it before it becomes a tail-latency problem.
	dst.ShardLockContentions = contentions
	dst.Resizes = resizes
	// The control groups, which is the whole index: this structure has no
	// buckets and no per-entry allocation beyond the dense entry vector.
	dst.IndexBytes = index
	dst.GCPointersPerEntry = t.Traits().GCPointersPerEntry
}

// Close releases the table.
func (t *Table) Close() {}

var _ engine.Engine = (*Table)(nil)
