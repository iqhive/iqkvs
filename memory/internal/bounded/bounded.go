package bounded

import (
	"slices"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"

	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/evict"
	"github.com/iqhive/iqkvs/memory/internal/swiss"
)

// cacheLine is the line size this layout packs against. Two shards on one line
// contend through the hardware however carefully the locks are separated.
const cacheLine = 64

// DefaultMaxEntries is the bound an empty [Config.MaxEntries] selects.
//
// Zero cannot mean unbounded here. This engine's whole claim is that it has a
// capacity it keeps, and a bounded store whose bound defaults to infinity is a
// map that has been told it is a cache. A million entries is large enough that
// a caller who forgot to choose is not surprised by evictions in a test, and
// small enough that forgetting is not a way to exhaust a machine.
const DefaultMaxEntries = 1 << 20

// Config configures a bounded table.
type Config struct {
	// Shards is the number of independently locked partitions. Zero selects a
	// default. More shards mean less contention, more memory, and a bound that
	// is divided into more pieces; see the package comment on what the division
	// costs.
	Shards int

	// Hasher supplies the hash. A nil hasher means a randomly seeded one.
	Hasher ihash.Hasher

	// ExpectedEntries sizes the initial tables, so that filling a store does not
	// rebuild them repeatedly.
	ExpectedEntries int

	// MaxEntries is the largest number of entries the whole table may hold.
	// Zero selects [DefaultMaxEntries]; a negative value is a programming error
	// and panics.
	//
	// It is divided evenly across the shards, and the shard count is reduced if
	// it exceeds the bound, because a shard with a capacity of zero is a store
	// that cannot hold anything.
	MaxEntries int64

	// Policy names the eviction policy, from [PolicyNames]. An empty name
	// selects [DefaultPolicy]. An unknown name is a programming error and
	// panics, because a store that quietly fell back to another policy would
	// report one policy in its descriptor and run another.
	Policy string

	// PolicySamples is K for the sampled policies, and is ignored by the others.
	PolicySamples int

	// PolicySeed seeds the sampled policies, so that a failing eviction sequence
	// can be reproduced. Zero draws a seed per policy at construction.
	PolicySeed uint64

	// OnEvict is called once for every entry the policy discards, with the key
	// and the record as they were at the moment of eviction.
	//
	// It runs inside the shard's write lock, exactly as the sweeper's expiry
	// callback does, so it must be short, must not block and must not call back
	// into the store. The front end publishes it as an event, and the front end
	// is where the queue that makes that safe lives.
	OnEvict func(key string, r engine.Record)
}

// entry is what a shard's table stores under a key.
//
// The identifier is the entry's whole relationship with the eviction policy:
// the policy owns no keys, so the store hands it an opaque number and gets the
// same number back when it is time to discard.
//
// It is the key's hash and not a counter, and that is the difference between
// S3-FIFO working and not working. The policy remembers the identifiers of the
// entries it discarded and admits a returning one straight into its main queue,
// which is the whole of its admission decision. A counter gives a returning key
// a fresh identifier, so the ghost queue never recognises anything, and the
// policy degrades to a plain small-queue FIFO while still reporting itself as
// S3-FIFO. TestAGhostedKeyComesBackIntoTheMainQueue is what caught that and is
// what keeps it caught.
//
// Deriving the identifier from the key costs a collision now and then: two
// distinct keys in one shard whose hashes agree cannot both be tracked under
// the same number. The store resolves that by probing for the next free
// identifier, so the collision costs the second key the ghost queue's memory of
// it and nothing else. At the bound this engine defaults to, the chance that any
// two of a million keys share a full 64-bit hash is about one in thirty million,
// and sharding makes it rarer still because only a collision within one shard
// matters. It is resolved rather than merely improbable, because a store that
// panicked once in thirty million is a store nobody can debug.
type entry struct {
	rec engine.Record
	id  uint64
}

// owner is what an identifier resolves back to.
//
// The hash is kept rather than recomputed because eviction is on the write path
// of a full store, which means every write: rehashing the victim's key would put
// one hash of an arbitrarily long string on the path this design exists to keep
// short. The key shares its backing array with the copy the table holds, so this
// costs one pointer word per entry and not a second copy of the key.
type owner struct {
	key  string
	hash uint64
}

// shard is one independently locked partition, with its own table, its own
// eviction policy and its own share of the bound.
//
// The policy is per shard rather than per table so that eviction on one shard
// does not block the reads of another: a single policy over the whole store
// would put every read's Access and every write's Insert behind one lock, which
// is the serialisation the read path is built to avoid.
//
// The padding is not decoration. Without it several shards share a cache line,
// and two goroutines working on unrelated keys contend for that line as surely
// as if they shared a lock. TestShardFitsWholeCacheLines keeps it honest.
type shard struct {
	mu   sync.RWMutex // 24 bytes
	tbl  *swiss.Table[entry]
	keys map[uint64]owner
	pol  evict.Policy // 16 bytes

	rev      uint64
	bytes    int64
	minExp   int64
	capacity int64

	evicted     atomic.Uint64
	rejected    atomic.Uint64
	contentions atomic.Uint64

	_ [cacheLine - (24+8+8+16+8+8+8+8+8+8+8)%cacheLine]byte
}

// Table is a sharded swiss table with an eviction policy integrated into it.
type Table struct {
	shards []shard
	hasher ihash.Hasher

	onEvict func(key string, r engine.Record)

	policy     string
	samples    int
	seed       uint64
	maxEntries int64
}

// New returns a bounded table.
//
// It panics on a configuration that cannot work: a negative bound, or a policy
// name that is not one of [PolicyNames]. Both are programming errors, and
// finding them at the first eviction rather than at construction would be far
// worse.
func New(cfg Config) *Table {
	if cfg.MaxEntries < 0 {
		panic("iqkvs: bounded: MaxEntries must not be negative")
	}
	maxEntries := cfg.MaxEntries
	if maxEntries == 0 {
		maxEntries = DefaultMaxEntries
	}

	shards := cfg.Shards
	if shards <= 0 {
		shards = 64
	}
	// A bound smaller than the shard count would leave some shards a capacity of
	// zero, and a shard that can hold nothing evicts whatever it is given. The
	// bound is the promise; the shard count is a tuning parameter, so the shard
	// count is what gives way.
	if int64(shards) > maxEntries {
		shards = int(maxEntries)
	}

	h := cfg.Hasher
	if h == nil {
		h = ihash.NewMaphash()
	}

	t := &Table{
		shards:     make([]shard, shards),
		hasher:     h,
		onEvict:    cfg.OnEvict,
		policy:     cfg.Policy,
		samples:    cfg.PolicySamples,
		seed:       cfg.PolicySeed,
		maxEntries: maxEntries,
	}
	if t.policy == "" {
		t.policy = DefaultPolicy
	}
	if _, ok := newPolicy(t.policy, evict.Config{}); !ok {
		panic("iqkvs: bounded: unknown eviction policy " + t.policy)
	}

	// The remainder is spread over the first shards rather than dropped, so that
	// the shard capacities add up to exactly the bound the caller asked for.
	base := maxEntries / int64(shards)
	over := maxEntries % int64(shards)
	for i := range t.shards {
		i := i
		{
			s := &t.shards[i]
			s.capacity = base
			if int64(i) < over {
				s.capacity++
			}
			t.resetShard(s, cfg.ExpectedEntries/shards+1)
		}
	}
	return t
}

// resetShard gives a shard an empty table, an empty identifier map and a fresh
// policy. It is construction and [Table.Clear] sharing one body, so that a
// cleared store cannot differ from a new one.
func (t *Table) resetShard(s *shard, hint int) {
	if int64(hint) > s.capacity {
		hint = int(s.capacity)
	}
	s.tbl = swiss.New[entry](hint)
	s.keys = make(map[uint64]owner, hint)
	// The policy's capacity is this shard's share, because it is this shard's
	// entries that the policy is ranking. S3-FIFO sizes its small queue from it.
	pol, _ := newPolicy(t.policy, evict.Config{
		Capacity: s.capacity,
		Samples:  t.samples,
		Seed:     t.seed,
	})
	s.pol = pol
	s.bytes = 0
	s.minExp = 0
}

// Hash returns the hash of a key.
func (t *Table) Hash(key string) uint64 { return t.hasher.String(key) }

// shardFor returns the shard a hash belongs to.
func (t *Table) shardFor(h uint64) *shard { return &t.shards[ihash.Shard(h, len(t.shards))] }

// Get returns the record for a key, and records the read with the eviction
// policy.
//
// The policy call is outside the shard lock and after the expiry filter. Outside
// the lock because with the default policy it is two atomic operations on a
// padded stripe and holding a lock across them would make every read of the
// shard wait for them; after the filter because an entry whose expiry has passed
// is absent to the caller, and warming a dead entry's identifier would cost a
// live entry its place.
//
// The policy is taken out of the shard under the read lock even though it is
// called outside it. [Table.Clear] replaces that field under the write lock, and
// an interface value is two words that are not written together, so reading the
// field unlocked is a data race: the pair could be one policy's type with
// another's data. Reading a policy that Clear has just discarded is harmless by
// contrast, because a read is only ever a hint to the policy and this one is
// about an entry the clear has removed anyway.
func (t *Table) Get(h uint64, key string, now int64) (engine.Record, bool) {
	s := t.shardFor(h)
	s.mu.RLock()
	e, ok := s.tbl.Get(h, key)
	pol := s.pol
	s.mu.RUnlock()

	if !ok || e.rec.Expired(now) {
		return engine.Record{}, false
	}
	pol.Access(e.id)
	return e.rec, true
}

// Update applies fn to a key.
//
// It returns [iqkvs.ErrCapacity] when the write needs room the policy will not
// make, which with every policy but reject means the store was configured with
// a capacity of zero.
func (t *Table) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	s := t.shardFor(h)
	if !s.mu.TryLock() {
		s.contentions.Add(1)
		s.mu.Lock()
	}
	defer s.mu.Unlock()
	return t.applyLocked(s, h, key, now, fn)
}

// claimIDLocked returns the identifier a new key will be tracked under.
//
// It is the key's hash, moved on to the next free number when another resident
// key already holds it. Zero is skipped because the policies' read ring uses it
// as its empty-slot marker and drops a read recorded under it, which would make
// one key in eighteen quintillion invisible to the policy.
func (s *shard) claimIDLocked(h uint64) uint64 {
	id := h
	for {
		if id == 0 {
			id = 1
		}
		if _, taken := s.keys[id]; !taken {
			return id
		}
		id++
	}
}

// applyLocked runs one update against a shard whose write lock is held.
func (t *Table) applyLocked(s *shard, h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	// Two views of the same entry. One whose expiry has passed and which no
	// sweep has reached is absent to every operation and is still occupying
	// both a slot and a place in the eviction policy: prev and present are what
	// is physically there and drive the removal, the accounting and the
	// capacity, while cur and found are what an operation sees and drive the
	// callback and the result. Collapsing them counts a key twice on every
	// overwrite of an expired entry and skips the deletion of one entirely.
	stored, present := s.tbl.Get(h, key)
	prev := stored.rec
	cur, found := prev, present
	if found && cur.Expired(now) {
		cur, found = engine.Record{}, false
	}

	next, action, err := fn(cur, found)
	if err != nil {
		return engine.Result{}, err
	}

	res := engine.Result{Action: action, Prev: cur, PrevFound: found}
	switch action {
	case engine.ActionSet:
		// Room is made before the write and not after it, so the table is never
		// over its bound even momentarily and a write that cannot fit leaves
		// nothing half done.
		if !present {
			if err := t.makeRoomLocked(s, 1); err != nil {
				return engine.Result{}, err
			}
		}

		s.rev++
		next.Ver = s.rev
		id := stored.id
		if !present {
			id = s.claimIDLocked(h)
			s.keys[id] = owner{key: key, hash: h}
		}
		s.tbl.Put(h, key, entry{rec: next, id: id})
		// An overwrite reinserts the same identifier, which the policy treats as
		// a cost update and not as a new entry: a write is not evidence of
		// popularity, and letting it reorder the policy would let a writer keep
		// an entry nobody reads.
		s.pol.Insert(id, 1)
		res.Next = next

		s.bytes += int64(len(next.Val)) - int64(len(prev.Val))
		if !present {
			s.bytes += int64(len(key))
		}
		if next.Exp != 0 && (s.minExp == 0 || next.Exp < s.minExp) {
			s.minExp = next.Exp
		}

	case engine.ActionDelete:
		if present {
			s.tbl.Delete(h, key)
			delete(s.keys, stored.id)
			s.pol.Remove(stored.id)
			s.bytes -= int64(len(key) + len(prev.Val))
		}

	case engine.ActionNone:
	}
	return res, nil
}

// makeRoomLocked evicts until a shard can take add more entries.
func (t *Table) makeRoomLocked(s *shard, add int64) error {
	need := int64(s.tbl.Len()) + add - s.capacity
	if need <= 0 {
		return nil
	}
	if t.evictLocked(s, need, nil) < need {
		s.rejected.Add(1)
		return iqkvs.ErrCapacity
	}
	return nil
}

// evictLocked discards entries the policy chooses and reports how many it
// removed.
//
// It never calls Remove for a victim: [evict.Policy.Evict] has already dropped
// them, and telling the policy again would decrement its counts twice.
//
// The pricing is nil everywhere except under a batch's reservation, which is
// the one caller whose idea of how much room it needs can be changed by which
// entries this discards.
func (t *Table) evictLocked(s *shard, need int64, price *pricing) int64 {
	var freed int64
	for _, id := range s.pol.Evict(need) {
		o, known := s.keys[id]
		if !known {
			// The policy contract is that a store gets back exactly the
			// identifiers it put in. This is that contract failing, which means
			// the policy and the table have diverged and every later eviction
			// would discard the wrong key or none. It is the same class of
			// invariant break as the swiss table's load bound, and it is
			// reported the same way rather than silently doing less.
			panic("iqkvs: bounded: the eviction policy named an entry the table does not hold")
		}
		if price != nil {
			price.victim(o)
		}
		e, deleted := s.tbl.Delete(o.hash, o.key)
		if !deleted || e.id != id {
			panic("iqkvs: bounded: the identifier map and the table disagree about a victim")
		}
		delete(s.keys, id)
		s.bytes -= int64(len(o.key) + len(e.rec.Val))
		freed++
		s.evicted.Add(1)
		if t.onEvict != nil {
			t.onEvict(o.key, e.rec)
		}
	}
	return freed
}

// planned is one key's decided update, held between the batch's decision phase
// and its application phase.
//
// The two booleans about presence are not the same thing. found is what the
// callback was shown, which is the logical view: an entry whose expiry has
// passed is absent to it. phys is whether the shard physically held the key
// when the batch was decided, expired entries included, which is the view the
// bound is charged against. Neither can change while the batch runs, because
// every shard it touches is locked for the whole of it.
//
// firstStep, nextStep and class are what let the application run a key's
// decisions together and run the keys in an order that never takes a slot
// before the batch's own deletions have given theirs back. nextStep chains a
// key's decided steps in the order they were given and firstStep names the
// first of them, so every decided step of a key agrees on where its group
// starts. A step that decides nothing changes nothing in the table, so it is a
// group of one wherever it lands. class is the key's whole effect on the
// shard's occupancy and is meaningful on the first step of a group alone.
//
// The whole of this fits in the ninety-six bytes the plan took before it carried
// any of it, because the batch's decision walks the plan once per key looking
// for earlier steps with the same key, and how wide a step is decides how much
// memory that walk reads.
type planned struct {
	key       string
	next      engine.Record
	cur       engine.Record
	firstStep int32
	nextStep  int32
	action    engine.Action
	class     int8
	found     bool
	phys      bool
}

// superseded reports whether this key is decided again later in the same batch.
//
// Such a step still runs, because a key set twice is written twice, but it
// cannot be the step that says what the batch leaves behind, so the room the
// batch needs is priced from the last decided step for each key alone. That is
// exactly the step with nothing chained after it, which is why this is asked of
// the chain rather than recorded a second time beside it.
func (p *planned) superseded() bool { return p.nextStep >= 0 }

// The classes a key falls into, which are also the order the application runs
// them in: a key that gives a slot back before one that neither gives nor takes,
// and both before one that takes a slot.
const (
	classFrees   int8 = 0
	classNeutral int8 = 1
	classTakes   int8 = 2
)

// heldKeys is the set of keys a batch has counted on the table already holding.
//
// It is built the first time eviction takes one of them and never otherwise, and
// it is shared by every shard's pricing, so the plan is read for it once for the
// whole batch rather than once per shard. A key belongs to exactly one shard, so
// one set over the whole batch answers for all of them.
type heldKeys struct {
	names map[string]struct{}
}

// build reads the plan into the set.
//
// Only a key with a decision the batch will act on and which the table was
// holding when the batch was decided can be in it, because those are the only
// keys whose eviction changes what the batch costs.
func (k *heldKeys) build(plan []planned) {
	k.names = make(map[string]struct{}, len(plan))
	for i := range plan {
		i := i
		{
			p := &plan[i]
			if p.phys && !p.superseded() && p.action != engine.ActionNone {
				k.names[p.key] = struct{}{}
			}
		}
	}
}

// pricing is what one shard's reservation needs to know about the entries
// eviction takes away from it.
//
// gain is the number of entries the batch will leave in the shard over and above
// what is there now, and it is the whole of what the reservation is priced on.
// resident is a filter over the hashes of the batch's keys that this shard is
// holding, because those are the only entries whose eviction can move that
// number.
type pricing struct {
	plan     []planned
	held     *heldKeys
	resident uint64
	gain     int64
}

// victim re-prices the batch for an entry eviction has just removed.
//
// Evicting a key the batch was going to write over, or one it was going to
// delete, moves the price by exactly one and in the same direction for both: an
// overwrite of a key that has gone is a new entry rather than a replacement, and
// a delete of a key that has gone frees nothing. Every other eviction leaves the
// price alone.
//
// Nothing here is proportional to the size of the batch. Recognising an eviction
// that does not concern the batch is one test of one word, and recognising one
// that does is one map lookup against a set built at most once. Answering the
// same question by walking the plan per eviction is what made the write path of a
// store at its bound, which is every write a cache at its bound takes, slower
// than it was before the batch was priced correctly at all.
func (p *pricing) victim(o owner) {
	if p.resident&(uint64(1)<<(o.hash&63)) == 0 {
		return
	}
	if p.held.names == nil {
		p.held.build(p.plan)
	}
	if _, ours := p.held.names[o.key]; ours {
		p.gain++
	}
}

// UpdateMany applies fn to several keys.
//
// An atomic batch decides everything before it changes anything, so a rejected
// batch leaves no trace. Eviction is the one exception and is not part of the
// batch: room for the batch's new entries is made after the decision and before
// the application, so a batch that then fails for capacity may have evicted. An
// eviction is not one of the batch's writes and undoing it would mean putting
// back an entry the policy has already forgotten.
//
// The room is priced on what the batch will leave behind rather than on the
// order its steps happen to run in, and the application then makes no room of
// its own, which is what makes the promise above true. Charging the bound step
// by step instead would evict a live key to make room for an entry the same
// batch is about to remove.
//
// So that pricing the batch on its result does not make the shard hold the
// batch's peak, the application runs the keys that give a slot back before the
// keys that take one, and runs each key's steps together. No other goroutine can
// see the difference, because every shard the batch touches is locked for the
// whole of it. What can see it is the table: a shard let up to the peak grows
// its index to fit it and never gives that memory back, so a batch of a thousand
// sets and a thousand deletes into a store at its bound left the index at twice
// the size the bound asks for, for the life of the store. The only excursion
// left is the single entry a batch occupies when it adds a key it has not seen
// and then removes it again, which is what
// TestAnAtomicBatchIsPricedOnWhatItLeavesBehind asks for.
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

			idx := items[position]
			{
				t.shards[idx].mu.Unlock()
			}
		}

	}()

	plan := make([]planned, len(keys))

	for i, k := range keys {
		idx := ihash.Shard(hs[i], len(t.shards))
		s := &t.shards[idx]

		stored, phys := s.tbl.Get(hs[i], k)
		cur, found := stored.rec, phys
		if found && cur.Expired(now) {
			cur, found = engine.Record{}, false
		}
		// An earlier step of this batch may already have decided this key's
		// fate. Its decision is what the later step must see. The latest earlier
		// step that decided anything is remembered as well, because this step,
		// if it decides anything itself, is what supersedes it.
		prevDecided := -1

		count := i
		for j := 0;
		// The hash is tested first, and it is what this walk reads. Two
		// steps for one key have one hash, so a mismatch settles it without
		// touching the plan at all, and the hashes are eight bytes each
		// against the plan's ninety-six: on a batch of a thousand keys this
		// walk is the batch's largest single cost, and which array it reads
		// decides most of it. Nothing else is tracked here for the same
		// reason. Two more values carried across this walk cost a fifth of
		// the whole batch on a thousand keys, because they are two more
		// values live across a loop the compiler otherwise keeps in
		// registers.
		j < count; j++ {

			if hs[j] != hs[i] || plan[j].key != k {
				continue
			}
			if plan[j].action != engine.ActionNone {
				prevDecided = j
			}
			switch plan[j].action {
			case engine.ActionSet:
				cur, found = plan[j].next, !plan[j].next.Expired(now)
				if !found {
					cur = engine.Record{}
				}
			case engine.ActionDelete:
				cur, found = engine.Record{}, false
			case engine.ActionNone:
			}

		}

		next, action, err := fn(i, cur, found)
		if err != nil {
			return results, err
		}
		// The step that heads this key's group. A step that decides nothing
		// changes nothing in the table, so it is a group of its own wherever it
		// is applied; a step that decides something joins the group its key's
		// earlier decisions are already in, and the previous decision is where
		// that group's head is recorded, so no more than that has to be carried
		// through the walk above.
		firstStep := int32(i)
		if action != engine.ActionNone && prevDecided >= 0 {
			firstStep = plan[prevDecided].firstStep
		}
		plan[i] = planned{
			key:       k,
			next:      next,
			cur:       cur,
			firstStep: firstStep,
			nextStep:  -1,
			action:    action,
			class:     classNeutral,
			found:     found,
			phys:      phys,
		}
		// Marking only the most recent earlier decision is enough to mark them
		// all, because that step marked its own predecessor when it was decided.
		if action != engine.ActionNone && prevDecided >= 0 {
			plan[prevDecided].nextStep = int32(i)
		}
	}

	// The batch is priced in one pass over the plan, for every shard it touches
	// at once, and eviction then adjusts the price of the shard it evicts from
	// as it goes. Pricing a shard by walking the plan again would be a walk per
	// shard per round of eviction, and a store at its bound evicts for every
	// batch of keys it has not seen, which is what this engine is for.
	//
	// The same pass decides each key's class, on the key's last decided step,
	// because that step is what says whether the key is there when the batch is
	// over. A key set and then deleted again is neutral, not an addition.
	priced := make([]pricing, len(order))
	held := &heldKeys{}
	for at := range priced {
		priced[at].plan, priced[at].held = plan, held
	}
	for i := range plan {
		i := i
		{
			p := &plan[i]
			if p.superseded() || p.action == engine.ActionNone {
				continue
			}
			at, _ := slices.BinarySearch(order, ihash.Shard(hs[i], len(t.shards)))
			switch {
			case p.action == engine.ActionSet && !p.phys:
				priced[at].gain++
				plan[p.firstStep].class = classTakes
			case p.action == engine.ActionDelete && p.phys:
				priced[at].gain--
				plan[p.firstStep].class = classFrees
			}
			if p.phys {
				priced[at].resident |= uint64(1) << (hs[i] & 63)
			}
		}
	}

	for at, idx := range order {
		at, idx := at, idx
		{
			if err := t.reserveForPlanLocked(&t.shards[idx], &priced[at]); err != nil {
				return results, err
			}
		}
	}

	// The keys are applied in class order and each key's steps together, so
	// that the shard is never asked to hold more than the batch leaves in it.
	// Within a class the keys keep the order they were given, so that two keys
	// that cost the same are still written in the caller's order.
	for class := classFrees; class <= classTakes; class++ {
		for i := range plan {
			if plan[i].firstStep != int32(i) || plan[i].class != class {
				continue
			}
			for j := int32(i); j >= 0; j = plan[j].nextStep {
				results[j] = t.applyPlannedLocked(hs[j], &plan[j])
			}
		}
	}
	return results, nil
}

// applyPlannedLocked runs one decided step of a batch against its shard, whose
// write lock the batch holds.
//
// It makes no room. The reservation has already brought the shard down to what
// the plan will leave in it, counting the keys it evicted out of the batch's own
// set, so there is nothing left for this to decide and nothing for it to fail
// on. Making room per key instead is what let an atomic batch write its first
// key and then refuse its second.
func (t *Table) applyPlannedLocked(h uint64, p *planned) engine.Result {
	s := t.shardFor(h)
	// The physical state is read again here rather than taken from the plan,
	// because making room may have evicted one of the batch's own keys between
	// the decision and this line. The result still reports what the callback
	// saw, which is what the caller asked about; the accounting reports what is
	// there, which is what the store owns.
	stored, present := s.tbl.Get(h, p.key)
	res := engine.Result{Action: p.action, Prev: p.cur, PrevFound: p.found}

	switch p.action {
	case engine.ActionSet:
		s.rev++
		next := p.next
		next.Ver = s.rev
		id := stored.id
		if !present {
			id = s.claimIDLocked(h)
			s.keys[id] = owner{key: p.key, hash: h}
		}
		s.tbl.Put(h, p.key, entry{rec: next, id: id})
		s.pol.Insert(id, 1)
		res.Next = next

		s.bytes += int64(len(next.Val)) - int64(len(stored.rec.Val))
		if !present {
			s.bytes += int64(len(p.key))
		}
		if next.Exp != 0 && (s.minExp == 0 || next.Exp < s.minExp) {
			s.minExp = next.Exp
		}

	case engine.ActionDelete:
		if present {
			s.tbl.Delete(h, p.key)
			delete(s.keys, stored.id)
			s.pol.Remove(stored.id)
			s.bytes -= int64(len(p.key) + len(stored.rec.Val))
		}

	case engine.ActionNone:
	}
	return res
}

// reserveForPlanLocked evicts until a shard can hold everything the plan will
// leave in it, and refuses the batch if the policy will not give up that much.
//
// The price is adjusted as the eviction runs rather than recomputed after it.
// The policy is free to name a victim the batch itself counted as resident and
// is about to write back, and when it does the room that eviction made has
// already been spent, so the shard needs another; [pricing.victim] is where that
// is noticed. The loop ends because every round either returns or removes at
// least one entry, and a shard the policy has emptied gives nothing more, which
// is the refusal.
//
// A batch refused here has changed nothing except by eviction, which the doc
// comment on [Table.UpdateMany] states is not one of the batch's writes.
func (t *Table) reserveForPlanLocked(s *shard, price *pricing) error {
	for {
		need := int64(s.tbl.Len()) + price.gain - s.capacity
		if need <= 0 {
			return nil
		}
		if t.evictLocked(s, need, price) < need {
			s.rejected.Add(1)
			return iqkvs.ErrCapacity
		}
	}
}

// lockOrder returns the distinct shards a batch touches, in a deterministic
// order, so that two concurrent batches cannot deadlock.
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
	slices.Sort(order)
	return order
}

// Range visits every live entry.
//
// It holds one shard's read lock at a time, so a writer is blocked only while
// the walk is inside its shard, and a change to a shard already passed is not
// seen. That is why this table does not claim a consistent range.
//
// A walk records nothing with the eviction policy. A scan that promoted every
// entry it touched would flush the working set of any cache it ran over, which
// is the one thing an admission-based policy is chosen to survive.
func (t *Table) Range(now int64, fn func(string, engine.Record) bool) {
	for i := range t.shards {
		i := i
		{
			s := &t.shards[i]
			s.mu.RLock()
			// Collected under the lock and yielded outside it, so that a callback
			// which touches the store cannot deadlock against the walk.
			type kv struct {
				k string
				r engine.Record
			}
			batch := make([]kv, 0, s.tbl.Len())
			s.tbl.Range(func(k string, e entry) bool {
				if !e.rec.Expired(now) {
					batch = append(batch, kv{k, e.rec})
				}
				return true
			})
			s.mu.RUnlock()

			for _, e := range batch {
				if !fn(e.k, e.r) {
					return
				}
			}
		}
	}
}

// Len returns the number of entries, including any that have expired but have
// not yet been reclaimed.
func (t *Table) Len() int64 {
	var n int64
	for i := range t.shards {
		i := i
		{
			s := &t.shards[i]
			s.mu.RLock()
			n += int64(s.tbl.Len())
			s.mu.RUnlock()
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
			s := &t.shards[i]
			s.mu.RLock()
			n += s.bytes
			s.mu.RUnlock()
		}
	}
	return n
}

// Clear removes every entry.
//
// It fires no eviction callback. Eviction is what the store does to make room
// for a write it was given; clearing is what the caller asked for, and
// reporting a caller's own instruction back to them as a stream of eviction
// events would drown the events that mean something.
func (t *Table) Clear() {
	for i := range t.shards {
		i := i
		{
			s := &t.shards[i]
			s.mu.Lock()
			// Revisions carry on from where they were, because a revision that
			// went backwards would let a stale compare-and-swap succeed.
			t.resetShard(s, 0)
			s.mu.Unlock()
		}
	}
}

// Shards returns the number of partitions.
func (t *Table) Shards() int { return len(t.shards) }

// SweepShard reclaims expired entries from one shard.
//
// The entries are chosen under the lock and removed afterwards but still under
// it, because the swiss table's walk must not be modified while it is running.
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
		doomed []owner
		next   int64
	)
	s.tbl.Range(func(_ string, e entry) bool {
		if e.rec.Exp == 0 {
			return true
		}
		if e.rec.Expired(now) && len(doomed) < budget {
			// The hash comes from the identifier map rather than from the
			// hasher, because it is already there: rehashing every expired key
			// would make a sweep cost one hash of an arbitrarily long string
			// per entry for a number the store wrote down when it stored it.
			o, known := s.keys[e.id]
			if !known {
				panic("iqkvs: bounded: the table holds an entry the identifier map has forgotten")
			}
			doomed = append(doomed, o)
			return true
		}
		if next == 0 || e.rec.Exp < next {
			next = e.rec.Exp
		}
		return true
	})

	reclaimed := 0
	for _, o := range doomed {
		e, deleted := s.tbl.Delete(o.hash, o.key)
		if !deleted {
			panic("iqkvs: bounded: an entry chosen for expiry was not there to remove")
		}
		if onExpire != nil {
			onExpire(o.key, e.rec)
		}
		delete(s.keys, e.id)
		// The policy is told, because an expired entry that stayed in it would
		// eventually be chosen as a victim and the store would be asked to
		// delete a key it no longer holds.
		s.pol.Remove(e.id)
		s.bytes -= int64(len(o.key) + len(e.rec.Val))
		reclaimed++
	}
	s.minExp = next
	return reclaimed, next
}

// Traits describes this table.
//
// The name begins with the word evicting, and MaxEntries is non-zero. Those are
// the two things a caller who must not lose a key has to be able to see, and
// they are how the descriptor says that this store is ranked against caches
// rather than against maps.
func (t *Table) Traits() engine.Traits {
	return engine.Traits{
		Name:              "evicting sharded swiss table with an integrated " + t.policy + " policy",
		Ordered:           false,
		Snapshot:          false,
		RangeIsConsistent: false,
		// This table publishes one partition at a time, so a reader walking
		// between two publications sees the earlier ones changed and the
		// later ones not. The batch is still indivisible against other
		// writers; it is readers it is not isolated from.
		BatchIsolated: false,
		// Counted from the layout in TestGCPointersPerEntryIsCountedFromTheLayout
		// rather than copied from another engine: the key and the value string
		// the swiss entry holds, and the key string the identifier map holds so
		// that an evicted identifier can be turned back into a deletion.
		GCPointersPerEntry: gcPointersPerEntry,
		MaxEntries:         t.maxEntries,
	}
}

// gcPointersPerEntry is how many pointers the collector traces per entry.
//
// It is a named constant so that the layout test can hold it to the structures
// rather than to another engine's number: two in the swiss entry, one in the
// identifier map.
const gcPointersPerEntry = 3

// Stats adds this table's counters to a snapshot.
func (t *Table) Stats(dst *iqkvs.Stats) {
	var (
		evicted     uint64
		rejected    uint64
		contentions uint64
		index       int64
	)
	for i := range t.shards {
		i := i
		{
			s := &t.shards[i]
			evicted += s.evicted.Load()
			rejected += s.rejected.Load()
			contentions += s.contentions.Load()
			s.mu.RLock()
			index += s.tbl.IndexBytes()
			s.mu.RUnlock()
		}
	}
	// Evicted and Rejected are the two numbers that say whether the bound is
	// the right one: a store evicting steadily is too small for its key set, and
	// a store rejecting is one whose policy will not make room at all.
	dst.Evicted = evicted
	dst.Rejected = rejected
	dst.ShardLockContentions = contentions
	dst.IndexBytes = index
	dst.GCPointersPerEntry = gcPointersPerEntry
}

// Close releases the table.
func (t *Table) Close() {}

var _ engine.Engine = (*Table)(nil)
