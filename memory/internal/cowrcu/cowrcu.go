package cowrcu

import (
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/internal/rcu"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// cacheLine is the coherence granule this table's padding is measured against.
// It is taken from the reclamation package rather than restated, because the
// ring's slots and this table's shards are laid out against the same line and
// two definitions could drift apart without anything noticing.
const cacheLine = rcu.CacheLine

// Config configures a recycling copy-on-write table.
type Config struct {
	// Shards is the number of independently written partitions. A write
	// rebuilds one shard's map, so more shards mean cheaper writes, more
	// directory memory, and one three-generation ring per shard rather than
	// one per table.
	Shards int
	// Hasher supplies the hash. A nil hasher means a randomly seeded one.
	Hasher ihash.Hasher
	// ExpectedEntries sizes the initial maps. It matters more here than under
	// RM-B: a generation's map is recycled rather than replaced, so the
	// capacity it reaches is the capacity it keeps.
	ExpectedEntries int
}

// generation is one version of a shard's contents.
//
// It is the payload the ring recycles. A writer overwrites both fields of a
// reserved generation and readers only ever read a published one, so nothing
// here is atomic: the ring's token carries the ordering for everything the
// payload holds.
type generation struct {
	// entries is the map readers walk. It is cleared and refilled rather than
	// replaced, which is the whole point of the design.
	entries map[string]engine.Record
	// seq is the publication that last rebuilt this payload.
	//
	// The table never reads it. It exists so that a test holding a guard can
	// prove that the generation it pinned was not rebuilt underneath it, which
	// is the one property this engine adds to RM-B and the one that cannot be
	// observed from the outside.
	seq uint64
}

// shard is one independently written partition.
type shard struct {
	// A whole line of padding before the reader's field, so that whatever the
	// allocator placed before this shard cannot share a line with it.
	_ [cacheLine]byte

	// ring holds this shard's three generations. Readers load its published
	// token and touch the state word of the slot it names, so it is on its own
	// line: sharing one with the writer's fields would put the writer's
	// bookkeeping in a line that every reader is already fighting over.
	ring *rcu.Ring[generation]
	_    [cacheLine - 8]byte

	// The writer's fields, together on one line. They are written under mu,
	// except where a reader of statistics loads them, and grouping them means
	// one line is invalidated per write rather than several.

	// mu serialises writers. Readers never take it.
	mu sync.Mutex

	// cur is the slot holding the published generation. Only a writer reads it,
	// always under mu, which is why it is a plain pointer: a writer may read
	// the published payload without a guard because no other writer exists and
	// a published slot is never free for reservation.
	cur *rcu.Slot[generation]

	// retired is the slot the last publication superseded. It is kept only so
	// that Stats can report whether a reader is still holding a superseded
	// generation, which is the retention this design is judged on.
	retired atomic.Pointer[rcu.Slot[generation]]

	// keyBytes and valBytes are the bytes of keys and of values held, counted
	// apart because the front end reports them as two numbers; see
	// [engine.Engine.Bytes]. An overwrite moves only the second of them.
	keyBytes atomic.Int64
	valBytes atomic.Int64

	// minExp is the earliest expiry in this shard, or zero if nothing expires.
	// It lets the sweeper skip a shard without walking it.
	minExp atomic.Int64

	// rev allocates revisions for this shard's keys.
	rev atomic.Uint64

	// publications counts how many times this shard has been republished.
	publications atomic.Uint64

	// allocations counts the generations this shard has ever allocated. It
	// stops at three once every slot has been used and rises past three only
	// when a reader held a generation long enough that a writer added one
	// rather than go on waiting, so a number above three is the record of how
	// far this shard was starved.
	//
	// It sits after the writer's line rather than in it because it is the one
	// field here that an ordinary write never touches, and the line above has
	// room for eight words. Splitting the byte counter in two took the eighth,
	// so one field had to leave, and this is the one whose absence from the
	// line costs a write nothing: it moves only when a generation is added,
	// which is at most three times in a shard's life unless readers are
	// starving the writer, and that is exactly when it is worth a second line
	// to record it. TestShardLayout pins where it landed.
	allocations atomic.Uint64
	_           [cacheLine - 8]byte
}

// Table is a copy-on-write map whose superseded generations are recycled.
//
// The zero value is not usable, because a read expects every shard to have
// published something: call [New].
type Table struct {
	shards []shard
	hasher ihash.Hasher

	// onChange is the front end's publication hook. It is called from inside
	// the section a change is applied in, because the order a subscriber needs
	// only exists in there; see [engine.ChangeHook]. Nil when nothing is
	// subscribed to the table, which is a plain field rather than an atomic
	// because it is installed before the table is shared.
	onChange engine.ChangeHook

	// generations is how many generation payloads every ring in this table
	// holds between them, which is what the collector marks a copy of the
	// entries for.
	//
	// It duplicates the sum of the shards' own counters, and it is here because
	// the two are read on different paths. The per-shard counter says which
	// shard was starved and is read by a diagnostic. This one is read by
	// Traits, and a front end asks a table for its traits from inside a scan's
	// callback, so that read has to be one load rather than one per shard.
	// TestTheCollectorCountIsCountedFromTheRings holds the two to each other
	// and to what the rings actually hold.
	generations atomic.Uint64
}

// New returns a recycling copy-on-write table.
//
// It publishes an empty generation in every shard, so that the read path never
// has to test for a table that has not been written yet.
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
		s := &t.shards[i]
		s.ring = rcu.NewRing(func() *generation {
			s.allocations.Add(1)
			t.generations.Add(1)
			return &generation{entries: make(map[string]engine.Record, perShard)}
		})
		first := s.ring.Reserve()
		s.cur = first
		s.ring.Publish(first)
	}
	return t
}

// Hash returns the hash of a key.
func (t *Table) Hash(key string) uint64 { return t.hasher.String(key) }

// shardFor returns the shard a hash belongs to.
func (t *Table) shardFor(h uint64) *shard { return &t.shards[ihash.Shard(h, len(t.shards))] }

// Get returns the record for a key.
//
// The guard is the difference from RM-B, and it is the cost criterion 9
// weighs: a compare-and-swap to announce this reader on the generation, a load
// to confirm the generation is still the published one, and an atomic add to
// leave. The record is copied out before the guard is dropped, and it stays
// valid afterwards because the ring recycles the map and never the immutable
// strings the record refers to.
func (t *Table) Get(h uint64, key string, now int64) (engine.Record, bool) {
	s := t.shardFor(h)
	var g rcu.Guard
	p := s.ring.Acquire(&g)
	r, ok := p.entries[key]
	s.ring.Release(&g)
	if !ok || r.Expired(now) {
		return engine.Record{}, false
	}
	return r, true
}

// reserve returns a generation for the writer to build in, already holding a
// copy of what is published now.
//
// This is where the recycling happens and where it is paid for. The map is
// cleared rather than replaced, so its tables survive and the publication
// allocates nothing, and refilling it costs one insertion per live entry where
// RM-B's clone costs a bulk copy of the table.
//
// It may pause, and only here: the ring has no free slot while two superseded
// generations are still held by readers. The caller holds the shard's writer
// lock throughout, so a reader that stalls here stalls this shard's writers for
// as long as the pause lasts. The pause is bounded, and the ring allocates a
// further generation rather than wait any longer, which is what lets a caller
// write from inside a Range callback: the guard that callback holds may be the
// very one the reservation would otherwise be waiting for.
func (s *shard) reserve() (*rcu.Slot[generation], *generation) {
	slot := s.ring.Reserve()
	p := slot.Value()
	clear(p.entries)
	maps.Copy(p.entries, s.current())
	return slot, p
}

// current returns the published generation's map. Only a writer may call it,
// and only under mu: it is the one place a payload is read without a guard, and
// what makes that sound is that the published slot can never be reserved.
func (s *shard) current() map[string]engine.Record { return s.cur.Value().entries }

// publish installs a freshly built generation and gives the one it superseded
// back to the ring. Every field of the payload must already be written: the
// ring's token is what orders the writer's stores against a reader's loads.
func (s *shard) publish(slot *rcu.Slot[generation]) {
	slot.Value().seq = s.publications.Add(1)
	prev := s.ring.Publish(slot)
	s.cur = slot
	s.ring.Retire(prev)
	// Recorded after the retirement rather than before it, so that a reader of
	// the statistics never sees a slot the writer has not yet given back and
	// counts it as retained by a reader.
	s.retired.Store(prev)
}

// Update applies fn to a key.
func (t *Table) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	s := t.shardFor(h)
	s.mu.Lock()
	defer s.mu.Unlock()

	current := s.current()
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

	slot, p := s.reserve()
	switch action {
	case engine.ActionSet:
		next.Ver = s.rev.Add(1)
		p.entries[key] = next
		res.Next = next

		s.valBytes.Add(int64(len(next.Val)) - int64(len(prev.Val)))
		if !present {
			s.keyBytes.Add(int64(len(key)))
		}
		s.widenExpiry(next.Exp)

	case engine.ActionDelete:
		if present {
			delete(p.entries, key)
			s.keyBytes.Add(-int64(len(key)))
			s.valBytes.Add(-int64(len(prev.Val)))
		}

	case engine.ActionNone:
	}

	s.publish(slot)
	// Published before the shard is released, so that this change and every
	// other change to this key reach a subscriber in the order the shard
	// applied them; see [engine.ChangeHook].
	t.publishChangeLocked(key, res)
	return res, nil
}

// widenExpiry lowers the shard's earliest-expiry hint to cover exp.
//
// The hint is only a hint: it may be earlier than the true minimum after a
// deletion, which costs a wasted sweep, never a missed one.
func (s *shard) widenExpiry(exp int64) {
	if exp == 0 {
		return
	}
	for {
		cur := s.minExp.Load()
		if cur != 0 && cur <= exp {
			return
		}
		if s.minExp.CompareAndSwap(cur, exp) {
			return
		}
	}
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
		key     string
		s       *shard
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
		prev, present := s.current()[k]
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
		plan[i] = planned{key: k, s: s, cur: cur, found: found, prev: prev, present: present, next: next, action: action}
	}

	// One reserved generation per touched shard, however many keys land in it.
	// Reserving them all before publishing any is what keeps the batch atomic
	// for a reader: no shard changes until every shard is ready to change.
	type building struct {
		slot *rcu.Slot[generation]
		p    *generation
	}
	built := map[*shard]building{}
	for _, p := range plan {
		if p.action == engine.ActionNone {
			continue
		}
		if _, ok := built[p.s]; !ok {
			slot, gen := p.s.reserve()
			built[p.s] = building{slot: slot, p: gen}
		}
	}

	for i, p := range plan {
		results[i] = engine.Result{Action: p.action, Prev: p.cur, PrevFound: p.found, PrevPresent: p.present}
		m := built[p.s].p
		switch p.action {
		case engine.ActionSet:
			p.next.Ver = p.s.rev.Add(1)
			m.entries[p.key] = p.next
			results[i].Next = p.next
			p.s.valBytes.Add(int64(len(p.next.Val)) - int64(len(p.prev.Val)))
			if !p.present {
				p.s.keyBytes.Add(int64(len(p.key)))
			}
			p.s.widenExpiry(p.next.Exp)
		case engine.ActionDelete:
			if p.present {
				delete(m.entries, p.key)
				p.s.keyBytes.Add(-int64(len(p.key)))
				p.s.valBytes.Add(-int64(len(p.prev.Val)))
			}
		case engine.ActionNone:
		}
	}

	for s, b := range built {
		s.publish(b.slot)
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
	slices.Sort(order)
	return order
}

// Range visits every live entry.
//
// The guard is held across a whole shard, including the caller's callback,
// because the map being walked is storage the ring may hand back to a writer.
// A callback that blocks therefore pins a generation for as long as it blocks,
// and a callback that writes asks for a generation while holding one. The
// second of those is safe because the ring allocates rather than wait for a
// guard indefinitely; it costs a generation's storage rather than a deadlock.
func (t *Table) Range(now int64, fn func(string, engine.Record) bool) {
	var g rcu.Guard
	for i := range t.shards {
		s := &t.shards[i]
		if stopped := t.rangeShard(s, &g, now, fn); stopped {
			return
		}
	}
}

// rangeShard walks one shard under a guard.
//
// It exists so that the release is a deferred one. The callback is the
// caller's code and may panic, and a guard leaked that way is permanent: the
// slot it names never returns to the ring, and after three such panics the
// shard has no slot left to reserve and every later write to it spins for the
// life of the process, with nothing in the statistics to say why.
func (t *Table) rangeShard(s *shard, g *rcu.Guard, now int64, fn func(string, engine.Record) bool) (stopped bool) {
	p := s.ring.Acquire(g)
	defer s.ring.Release(g)

	for k, r := range p.entries {
		if r.Expired(now) {
			continue
		}
		if !fn(k, r) {
			return true
		}
	}
	return false
}

// Len returns the number of entries.
//
// It counts the published generations rather than maintaining a counter,
// because a counter would have to be kept correct by every path that publishes
// and would be wrong in exactly the cases that are hardest to test.
func (t *Table) Len() int64 {
	var n int64
	var g rcu.Guard
	for i := range t.shards {
		s := &t.shards[i]
		n += int64(len(s.ring.Acquire(&g).entries))
		s.ring.Release(&g)
	}
	return n
}

// Bytes returns the bytes of keys and of values held, counted apart.
//
// The counters are loaded one after another with no lock, so a write between
// two of them lands in one number and not the other, which is the looseness
// [Table.Len] already has and the reason the pair comes from one call.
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
		slot := s.ring.Reserve()
		clear(slot.Value().entries)
		s.keyBytes.Store(0)
		s.valBytes.Store(0)
		s.minExp.Store(0)
		s.publish(slot)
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

	// The cheap path: nothing in this shard expires, or nothing has expired
	// yet, so there is no need to lock it, walk it or republish it.
	if minExp := s.minExp.Load(); minExp == 0 || minExp > now {
		return 0, minExp
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	type doomed struct {
		key string
		rec engine.Record
	}
	var (
		expired          []doomed
		next             int64
		keyGone, valGone int64
	)
	for k, r := range s.current() {
		if r.Exp == 0 {
			continue
		}
		if r.Expired(now) {
			switch {
			case len(expired) < budget:
				expired = append(expired, doomed{key: k, rec: r})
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

	// The reservation is published even if the callback panics. Without the
	// deferred publication the slot stays owned for ever, and a reserved slot
	// is a worse leak than a guarded one: two panics leave the shard with
	// nothing to reserve and every later write spins.
	//
	// The callback is the front end's watch notification, so a panic in it is
	// somebody else's bug arriving here, not a hypothetical.
	slot, p := s.reserve()
	published := false
	defer func() {
		if !published {
			s.publish(slot)
		}
	}()
	for _, d := range expired {
		if onExpire != nil {
			onExpire(d.key, d.rec)
		}
		delete(p.entries, d.key)
	}
	s.publish(slot)
	published = true
	s.keyBytes.Add(-keyGone)
	s.valBytes.Add(-valGone)
	s.minExp.Store(next)
	return len(expired), next
}

// ExpireKeys removes the named entries whose deadline has really passed.
//
// One reservation and one publication for the batch rather than one per key,
// which is why the shard is named rather than worked out per key: a slot is a
// scarce resource here and a pass that took one per reclaimed key would make
// every writer to the shard spin waiting for one.
//
// The shard's earliest pending expiry is deliberately left alone; see
// [engine.Engine.ExpireKeys] for why an early hint is the safe direction.
func (t *Table) ExpireKeys(shard int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	s := &t.shards[shard]

	s.mu.Lock()
	defer s.mu.Unlock()

	type doomed struct {
		key string
		rec engine.Record
	}
	var (
		expired          []doomed
		keyGone, valGone int64
	)
	current := s.current()
	for _, k := range keys {
		r, ok := current[k]
		if !ok || !r.Expired(now) {
			continue
		}
		expired = append(expired, doomed{key: k, rec: r})
		keyGone += int64(len(k))
		valGone += int64(len(r.Val))
	}
	if len(expired) == 0 {
		return 0
	}

	// Published even if the callback panics, for the reason [Table.SweepShard]
	// gives: a slot left owned is a shard every later writer spins on.
	slot, p := s.reserve()
	published := false
	defer func() {
		if !published {
			s.publish(slot)
		}
	}()
	for _, d := range expired {
		if onExpire != nil {
			onExpire(d.key, d.rec)
		}
		delete(p.entries, d.key)
	}
	s.publish(slot)
	published = true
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
		Name:    "copy-on-write sharded map with recycled generations",
		Ordered: false,
		// A snapshot is real, but it is a copy rather than a captured pointer,
		// because a snapshot that pinned ring slots would stop the writers.
		Snapshot: true,
		// Range walks shard by shard, and a write to a shard it has already
		// passed will not be seen. That is not one instant.
		RangeIsConsistent: false,
		// This table publishes one partition at a time, so a reader walking
		// between two publications sees the earlier ones changed and the
		// later ones not. The batch is still indivisible against other
		// writers; it is readers it is not isolated from.
		BatchIsolated: false,
		// Counted from the generations this table is holding right now, not
		// stated as a constant. The reasoning is at gcPointersPerEntry.
		GCPointersPerEntry: t.gcPointersPerEntry(),
	}
}

// pointersPerEntryPerGeneration is what one live entry costs the collector in
// one generation: the key string's data pointer and the value string's data
// pointer, held in the map's buckets. It is RM-B's whole figure, because RM-B
// keeps one generation reachable, and it is the figure this table multiplies by
// the number of generations it keeps.
const pointersPerEntryPerGeneration = 2

// gcPointersPerEntry counts what the collector traces per live entry, from the
// generations the table is holding at this moment.
//
// It is a measurement rather than a constant, and the constant it replaces was
// wrong twice over. It was first RM-B's two, on the reasoning that recycling
// changes how often entries are created rather than what each costs to trace,
// which inverts the design: RM-B's superseded generations become unreachable at
// the next publication and cost a sweep, while a ring holds every generation it
// has ever built for the life of the table and pays mark time for all of them.
// It was then six, from the three generations a ring used to be capped at. That
// cap is gone. A writer that finds every slot held now adds a generation rather
// than wait, which is what stopped the deadlock two goroutines writing from
// inside Range used to reach, and the ring never gives an added generation
// back, so the live count per shard is bounded by how many readers ever held a
// generation at once and by nothing else. Measured on this tree: twenty
// thousand entries in one shard sit in three generations and 6.1 MB when the
// table is quiet, and in fourteen generations and 26.4 MB after twelve
// goroutines have run Range with a writing callback over it, which is the very
// pattern the deadlock fix was made to permit. A constant six would have
// reported the same number for both.
//
// Bounding the ring instead was the alternative, and it is the wrong one. A
// bound that made a starved writer wait is the deadlock again. A bound that
// released grown slots once they fell idle would restore the constant only for
// a quiet table, and would leave it understating the cost during the starvation
// itself, which is exactly when the memory is there to be worried about.
// Reporting nothing was the other alternative, and it throws away a figure that
// is exactly knowable and correct in the ordinary case, in the one column
// criterion 9 turns on.
//
// The average over shards assumes entries are spread evenly across them, which
// is what the hasher is for. It is one atomic load and a division rather than a
// walk of the rings, because a front end asks a table for its traits from
// inside a scan's callback and would otherwise pay for every shard on every
// entry.
//
// [iqkvs.Stats] says of this field that it is computed from the layout rather
// than observed at run time, and it still is. What one entry costs in one
// generation is counted from the types by
// TestPointersPerEntryPerGenerationAreCountedFromTheLayout. What is not a
// property of the layout, and is the whole difference between this engine and
// RM-B, is how many generations there are, because for this engine that is not
// a fixed number.
func (t *Table) gcPointersPerEntry() float64 {
	if len(t.shards) == 0 {
		return 0
	}
	return pointersPerEntryPerGeneration * float64(t.generations.Load()) / float64(len(t.shards))
}

// Stats adds this table's counters to a snapshot.
func (t *Table) Stats(dst *iqkvs.Stats) {
	var (
		publications uint64
		retained     int64
	)
	for i := range t.shards {
		publications += t.shards[i].publications.Load()
		// A superseded generation that is not reusable is one a reader is
		// still walking, which is the retention this engine has to be honest
		// about. It counts only the most recent retirement per shard, so it is
		// A slot is not reusable either because a reader still holds it or
		// because the writer has just re-reserved it for the next generation,
		// and this cannot tell those apart, so a shard with no reader at all
		// reports a retained generation whenever the sample lands between a
		// reservation and its publication. Worse, a genuinely leaked guard
		// stops being counted as soon as two further publications move the
		// retired pointer past it, so the permanent case reports zero.
		//
		// It is reported anyway because a non-zero value still means a
		// generation was held at the moment of sampling, which is worth
		// seeing. It is not a leak detector and the field's documentation now
		// says so rather than claiming the opposite.
		if prev := t.shards[i].retired.Load(); prev != nil && !prev.Reusable() {
			retained++
		}
	}
	dst.Publications = publications
	// Every write replaces a whole shard, exactly as under RM-B. Recycling
	// changes where the storage comes from, not how much of it a write touches,
	// so the structural count is the same and saying otherwise would flatter
	// the design.
	dst.StructuralPublications = publications
	dst.SupersededTablesLive = retained
	dst.GCPointersPerEntry = t.Traits().GCPointersPerEntry
}

// GenerationsAllocated returns how many generation payloads this table has
// allocated since it was created.
//
// Three per shard is the warm figure and the floor: the ring fills each of its
// three slots once and recycles them from then on. It climbs past that only
// when a writer found every slot in a shard's ring still held after it had
// yielded its turn several times over, and added a generation rather than wait
// for a reader that might never let go. So a number that keeps climbing is
// exactly what its name suggests, readers holding generations long enough to
// starve the ring, and the storage that starvation cost is the difference
// between this number and three per shard.
//
// It says nothing about whether an ordinary publication allocates, which is a
// different claim and is measured directly by TestAPublicationAllocatesNothing.
//
// It is also the multiplier behind Traits().GCPointersPerEntry, since every
// generation counted here is one the collector goes on marking a copy of the
// shard's entries for.
func (t *Table) GenerationsAllocated() uint64 {
	var n uint64
	for i := range t.shards {
		n += t.shards[i].allocations.Load()
	}
	return n
}

// Close releases the table. The ring holds its generations and goes when the
// table does, so there is nothing to release.
func (t *Table) Close() {}

// Snapshot returns a point-in-time view.
//
// It copies rather than captures. Holding a ring slot would keep a generation
// from ever being reused, and a caller may hold a snapshot for as long as it
// likes, so capturing would let a caller stop a shard's writers indefinitely.
// The copy is the price of that, and it is the one place this engine is
// dearer than RM-B by design rather than by accident.
//
// Every shard's writer lock is held while the generations are pinned, as
// [engine.Snapshotter] requires, and none while they are copied: a guard keeps
// a generation from being reused, so copying under the locks would stop every
// writer for a copy of the whole table and buy nothing. A guard is held until
// its shard has been copied, so snapshots that overlap on a table being written
// to can make a ring grow, as any reader that holds a generation can.
func (t *Table) Snapshot() engine.Snapshot {
	copies := make([]map[string]engine.Record, len(t.shards))
	pinned := make([]*generation, len(t.shards))
	guards := make([]rcu.Guard, len(t.shards))
	for i := range t.shards {
		t.shards[i].mu.Lock()
		pinned[i] = t.shards[i].ring.Acquire(&guards[i])
	}
	for i := range t.shards {
		t.shards[i].mu.Unlock()
	}
	for i := range t.shards {
		copies[i] = maps.Clone(pinned[i].entries)
		t.shards[i].ring.Release(&guards[i])
	}
	return &snapshot{maps: copies, shards: len(t.shards)}
}

// snapshot is a copied view of every shard.
type snapshot struct {
	maps   []map[string]engine.Record
	shards int
}

// Get returns the record for a key as of the snapshot.
func (s *snapshot) Get(h uint64, key string, now int64) (engine.Record, bool) {
	if s.maps == nil {
		return engine.Record{}, false
	}
	r, ok := s.maps[ihash.Shard(h, s.shards)][key]
	if !ok || r.Expired(now) {
		return engine.Record{}, false
	}
	return r, true
}

// Range visits every live entry as of the snapshot.
func (s *snapshot) Range(now int64, fn func(string, engine.Record) bool) {
	for _, m := range s.maps {
		for k, r := range m {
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
	for _, m := range s.maps {
		n += int64(len(m))
	}
	return n
}

// Release drops the view. It frees copies rather than releasing guards, so a
// snapshot that is never released leaks memory and blocks nobody.
func (s *snapshot) Release() { s.maps = nil }

var (
	_ engine.Engine      = (*Table)(nil)
	_ engine.Snapshotter = (*Table)(nil)
)
