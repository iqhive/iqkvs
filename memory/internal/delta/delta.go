// Package delta implements the base-plus-delta table: RM-G in the
// design's register.
//
// Each shard holds a view: an immutable base map, plus a chain of small
// immutable delta layers holding every write made since the base was built,
// newest first. A write allocates one layer and publishes a new view; it does
// not clone the shard. When the chain grows past MaxChain the next write
// collapses it, folding every layer into a fresh base and publishing that
// instead. So a shard clone happens once per MaxChain writes rather than once
// per write, which is the same bet the frozen-plus-overlay table makes, taken
// further: there is no shared overlay to write into, only a new immutable
// layer per write.
//
// # Why the read path needs no lock
//
// A reader loads the shard's head pointer once and walks the view it got.
// Everything reachable from a published view is immutable: a layer's entries
// are filled in before the view that points at it is stored, and neither the
// base nor any layer is ever modified after publication. A writer that
// collapses the chain underneath a reader therefore changes nothing the reader
// can see; it only makes the pointer the reader is no longer looking at point
// somewhere else. The reader finishes against a slightly older view, and that
// view is entirely consistent because it is exactly what the table was at the
// instant the head was loaded. Holding the head is what makes the read safe,
// and it is why no lock, no reference count and no epoch is needed here.
//
// # What this gives up
//
// The read path is no longer a single lookup. A read walks the chain before it
// reaches the base, so a chain of length k makes a miss cost k+1 lookups: a
// miss must examine every layer, because any of them could hold the key, and
// only then can the base answer. That is the design's worst case rather than
// an implementation detail, and it is the number to watch. A hit on a
// recently-written key is faster than a copy-on-write table's, because the
// newest layer is one comparison away; a hit on an old key and every miss are
// slower, in proportion to the chain. The table also holds superseded values
// alive until the next collapse, so a hot key rewritten MaxChain times keeps
// MaxChain values in memory rather than one. In exchange, writes cost one
// small allocation instead of one shard clone.
//
// Deletion is a tombstone in a layer, because a layer can only add to what is
// beneath it and a delete has to be able to hide a key the base still holds. A
// collapse drops any tombstone whose key is absent from the base, so
// tombstones do not accumulate.
package delta

import (
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// DefaultMaxScan is the number of chain entries a lookup may walk before a
// write collapses the chain, when [Config.MaxScan] is not set.
//
// It is the chain length's bound multiplied by a layer that is generous for a
// single write and small for a batch. A batch larger than this collapses
// immediately, which costs that one write a fold of the shard and leaves every
// read after it on the base.
const DefaultMaxScan = 512

// DefaultMaxChain is the chain length used when [Config.MaxChain] is not set.
//
// Eight divides the cost of a shard clone by eight while bounding a miss at
// nine lookups, eight of which are a pointer chase and a 64-bit comparison
// rather than a map probe. It is a defensible starting point for the bake-off
// to move, not a measured optimum.
const DefaultMaxChain = 8

// Config configures a base-plus-delta table.
type Config struct {
	// Shards is the number of independently written partitions. A collapse
	// rebuilds one shard, so more shards mean cheaper collapses and more
	// directory memory.
	Shards int
	// Hasher supplies the hash. A nil hasher means a randomly seeded one.
	Hasher ihash.Hasher
	// ExpectedEntries sizes the initial base maps, to avoid growing them
	// repeatedly while a store is being filled.
	ExpectedEntries int
	// MaxChain is the greatest number of delta layers a published view may
	// hold. The write that would exceed it collapses the chain into a new base
	// instead of lengthening it.
	//
	// This one number is the whole design. A miss walks every layer, so a
	// chain of length k costs k+1 lookups; a collapse costs one clone of the
	// shard's base and is amortised over MaxChain writes. One makes this a
	// copy-on-write table with extra steps, and a large value makes writes
	// nearly free and misses linear in it.
	//
	// Zero or less means [DefaultMaxChain].
	MaxChain int

	// MaxScan bounds the number of chain entries a lookup may walk, summed
	// over every layer, before a write collapses the chain.
	//
	// MaxChain alone does not bound the read path. A batch becomes one layer
	// however many keys it carries, and a layer is scanned linearly, so an
	// atomic write of twenty thousand keys leaves a chain of length one whose
	// misses each walk twenty thousand entries. Measured, that was a factor of
	// eight hundred against the same table after a collapse, and the front end
	// passes an application's AtomicSetMany straight through, so a store loaded
	// by batch and then read would have stayed in that state for ever.
	//
	// Zero or less means [DefaultMaxScan].
	MaxScan int
}

const cacheLine = 64

// ent is one write held in a delta layer.
//
// The hash is stored alongside the key so that walking a chain compares 64-bit
// integers and touches a key's bytes only when they can match. That is what
// makes the walk cheap enough to be worth doing rather than a second map. The
// layout test pins the size at one cache line, so scanning a layer touches one
// line per write it holds.
type ent struct {
	key  string
	rec  engine.Record
	h    uint64
	tomb bool
}

// layer is one immutable delta: the writes published by a single operation.
//
// Almost every layer holds exactly one write, so the single-entry backing
// array lives inside the layer itself and the common case is one allocation
// rather than two. An atomic batch touching several keys in one shard fills
// the overflow slice instead, because a batch has to become visible all at
// once or it is not atomic.
type layer struct {
	next *layer
	ents []ent
	one  [1]ent
}

// view is what a shard publishes: the base map and the chain above it.
//
// It is immutable once stored. A reader that has loaded it can walk it for as
// long as it likes without any further synchronisation, which is the whole
// safety argument for this table.
type view struct {
	// base holds every entry that is not shadowed by the chain.
	base map[string]engine.Record
	// top is the newest layer, or nil when the chain is empty.
	top *layer
	// n is the chain length, so that a collapse decision costs no walk.
	n int
	// scan is the number of entries a lookup may have to walk before it
	// reaches the base, summed over every layer in the chain.
	//
	// The chain length alone does not bound that. A batch becomes one layer
	// however many keys it holds, and a layer is scanned linearly, so a single
	// atomic write of twenty thousand keys leaves a chain of length one that
	// costs twenty thousand comparisons on every miss. Measured, that was a
	// factor of eight hundred on the miss path, from a chain the length
	// counter called one.
	scan int
	// count is the number of entries the view holds once the chain is applied,
	// maintained at publication so that Len does not have to merge anything.
	count int64
}

// find returns the record for a key, ignoring expiry, and reports whether the
// view holds one.
//
// This is the read path. The chain is walked newest first and the first layer
// carrying the key answers, because a later write shadows an earlier one; a
// tombstone answers "absent" without consulting the base, which is what makes
// a delete visible. Only a key no layer carries reaches the base, which is why
// a miss costs one lookup per layer plus the base.
func (v *view) find(h uint64, key string) (engine.Record, bool) {
	for l := v.top; l != nil; l = l.next {
		for i := range l.ents {
			e := &l.ents[i]
			if e.h == h && e.key == key {
				if e.tomb {
					return engine.Record{}, false
				}
				return e.rec, true
			}
		}
	}
	r, ok := v.base[key]
	return r, ok
}

// collapse folds the chain into a new base map.
//
// The result is always a fresh map, so the caller may modify it before
// publishing it and no reader still walking the old view can be affected.
// Layers are applied oldest first, so a newer write simply overwrites an older
// one and no extra bookkeeping is needed. A tombstone deletes, which is how a
// tombstone whose key is absent from the base disappears: deleting a key a map
// does not hold does nothing, and the tombstone is not carried forward.
func (v *view) collapse() map[string]engine.Record {
	m := maps.Clone(v.base)
	if v.top == nil {
		return m
	}

	chain := make([]*layer, 0, v.n)
	for l := v.top; l != nil; l = l.next {
		chain = append(chain, l)
	}
	for _, l := range slices.Backward(chain) {
		for i := range l.ents {
			e := &l.ents[i]
			if e.tomb {
				delete(m, e.key)
				continue
			}
			m[e.key] = e.rec
		}
	}
	return m
}

// visit walks the view's live entries and reports whether the caller wants
// more.
//
// The chain is walked before the base and the keys it carries are remembered,
// because a key written in a layer shadows the base: walking the base first
// would yield a superseded value and then its replacement, and a caller
// collecting into a map would be right only by accident of ordering.
func (v *view) visit(now int64, fn func(string, engine.Record) bool) bool {
	if v.top == nil {
		for k, r := range v.base {
			if r.Expired(now) {
				continue
			}
			if !fn(k, r) {
				return false
			}
		}
		return true
	}

	shadowed := make(map[string]struct{}, v.n)
	for l := v.top; l != nil; l = l.next {
		for i := range l.ents {
			e := &l.ents[i]
			if _, dup := shadowed[e.key]; dup {
				continue
			}
			shadowed[e.key] = struct{}{}
			if e.tomb || e.rec.Expired(now) {
				continue
			}
			if !fn(e.key, e.rec) {
				return false
			}
		}
	}
	for k, r := range v.base {
		if _, hidden := shadowed[k]; hidden {
			continue
		}
		if r.Expired(now) {
			continue
		}
		if !fn(k, r) {
			return false
		}
	}
	return true
}

// shard is one independently written partition.
//
// The head pointer sits alone on its cache line. Readers load it constantly;
// if it shared a line with the writer's mutex or counters, every write would
// invalidate that line on every core that was reading, and the read path's
// freedom from shared writes would be lost to a neighbouring field.
type shard struct {
	// A whole line of padding before the pointer, so that whatever the
	// allocator placed before this shard cannot share a line with it.
	_ [cacheLine]byte

	// head is the published view. Readers load it and nothing else.
	head atomic.Pointer[view]

	// collapses counts chain collapses alone, which is the compaction this
	// table performs.
	//
	// It shares the readers' line rather than the writer's, and that is
	// deliberate. It moves only in a section that stores the head above it, so
	// the line is already being invalidated when it is written, and the rest of
	// the time no writer touches it at all. The writer's line below holds eight
	// words and had no room for a ninth once the byte total became two numbers.
	collapses atomic.Uint64
	_         [cacheLine - 16]byte

	// The writer's fields, together on their own line, so that one line is
	// invalidated per write rather than several.

	// mu serialises writers. Readers never take it.
	//
	// Writers still queue on it: a read-modify-write has to see the current
	// view before it can build the next one. What the mutex protects is short,
	// though, because the work under it is one small allocation rather than a
	// clone of the shard.
	mu sync.Mutex

	// rev allocates revisions for this shard's keys. It is written only under
	// mu, and read only there, so it needs no atomic.
	rev uint64

	// keyBytes and valBytes are the bytes of keys and of values physically
	// held, counted apart because the front end reports them as two numbers;
	// see [engine.Engine.Bytes]. An overwrite moves only the second of them.
	keyBytes atomic.Int64
	valBytes atomic.Int64

	// minExp is the earliest expiry in this shard, or zero if nothing expires.
	// It lets the sweeper skip a shard without locking or walking it, which is
	// what makes sweeping affordable when most entries are permanent.
	minExp atomic.Int64

	// pending is the number of writes sitting in the chain, which is the
	// memory this design holds that a copy-on-write table would not.
	pending atomic.Int64

	// publications counts every head store, and structural counts the ones
	// that rebuilt the base. Their ratio is the cost of this design made
	// visible: it should be about MaxChain to one.
	publications atomic.Uint64
	structural   atomic.Uint64

	// There is no trailing padding because the eight words above fill exactly
	// one cache line, so the next shard in the array already starts on a fresh
	// one. That matters: two shards sharing a line would make two goroutines
	// working on unrelated keys contend for it as surely as if they shared a
	// lock. TestShardFitsWholeCacheLines keeps the arithmetic honest, and a
	// ninth field there will fail it rather than silently costing a line.
}

// publishLocked stores a new view and updates the shard's counters.
//
// The caller holds mu and has already accounted for the entry count in the
// view it passes. Publication is a single atomic store, so a reader sees the
// whole change or none of it.
func (s *shard) publishLocked(v *view) {
	s.head.Store(v)
	s.publications.Add(1)
}

// Table is a base map with a chain of delta layers.
type Table struct {
	shards []shard
	hasher ihash.Hasher

	// onChange is the front end's publication hook. It is called from inside
	// the section a change is applied in, because the order a subscriber needs
	// only exists in there; see [engine.ChangeHook]. Nil when nothing is
	// subscribed to the table, which is a plain field rather than an atomic
	// because it is installed before the table is shared.
	onChange engine.ChangeHook
	maxChain int
	maxScan  int
}

// New returns a base-plus-delta table.
func New(cfg Config) *Table {
	shards := cfg.Shards
	if shards <= 0 {
		shards = 64
	}
	h := cfg.Hasher
	if h == nil {
		h = ihash.NewMaphash()
	}
	maxChain := cfg.MaxChain
	if maxChain <= 0 {
		maxChain = DefaultMaxChain
	}
	maxScan := cfg.MaxScan
	if maxScan <= 0 {
		maxScan = DefaultMaxScan
	}

	t := &Table{shards: make([]shard, shards), hasher: h, maxChain: maxChain, maxScan: maxScan}
	perShard := 0
	if cfg.ExpectedEntries > 0 {
		perShard = cfg.ExpectedEntries/shards + 1
	}
	for i := range t.shards {
		t.shards[i].head.Store(&view{base: make(map[string]engine.Record, perShard)})
	}
	return t
}

// Hash returns the hash of a key.
func (t *Table) Hash(key string) uint64 { return t.hasher.String(key) }

func (t *Table) shardFor(h uint64) *shard { return &t.shards[ihash.Shard(h, len(t.shards))] }

// Get returns the record for a key.
//
// The head is loaded exactly once. Everything after that walks immutable data,
// so a collapse running concurrently is invisible: this read sees the table as
// it was when the pointer was loaded, which is a real instant.
func (t *Table) Get(h uint64, key string, now int64) (engine.Record, bool) {
	r, ok := t.shardFor(h).head.Load().find(h, key)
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

	v := s.head.Load()
	prev, present := v.find(h, key)

	cur, found := prev, present
	if found && cur.Expired(now) {
		// An expired entry is absent as far as any operation is concerned,
		// even though it is still occupying space until a sweep takes it.
		cur, found = engine.Record{}, false
	}

	next, action, err := fn(cur, found, present)
	if err != nil {
		return engine.Result{}, err
	}

	// Each case publishes its own layer rather than falling through to a shared
	// one, so an action this table does not recognise changes nothing. Sharing
	// the publication would mean writing a zero-valued entry for it, which
	// would delete some other key.
	res := engine.Result{Action: action, Prev: cur, PrevFound: found, PrevPresent: present}
	switch action {
	case engine.ActionSet:
		s.rev++
		next.Ver = s.rev
		res.Next = next
		// The accounting is against what is physically there, not against what
		// the operation logically saw. Overwriting an entry that has expired
		// but not been swept replaces those bytes rather than adding to them,
		// and charging for the key twice would make Bytes drift upward over a
		// long run of expiries.
		countDelta, keyDelta, valDelta := setDeltas(key, next, prev, present)
		widenExpiry(s, next.Exp)
		if keyDelta != 0 {
			s.keyBytes.Add(keyDelta)
		}
		s.valBytes.Add(valDelta)
		t.appendOneLocked(s, v, ent{key: key, rec: next, h: h}, countDelta)

	case engine.ActionDelete:
		if !present {
			// There is nothing to hide, so no tombstone is needed and no view
			// is published.
			//
			// The test is on physical presence rather than on what the caller
			// saw. An expired entry that no sweep has reached is absent to the
			// caller and still occupying space, and leaving it for the sweeper
			// kept it counted in Len until the sweeper arrived. Removing it
			// here is what every other engine does and what Len has to agree
			// with.
			//
			// Still published, because a delete of a key that was not there is
			// what every table here reports and what the front end has always
			// turned into an event. Skipping it only on this table would make
			// the stream depend on which engine the store was configured with.
			t.publishChangeLocked(key, res)
			return res, nil
		}
		s.keyBytes.Add(-int64(len(key)))
		s.valBytes.Add(-int64(len(prev.Val)))
		t.appendOneLocked(s, v, ent{key: key, h: h, tomb: true}, -1)

	case engine.ActionNone:
	}
	// Published before the shard is released, so that this change and every
	// other change to this key reach a subscriber in the order the shard
	// applied them; see [engine.ChangeHook].
	t.publishChangeLocked(key, res)
	return res, nil
}

// setDeltas returns the entry-count and byte deltas a set produces.
//
// The bytes come back as two numbers because they are reported as two; see
// [engine.Engine.Bytes]. An overwrite moves only the value's, which is why the
// key's is returned separately rather than folded into a total.
func setDeltas(key string, next, prev engine.Record, present bool) (count, keyBytes, valBytes int64) {
	valBytes = int64(len(next.Val))
	switch {
	case present:
		valBytes -= int64(len(prev.Val))
	default:
		keyBytes = int64(len(key))
		count = 1
	}
	return count, keyBytes, valBytes
}

// widenExpiry lowers the shard's earliest-expiry hint if this entry expires
// sooner.
//
// It is only a hint: it may be earlier than the true minimum after a deletion,
// which costs a wasted sweep, never a missed one.
func widenExpiry(s *shard, exp int64) {
	if exp == 0 {
		return
	}
	if cur := s.minExp.Load(); cur == 0 || exp < cur {
		s.minExp.Store(exp)
	}
}

// appendOneLocked publishes one new layer holding a single write.
func (t *Table) appendOneLocked(s *shard, v *view, e ent, countDelta int64) {
	// The entry is copied into the layer's own array rather than into a slice
	// the caller built, because a slice built by the caller escapes and turns
	// the design's one allocation per write into two.
	l := &layer{next: v.top}
	l.one[0] = e
	l.ents = l.one[:]
	t.publishLayerLocked(s, v, l, countDelta)
}

// appendManyLocked is the batch form: several writes to one shard become one
// layer, because a batch has to become visible all at once or it is not atomic.
func (t *Table) appendManyLocked(s *shard, v *view, ents []ent, countDelta int64) {
	l := &layer{next: v.top, ents: ents}
	t.publishLayerLocked(s, v, l, countDelta)
}

// publishLayerLocked stores the new layer, or collapses the chain instead when
// this layer would take it past MaxChain.
//
// The collapse happens on the writer's own thread and under its own lock, so it
// is the writer that pays for it and no reader ever waits. A reader holding the
// previous head goes on walking the chain the collapse just folded away, which
// is still a correct, if slightly older, view of the table.
func (t *Table) publishLayerLocked(s *shard, v *view, l *layer, countDelta int64) {
	count := v.count + countDelta
	scan := v.scan + len(l.ents)

	// Two bounds, because either one alone is escapable. The length bound
	// catches a run of single writes; the entry bound catches a batch, which
	// is one layer however many keys it carries.
	if v.n+1 > t.maxChain || scan > t.maxScan {
		folded := &view{base: v.base, top: l, n: v.n + 1, count: count, scan: scan}
		base := folded.collapse()
		s.pending.Store(0)
		s.collapses.Add(1)
		s.structural.Add(1)
		s.publishLocked(&view{base: base, count: count})
		return
	}

	s.pending.Add(int64(len(l.ents)))
	s.publishLocked(&view{base: v.base, top: l, n: v.n + 1, count: count, scan: scan})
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
		for _, idx := range slices.Backward(order) {
			t.shards[idx].mu.Unlock()
		}
	}()

	views := make(map[int]*view, len(order))
	for _, idx := range order {
		views[idx] = t.shards[idx].head.Load()
	}

	// Two passes: decide everything first, so that a rejected batch has
	// changed nothing. Applying as we go and unwinding afterwards would be
	// visible to readers in between, which is not atomicity, and here it would
	// also mean publishing layers that have to be taken back.
	plan, err := t.planBatch(hs, keys, now, fn, views, results)
	if err != nil {
		return results, err
	}

	t.applyBatchLocked(plan, views, results)
	return results, nil
}

// planned is one key's decided outcome inside an atomic batch.
type planned struct {
	key     string
	next    engine.Record
	prev    engine.Record
	cur     engine.Record
	h       uint64
	sidx    int
	action  engine.Action
	present bool
	found   bool
}

// planBatch decides every key's outcome without changing anything.
func (t *Table) planBatch(hs []uint64, keys []string, now int64, fn engine.BatchFunc, views map[int]*view, results []engine.Result) ([]planned, error) {
	plan := make([]planned, len(keys))
	for i, k := range keys {
		idx := ihash.Shard(hs[i], len(t.shards))
		prev, present := views[idx].find(hs[i], k)

		// A later key in the batch must see what an earlier one did, or a
		// batch touching the same key twice behaves differently from two
		// writes. Both the logical and the physical state have to carry
		// forward: the logical one decides what fn sees, the physical one
		// decides the entry count and the byte accounting.
		//
		// A delete clears the slot whatever the caller could see. Clearing it
		// only when the earlier step had found something is the visible view
		// guarding the physical one, and it left an earlier delete of an entry
		// whose deadline had passed reporting the slot still occupied, so a
		// second occurrence of that key was counted a second freed slot and
		// this shard's own count fell by two for the one entry it lost.
		for j := range i {
			if plan[j].key != k {
				continue
			}
			switch plan[j].action {
			case engine.ActionSet:
				prev, present = plan[j].next, true
			case engine.ActionDelete:
				prev, present = engine.Record{}, false
			case engine.ActionNone:
			}
		}

		cur, found := prev, present
		if found && cur.Expired(now) {
			cur, found = engine.Record{}, false
		}

		next, action, err := fn(i, cur, found, present)
		if err != nil {
			return nil, err
		}
		plan[i] = planned{
			key: k, next: next, prev: prev, cur: cur,
			h: hs[i], sidx: idx, action: action, present: present, found: found,
		}
		results[i] = engine.Result{Action: action, Prev: cur, PrevFound: found, PrevPresent: present}
	}
	return plan, nil
}

// applyBatchLocked turns a decided plan into one published layer per shard.
//
// One layer per shard rather than one per key is what makes the batch atomic:
// a reader sees every one of a shard's changes or none of them, because they
// arrive in a single pointer store.
func (t *Table) applyBatchLocked(plan []planned, views map[int]*view, results []engine.Result) {
	ents := make(map[int][]ent, len(views))
	counts := make(map[int]int64, len(views))
	keyBytes := make(map[int]int64, len(views))
	valBytes := make(map[int]int64, len(views))

	for i := range plan {
		p := &plan[i]
		s := &t.shards[p.sidx]

		// Each case adds its own entry, so an action this table does not
		// recognise contributes nothing rather than a zero-valued entry that
		// would delete some other key.
		switch p.action {
		case engine.ActionSet:
			s.rev++
			p.next.Ver = s.rev
			results[i].Next = p.next
			count, keyDelta, valDelta := setDeltas(p.key, p.next, p.prev, p.present)
			counts[p.sidx] += count
			keyBytes[p.sidx] += keyDelta
			valBytes[p.sidx] += valDelta
			widenExpiry(s, p.next.Exp)
			ents[p.sidx] = upsert(ents[p.sidx], ent{key: p.key, rec: p.next, h: p.h})
		case engine.ActionDelete:
			if !p.present {
				continue
			}
			counts[p.sidx]--
			keyBytes[p.sidx] -= int64(len(p.key))
			valBytes[p.sidx] -= int64(len(p.prev.Val))
			ents[p.sidx] = upsert(ents[p.sidx], ent{key: p.key, h: p.h, tomb: true})
		case engine.ActionNone:
		}
	}

	for idx, list := range ents {
		s := &t.shards[idx]
		s.keyBytes.Add(keyBytes[idx])
		s.valBytes.Add(valBytes[idx])
		t.appendManyLocked(s, views[idx], list, counts[idx])
	}

	// After the layers are published and before any lock is released. A key
	// changed by a batch is a key changed, so a subscriber has to see it in the
	// same order as a single write of that key; see [engine.ChangeHook].
	for i := range plan {
		t.publishChangeLocked(plan[i].key, results[i])
	}
}

// upsert adds an entry to a layer under construction, replacing any earlier
// entry for the same key.
//
// A batch's plan has already resolved what a repeated key ends up as, so the
// layer keeps one entry per key rather than a history of them.
//
// Replacing in place is load bearing, not a saving, and the comment that used
// to be here said the opposite. A lookup scans a layer forward from index zero
// and takes the first match, while entries are appended oldest first, so two
// entries for one key make the walk return the superseded write. A maintainer
// who reads this as an optimisation and turns it into a plain append produces
// a table that answers with the older of two writes until the next collapse
// hides it; the shared engine suite's BatchSeesItsOwnEarlierWrites catches
// exactly that.
func upsert(list []ent, e ent) []ent {
	for j := range list {
		if list[j].h == e.h && list[j].key == e.key {
			list[j] = e
			return list
		}
	}
	return append(list, e)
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
// Each shard is walked from one loaded head, so a shard is observed at one
// instant and a key present in it throughout the walk cannot be missed. The
// shards are loaded one after another, though, so this is not one instant
// across the table, which is why the traits do not claim a consistent range.
func (t *Table) Range(now int64, fn func(string, engine.Record) bool) {
	for i := range t.shards {
		if !t.shards[i].head.Load().visit(now, fn) {
			return
		}
	}
}

// Len returns the number of entries.
//
// The count is maintained at publication rather than computed here, because
// merging a chain to answer a size query would make Len cost the whole table.
func (t *Table) Len() int64 {
	var n int64
	for i := range t.shards {
		n += t.shards[i].head.Load().count
	}
	return n
}

// Bytes returns the bytes of keys and of values held, counted apart.
//
// The counters are loaded one after another with no lock, so the pair
// describes no single instant of the whole table, which is the looseness
// [Table.Len] already has.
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
		s.keyBytes.Store(0)
		s.valBytes.Store(0)
		s.minExp.Store(0)
		s.pending.Store(0)
		s.structural.Add(1)
		s.publishLocked(&view{base: make(map[string]engine.Record)})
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
// A sweep folds the chain away as a side effect, because the entries it has to
// consider are the merged ones and the merged map is what it publishes. That
// is deliberate: sweeping already costs a walk of the shard, so paying for the
// collapse at the same time is free, and it leaves the shard with its cheapest
// possible read path.
func (t *Table) SweepShard(idx int, now int64, budget int, onExpire func(string, engine.Record)) (int, int64) {
	s := &t.shards[idx]

	// The cheap path: nothing in this shard expires, or nothing has expired
	// yet, so there is no need to lock it or walk it.
	if minExp := s.minExp.Load(); minExp == 0 || minExp > now {
		return 0, minExp
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	v := s.head.Load()
	base := v.collapse()

	var (
		reclaimed        int
		next             int64
		keyGone, valGone int64
	)
	for k, r := range base {
		if r.Exp == 0 {
			continue
		}
		if r.Expired(now) {
			if reclaimed < budget {
				if onExpire != nil {
					onExpire(k, r)
				}
				delete(base, k)
				keyGone += int64(len(k))
				valGone += int64(len(r.Val))
				reclaimed++
				continue
			}
			// Beyond the budget: remember it so the next sweep comes back.
			if next == 0 || r.Exp < next {
				next = r.Exp
			}
			continue
		}
		if next == 0 || r.Exp < next {
			next = r.Exp
		}
	}
	s.minExp.Store(next)

	if reclaimed == 0 {
		// Nothing expired after all, so the merged map is discarded rather
		// than published: republishing an identical view would only make every
		// reader reload a pointer for no change.
		return 0, next
	}

	s.keyBytes.Add(-keyGone)
	s.valBytes.Add(-valGone)
	s.pending.Store(0)
	if v.top != nil {
		s.collapses.Add(1)
	}
	s.structural.Add(1)
	s.publishLocked(&view{base: base, count: int64(len(base))})
	return reclaimed, next
}

// ExpireKeys removes the named entries whose deadline has really passed.
//
// One layer of tombstones for the batch rather than one per key, which is why
// the shard is named rather than worked out per key: a layer is a publication
// and a link in the chain every later read walks, so a pass that published per
// reclaimed key would lengthen that chain by the number of keys it reclaimed.
//
// What it frees is what a delete frees on this table, which is the accounting
// and not yet the memory: the record stays underneath the tombstone until the
// chain collapses, exactly as [Table.Update] describes for an ordinary
// deletion. [Table.SweepShard] collapses and so frees at once, and that
// difference is a property of this table rather than of the strategy driving
// it.
//
// The shard's earliest pending expiry is deliberately left alone; see
// [engine.Engine.ExpireKeys] for why an early hint is the safe direction.
func (t *Table) ExpireKeys(shard int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	s := &t.shards[shard]

	s.mu.Lock()
	defer s.mu.Unlock()

	v := s.head.Load()
	type victim struct {
		key string
		h   uint64
		rec engine.Record
	}
	var victims []victim
	for _, k := range keys {
		h := t.hasher.String(k)
		r, ok := v.find(h, k)
		if !ok || !r.Expired(now) {
			continue
		}
		victims = append(victims, victim{key: k, h: h, rec: r})
	}
	if len(victims) == 0 {
		return 0
	}

	ents := make([]ent, 0, len(victims))
	var keyGone, valGone int64
	for _, vic := range victims {
		if onExpire != nil {
			onExpire(vic.key, vic.rec)
		}
		keyGone += int64(len(vic.key))
		valGone += int64(len(vic.rec.Val))
		ents = append(ents, ent{key: vic.key, h: vic.h, tomb: true})
	}
	s.keyBytes.Add(-keyGone)
	s.valBytes.Add(-valGone)
	t.appendManyLocked(s, v, ents, -int64(len(ents)))
	return len(victims)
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
		Name:    "base map with a chain of delta layers",
		Ordered: false,
		// A published view is immutable in every part, so a snapshot is one
		// pointer per shard, collected with the writers held off.
		Snapshot: true,
		// Range loads each shard's head as it reaches it, and a write to a
		// shard it has already passed will not be seen. That is not one
		// instant.
		RangeIsConsistent: false,
		// This table publishes one partition at a time, so a reader walking
		// between two publications sees the earlier ones changed and the
		// later ones not. The batch is still indivisible against other
		// writers; it is readers it is not isolated from.
		BatchIsolated: false,
		// The base map dominates: a string key and a record holding a string,
		// which is the same two pointers per entry the copy-on-write table
		// traces. The chain adds two more for each write still pending, but
		// there are at most MaxChain layers per shard, so that is bounded by
		// the shard count and does not scale with the number of entries.
		GCPointersPerEntry: 2,
	}
}

// Stats adds this table's counters to a snapshot.
func (t *Table) Stats(dst *iqkvs.Stats) {
	var (
		publications uint64
		structural   uint64
		collapses    uint64
		pending      int64
	)
	for i := range t.shards {
		s := &t.shards[i]
		publications += s.publications.Load()
		structural += s.structural.Load()
		collapses += s.collapses.Load()
		pending += s.pending.Load()
	}

	dst.Publications = publications
	// The ratio of these two is the number that says whether MaxChain is set
	// sensibly: a store whose structural publications approach its total is
	// collapsing on nearly every write and is paying a copy-on-write table's
	// price for a longer read path.
	dst.StructuralPublications = structural
	dst.PayloadPublications = publications - structural
	dst.Compactions = collapses
	if pending > 0 {
		dst.OverlayEntries = uint64(pending)
	}
	// OverlayHits is deliberately not reported. Counting how many reads a
	// layer answered would mean writing to shared memory on the read path,
	// which is the one thing this engine exists to avoid.
	dst.GCPointersPerEntry = t.Traits().GCPointersPerEntry
}

// Close releases the table.
func (t *Table) Close() {}

// Snapshot returns a point-in-time view.
//
// It is one head load per shard. What a reader does implicitly for the length
// of a single lookup, a snapshot does explicitly and keeps: the views it holds
// are immutable, so later writes and collapses cannot reach it.
//
// Every shard's writer lock is held until the last pointer is in hand, as
// [engine.Snapshotter] requires. A writer can therefore wait on shards it is
// not writing to; readers take no lock and wait for nothing.
func (t *Table) Snapshot() engine.Snapshot {
	views := make([]*view, len(t.shards))
	for i := range t.shards {
		t.shards[i].mu.Lock()
		views[i] = t.shards[i].head.Load()
	}
	for i := range t.shards {
		t.shards[i].mu.Unlock()
	}
	return &snapshot{views: views, shards: len(t.shards)}
}

type snapshot struct {
	views  []*view
	shards int
}

// Get returns the record for a key as of the snapshot.
func (s *snapshot) Get(h uint64, key string, now int64) (engine.Record, bool) {
	if s.views == nil {
		return engine.Record{}, false
	}
	r, ok := s.views[ihash.Shard(h, s.shards)].find(h, key)
	if !ok || r.Expired(now) {
		return engine.Record{}, false
	}
	return r, true
}

// Range visits every live entry as of the snapshot.
func (s *snapshot) Range(now int64, fn func(string, engine.Record) bool) {
	for _, v := range s.views {
		if !v.visit(now, fn) {
			return
		}
	}
}

// Len returns the number of entries in the snapshot.
func (s *snapshot) Len() int64 {
	var n int64
	for _, v := range s.views {
		n += v.count
	}
	return n
}

// Release drops the view.
//
// A snapshot pins the base map and every layer above it, so holding one across
// many collapses keeps every superseded base alive. That is this design's side
// of the retention hazard, and it is worse here than for a plain
// copy-on-write table, because the layers are pinned as well as the base.
func (s *snapshot) Release() { s.views = nil }

var (
	_ engine.Engine      = (*Table)(nil)
	_ engine.Snapshotter = (*Table)(nil)
)
