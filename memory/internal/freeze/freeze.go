// Package freeze implements the frozen table with a mutable overlay: RM-F in
// the design's register.
//
// Each shard holds two published generations behind atomic pointers. The frozen
// table is the large one and is never rebuilt by an ordinary write. The overlay
// is the small one, bounded by [Config.OverlayLimit], and it absorbs every
// write until it reaches that bound, at which point the shard folds the overlay
// into a new frozen table and starts again with an empty overlay.
//
// The bet is that a read-mostly store's writes arrive in bursts, and that
// amortising one rebuild across a whole burst is cheaper than paying a rebuild
// per write. The copy-on-write table clones the whole shard on every write, so
// a shard of a hundred thousand entries costs a hundred thousand copies per
// write however small the write was. This table clones the overlay instead, and
// pays for the shard once per [Config.OverlayLimit] writes.
//
// # Why writers hold a lock and readers do not
//
// Writers serialise on the shard's mutex, so the overlay is mutable in the
// sense that one writer at a time owns it. Readers take nothing at all, so what
// they load must never be modified underneath them: a writer therefore copies
// the overlay, changes the copy and publishes it, exactly as it would a frozen
// table, only at a hundredth of the size. A read-mostly engine that put a lock
// on the read path would have given away the property the whole family exists
// for, which is that readers never write to shared memory and so never
// interfere with each other.
//
// # Why a read checks the overlay first
//
// A key in the overlay is newer than the same key in the frozen table, because
// the overlay is where every write since the last merge landed. Checking the
// larger structure first and returning what it holds would return a superseded
// value for every key written since the last merge, which is the one thing a
// store may not do. Checking the overlay first is also what makes the merge
// safe against a reader that straddles it, which is argued below.
//
// # Tombstones
//
// The frozen table cannot be modified, so a deletion cannot remove anything
// from it. A deletion of a key held in the frozen table therefore writes a
// tombstone into the overlay, which is an entry that says the key is gone.
//
// A tombstone costs an overlay slot, so it counts towards the merge threshold
// exactly as an insertion does, and it costs the memory of the frozen entry it
// hides, because the frozen table still holds that key and its value. Deleting
// from this table frees nothing at the moment of deletion; it only hides.
// Both costs are reclaimed at the next merge, which builds the new frozen table
// without the tombstoned keys, so a burst of deletions pays for itself by
// bringing the merge forward. A deletion of a key that is not in the frozen
// table needs no tombstone: the overlay entry is simply removed, because there
// is nothing underneath it to hide.
//
// # Why the merge does not block readers
//
// The merge builds the new frozen table from the old one and the overlay while
// holding only the writer's mutex, publishes the frozen pointer, and only then
// clears the overlay. A reader that runs between those two stores loads the old
// overlay and the new frozen table, and it must see every key exactly once and
// never a stale value.
//
// It does. The new frozen table is the old one with the overlay applied, so
// every live key in the old overlay is present in it with the same value: a
// reader that finds the key in the overlay and stops has found the same record
// the frozen table would have given it. Every key the overlay tombstoned is
// absent from the new frozen table and is skipped by the overlay check, so a
// deleted key does not reappear. A reader that instead finds the overlay
// already cleared must see the new frozen table, because Go's atomic operations
// are sequentially consistent: the clear was stored after the frozen table was,
// and a reader that observes the clear and then loads the frozen pointer cannot
// observe a frozen pointer from before it. That last step is why the order of
// the two loads on the read path is not a preference. Loading the frozen table
// first and the overlay second would allow a reader to load the old frozen
// table, be overtaken by the merge, and then load the cleared overlay, losing
// every key written since the previous merge.
//
// # What a read returns
//
// A record holds an immutable string, so what a reader gets back is a value it
// may keep for as long as it likes. Keeping it pins the value and nothing else:
// no generation, no shard and no arena, so a caller that holds a result for an
// hour holds the bytes of one value rather than the table it came from. A
// snapshot is the one exception, and it is explicit about it.
//
// # What this design gives up
//
//   - The read path is slower than the copy-on-write table's whenever the
//     overlay is not empty: it costs a second string hash and a second map
//     probe, because the native map recomputes its own hash and cannot be given
//     the one the front end already has. Immediately after a merge the overlay
//     is empty, the probe is skipped on a length check, and the read path is the
//     copy-on-write table's plus one atomic load.
//   - A write is not O(1). The overlay must be published immutably, so a write
//     copies it, which is O(OverlayLimit) rather than O(shard). The saving is
//     large but it is a smaller constant, not a different complexity class.
//   - Write latency is deliberately uneven. One write in every OverlayLimit
//     pays for the whole shard's rebuild, so this table's write p99 is a
//     rebuild and its write p50 is an overlay copy. Amortisation moves cost; it
//     does not remove it, and a caller that cares about the tail rather than the
//     mean should read the ratio of those two numbers before choosing this
//     engine.
//   - A merge holds the old frozen table and the new one at once, so the peak
//     memory during a merge is about twice a shard.
//   - Deletion frees nothing until the next merge, as described above.
//   - Range observes one shard at a time, so it is not a single instant across
//     the table, and the traits say so. Snapshot is one, and holds every writer
//     off while it collects the shards.
//   - Reads answered from the overlay are not counted. Counting them would put
//     a write to shared memory on the read path, which is the cost this engine
//     family refuses to pay, so [iqkvs.Stats.OverlayHits] is left at zero and
//     the overlay's occupancy is reported instead.
package freeze

import (
	"maps"
	"math"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// DefaultOverlayLimit is the number of overlay entries at which a shard merges,
// when the configuration says neither the limit nor how large the store expects
// to be.
//
// The total work per write is the overlay copy plus this table's share of the
// rebuild, which is L + E/L for an overlay limit of L and E entries in one
// shard, and that is smallest at the square root of E. A shard holding 1 024
// entries therefore wants 32, and 1 024 entries in a shard is a store of 65 536
// entries at the default of 64 shards. That is the store this figure is taken
// from, and it is only a guess: a store that fills [Config.ExpectedEntries] in
// gets the square root of its own shard rather than this number.
//
// The figure matters more than it looks. A shard merges when it has
// accumulated this many distinct keys, so a store holding fewer than
// Shards*L entries in total never merges at all, and a table that never merges
// is the copy-on-write table with an extra atomic load and no rebuild cost to
// report. Choosing a limit for a shard far larger than the one the store
// actually has is therefore not a conservative choice; it is the choice that
// switches the design off.
const DefaultOverlayLimit = 32

// minOverlayLimit is the smallest limit the derivation will produce.
//
// The derivation is a square root, so a store that expects very few entries per
// shard asks for a limit of one or two, at which a shard rebuilds on nearly
// every write and the overlay copy amortises nothing. The floor keeps a small
// store on the amortising side of that line. A caller who genuinely wants a
// rebuild per write sets [Config.OverlayLimit] to one, which is the endpoint of
// the sweep and is meant to be reachable deliberately rather than by accident.
const minOverlayLimit = 4

// overlayLimitFor derives the merge threshold from the size the store expects
// to reach and the number of shards it is spread over.
//
// The limit wants to be the square root of the entries in one shard, and the
// constructor is the only place that knows both halves of that: the store's
// expected size and the shard count it is being divided by. Deriving it here
// rather than taking a constant is what stops a store from being given a
// threshold its shards can never reach, which is a table that silently never
// merges. A store of 65 536 entries over 64 shards gets 32; one of a million
// gets 125; one of ten thousand gets 13.
func overlayLimitFor(expectedEntries, shards int) int {
	if expectedEntries <= 0 {
		return DefaultOverlayLimit
	}
	perShard := expectedEntries/shards + 1
	return max(int(math.Round(math.Sqrt(float64(perShard)))), minOverlayLimit)
}

// Config configures a frozen table.
type Config struct {
	// Shards is the number of independently written partitions. A merge
	// rebuilds one shard, so more shards mean cheaper merges and more directory
	// memory.
	Shards int
	// Hasher supplies the hash. A nil hasher means a randomly seeded one.
	Hasher ihash.Hasher
	// ExpectedEntries sizes the initial frozen maps, to avoid growing them
	// repeatedly while a store is being filled.
	ExpectedEntries int
	// OverlayLimit is the number of overlay entries at which a shard merges.
	// Zero means the square root of the entries one shard is expected to hold,
	// which is ExpectedEntries divided by Shards, and [DefaultOverlayLimit]
	// when ExpectedEntries does not say. Over the default 64 shards, a store of
	// ten thousand entries is given 13, one of 65 536 is given 32 and one of a
	// million is given 125.
	//
	// The derivation is rounded and floored, so a small store gets more than
	// its square root: nothing derived is ever below four, because a shard
	// whose square root is one or two rebuilds on nearly every write and the
	// overlay copy amortises nothing. A store of 256 entries over 64 shards
	// computes two and is given four. Since neither the rounding nor the floor
	// is visible from the configuration, [Table.OverlayLimit] reports what the
	// table settled on.
	//
	// This is the knob the bake-off sweeps, because it is the whole design
	// expressed as a number. A small overlay merges often, so reads stay fast
	// and the rebuild cost is paid frequently; a large one merges rarely, so
	// writes are cheap on average but every read pays for probing a bigger
	// overlay and every merge is a longer stall for the writer that triggers
	// it. At one it degenerates to rebuilding the shard on every write, which
	// is the copy-on-write table with extra steps, and that endpoint is worth
	// measuring precisely because it bounds the sweep.
	OverlayLimit int
}

const cacheLine = 64

// slot is one overlay entry.
//
// The tombstone is a field rather than a sentinel record, because a sentinel
// would have to be a value no real record can take and every reader would have
// to know which one. It costs eight bytes after padding, and only for the
// entries in the overlay, which is bounded by the overlay limit per shard.
type slot struct {
	// rec is the record, when the slot is not a tombstone.
	rec engine.Record
	// dead marks a tombstone: the key has been deleted and any entry for it in
	// the frozen table must be ignored.
	dead bool
}

// overlayMap is one published overlay generation. It is immutable once
// published, whatever its name suggests about the writer's view of it.
type overlayMap map[string]slot

// frozenMap is one published frozen generation.
type frozenMap map[string]engine.Record

// shard is one independently written partition.
//
// The two published pointers share a cache line on purpose. Readers load both
// on every miss in the overlay, so putting them together costs one line rather
// than two, and neither is ever written by a reader. The writer's fields are a
// line away, so that the mutex a writer takes does not invalidate the line the
// readers are loading.
type shard struct {
	// A whole line of padding before the pointers, so that whatever the
	// allocator placed before this shard cannot share a line with them.
	_ [cacheLine]byte

	// overlay is the small published generation that absorbs writes. It is
	// loaded first on the read path.
	overlay atomic.Pointer[overlayMap]
	// frozen is the large published generation. It is loaded second.
	frozen atomic.Pointer[frozenMap]

	// The merge's own counters share the readers' line, and that is deliberate
	// rather than a place they happened to fit. They are written in one place,
	// [Table.mergeLocked], which stores both of the pointers above them in the
	// same section, so the line is invalidated by the merge whatever else is on
	// it; a merge that also touched a line of its own would cost a second
	// invalidation for nothing. The rest of the time no writer touches them at
	// all, which is what the fields below cannot say.
	merges          atomic.Uint64
	rebuildNanos    atomic.Uint64
	rebuildNanosMax atomic.Uint64
	_               [cacheLine - 40]byte

	// The writer's fields, together on their own line. mu serialises writers;
	// readers never take it. rev is plain because it is only ever touched with
	// mu held, and the rest are atomic because the sweeper and the statistics
	// read them without it.

	mu  sync.Mutex
	rev uint64
	// keyBytes and valBytes are the bytes of keys and of values this shard
	// holds, counted apart because the front end reports them as two numbers;
	// see [engine.Engine.Bytes]. An overwrite moves only the second of them.
	keyBytes atomic.Int64
	valBytes atomic.Int64
	minExp   atomic.Int64

	publications atomic.Uint64
	_            [cacheLine - 48]byte
}

// Table is a frozen map with a small mutable overlay.
type Table struct {
	shards []shard
	hasher ihash.Hasher

	// onChange is the front end's publication hook. It is called from inside
	// the section a change is applied in, because the order a subscriber needs
	// only exists in there; see [engine.ChangeHook]. Nil when nothing is
	// subscribed to the table, which is a plain field rather than an atomic
	// because it is installed before the table is shared.
	onChange engine.ChangeHook
	limit    int
}

// New returns a frozen table with an overlay.
func New(cfg Config) *Table {
	shards := cfg.Shards
	if shards <= 0 {
		shards = 64
	}
	h := cfg.Hasher
	if h == nil {
		h = ihash.NewMaphash()
	}
	// An explicit limit is an override and is taken as given, including the
	// degenerate ones: the bake-off sweeps this dial and the endpoints of the
	// sweep are the point of it.
	limit := cfg.OverlayLimit
	if limit <= 0 {
		limit = overlayLimitFor(cfg.ExpectedEntries, shards)
	}

	t := &Table{shards: make([]shard, shards), hasher: h, limit: limit}
	perShard := 0
	if cfg.ExpectedEntries > 0 {
		perShard = cfg.ExpectedEntries/shards + 1
	}
	for i := range t.shards {
		// The overlay starts empty rather than sized to the limit: a write
		// copies it into a map sized for the copy, so pre-sizing this one would
		// hold memory for every shard of a store that is never written to.
		f := make(frozenMap, perShard)
		o := make(overlayMap)
		t.shards[i].frozen.Store(&f)
		t.shards[i].overlay.Store(&o)
	}
	return t
}

// Hash returns the hash of a key.
func (t *Table) Hash(key string) uint64 { return t.hasher.String(key) }

func (t *Table) shardFor(h uint64) *shard { return &t.shards[ihash.Shard(h, len(t.shards))] }

// Get returns the record for a key.
//
// This is the whole read path, and it is honestly two lookups rather than one:
// an atomic load and a map lookup in the overlay, and, when the key is not
// there, a second atomic load and a second map lookup in the frozen table. The
// native map recomputes its own hash both times, so the second probe is a
// second hash of the key as well. The length test is what makes a shard that
// has just merged pay nothing at all for having an overlay, and it is the
// reason the merge threshold is worth tuning rather than maximising. The
// overlay is loaded before the frozen table for the two reasons the package
// documentation gives.
func (t *Table) Get(h uint64, key string, now int64) (engine.Record, bool) {
	s := t.shardFor(h)

	if overlay := *s.overlay.Load(); len(overlay) != 0 {
		if e, ok := overlay[key]; ok {
			if e.dead || e.rec.Expired(now) {
				return engine.Record{}, false
			}
			return e.rec, true
		}
	}

	r, ok := (*s.frozen.Load())[key]
	if !ok || r.Expired(now) {
		return engine.Record{}, false
	}
	return r, true
}

// lookup returns what a key maps to across a pair of generations, and whether
// the key is structurally present.
//
// Structurally present is not the same as visible: an entry whose expiry has
// passed is invisible to every operation and still occupies the space that
// [Table.Bytes] and [Table.Len] report, and byte accounting that used
// visibility would leak the size of every expired entry that was overwritten
// before the sweeper reached it.
func lookup(overlay overlayMap, frozen frozenMap, key string) (engine.Record, bool) {
	if e, ok := overlay[key]; ok {
		if e.dead {
			return engine.Record{}, false
		}
		return e.rec, true
	}
	r, ok := frozen[key]
	if !ok {
		return engine.Record{}, false
	}
	return r, true
}

// Update applies fn to a key.
func (t *Table) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	s := t.shardFor(h)
	s.mu.Lock()
	defer s.mu.Unlock()
	return t.applyLocked(s, key, now, fn)
}

// applyLocked performs an update with the shard's writer lock already held.
func (t *Table) applyLocked(s *shard, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	frozen := *s.frozen.Load()
	overlay := *s.overlay.Load()

	held, present := lookup(overlay, frozen, key)
	cur, found := held, present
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
	if action == engine.ActionNone || (action == engine.ActionDelete && !present) {
		// Nothing changes, so nothing is published. Deleting a key that is not
		// there must not leave a tombstone: it would consume an overlay slot
		// and bring forward a rebuild in exchange for hiding nothing.
		//
		// The test is on physical presence rather than on what the caller saw.
		// An entry whose expiry has passed and which no sweep has reached is
		// absent to the caller and still occupying space, and a delete that
		// declined to remove it left it counted in Len until a sweep arrived.
		//
		// A subscriber is still told about the delete of a key that was not
		// there, because that is what every table here reports and what the
		// front end has always turned into an event. Skipping it only on this
		// table would make the stream depend on which engine was configured.
		t.publishChangeLocked(key, res)
		return res, nil
	}

	// Copy, change, publish. A reader either sees the old overlay or the new
	// one, never an overlay being modified. The copy is sized for the insertion
	// so that the common case does not grow the map it has just built.
	updated := make(overlayMap, len(overlay)+1)
	maps.Copy(updated, overlay)

	switch action {
	case engine.ActionSet:
		s.rev++
		next.Ver = s.rev
		updated[key] = slot{rec: next}
		res.Next = next

		switch {
		case present:
			s.valBytes.Add(int64(len(next.Val)) - int64(len(held.Val)))
		default:
			s.keyBytes.Add(int64(len(key)))
			s.valBytes.Add(int64(len(next.Val)))
		}
		s.noteExpiryLocked(next.Exp)

	case engine.ActionDelete:
		switch _, inFrozen := frozen[key]; {
		case inFrozen:
			updated[key] = slot{dead: true}
		default:
			delete(updated, key)
		}
		s.keyBytes.Add(-int64(len(key)))
		s.valBytes.Add(-int64(len(held.Val)))

	case engine.ActionNone:
	}

	s.overlay.Store(&updated)
	s.publications.Add(1)
	// Published before the shard is released, so that this change and every
	// other change to this key reach a subscriber in the order the shard
	// applied them; see [engine.ChangeHook].
	t.publishChangeLocked(key, res)
	if len(updated) >= t.limit {
		t.mergeLocked(s)
	}
	return res, nil
}

// noteExpiryLocked brings the shard's expiry hint forward if this entry expires
// sooner than anything already recorded.
//
// The hint is only ever a lower bound. A deletion can leave it earlier than the
// true minimum, which costs a sweep that finds nothing; it is never later,
// which would cost a sweep that never happens. It is written only under the
// writer's lock and is atomic so that the sweeper's fast path can read it
// without taking one.
func (s *shard) noteExpiryLocked(exp int64) {
	if exp == 0 {
		return
	}
	if m := s.minExp.Load(); m == 0 || exp < m {
		s.minExp.Store(exp)
	}
}

// mergeLocked folds the overlay into a new frozen table and publishes it.
//
// The order of the two stores is the design's correctness argument and is
// spelled out in the package documentation: the frozen table is published
// first, and the overlay is cleared only afterwards, so that a reader caught
// between them sees every key exactly once and never a superseded value.
func (t *Table) mergeLocked(s *shard) {
	started := time.Now()

	frozen := *s.frozen.Load()
	overlay := *s.overlay.Load()

	merged := make(frozenMap, len(frozen)+len(overlay))
	maps.Copy(merged, frozen)
	for k, e := range overlay {
		if e.dead {
			// The tombstone and the entry it hid both stop existing here. This
			// is the only point at which a deletion returns memory.
			delete(merged, k)
			continue
		}
		merged[k] = e.rec
	}

	// Expired entries are carried across rather than dropped. Reclaiming them
	// here would be free, but it would reclaim them silently, and the front end
	// learns that an entry expired from the sweeper's callback and nowhere
	// else.
	var next int64
	for _, r := range merged {
		if r.Exp != 0 && (next == 0 || r.Exp < next) {
			next = r.Exp
		}
	}

	empty := make(overlayMap)
	s.frozen.Store(&merged)
	s.overlay.Store(&empty)
	// The hint is exact again, because the overlay is empty and this walked
	// every entry that survived.
	s.minExp.Store(next)

	s.merges.Add(1)
	s.publications.Add(1)
	elapsed := max(time.Since(started).Nanoseconds(), 0)
	s.rebuildNanos.Add(uint64(elapsed))
	for {
		m := s.rebuildNanosMax.Load()
		if m >= uint64(elapsed) || s.rebuildNanosMax.CompareAndSwap(m, uint64(elapsed)) {
			break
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
		held    engine.Record
		present bool
		cur     engine.Record
		found   bool
		next    engine.Record
		action  engine.Action
	}
	plan := make([]planned, len(keys))

	for i, k := range keys {
		s := t.shardFor(hs[i])
		held, present := lookup(*s.overlay.Load(), *s.frozen.Load(), k)

		// A later key in the batch must see what an earlier one did, or a batch
		// touching the same key twice behaves differently from two writes.
		//
		// A delete clears the slot whatever the caller could see. It used to
		// clear it only when the earlier step had found something, which is the
		// visible view guarding the physical one: an earlier delete of an entry
		// whose deadline had passed and which no sweep had reached removed the
		// entry and left this saying the slot was still occupied, so a second
		// occurrence of that key reported a second occupied slot and the front
		// end gave the same place back twice. That is a bound that stops biting
		// rather than one that bites early.
		for j := range i {
			if plan[j].key == k {
				switch plan[j].action {
				case engine.ActionSet:
					held, present = plan[j].next, true
				case engine.ActionDelete:
					held, present = engine.Record{}, false
				case engine.ActionNone:
				}
			}
		}

		cur, found := held, present
		if found && cur.Expired(now) {
			cur, found = engine.Record{}, false
		}
		next, action, err := fn(i, cur, found, present)
		if err != nil {
			return results, err
		}
		if action == engine.ActionSet {
			// The revision is allocated here rather than when the batch is
			// applied, so that a second write to the same key in one batch sees
			// the revision the first one was given. A batch that is rejected
			// afterwards leaves a gap in the sequence, which is harmless:
			// revisions are required to increase, not to be consecutive.
			s.rev++
			next.Ver = s.rev
		}
		plan[i] = planned{key: k, s: s, held: held, present: present, cur: cur, found: found, next: next, action: action}
	}

	// One overlay copy per touched shard, however many keys land in it.
	clones := make(map[*shard]overlayMap, len(order))
	for _, p := range plan {
		if p.action == engine.ActionNone || (p.action == engine.ActionDelete && !p.present) {
			continue
		}
		if _, ok := clones[p.s]; !ok {
			cur := *p.s.overlay.Load()
			c := make(overlayMap, len(cur)+len(keys))
			maps.Copy(c, cur)
			clones[p.s] = c
		}
	}

	for i, p := range plan {
		results[i] = engine.Result{Action: p.action, Prev: p.cur, PrevFound: p.found, PrevPresent: p.present}
		if p.action == engine.ActionNone || (p.action == engine.ActionDelete && !p.present) {
			continue
		}
		m := clones[p.s]
		switch p.action {
		case engine.ActionSet:
			m[p.key] = slot{rec: p.next}
			results[i].Next = p.next
			switch {
			case p.present:
				p.s.valBytes.Add(int64(len(p.next.Val)) - int64(len(p.held.Val)))
			default:
				p.s.keyBytes.Add(int64(len(p.key)))
				p.s.valBytes.Add(int64(len(p.next.Val)))
			}
			p.s.noteExpiryLocked(p.next.Exp)
		case engine.ActionDelete:
			switch _, inFrozen := (*p.s.frozen.Load())[p.key]; {
			case inFrozen:
				m[p.key] = slot{dead: true}
			default:
				delete(m, p.key)
			}
			p.s.keyBytes.Add(-int64(len(p.key)))
			p.s.valBytes.Add(-int64(len(p.held.Val)))
		case engine.ActionNone:
		}
	}

	// Every overlay is published before any shard is allowed to spend time on a
	// rebuild, so that the batch becomes visible as promptly as it can.
	for s, m := range clones {
		s.overlay.Store(&m)
		s.publications.Add(1)
	}

	// After the overlays are published and before any lock is released. A key
	// changed by a batch is a key changed, so a subscriber has to see it in the
	// same order as a single write of that key; see [engine.ChangeHook].
	for i, p := range plan {
		t.publishChangeLocked(p.key, results[i])
	}

	for s, m := range clones {
		if len(m) >= t.limit {
			t.mergeLocked(s)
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
//
// The overlay is loaded before the frozen table, for the same reason the read
// path loads it in that order: a merge that overtakes the walk of a shard
// leaves it holding the old overlay and the new frozen table, and every key in
// that new frozen table which came from that old overlay is skipped in the
// frozen pass and yielded from the overlay pass, so a key that was present
// throughout is visited exactly once. Loading the frozen table first would let
// a walk load the old frozen table and then the cleared overlay, and every key
// written since the previous merge would be missed.
func (t *Table) Range(now int64, fn func(string, engine.Record) bool) {
	for i := range t.shards {
		overlay := *t.shards[i].overlay.Load()
		frozen := *t.shards[i].frozen.Load()

		for k, e := range overlay {
			if e.dead || e.rec.Expired(now) {
				continue
			}
			if !fn(k, e.rec) {
				return
			}
		}
		for k, r := range frozen {
			if _, shadowed := overlay[k]; shadowed {
				continue
			}
			if r.Expired(now) {
				continue
			}
			if !fn(k, r) {
				return
			}
		}
	}
}

// Len returns the number of entries.
//
// It is computed rather than counted. A per-write counter would be one more
// shared write on the write path and one more thing to drift, and the count is
// available cheaply here because the frozen table's length is free and the
// overlay is bounded by the merge threshold. [Table.Bytes] cannot be done this
// way, which is why that one is counted.
func (t *Table) Len() int64 {
	var n int64
	for i := range t.shards {
		overlay := *t.shards[i].overlay.Load()
		frozen := *t.shards[i].frozen.Load()

		n += int64(len(frozen))
		for k, e := range overlay {
			_, inFrozen := frozen[k]
			// Both adjustments are conditioned on the frozen table, so a merge
			// between the two loads costs nothing: the merged frozen table
			// already reflects this overlay, and both conditions then fail.
			switch {
			case e.dead && inFrozen:
				n--
			case !e.dead && !inFrozen:
				n++
			}
		}
	}
	return n
}

// Bytes returns the bytes of keys and of values held, counted apart.
//
// The counters are loaded one after another and no shard is held still, so the
// pair describes no single instant of the whole table, which is the looseness
// [Table.Len] already has.
func (t *Table) Bytes() (keys, values int64) {
	for i := range t.shards {
		keys += t.shards[i].keyBytes.Load()
		values += t.shards[i].valBytes.Load()
	}
	return keys, values
}

// Clear removes every entry.
//
// The frozen table is emptied before the overlay, in the same order as a merge
// and for a related reason: a reader caught between the two stores sees only
// what the overlay still holds, so the visible set shrinks. Emptying the
// overlay first would expose the frozen table underneath it, and a key whose
// tombstone had just been discarded would come back from the dead.
func (t *Table) Clear() {
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.Lock()
		f := make(frozenMap)
		o := make(overlayMap)
		s.frozen.Store(&f)
		s.overlay.Store(&o)
		s.keyBytes.Store(0)
		s.valBytes.Store(0)
		s.minExp.Store(0)
		s.publications.Add(1)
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

// OverlayLimit returns the merge threshold this table settled on.
//
// A caller that leaves [Config.OverlayLimit] at zero gets a derived limit, and
// the derivation rounds and applies a floor, so what the table uses is not
// recoverable from what the caller passed in. This is where the difference is
// visible. It would belong in [iqkvs.Stats] beside the other numbers a bake-off
// records, since a sweep of this dial has to report the value each run actually
// used rather than the one it asked for, but that structure is shared by every
// store and has no field for it.
func (t *Table) OverlayLimit() int { return t.limit }

// SweepShard reclaims expired entries from one shard.
//
// It reclaims them the only way this table can delete anything, by writing
// tombstones into the overlay, so a sweep of a frozen entry does not itself
// rebuild the shard. The tombstones it writes count towards the merge
// threshold, so a sweep large enough to matter brings forward the merge that
// actually returns the memory, and a sweep too small to matter does not pay for
// a rebuild it did not need.
func (t *Table) SweepShard(idx int, now int64, budget int, onExpire func(string, engine.Record)) (int, int64) {
	s := &t.shards[idx]

	// The cheap path: nothing in this shard expires, or nothing has expired
	// yet, so there is no need to lock it or walk it.
	if minExp := s.minExp.Load(); minExp == 0 || minExp > now {
		return 0, minExp
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	frozen := *s.frozen.Load()
	overlay := *s.overlay.Load()

	var (
		expired []string
		next    int64
	)
	consider := func(k string, r engine.Record) {
		if r.Exp == 0 {
			return
		}
		if r.Expired(now) && len(expired) < budget {
			expired = append(expired, k)
			return
		}
		// Either it has not expired, or it has and the budget is spent.
		// Remembering it is what brings the sweeper back.
		if next == 0 || r.Exp < next {
			next = r.Exp
		}
	}
	// The overlay is walked first because its entries are the effective ones:
	// sweeping the frozen entry underneath a live overlay entry would report an
	// expiry for a key that is not expired at all.
	for k, e := range overlay {
		if e.dead {
			continue
		}
		consider(k, e.rec)
	}
	for k, r := range frozen {
		if _, shadowed := overlay[k]; shadowed {
			continue
		}
		consider(k, r)
	}

	if len(expired) == 0 {
		s.minExp.Store(next)
		return 0, next
	}

	updated := make(overlayMap, len(overlay)+len(expired))
	maps.Copy(updated, overlay)
	var keyGone, valGone int64
	for _, k := range expired {
		r, _ := lookup(overlay, frozen, k)
		if onExpire != nil {
			onExpire(k, r)
		}
		keyGone += int64(len(k))
		valGone += int64(len(r.Val))
		switch _, inFrozen := frozen[k]; {
		case inFrozen:
			updated[k] = slot{dead: true}
		default:
			delete(updated, k)
		}
	}

	s.keyBytes.Add(-keyGone)
	s.valBytes.Add(-valGone)
	s.overlay.Store(&updated)
	s.publications.Add(1)
	s.minExp.Store(next)
	if len(updated) >= t.limit {
		t.mergeLocked(s)
	}
	return len(expired), next
}

// ExpireKeys removes the named entries whose deadline has really passed.
//
// One overlay and one publication for the batch rather than one per key, which
// is why the shard is named rather than worked out per key: publishing copies
// the overlay, so a pass that published per reclaimed key would pay that copy
// per key.
//
// The shard's earliest pending expiry is deliberately left alone; see
// [engine.Engine.ExpireKeys] for why an early hint is the safe direction.
func (t *Table) ExpireKeys(shard int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	s := &t.shards[shard]

	s.mu.Lock()
	defer s.mu.Unlock()

	frozen := *s.frozen.Load()
	overlay := *s.overlay.Load()

	type victim struct {
		key string
		rec engine.Record
	}
	var victims []victim
	for _, k := range keys {
		r, ok := lookup(overlay, frozen, k)
		if !ok || !r.Expired(now) {
			continue
		}
		victims = append(victims, victim{key: k, rec: r})
	}
	if len(victims) == 0 {
		return 0
	}

	updated := make(overlayMap, len(overlay)+len(victims))
	maps.Copy(updated, overlay)
	var keyGone, valGone int64
	for _, v := range victims {
		if onExpire != nil {
			onExpire(v.key, v.rec)
		}
		keyGone += int64(len(v.key))
		valGone += int64(len(v.rec.Val))
		// A frozen entry cannot be deleted, only shadowed, which is what the
		// dead slot is for; one that lives in the overlay alone simply goes.
		switch _, inFrozen := frozen[v.key]; {
		case inFrozen:
			updated[v.key] = slot{dead: true}
		default:
			delete(updated, v.key)
		}
	}

	s.keyBytes.Add(-keyGone)
	s.valBytes.Add(-valGone)
	s.overlay.Store(&updated)
	s.publications.Add(1)
	if len(updated) >= t.limit {
		t.mergeLocked(s)
	}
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
		Name:    "frozen table with a mutable overlay",
		Ordered: false,
		// Both generations are immutable once published, so a snapshot is a
		// pair of pointers per shard and nothing else.
		Snapshot: true,
		// Range walks shard by shard, and a write to a shard it has already
		// passed will not be seen. That is not one instant.
		RangeIsConsistent: false,
		// This table publishes one partition at a time, so a reader walking
		// between two publications sees the earlier ones changed and the
		// later ones not. The batch is still indivisible against other
		// writers; it is readers it is not isolated from.
		BatchIsolated: false,
		// A frozen entry is a string key and a record holding a string,
		// which is two pointers for the collector to trace, and an overlay
		// entry is those same two again for as long as it sits there. A
		// shard of E entries carrying a full overlay therefore traces
		// 2 + 2*OverlayLimit/E pointers per entry, which is a fraction
		// OverlayLimit/E more than the two reported here. The limit is
		// derived as the square root of E, so that fraction is 1/sqrt(E),
		// and it is small only for large shards: a full overlay puts the
		// true count 3.1 per cent above the reported two at the 1 024-entry
		// shards the derivation is written around, 8.3 per cent above it
		// for a store of ten thousand entries over the default 64 shards,
		// and less than one per cent above it only once a shard holds more
		// than ten thousand. It was described here as under a per cent with
		// no qualification, which was the arithmetic of a fixed limit of
		// 256 against a shard of 65 536 and has not been this table's
		// arithmetic since the limit became a derivation. Those two stores,
		// filled and left at rest where a shard is part way through its
		// overlay rather than about to merge, measured 1.5 and 4.0 per cent
		// above it.
		//
		// The steady-state figure is the one reported, because the excess
		// falls back to zero at every merge and because this column is read
		// across engines, where the other map-based tables have no overlay
		// to correct for.
		GCPointersPerEntry: 2,
	}
}

// Stats adds this table's counters to a snapshot.
func (t *Table) Stats(dst *iqkvs.Stats) {
	var (
		publications uint64
		merges       uint64
		rebuildTotal uint64
		rebuildMax   uint64
		overlay      uint64
	)
	for i := range t.shards {
		s := &t.shards[i]
		publications += s.publications.Load()
		merges += s.merges.Load()
		rebuildTotal += s.rebuildNanos.Load()
		rebuildMax = max(rebuildMax, s.rebuildNanosMax.Load())
		overlay += uint64(len(*s.overlay.Load()))
	}

	dst.Publications = publications
	// A merge is the only publication that rebuilds anything, and it is also
	// the only thing that discards tombstones, so it is both the structural
	// publication count and the compaction count. The two columns are equal by
	// construction for this table, and the ratio worth reading is publications
	// against merges: it is the amortisation factor the design is betting on,
	// and it should be close to the overlay limit.
	dst.StructuralPublications = merges
	dst.Compactions = merges
	dst.OverlayEntries = overlay
	// OverlayHits is deliberately left alone. See the package documentation:
	// counting a read would put a write to shared memory on the read path.
	dst.RebuildNanosTotal = rebuildTotal
	dst.RebuildNanosMax = rebuildMax
	dst.GCPointersPerEntry = t.Traits().GCPointersPerEntry
}

// Close releases the table.
func (t *Table) Close() {}

// Snapshot returns a point-in-time view.
//
// It collects both published generations for every shard. They are immutable,
// so the view is fixed, and it holds them alive: a snapshot taken while the
// store is being written to keeps the frozen table it was taken from in memory
// however many merges follow, which is the retention hazard seen from the other
// side.
//
// Every shard's writer lock is held until the last pointer is in hand, as
// [engine.Snapshotter] requires. A writer can therefore wait on shards it is
// not writing to; readers take no lock and wait for nothing.
func (t *Table) Snapshot() engine.Snapshot {
	views := make([]shardView, len(t.shards))
	for i := range t.shards {
		t.shards[i].mu.Lock()
		views[i].overlay = *t.shards[i].overlay.Load()
		views[i].frozen = *t.shards[i].frozen.Load()
	}
	for i := range t.shards {
		t.shards[i].mu.Unlock()
	}
	return &snapshot{views: views, shards: len(t.shards)}
}

// shardView is one shard's pair of generations as of a snapshot.
type shardView struct {
	overlay overlayMap
	frozen  frozenMap
}

type snapshot struct {
	views  []shardView
	shards int
}

// Get returns the record for a key as of the snapshot.
func (s *snapshot) Get(h uint64, key string, now int64) (engine.Record, bool) {
	if s.views == nil {
		return engine.Record{}, false
	}
	v := s.views[ihash.Shard(h, s.shards)]
	r, ok := lookup(v.overlay, v.frozen, key)
	if !ok || r.Expired(now) {
		return engine.Record{}, false
	}
	return r, true
}

// Range visits every live entry as of the snapshot.
func (s *snapshot) Range(now int64, fn func(string, engine.Record) bool) {
	for _, v := range s.views {
		for k, e := range v.overlay {
			if e.dead || e.rec.Expired(now) {
				continue
			}
			if !fn(k, e.rec) {
				return
			}
		}
		for k, r := range v.frozen {
			if _, shadowed := v.overlay[k]; shadowed {
				continue
			}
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
	for _, v := range s.views {
		n += int64(len(v.frozen))
		for k, e := range v.overlay {
			_, inFrozen := v.frozen[k]
			switch {
			case e.dead && inFrozen:
				n--
			case !e.dead && !inFrozen:
				n++
			}
		}
	}
	return n
}

// Release drops the view, so that the generations it held can be collected.
func (s *snapshot) Release() { s.views = nil }

var (
	_ engine.Engine      = (*Table)(nil)
	_ engine.Snapshotter = (*Table)(nil)
)
