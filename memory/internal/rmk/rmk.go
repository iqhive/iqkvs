// Package rmk implements RM-K: an immutable index over dense identifiers,
// pages and an arena.
//
// The standing objection to the copy-on-write table is that a write costs the
// size of a shard whatever the write was. RM-K answers it by making the cost
// depend on what kind of write it is, and it does that by splitting an entry
// across three immutable structures that are published together:
//
//   - an index, in [index], from a key's hash to the dense identifier of its
//     payload. It is eight bytes per slot and it is rebuilt only when the set
//     of keys changes;
//   - a payload vector, [pages.Vector], of fixed-size pages addressed by that
//     identifier. Overwriting an entry copies the one page it sits in and
//     shares every other page;
//   - an arena, [arena.Arena], holding every key and value as bytes, so that
//     nothing in either of the other two structures is a pointer.
//
// # The three write classes
//
// The whole claim of this design is that these cost different amounts, so they
// are distinguished in the code by [writeClass] and measured separately: each
// class has its own counter, reported as StructuralPublications,
// PayloadPublications and MetadataPublications in [github.com/iqhive/iqkvs.Stats].
// Separately matters because the two cheap classes are not the same write, and
// a benchmark that only ever performs the cheapest of them while believing it
// performs the middle one is indistinguishable from one that does the work,
// unless the counters can tell them apart.
//
//   - A payload write overwrites the value of a key that is already there. It
//     appends the new pair to the arena and copies one page of the vector and
//     the vector's spine: 8 KiB of page at the default page size plus one
//     pointer per page, whatever the shard holds. The index is untouched, and
//     the reader's probe finds the same identifier as before.
//   - A metadata write changes an entry's expiry, or rewrites a value that is
//     byte for byte what is already stored. It copies one page and does not
//     touch the arena at all, because the bytes it would append are the bytes
//     already there. It is the cheapest write this table has.
//   - A structural write inserts or removes a key. It rebuilds the shard's
//     index, which is a copy of eight bytes per slot, and an insert also
//     appends to the arena and to the vector. This is the write the design
//     trades against the other two: it costs the size of the shard's index,
//     which at three quarters load is eleven bytes an entry against the fifty
//     a cloned map of the same entries copies, but it is still linear in the
//     shard. An ordered table, see below, adds a second copy of four bytes per
//     live entry to this class and to nothing else.
//
// A store whose key set is stable and whose values are rewritten therefore
// pays a page per write instead of a shard per write. A store that inserts and
// deletes constantly pays what the copy-on-write table pays, and should use
// the balanced engine instead.
//
// # The read path
//
// A read is: hash the key, mask it to a slot, probe the index, resolve the
// identifier through the vector, and compare the key against the arena.
//
//   - The probe touches one cache line of index in the common case, and
//     rejects a slot whose fingerprint differs without touching anything else.
//     Two keys in one slot sequence cost one extra line each.
//   - Resolving the identifier is two dependent loads: the vector's spine, and
//     then the page. The spine is small and stays cached; the page is where
//     the first likely miss is.
//   - The arena is the second likely miss, and it is one miss rather than two,
//     because a key and its value were appended consecutively and so usually
//     share a line.
//
// That is four dependent memory accesses against a map's two, which is what
// this design pays for having no pointers. What it buys is that none of those
// accesses is a pointer the garbage collector has to trace: a shard of ten
// million entries costs the mark phase one walk of the page spine, one pointer
// per page, rather than twenty million traces.
//
// # Publication, and why the three pointers are one pointer
//
// The three structures are held in one immutable generation behind one
// [sync/atomic.Pointer]. A reader takes one acquire load and has all three;
// the writer builds the arena bytes first, then the entry that names them,
// then the index that names the entry, and one release store publishes the
// lot. The dependency order of the build is the reverse of the order a read
// follows them, so nothing a reader can reach is younger than the pointer it
// reached it from.
//
// Publishing the three separately would not be sound at any ordering. An index
// from generation n+1 read against a vector from generation n names an
// identifier that vector does not have, which loses a key that was present
// throughout; and after a compaction, which renumbers identifiers, the same
// mismatched pair resolves to another key's payload and returns its value.
// Both are silent. One pointer removes the question rather than answering it,
// and it is what makes [Table.Snapshot] one load per shard.
//
// Writers hold their shard's mutex across the load, the mutation and the
// publication, which [pages.Vector] requires and says why: two writers
// branching from one generation are handed the same identifier, and the loser
// of the race has pointed its key at the winner's payload.
//
// # What this gives up
//
// Space, promptly reclaimed memory, and read latency, for freedom from the
// garbage collector and cheap overwrites.
//
// The arena is append only, so a payload write leaves the superseded pair
// behind as waste, and a delete leaves both a tombstone in the index and an
// orphaned entry in the vector. Nothing is reclaimed until a compaction
// rebuilds the shard, which happens when the waste exceeds the live bytes, so
// a shard can hold twice the bytes it needs plus a floor. Compaction is
// amortised, because it copies the live bytes only after that many bytes of
// waste have accumulated, but it happens under the writer's lock, so one write
// in a run of overwrites pays for all of them. Readers are never blocked.
//
// A payload write appends the key as well as the value, because the entry
// layout names a key and a value with one offset and two lengths and so
// requires them to be adjacent. Overwriting a short value under a long key
// therefore wastes the key each time.
//
// A read resolves the value out of the arena. In the zero-copy build that is a
// string aliasing the arena, which the caller may keep because a published
// arena is never written to again; in the copying build it is a copy, so this
// table allocates on a read where the map-based tables do not. The retention
// hazard is the other side of the same property: a value kept from a zero-copy
// read pins its whole arena.
//
// Range is consistent within a shard, because a generation is a fixed set of
// entries, and is not one instant across shards. Keys come back in slot order,
// which is neither insertion nor bytewise order, unless the table was built
// ordered.
//
// # Ordered walks
//
// [Config.Ordered] makes [Table.Range] and a snapshot's walk visit keys in
// bytewise order and makes Traits.Ordered say so. It is the one option this
// table takes that changes what it promises rather than what it costs, so what
// it promises is worth stating exactly.
//
// What is ordered is every walk, whole. A shard keeps, in the published
// generation, the identifier of every entry its index names, sorted by key, and
// a walk merges the shards' sorted runs, so the order holds across shards, holds
// for a
// snapshot, and holds for a walk that runs while another goroutine is writing:
// a generation is immutable, so the run a walk is merging cannot be reordered
// underneath it. There is no arrangement of keys, shards or concurrent writes
// under which this table hands back a key smaller than one it has already
// handed back.
//
// What is not ordered is time. The merge takes one generation per shard, so a
// key written into a shard it has already taken is absent from the walk,
// exactly as it is from an unordered walk, and Traits.RangeIsConsistent stays
// false for an ordered table. Ordering and consistency are separate promises
// and this option makes only the first. A walk that must be both is a
// [Table.Snapshot], which is one instant and is ordered too.
//
// What it costs is the write, and only the write that changes the set of keys.
// An insert finds the key's place with a binary search over the sorted run and
// splices it in, which is a copy of four bytes per entry the index names beside
// the index copy that class of write already pays; a delete and a sweep filter
// the run, which is the same copy. A payload write and a metadata write pay
// nothing at all, because neither changes which key names which payload. A read
// pays nothing: the sorted run is read, never built. The B-RM suites measure the
// size of the write cost.
//
// Per entry the index names, and not per entry a walk offers, because those are
// two different numbers on a table that expires anything. An entry whose expiry
// has passed is absent to every operation from that instant, but it holds its
// slot until a sweep reaches it, and while it does it holds four bytes of the
// run and is copied by every structural write. The run takes the index's view
// deliberately: it has to name exactly what the index names, because a delete
// addresses it by the identifier the index gave the entry and a compaction of an
// ordered shard copies the shard by walking the run, and a run that had quietly
// dropped what a walk cannot see would fail the first and lose entries in the
// second. So the number to size a write or a shard's memory against is what the
// shard holds. TestTheOrderedRunHoldsWhatTheIndexNamesAndNotWhatAWalkSees holds
// both sides of that.
//
// A table built without the option is the table this package has always been.
// The sorted run is nil, nothing ever copies it, no walk merges it, and the
// counters the three write classes report are the same ones they always were.
//
// What such a table does still pay is the predicate that skips all of that, and
// the sites are worth counting rather than waving at, because a previous count
// of them was wrong in both directions and the count that replaced it left a
// whole method out. There are thirteen. A site is an if that skips the work, so
// the two places the flag is merely copied, into a trait and into a snapshot,
// are not among them. There is one on each of the two structural write paths,
// [Table.set] and [Table.remove]; three in [Table.compact], which are the run's
// allocation, the choice of which order to copy in, and the append inside the
// per-entry copy; three in [Table.SweepShard] and three more in
// [Table.ExpireKeys], which in each case are the drop set's allocation, the
// insertion into it inside the loop over the entries being reclaimed, and the
// one rebuild afterwards; and one on each of the two walks, [Table.Range] and
// the snapshot's. Three of the thirteen are reached per entry rather than once
// per call, and they are the three named above as being inside a loop. Eight of
// them test the flag itself, seven on the table and one on the snapshot's copy
// of it, and it is fixed for the life of the table; the other five test a local
// that same flag decided, which is the one answer one indirection later.
// TestTheDocumentedPredicateSitesAreTheOnesInTheSource counts them from the
// source, because a count nothing checks is a count that drifts. It counts every
// file this package ships and not only the one this comment is in, because the
// sentence is about what the table pays and the table is the package.
//
// A value is limited to what an [arena.Ref] can name, sixteen megabytes, and a
// shard's arena to a terabyte. A shard holds at most [maxShardEntries].
package rmk

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/arena"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/pages"
)

// cacheLine is the line size this layout packs against. It is 64 bytes on
// every 64-bit machine this module supports.
const cacheLine = 64

// The thresholds at which a shard rebuilds itself to reclaim what its writes
// left behind.
//
// The floors stop a small shard from compacting constantly: a table holding a
// few hundred bytes can double its waste in one write, and rebuilding it would
// cost more than the bytes it reclaims. Above the floor the rule is that waste
// may not exceed what is live, which is what makes compaction amortised: a
// rebuild copies the live bytes, and it is only reached after that many bytes
// of waste, so a byte written pays a bounded share of a future rebuild.
const (
	compactFloorBytes   = 1 << 16
	compactFloorEntries = 1 << 10
)

// writeClass names the three kinds of write, which is the distinction this
// design exists to make and the one the bake-off measures.
type writeClass uint8

const (
	// classPayload overwrites the value of an existing key: one arena append
	// and one page copied.
	classPayload writeClass = iota
	// classMetadata changes an entry's expiry, or rewrites the value it
	// already holds: one page copied and nothing appended.
	classMetadata
	// classStructural inserts or removes a key: the index is rebuilt.
	classStructural
)

// Config configures an RM-K table.
type Config struct {
	// Shards is the number of independently written partitions. A structural
	// write rebuilds one shard's index, so more shards mean cheaper structural
	// writes and more directory memory.
	Shards int
	// Hasher supplies the hash. A nil hasher means a randomly seeded one.
	Hasher ihash.Hasher
	// ExpectedEntries sizes the initial indexes, to avoid rebuilding them
	// repeatedly while a store is being filled.
	ExpectedEntries int
	// PageSize is the number of entries in one payload page, which trades what
	// a payload write copies against how many pointers the spine holds. It
	// must be one of the sizes [pages.New] accepts; anything else is the
	// default, because an engine constructor that cannot fail is worth more
	// than a rejected dial.
	PageSize int
	// Ordered makes [Table.Range] and a snapshot's walk visit keys in bytewise
	// order, and makes [Table.Traits] report Ordered.
	//
	// It is asked for rather than always on because it is paid for by the
	// writes, not by the scans: a structural write also splices the new key
	// into the shard's ordered identifiers, which is a second copy the size of
	// what the shard's index names, the entries whose expiry has passed and
	// which no sweep has reached yet included, beside the index copy it already
	// pays. The two cheap write classes pay nothing, because neither changes
	// the set of keys or which payload holds one. A table built without it is
	// the table this package has always been, down to the counters.
	Ordered bool
}

// generation is one published state of a shard: the three structures and the
// accounting that belongs to them.
//
// It is immutable once published. A writer copies it, changes the copy and
// publishes that, so every field here can be read by a reader without a lock
// and without a torn value, and a snapshot is the pointer and nothing else.
type generation struct {
	// idx maps a hash to a payload identifier.
	idx *index
	// vec holds the payloads, addressed by identifier.
	vec *pages.Vector
	// arn holds the key and value bytes the payloads name.
	arn *arena.Arena
	// ord holds the identifier of every entry the index names, in bytewise
	// order of the keys, and is nil unless the table was built ordered.
	//
	// It is four bytes an entry and it holds no pointer, so an ordered table
	// costs the collector exactly what an unordered one costs it. It is
	// rebuilt, never written, once published, for the same reason the index
	// is: a reader holding an older generation keeps walking exactly what it
	// was walking.
	//
	// Every entry means every entry, so its length is the shard's entries and
	// never the entries a walk would offer. An entry whose expiry has passed
	// and which no sweep has reached is in here, because it is still in the
	// index, and a run that took the walk's view instead would be a run that
	// [generation.withoutOrd] could not find a deleted key in and that
	// [Table.compact] would lose entries through. The walk's view is applied
	// where it belongs, in [ordCursor.advance], which skips such an entry
	// because it is absent to every operation.
	ord []uint32

	// entries is the number of keys, expired ones included, because a key that
	// has expired still occupies a slot until it is swept.
	entries int64
	// liveKeyBytes and liveValBytes are the sizes of the live keys and of the
	// live values, counted apart because the front end reports them as two
	// numbers; see [engine.Engine.Bytes]. Their sum is what the arena holds
	// that is still named, which is what compaction weighs its waste against.
	// The names carry the word live because [generation.keyBytes] is a
	// different thing entirely: one entry's key, read out of the arena.
	liveKeyBytes int64
	liveValBytes int64
	// dead is the arena bytes no live entry names any more.
	dead int64
	// orphans is the payload slots no live entry uses any more.
	orphans int64
	// rev allocates revisions for this shard's keys. It lives here rather than
	// in an atomic counter because it advances exactly when a generation does.
	rev uint64
}

// shard is one independently written partition.
type shard struct {
	// A whole line of padding, so that whatever the allocator placed before
	// this shard cannot share a line with the pointer readers load.
	_ [cacheLine]byte

	// gen is the published generation. Readers load it and nothing else.
	gen atomic.Pointer[generation]
	_   [cacheLine - 8]byte

	// The writer's fields. They are written only under mu, so they occupy
	// their own lines and a write invalidates those rather than the reader's.

	// mu serialises writers. Readers never take it.
	//
	// It is held across the load of the generation, the mutation and the
	// publication, which is what [pages.Vector] requires: two writers
	// branching from one generation are handed the same identifier.
	mu sync.Mutex

	// buf is the arena under construction, and the array every arena this
	// shard has published is a prefix of.
	//
	// Appending to it while readers read those prefixes is sound, and it is
	// what makes a write amortised rather than a copy of the whole arena: a
	// published arena is clamped to its length, so a reader can only reach
	// bytes below it, and the writer only ever writes above it. When the
	// append reallocates, the readers keep the array they were given.
	buf []byte

	// minExp is the earliest expiry in this shard, or zero if nothing expires.
	// It lets the sweeper skip a shard without walking it. It is a hint: it may
	// be earlier than the truth after a deletion, which costs a wasted sweep,
	// never a missed one.
	minExp atomic.Int64

	// The counters, which are what make the three write classes visible.
	//
	// There is one counter per class rather than one for the two cheap ones,
	// because the two cheap ones are not the same write: a payload write
	// appends to the arena and buys a share of a future compaction, and a
	// metadata write does neither. Folding them together is what let a
	// benchmark measure nothing but metadata writes while reporting them as
	// payload writes, and no statistic said so.
	publications atomic.Uint64
	structural   atomic.Uint64
	payload      atomic.Uint64
	metadata     atomic.Uint64
	compactions  atomic.Uint64

	// Trailing padding, so that a shard occupies whole cache lines and the
	// next shard in the array starts on a fresh one. Without it two goroutines
	// writing unrelated keys contend for a line as surely as for a lock.
	_ [2*cacheLine - (8 + 24 + 8 + 8 + 8 + 8 + 8 + 8)]byte
}

// Table is an RM-K table.
type Table struct {
	shards []shard
	hasher ihash.Hasher

	// onChange is the front end's publication hook. It is called from inside
	// the section a change is applied in, because the order a subscriber needs
	// only exists in there; see [engine.ChangeHook]. Nil when nothing is
	// subscribed to the table, which is a plain field rather than an atomic
	// because it is installed before the table is shared.
	onChange engine.ChangeHook
	pageSize int
	// ordered is [Config.Ordered], read on every write that changes the set of
	// keys and on every walk. It is a plain field because it is fixed before
	// the table is shared.
	ordered bool
}

// New returns an RM-K table.
func New(cfg Config) *Table {
	shards := cfg.Shards
	if shards <= 0 {
		shards = 64
	}
	h := cfg.Hasher
	if h == nil {
		h = ihash.NewMaphash()
	}

	t := &Table{
		shards:   make([]shard, shards),
		hasher:   h,
		pageSize: pageSizeFor(cfg.PageSize),
		ordered:  cfg.Ordered,
	}
	// A hint is a hint. Sizing the arena straight from it makes a large one a
	// crash: at eight bytes an entry a hint of a billion asks for eight
	// gigabytes before a key is written, past about two to the forty-fifth the
	// allocation panics, and past two to the sixtieth the product wraps and the
	// table is built silently tiny. Every sibling engine feeds this field to a
	// map hint, where none of that happens, so this one was the outlier.
	//
	// The cap is generous enough that any real hint is honoured and small
	// enough that a wrong one costs a resize rather than the process.
	perShard := 0
	if cfg.ExpectedEntries > 0 {
		perShard = min(cfg.ExpectedEntries/shards+1, maxPreallocEntries)
	}
	for i := range t.shards {
		t.shards[i].reset(perShard, t.pageSize, 0)
	}
	return t
}

// pageSizeFor returns the payload page size to use.
//
// It is a switch rather than a table because only four sizes are legal, and a
// switch refuses the rest by construction.
func pageSizeFor(n int) int {
	switch n {
	case pages.MinPageSize, 128, pages.DefaultPageSize, pages.MaxPageSize:
		return n
	default:
		return pages.DefaultPageSize
	}
}

// newVector returns an empty payload vector of the given page size.
func newVector(pageSize int) *pages.Vector {
	v, err := pages.New(pageSize)
	if err != nil {
		// Unreachable: pageSizeFor returns one of the sizes pages accepts, and
		// nothing else reaches here. A panic rather than a silent default,
		// because a vector of the wrong page size would be a correctness bug
		// in this package and not a caller's mistake.
		panic("iqkvs: rmk: " + err.Error())
	}
	return v
}

// reset gives the shard a fresh, empty generation, carrying the revision
// counter forward so that a key written after a clear still outranks the same
// key written before it.
//
// entries is already bounded by maxPreallocEntries, so the capacity arithmetic
// here cannot overflow.
func (s *shard) reset(entries, pageSize int, rev uint64) {
	// The padding byte is what keeps offset zero out of circulation, so that
	// no reference into the arena can ever be the zero reference.
	s.buf = make([]byte, 1, 1+entries*8)
	arn, err := arena.New(s.buf[:1:1])
	if err != nil {
		// Unreachable: the buffer holds its padding byte, which is the only
		// thing arena.New requires of it.
		panic("iqkvs: rmk: " + err.Error())
	}
	s.minExp.Store(0)
	s.gen.Store(&generation{idx: newIndex(entries), vec: newVector(pageSize), arn: arn, rev: rev})
}

// Hash returns the hash of a key.
func (t *Table) Hash(key string) uint64 { return t.hasher.String(key) }

func (t *Table) shardFor(h uint64) *shard { return &t.shards[ihash.Shard(h, len(t.shards))] }

// site is where a key sits in a generation: the slot that names it, the
// identifier that slot holds, and the payload itself.
//
// It exists so that a probe is done once. The write path needs the slot, to
// tombstone it; the read path needs only the payload; both need to know
// whether the key is there at all.
type site struct {
	// pos is the index slot naming the key, valid only when found.
	pos int
	// id is the payload identifier, valid only when found.
	id pages.ID
	// e is the payload, valid only when found.
	e pages.Entry
	// found reports whether the key is in this generation, whether or not it
	// has expired.
	found bool
}

// find locates a key.
//
// The probe stops at the first empty slot, because insertion never steps over
// one: no later slot can hold this key. A tombstone does not stop it, because
// insertion does step over those.
func (g *generation) find(h uint64, key string) site {
	x := g.idx
	tag := tagOf(h)
	i := h & x.mask
	for range len(x.slots) {
		sl := x.slots[i]
		switch sl.id {
		case idEmpty:
			return site{}
		case idDead:
		default:
			// The fingerprint rejects almost every non-matching slot out of a
			// register. Only a match costs the two dependent loads into the
			// vector and the arena that confirm it.
			if sl.tag == tag {
				if e, ok := g.vec.Get(pages.ID(sl.id)); ok && g.keyEquals(e, key) {
					//nolint:gosec // i is masked to the slot count, which is at most maxSlots.
					return site{pos: int(i), id: pages.ID(sl.id), e: e, found: true}
				}
			}
		}
		i = (i + 1) & x.mask
	}
	return site{}
}

// refs returns the arena references to an entry's key and value.
//
// It reports false rather than resolving a range the arena cannot hold. That
// cannot happen for an entry this package wrote, since the write path builds
// the same references before it appends; it is checked because the alternative
// to failing is returning another key's bytes as this key's value.
func (g *generation) refs(e pages.Entry) (key, val arena.Ref, ok bool) {
	kr, err := arena.NewRef(e.Off, int(e.KeyLen))
	if err != nil {
		return 0, 0, false
	}
	vr, err := arena.NewRef(e.Off+uint64(e.KeyLen), int(e.ValLen))
	if err != nil {
		return 0, 0, false
	}
	return kr, vr, true
}

// keyEquals reports whether an entry holds this key.
//
// The length is compared first, out of the entry that has already been loaded,
// so that a fingerprint collision between keys of different lengths costs
// nothing at all.
func (g *generation) keyEquals(e pages.Entry, key string) bool {
	if uint64(e.KeyLen) != uint64(len(key)) {
		return false
	}
	kr, _, ok := g.refs(e)
	if !ok {
		return false
	}
	b, err := g.arn.Bytes(kr)
	// The comparison is against the bytes rather than a string built from
	// them, because converting would copy the key on every probe.
	return err == nil && string(b) == key
}

// sameValue reports whether the entry already holds exactly these value bytes,
// which is what separates a metadata write from a payload one.
func (g *generation) sameValue(e pages.Entry, val string) bool {
	if uint64(e.ValLen) != uint64(len(val)) {
		return false
	}
	_, vr, ok := g.refs(e)
	if !ok {
		return false
	}
	b, err := g.arn.Bytes(vr)
	return err == nil && string(b) == val
}

// keyString returns an entry's key.
func (g *generation) keyString(e pages.Entry) (string, bool) {
	kr, _, ok := g.refs(e)
	if !ok {
		return "", false
	}
	s, err := g.arn.String(kr)
	return s, err == nil
}

// keyBytes returns an entry's key without copying it, for the paths that are
// about to hash or copy it themselves.
func (g *generation) keyBytes(e pages.Entry) ([]byte, bool) {
	kr, _, ok := g.refs(e)
	if !ok {
		return nil, false
	}
	b, err := g.arn.Bytes(kr)
	return b, err == nil
}

// record returns the record an entry stands for.
func (g *generation) record(e pages.Entry) (engine.Record, bool) {
	_, vr, ok := g.refs(e)
	if !ok {
		return engine.Record{}, false
	}
	val, err := g.arn.String(vr)
	if err != nil {
		return engine.Record{}, false
	}
	return engine.Record{Val: val, Ver: e.Ver, Exp: e.Exp}, true
}

// expired reports whether an entry has passed its expiry at time now.
//
// It is a function rather than a method because the payload vector's entry is
// another package's type and knows nothing about expiry. The rule is the one
// the seam states: an expiry of zero never expires, so a table holding nothing
// that expires never consults a clock, and the boundary is inclusive, because
// an expiry is the first instant at which the entry is absent rather than the
// last at which it is present.
func expired(e pages.Entry, now int64) bool { return e.Exp != 0 && now >= e.Exp }

// Get returns the record for a key.
//
// This is the whole read path: one atomic load, one probe, two dependent loads
// to the payload and one to the arena. Nothing is written and nothing is
// locked, and an entry that does not expire never consults the clock.
func (t *Table) Get(h uint64, key string, now int64) (engine.Record, bool) {
	g := t.shardFor(h).gen.Load()
	st := g.find(h, key)
	if !st.found || expired(st.e, now) {
		return engine.Record{}, false
	}
	return g.record(st.e)
}

// Update applies fn to a key.
func (t *Table) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	s := t.shardFor(h)
	s.mu.Lock()
	defer s.mu.Unlock()
	return t.updateLocked(s, h, key, now, fn)
}

// updateLocked performs an update with the shard's writer lock already held.
func (t *Table) updateLocked(s *shard, h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	g := s.gen.Load()
	st := g.find(h, key)

	var (
		cur   engine.Record
		found bool
	)
	if st.found && !expired(st.e, now) {
		// An expired entry is absent as far as any operation is concerned,
		// even though it still occupies a slot.
		cur, found = g.record(st.e)
	}

	next, action, err := fn(cur, found, st.found)
	if err != nil {
		return engine.Result{}, err
	}
	res := engine.Result{Action: action, Prev: cur, PrevFound: found, PrevPresent: st.found}
	if action == engine.ActionNone {
		return res, nil
	}

	// The arena is appended to before the generation is derived, so a failure
	// after that point would leave bytes nothing names. Rewinding is safe
	// because no generation is published until this returns, and every arena
	// already published is a prefix of what is kept.
	mark := len(s.buf)
	ng, stored, err := t.apply(s, g, h, key, st, next, action)
	if err != nil {
		s.buf = s.buf[:mark]
		return engine.Result{}, err
	}
	if ng == g {
		// A delete of a key that was not there derives no new generation. It
		// is still published to a subscriber, because that is what every table
		// here reports and what the front end has always turned into an event.
		t.publishChangeLocked(key, res)
		return res, nil
	}
	res.Next = stored
	t.publish(s, ng)
	// Published before the shard is released, so that this change and every
	// other change to this key reach a subscriber in the order the shard
	// applied them; see [engine.ChangeHook].
	t.publishChangeLocked(key, res)
	return res, nil
}

// apply carries out a decided change against a generation and returns the
// generation that results, which is the same one when there is nothing to do.
func (t *Table) apply(s *shard, g *generation, h uint64, key string, st site, next engine.Record, action engine.Action) (*generation, engine.Record, error) {
	switch action {
	case engine.ActionSet:
		return t.set(s, g, h, key, st, next)
	case engine.ActionDelete:
		if !st.found {
			return g, engine.Record{}, nil
		}
		return t.remove(s, g, st)
	case engine.ActionNone:
	}
	return g, engine.Record{}, nil
}

// set writes a record, by whichever of the three write classes applies.
func (t *Table) set(s *shard, g *generation, h uint64, key string, st site, next engine.Record) (*generation, engine.Record, error) {
	class := classStructural
	switch {
	case !st.found:
	case g.sameValue(st.e, next.Val):
		class = classMetadata
	default:
		class = classPayload
	}

	ng := *g
	ng.rev = g.rev + 1
	e := pages.Entry{Ver: ng.rev, Exp: next.Exp}

	switch class {
	case classMetadata:
		// The bytes this write would append are the bytes already there, so
		// the arena is not touched and neither is what it holds.
		e.Off, e.KeyLen, e.ValLen = st.e.Off, st.e.KeyLen, st.e.ValLen
	default:
		if class == classStructural && g.entries >= maxShardEntries {
			return nil, engine.Record{}, fmt.Errorf("%w: rmk: a shard holds at most %d entries", iqkvs.ErrCapacity, int64(maxShardEntries))
		}
		off, keyLen, valLen, err := s.appendPair(key, next.Val)
		if err != nil {
			return nil, engine.Record{}, err
		}
		arn, err := s.publishArena()
		if err != nil {
			return nil, engine.Record{}, err
		}
		e.Off, e.KeyLen, e.ValLen = off, keyLen, valLen
		ng.arn = arn
	}

	switch class {
	case classStructural:
		vec, id, err := g.vec.Append(e)
		if err != nil {
			return nil, engine.Record{}, fmt.Errorf("%w: rmk: %w", iqkvs.ErrCapacity, err)
		}
		sid, ok := idFor(id)
		if !ok {
			return nil, engine.Record{}, fmt.Errorf("%w: rmk: the payload vector issued the identifier %d, which names no payload", iqkvs.ErrCorrupt, id)
		}
		x := g.idx
		switch {
		case x.full():
			// Rebuilding at the size the live entries want is what drops the
			// tombstones, so a shard churned at a steady size does not grow
			// for ever.
			if x, err = t.rehash(g, x.live+1); err != nil {
				return nil, engine.Record{}, err
			}
		default:
			x = x.clone()
		}
		x.place(h, sid)
		if t.ordered {
			// The key's place among the shard's keys is decided here, on the
			// write that changes the set of keys, so that no walk has to
			// decide it. This is the cost of the option, and it is paid only
			// by this class of write.
			ord, err := g.insertOrd(key, sid)
			if err != nil {
				return nil, engine.Record{}, err
			}
			ng.ord = ord
		}
		ng.idx, ng.vec = x, vec
		ng.entries = g.entries + 1
		ng.liveKeyBytes = g.liveKeyBytes + int64(len(key))
		ng.liveValBytes = g.liveValBytes + int64(len(next.Val))
		s.structural.Add(1)

	case classPayload, classMetadata:
		vec, err := g.vec.With(st.id, e)
		if err != nil {
			return nil, engine.Record{}, fmt.Errorf("%w: rmk: %w", iqkvs.ErrCorrupt, err)
		}
		ng.vec = vec
		old := int64(st.e.KeyLen) + int64(st.e.ValLen)
		// The key is the same key, so its bytes do not move: the entry names
		// the pair with one offset, so the old key's bytes become waste and
		// the new copy of them replaces the count that was already there.
		ng.liveValBytes = g.liveValBytes - int64(st.e.ValLen) + int64(len(next.Val))
		switch class {
		case classPayload:
			// The pair the entry named is now waste. The key is wasted along
			// with the value because the entry names both with one offset,
			// which is what makes it thirty-two bytes and pointer-free.
			ng.dead = g.dead + old
			s.payload.Add(1)
		default:
			s.metadata.Add(1)
		}
	}

	if next.Exp != 0 {
		s.widenExpiry(next.Exp)
	}
	stored := next
	stored.Ver = ng.rev
	return &ng, stored, nil
}

// remove takes a key out of the index, leaving its payload and its bytes to be
// reclaimed by the next compaction.
//
// The slot becomes a tombstone rather than an empty slot: emptying it would end
// the probe of every key whose sequence runs through it, and those keys would
// become unreachable while still occupying payload slots.
func (t *Table) remove(s *shard, g *generation, st site) (*generation, engine.Record, error) {
	ng := *g
	x := g.idx.clone()
	x.remove(st.pos)
	ng.idx = x
	if t.ordered {
		ord, err := g.withoutOrd(uint32(st.id))
		if err != nil {
			return nil, engine.Record{}, err
		}
		ng.ord = ord
	}

	old := int64(st.e.KeyLen) + int64(st.e.ValLen)
	ng.entries = g.entries - 1
	ng.liveKeyBytes = g.liveKeyBytes - int64(st.e.KeyLen)
	ng.liveValBytes = g.liveValBytes - int64(st.e.ValLen)
	ng.dead = g.dead + old
	ng.orphans = g.orphans + 1
	s.structural.Add(1)
	return &ng, engine.Record{}, nil
}

// appendPair appends a key and its value to the shard's arena buffer, adjacent
// and in that order, and returns the entry fields that name them.
//
// Both references are built before anything is copied, so a value this arena
// cannot represent leaves the buffer exactly as it was.
func (s *shard) appendPair(key, val string) (off uint64, keyLen, valLen uint32, err error) {
	start := uint64(len(s.buf))
	if _, err := arena.NewRef(start, len(key)); err != nil {
		return 0, 0, 0, err
	}
	if _, err := arena.NewRef(start+uint64(len(key)), len(val)); err != nil {
		return 0, 0, 0, err
	}
	s.buf = append(s.buf, key...)
	s.buf = append(s.buf, val...)
	// Both lengths are within arena.MaxLen, which the references above proved,
	// and that is far inside a uint32.
	//nolint:gosec // the references built above refused any length arena.MaxLen cannot name.
	return start, uint32(len(key)), uint32(len(val)), nil
}

// publishArena wraps the bytes written so far as an immutable arena.
//
// The slice is clamped to its length, so neither the arena nor a reader can
// reach the spare capacity the next write appends into. That clamp is the
// whole reason a writer may keep appending to one array while readers read the
// arenas published from it.
func (s *shard) publishArena() (*arena.Arena, error) {
	return arena.New(slices.Clip(s.buf))
}

// widenExpiry moves the shard's sweep hint back to cover a new expiry.
func (s *shard) widenExpiry(exp int64) {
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

// rehash rebuilds a generation's index at the size n entries want, dropping
// every tombstone.
//
// This is the one place a stored key is hashed again. The index keeps only a
// fingerprint, not the whole hash, because a slot is then eight bytes and
// eight of them share a cache line on the read path; the price is here, on a
// path that is already rebuilding the index.
func (t *Table) rehash(g *generation, n int) (*index, error) {
	x := newIndex(n)
	for _, sl := range g.idx.slots {
		if sl.id == idEmpty || sl.id == idDead {
			continue
		}
		e, ok := g.vec.Get(pages.ID(sl.id))
		if !ok {
			return nil, fmt.Errorf("%w: rmk: the index names payload %d, which the vector does not hold", iqkvs.ErrCorrupt, sl.id)
		}
		key, ok := g.keyBytes(e)
		if !ok {
			return nil, fmt.Errorf("%w: rmk: payload %d names bytes outside the arena", iqkvs.ErrCorrupt, sl.id)
		}
		x.place(t.hasher.Bytes(key), sl.id)
	}
	return x, nil
}

// publish stores a generation, rebuilding the shard first when it has
// accumulated enough waste to pay for the rebuild.
func (t *Table) publish(s *shard, g *generation) {
	if g.needsCompaction() {
		if compacted, ok := t.compact(s, g); ok {
			g = compacted
			s.compactions.Add(1)
		}
	}
	s.gen.Store(g)
	s.publications.Add(1)
}

// needsCompaction reports whether a shard is holding more waste than it is
// worth holding.
//
// Two triggers, because there are two kinds of waste and one does not imply
// the other. Bytes accumulate when values are overwritten; payload slots
// accumulate when keys are deleted, and a store deleting keys whose values are
// empty would otherwise grow its vector for ever without wasting a byte.
func (g *generation) needsCompaction() bool {
	if g.dead > compactFloorBytes && g.dead > g.liveKeyBytes+g.liveValBytes {
		return true
	}
	return g.orphans > compactFloorEntries && g.orphans > g.entries
}

// compact rebuilds a shard's three structures around its live entries only,
// returning false if it cannot, in which case the caller publishes what it
// had and nothing is lost but the reclamation.
//
// The old structures are untouched, so readers holding the current generation
// are unaffected and keep reading exactly what they were reading. This is
// where identifiers are renumbered, which is why an index and a vector from
// different generations must never be used together.
func (t *Table) compact(s *shard, g *generation) (*generation, bool) {
	buf := make([]byte, 1, int(g.liveKeyBytes+g.liveValBytes)+1)
	vec := newVector(t.pageSize)
	x := newIndex(int(g.entries))
	var ord []uint32
	if t.ordered {
		ord = make([]uint32, 0, len(g.ord))
	}

	// copy moves one entry into the structures being built, reporting whether
	// it could.
	copyEntry := func(id uint32) bool {
		e, ok := g.vec.Get(pages.ID(id))
		if !ok {
			return false
		}
		key, ok := g.keyBytes(e)
		if !ok {
			return false
		}
		_, vr, ok := g.refs(e)
		if !ok {
			return false
		}
		val, err := g.arn.Bytes(vr)
		if err != nil {
			return false
		}

		off := uint64(len(buf))
		if _, err := arena.NewRef(off+uint64(len(key)), len(val)); err != nil {
			return false
		}
		buf = append(buf, key...)
		buf = append(buf, val...)

		next, newID, err := vec.Append(pages.Entry{Off: off, Ver: e.Ver, Exp: e.Exp, KeyLen: e.KeyLen, ValLen: e.ValLen})
		if err != nil {
			return false
		}
		sid, ok := idFor(newID)
		if !ok {
			return false
		}
		vec = next
		x.place(t.hasher.Bytes(key), sid)
		if ord != nil {
			ord = append(ord, sid)
		}
		return true
	}

	switch {
	case t.ordered:
		// In key order, which renumbers the identifiers into key order too and
		// lays the arena out that way, so an ordered walk of a compacted shard
		// reads the arena forwards. Rebuilding the order is free here because
		// the run being copied is already sorted.
		for _, id := range g.ord {
			if !copyEntry(id) {
				return nil, false
			}
		}
	default:
		for _, sl := range g.idx.slots {
			if sl.id == idEmpty || sl.id == idDead {
				continue
			}
			if !copyEntry(sl.id) {
				return nil, false
			}
		}
	}

	arn, err := arena.New(slices.Clip(buf))
	if err != nil {
		return nil, false
	}
	// The buffer is replaced rather than truncated, because every arena this
	// shard has published is a prefix of the old array and a reader may still
	// be reading one.
	s.buf = buf
	return &generation{
		idx: x, vec: vec, arn: arn, ord: ord,
		entries: g.entries, liveKeyBytes: g.liveKeyBytes, liveValBytes: g.liveValBytes, rev: g.rev,
	}, true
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

	// Two passes: decide everything first, so that a rejected batch has changed
	// nothing. Applying as we go and unwinding afterwards would be visible to
	// readers in between, which is not atomicity.
	type planned struct {
		key   string
		h     uint64
		s     *shard
		cur   engine.Record
		found bool
		// present is what is physically in the slot, which differs from found
		// on an entry whose deadline has passed and which no sweep has reached.
		present bool
		next    engine.Record
		action  engine.Action
	}
	plan := make([]planned, len(keys))

	for i, k := range keys {
		s := t.shardFor(hs[i])
		g := s.gen.Load()
		st := g.find(hs[i], k)

		var (
			cur   engine.Record
			found bool
		)
		present := st.found
		if st.found && !expired(st.e, now) {
			cur, found = g.record(st.e)
		}
		// A later key in the batch must see what an earlier one did, or a batch
		// touching the same key twice behaves differently from two writes. The
		// physical view is replayed with it, so the second write of one key
		// reports the slot the first one filled.
		for j := range i {
			if plan[j].key != k {
				continue
			}
			switch plan[j].action {
			case engine.ActionSet:
				cur, found, present = plan[j].next, true, true
			case engine.ActionDelete:
				cur, found, present = engine.Record{}, false, false
			case engine.ActionNone:
			}
		}

		next, action, err := fn(i, cur, found, present)
		if err != nil {
			return results, err
		}
		plan[i] = planned{key: k, h: hs[i], s: s, cur: cur, found: found, present: present, next: next, action: action}
	}

	// One generation per touched shard, advanced key by key and published
	// once, so an atomic batch is one publication per shard however many keys
	// it touches. A plain batch is not: it returned above, through
	// [Table.Update] once per key, so it publishes once per key and costs
	// exactly what those keys cost written one at a time. The two are one call
	// with a flag, so it is worth saying which of them this is.
	working := make(map[*shard]*generation, len(order))
	marks := make(map[*shard]int, len(order))
	for _, p := range plan {
		if _, ok := working[p.s]; !ok {
			working[p.s] = p.s.gen.Load()
			marks[p.s] = len(p.s.buf)
		}
	}

	for i, p := range plan {
		results[i] = engine.Result{Action: p.action, Prev: p.cur, PrevFound: p.found, PrevPresent: p.present}
		if p.action == engine.ActionNone {
			continue
		}
		g := working[p.s]
		ng, stored, err := t.apply(p.s, g, p.h, p.key, g.find(p.h, p.key), p.next, p.action)
		if err != nil {
			// Nothing has been published, so rewinding every arena this batch
			// appended to leaves the table exactly as the batch found it.
			for s, mark := range marks {
				s.buf = s.buf[:mark]
			}
			return results, err
		}
		working[p.s] = ng
		results[i].Next = stored
	}

	for s, g := range working {
		if g == s.gen.Load() {
			continue
		}
		t.publish(s, g)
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
// The order is bytewise across the whole table when the table was built
// ordered, and slot order within a shard otherwise. Either way one generation
// is taken per shard, and a generation is a fixed set of entries, so a walk
// sees a snapshot of each shard even while it is being written and is not one
// instant across shards. Ordering is the promise this option makes; the walk
// being one instant is a different promise and is not made.
func (t *Table) Range(now int64, fn func(string, engine.Record) bool) {
	if t.ordered {
		// Every generation is taken before the merge begins, because the merge
		// needs all of them at once. It is the same one load per shard a
		// snapshot takes.
		gens := make([]*generation, len(t.shards))
		for i := range t.shards {
			gens[i] = t.shards[i].gen.Load()
		}
		mergeOrdered(gens, now, fn)
		return
	}
	for i := range t.shards {
		if !t.shards[i].gen.Load().rangeLive(now, fn) {
			return
		}
	}
}

// rangeLive visits every live entry of one generation, reporting whether it
// finished.
//
// The order is slot order, which is neither insertion nor bytewise order, and
// it changes when the index is rebuilt. An ordered table walks
// [mergeOrdered] instead and never reaches here.
func (g *generation) rangeLive(now int64, fn func(string, engine.Record) bool) bool {
	for _, sl := range g.idx.slots {
		if sl.id == idEmpty || sl.id == idDead {
			continue
		}
		e, ok := g.vec.Get(pages.ID(sl.id))
		if !ok || expired(e, now) {
			continue
		}
		key, ok := g.keyString(e)
		if !ok {
			continue
		}
		r, ok := g.record(e)
		if !ok {
			continue
		}
		if !fn(key, r) {
			return false
		}
	}
	return true
}

// Len returns the number of entries, expired ones included.
func (t *Table) Len() int64 {
	var n int64
	for i := range t.shards {
		n += t.shards[i].gen.Load().entries
	}
	return n
}

// Bytes returns the bytes of keys and of values held, counted apart.
//
// Each shard's pair comes from one published generation, so the two halves of
// a shard's answer belong to the same instant of that shard. Across shards they
// do not, for the reason [Table.Len] gives.
func (t *Table) Bytes() (keys, values int64) {
	for i := range t.shards {
		g := t.shards[i].gen.Load()
		keys += g.liveKeyBytes
		values += g.liveValBytes
	}
	return keys, values
}

// Clear removes every entry.
func (t *Table) Clear() {
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.Lock()
		// The revision counter carries over, so that a key written after the
		// clear still outranks the same key written before it.
		s.reset(0, t.pageSize, s.gen.Load().rev)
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

// SweepShard reclaims expired entries from one shard.
func (t *Table) SweepShard(idx int, now int64, budget int, onExpire func(string, engine.Record)) (int, int64) {
	s := &t.shards[idx]

	// The cheap path: nothing in this shard expires, or nothing has expired
	// yet, so there is no need to lock it or walk it.
	if minExp := s.minExp.Load(); minExp == 0 || minExp > now {
		return 0, minExp
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	g := s.gen.Load()
	var (
		due              []int
		keyGone, valGone int64
		next             int64
	)
	for i, sl := range g.idx.slots {
		if sl.id == idEmpty || sl.id == idDead {
			continue
		}
		e, ok := g.vec.Get(pages.ID(sl.id))
		if !ok || e.Exp == 0 {
			continue
		}
		if expired(e, now) && len(due) < budget {
			due = append(due, i)
			keyGone += int64(e.KeyLen)
			valGone += int64(e.ValLen)
			continue
		}
		// Everything still pending, and everything the budget did not reach,
		// decides when the sweeper should come back.
		if next == 0 || e.Exp < next {
			next = e.Exp
		}
	}

	if len(due) == 0 {
		s.minExp.Store(next)
		return 0, next
	}

	// One rebuild of the index for the whole sweep, rather than one per entry,
	// and one rebuild of the order beside it.
	ng := *g
	x := g.idx.clone()
	var dropped map[uint32]struct{}
	if t.ordered {
		dropped = make(map[uint32]struct{}, len(due))
	}
	for _, pos := range due {
		if onExpire != nil {
			if e, ok := g.vec.Get(pages.ID(x.slots[pos].id)); ok {
				if key, ok := g.keyString(e); ok {
					if r, ok := g.record(e); ok {
						onExpire(key, r)
					}
				}
			}
		}
		if dropped != nil {
			dropped[x.slots[pos].id] = struct{}{}
		}
		x.remove(pos)
	}
	ng.idx = x
	if dropped != nil {
		ng.ord = g.withoutOrdSet(dropped)
	}
	ng.entries = g.entries - int64(len(due))
	ng.liveKeyBytes = g.liveKeyBytes - keyGone
	ng.liveValBytes = g.liveValBytes - valGone
	ng.dead = g.dead + keyGone + valGone
	ng.orphans = g.orphans + int64(len(due))
	s.structural.Add(1)
	t.publish(s, &ng)
	s.minExp.Store(next)
	return len(due), next
}

// ExpireKeys removes the named entries whose deadline has really passed.
//
// One rebuild of the index for the batch rather than one per key, which is why
// the shard is named rather than worked out per key: the index is immutable, so
// every publication clones it, and a pass that published per reclaimed key
// would pay that clone per key.
//
// The shard's earliest pending expiry is deliberately left alone; see
// [engine.Engine.ExpireKeys] for why an early hint is the safe direction.
func (t *Table) ExpireKeys(shard int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	s := &t.shards[shard]

	s.mu.Lock()
	defer s.mu.Unlock()

	g := s.gen.Load()
	var (
		due              []site
		keyGone, valGone int64
	)
	for _, k := range keys {
		st := g.find(t.hasher.String(k), k)
		if !st.found || st.e.Exp == 0 || !expired(st.e, now) {
			continue
		}
		due = append(due, st)
		keyGone += int64(st.e.KeyLen)
		valGone += int64(st.e.ValLen)
	}
	if len(due) == 0 {
		return 0
	}

	ng := *g
	x := g.idx.clone()
	var dropped map[uint32]struct{}
	if t.ordered {
		dropped = make(map[uint32]struct{}, len(due))
	}
	for _, st := range due {
		if onExpire != nil {
			if key, ok := g.keyString(st.e); ok {
				if r, ok := g.record(st.e); ok {
					onExpire(key, r)
				}
			}
		}
		if dropped != nil {
			dropped[x.slots[st.pos].id] = struct{}{}
		}
		x.remove(st.pos)
	}
	ng.idx = x
	if dropped != nil {
		ng.ord = g.withoutOrdSet(dropped)
	}
	ng.entries = g.entries - int64(len(due))
	ng.liveKeyBytes = g.liveKeyBytes - keyGone
	ng.liveValBytes = g.liveValBytes - valGone
	ng.dead = g.dead + keyGone + valGone
	ng.orphans = g.orphans + int64(len(due))
	s.structural.Add(1)
	t.publish(s, &ng)
	return len(due)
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
		Name: "immutable index over paged payloads in an arena",
		// Slot order is not key order, and the index is rebuilt around a hash,
		// so this is true only when the table was asked to keep a second,
		// ordered view of its identifiers and pays for it on every write that
		// changes the set of keys. When it is true it is true of every walk:
		// [Table.Range] and a snapshot's walk both merge the shards' sorted
		// runs, so the order holds across shards and holds while a write is in
		// flight.
		Ordered: t.ordered,
		// The three structures are one immutable generation behind one
		// pointer, so a snapshot is one load per shard.
		Snapshot: true,
		// Range walks shard by shard, and a write to a shard it has already
		// passed will not be seen. That is not one instant.
		RangeIsConsistent: false,
		// This table publishes one partition at a time, so a reader walking
		// between two publications sees the earlier ones changed and the
		// later ones not. The batch is still indivisible against other
		// writers; it is readers it is not isolated from.
		BatchIsolated: false,
		// This is the design's headline claim. An index slot is two integers,
		// a payload entry is an offset, two lengths, a revision and an expiry,
		// and a key and a value are byte ranges: there is no pointer anywhere
		// that scales with the number of entries. What remains is one pointer
		// per payload page in the vector's spine, which is a sixty-fourth of a
		// pointer per entry at the smallest page size and a five-hundred-and-
		// twelfth at the largest, and a handful more per shard.
		// TestEntriesHoldNoPointers proves the per-entry number with reflect
		// rather than asserting it, because this number is the design's
		// headline claim.
		GCPointersPerEntry: 1 / float64(t.pageSize),
		MaxEntries:         int64(len(t.shards)) * maxShardEntries,
	}
}

// Stats adds this table's counters to a snapshot.
func (t *Table) Stats(dst *iqkvs.Stats) {
	var publications, structural, payload, metadata, compactions uint64
	var indexBytes, arenaBytes, waste int64
	for i := range t.shards {
		s := &t.shards[i]
		publications += s.publications.Load()
		structural += s.structural.Load()
		payload += s.payload.Load()
		metadata += s.metadata.Load()
		compactions += s.compactions.Load()

		g := s.gen.Load()
		indexBytes += g.idx.bytes()
		arenaBytes += int64(g.arn.Size())
		waste += g.dead
	}
	// Publications counts what was stored; the three class counters count
	// writes. They differ for a batch, which applies many writes to one shard
	// and publishes it once. That is the point of reporting both.
	//
	// The three classes are reported separately because that is the claim this
	// design makes, and a reader that cannot tell a payload write from a
	// metadata write cannot tell whether a benchmark exercised the expensive
	// one at all. A workload whose writes store bytes that are already stored
	// reads here as metadata writes and an arena that never grew.
	dst.Publications = publications
	dst.StructuralPublications = structural
	dst.PayloadPublications = payload
	dst.MetadataPublications = metadata
	dst.Compactions = compactions
	dst.IndexBytes = indexBytes
	dst.ArenaBytes = arenaBytes
	dst.ArenaWaste = waste
	dst.GCPointersPerEntry = t.Traits().GCPointersPerEntry
}

// Close releases the table.
func (t *Table) Close() {}

// Snapshot returns a point-in-time view.
//
// It is one atomic load per shard, and each load takes the index, the vector
// and the arena together, because they are one immutable generation, so there
// is nothing to copy.
//
// Every shard's writer lock is held until the last pointer is in hand, as
// [engine.Snapshotter] requires. A writer can therefore wait on shards it is
// not writing to; readers take no lock and wait for nothing.
func (t *Table) Snapshot() engine.Snapshot {
	published := make([]*generation, len(t.shards))
	for i := range t.shards {
		t.shards[i].mu.Lock()
		published[i] = t.shards[i].gen.Load()
	}
	for i := range t.shards {
		t.shards[i].mu.Unlock()
	}
	return &snapshot{gens: published, shards: len(t.shards), ordered: t.ordered}
}

// snapshot is a fixed set of generations, one per shard.
type snapshot struct {
	gens   []*generation
	shards int
	// ordered is the table's [Config.Ordered], carried in so that a snapshot
	// walks in the order the traits the caller read promised.
	ordered bool
}

// Get returns the record for a key as of the snapshot.
func (s *snapshot) Get(h uint64, key string, now int64) (engine.Record, bool) {
	if s.gens == nil {
		return engine.Record{}, false
	}
	g := s.gens[ihash.Shard(h, s.shards)]
	st := g.find(h, key)
	if !st.found || expired(st.e, now) {
		return engine.Record{}, false
	}
	return g.record(st.e)
}

// Range visits every live entry as of the snapshot, in bytewise key order when
// the table is ordered.
//
// This walk really is one instant, because the generations were all taken
// before the snapshot was returned. That is a property of the snapshot and not
// of the ordering.
func (s *snapshot) Range(now int64, fn func(string, engine.Record) bool) {
	if s.ordered {
		mergeOrdered(s.gens, now, fn)
		return
	}
	for _, g := range s.gens {
		if !g.rangeLive(now, fn) {
			return
		}
	}
}

// Len returns the number of entries in the snapshot.
func (s *snapshot) Len() int64 {
	var n int64
	for _, g := range s.gens {
		n += g.entries
	}
	return n
}

// Release drops the view.
//
// A snapshot holds a generation of every shard, and a generation holds its
// arena, so a snapshot kept for a long time on a store that is being written
// to keeps every superseded arena alive. That is the retention hazard, seen
// from the side that causes it.
func (s *snapshot) Release() { s.gens = nil }

var (
	_ engine.Engine      = (*Table)(nil)
	_ engine.Snapshotter = (*Table)(nil)
)
