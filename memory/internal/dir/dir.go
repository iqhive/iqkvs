// Package dir implements the directory-of-segments tables: RM-C and RM-D in the
// design's register.
//
// RM-B rebuilds a whole shard's map on every write, so its write cost is the
// shard's size and the only way to make a write cheaper is to add shards, which
// adds locks and memory without bound. This package splits the keyspace far
// finer than the shard count instead. Each shard publishes a directory, a slice
// of many small immutable segments behind one atomic pointer. A write clones the
// one segment it touches, clones the directory's pointer slice, replaces that
// one entry and publishes the new directory. Every segment the write did not
// touch is shared with the generation before it, so the copying is bounded by
// the segment size rather than by the shard size.
//
// A read is one atomic load, one index into the directory and one lookup in a
// segment. Nothing is locked and nothing shared is written, exactly as in RM-B,
// at the price of one more indirection.
//
// Both candidates are here because they differ only in the segment type, and
// building them together is the only way the comparison measures the segment
// rather than the engine around it. [New] gives segments that are plain Go maps,
// which is RM-D. [NewSwiss] gives segments that are SWAR-probed open-addressed
// tables, which is RM-C.
//
// # What this design gives up
//
// The directory clone. A write no longer copies the shard, but it does copy the
// shard's whole directory, and the directory grows with the store. A store of a
// hundred thousand entries over sixty-four shards gives each shard a few dozen
// segments, and cloning that is lost in the noise beside the segment copy. The
// same store holding a hundred million entries gives each shard tens of
// thousands of segments, half a mebibyte of pointers copied and allocated on
// every single write, and at that size the directory clone is what a write
// costs. That is the crossover this candidate exists to locate, it moves with
// SegmentSize, and it is why that knob is documented rather than tuned in
// secret. The directory holds interface values, two words each, because the
// segment implementation is chosen at construction, so the clone is twice the
// size a concrete segment type would need.
//
// The read indirection. RM-B loads a pointer and looks a key up. This loads a
// pointer, indexes a slice that may not be in cache, and makes an indirect call
// the compiler cannot inline. On a store whose working set already misses cache
// that is one extra miss on every read.
//
// Growth. The directory widens on the write that takes a shard past its segment
// count times SegmentSize, and it doubles the segment count to do the widening,
// so the count of entries that brings on the next one doubles with it. A shard
// that starts with one segment therefore widens as it passes SegmentSize, then
// as it passes twice SegmentSize, then four times, then eight; it does not widen
// at three times, and a reader who takes the first two widenings for one per
// multiple of the occupancy has the schedule wrong from the third onwards.
// Widening redistributes every entry in the shard, rehashing every key because
// neither segment type gives its stored hashes back. One write in every power of
// two therefore pays for the whole shard, so the write latency distribution has
// a tail that RM-B does not have. RM-B has no tail because every one of its
// writes is already the worst case. The tail does not go away at the large end
// of the occupancy this knob is swept over. It arrives half as often after each
// widening as before it, because the entries needed to bring on the next one
// have doubled, and it lays out a shard that has doubled, so each widening
// carries twice as many entries as the one before less the one that paid for it.
// That is the schedule read off the arithmetic and not a measurement.
// TestTheConfiguredOccupancyDecidesWhenTheDirectoryWidens holds the first two
// widenings at every occupancy the sweep names, and
// TestADirectoryWideningRehashesTheWholeShard measures what a widening costs and
// drives the schedule past the point where one per doubling and one per multiple
// of the occupancy part company, which is the third: three widenings at
// DefaultSegmentSize, which is the store a caller who configures nothing gets
// and is not one of the sweep's sizes, four at an occupancy small enough to
// reach them, three at a small one, and one at the largest occupancy swept,
// where a further widening would be the same arithmetic at the price of laying
// that shard out again. Both derive their
// arithmetic from wideningAt, which states the rule once. An atomic batch is
// published as one generation, so it widens once to whatever its keys need
// rather than once per doubling. A plain batch is not: it is applied key by key,
// through the same path a single write takes, so it widens once per doubling and
// costs exactly what those keys cost written one at a time.
// TestOnlyAnAtomicBatchWidensOnceForAllOfItsKeys holds both, on both segment
// types.
//
// The count the rule is applied to is what the shard physically holds, and not
// what a walk of it would visit. An entry whose deadline has passed and which no
// sweep has reached is invisible to every operation and is still occupying its
// slot, so it brings the next widening on exactly as a live entry does: a shard
// filled with entries that all expired long ago widens on the same schedule as
// one filled with live ones, while a walk of it visits nothing. That is the
// count to size a store against, because it is the one the directory grows for,
// and the gap between it and what a caller can see is what the sweeper has yet
// to reclaim.
// TestTheDirectoryWidensOnWhatTheShardHoldsAndNotOnWhatAWalkSees holds it.
//
// Memory. Many small segments cost more than one big map for the same entries:
// each carries its own header and its own spare capacity. The directory itself
// is 16 bytes per segment per generation, and every superseded generation stays
// alive as long as a reader or a snapshot holds it. SegmentSize does not add to
// that on its own, because it says when the directory widens rather than how
// much to allocate: a table built for a large occupancy and left empty holds
// empty segments. ExpectedEntries is what asks for room in advance.
//
// Ordering and consistency. Range visits shards one after another, so a write to
// a shard it has already passed is invisible to it. Within a shard it walks one
// published directory and therefore one instant, but across shards it does not,
// and Traits reports the weaker of the two because that is what a caller can
// rely on. Keys come back in no order at all.
//
// What it does not give up: a value that is handed out may be kept, because
// stored values are immutable strings; a write is visible to every later read,
// because publication is a release store the reader's load acquires; and Range
// cannot miss a key that was present throughout, because the directory it walks
// is a generation that no writer will ever modify.
package dir

import (
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// DefaultSegmentSize is the segment occupancy the directory grows to keep.
//
// It is the middle of the trade this design exists to expose. A larger segment
// copies more on every write, because a write clones the whole segment, and
// costs less on every read, because the directory it walks is smaller and more
// of it stays in cache. A smaller segment makes the copy cheap and the
// directory large, until cloning the directory costs more than shrinking the
// segment saved.
//
// A write copies one segment and one directory, so its cost is roughly the
// segment size plus the shard's entries divided by it, and the sum is smallest
// near the square root of the shard's size weighted by what a copied entry
// costs against a copied pointer. For shards holding between a thousand and a
// million entries that optimum runs from the tens to the low hundreds, and
// sixty-four sits in the middle of it while also being a whole number of swiss
// groups. It is a starting point for the bake-off to move, not a measured
// answer, which is why it is a named constant and an option rather than a
// literal buried in the constructor.
const DefaultSegmentSize = 64

// cacheLine is the line size this package packs its shards against.
const cacheLine = 64

// segmentRefBytes is what one directory entry costs: an interface value, which
// is a type word and a data word on every 64-bit machine this module supports.
const segmentRefBytes = 16

// segmentRefPointers is what one directory entry costs the collector.
//
// It is two rather than one because a directory entry is an interface value,
// and the collector traces the type word as well as the data word. Reporting
// one was the first half of a trait that made RM-C and RM-D look identical to
// the collector when the difference between them is the only reason the pairing
// exists.
const segmentRefPointers = segmentRefBytes / 8

// entryPointers is what the collector traces per stored entry, in either
// segment type: the key's data pointer and the stored value's.
const entryPointers = 2

// meanOccupancyShare is the share of the configured segment size a segment
// actually holds once a shard has been filled.
//
// A per-segment cost has to be divided by what a segment holds, not by what it
// is configured to hold, and those are not the same number here. The directory
// doubles when the mean occupancy passes SegmentSize, so occupancy sweeps from
// half of SegmentSize just after a doubling to all of it just before the next,
// and three quarters is the mean of that sweep. Dividing by SegmentSize itself
// would quote the fullest instant of the cycle as the steady state and
// understate the per-segment term by a third.
// TestSegmentsHoldTheShareTheTraitAmortisesOver fills a table and measures it.
const meanOccupancyShare = 0.75

// maxSegmentSize bounds the configured segment occupancy.
//
// A segment this large is already the whole cost of a write, so a directory of
// them buys nothing that RM-B does not, and the bound keeps the growth
// arithmetic below well inside an int64 whatever a caller passes.
//
// A larger value is refused rather than reduced. Reducing it would build a
// table that keeps an occupancy the caller did not name, with nothing in the
// configuration, the traits or an error to say so, and the trait this table
// reports divides by the occupancy, so a silent reduction would also make the
// collector column it feeds describe a table nobody asked for.
const maxSegmentSize = 1 << 24

// maxSegments bounds a shard's directory.
//
// Doubling for ever would eventually make the directory clone the whole cost of
// a write and the directory itself larger than the entries it indexes. Past this
// point segments are allowed to grow instead, which degrades towards RM-B's
// behaviour rather than towards something worse. A million segments a shard is
// 16 mebibytes of directory, which is already far past the point where a
// different engine is the right answer.
const maxSegments = 1 << 20

// Config configures a directory table.
type Config struct {
	// Shards is the number of independently locked partitions. Writers to
	// different shards never wait for each other, and a shard is the unit the
	// sweeper reclaims.
	Shards int
	// Hasher supplies the hash. A nil hasher means a randomly seeded one.
	Hasher ihash.Hasher
	// ExpectedEntries sizes the directories at construction, so that a store
	// being filled does not pay for a doubling per power of two on the way up.
	ExpectedEntries int
	// SegmentSize is the mean segment occupancy the directory grows to keep. A
	// larger segment copies more per write and costs less per read, because the
	// directory it walks is smaller. Zero means [DefaultSegmentSize].
	//
	// It is an occupancy and not a capacity hint: it says when the directory
	// widens, and it does not on its own make the table allocate for that many
	// entries. ExpectedEntries is the field that sizes a store at construction.
	// A negative value, or one past what a directory can keep, is refused
	// rather than quietly turned into something else.
	SegmentSize int
}

// directory is one shard's published generation.
//
// It carries its own totals rather than leaving them in atomic counters beside
// it, because a generation is a consistent view and its size is part of that
// view: a snapshot taken from it reports what it actually holds, with no
// possibility of the count belonging to a different generation than the entries.
type directory struct {
	// segs holds the segments, always a power of two in length so that the
	// index is a mask rather than a division.
	segs []segment
	// mask turns a hash into a segment index.
	mask uint64
	// n is the number of entries, including any that have expired but have not
	// yet been swept.
	n int64
	// keyBytes and valBytes are the bytes of keys and of values held, counted
	// apart because the front end reports them as two numbers; see
	// [engine.Engine.Bytes]. They travel with the generation for the reason n
	// does: a size read from somewhere else could belong to a directory the
	// caller never saw.
	keyBytes int64
	valBytes int64
}

// index returns the segment a key with hash h belongs to.
//
// It takes the bits just above the shard's. The shard index comes from the top
// of the high half by multiply-shift, and both segment types index their own
// slots from the low half, so the middle bits are the only ones no other
// consumer of this hash is already using. Sharing bits would put every key of a
// shard into a handful of its segments.
func (d *directory) index(h uint64) uint64 { return (h >> 32) & d.mask }

// shard is one independently written partition.
//
// The published pointer sits alone on its cache line. Readers load it on every
// operation, so if it shared a line with the writer's mutex or counters, each
// write would invalidate that line on every core that was reading and the read
// path's freedom from shared writes would be lost to a neighbouring field.
type shard struct {
	// A whole line of padding, so that whatever the allocator placed before the
	// shards cannot share a line with the first one's published pointer.
	_ [cacheLine]byte

	// dir is the published generation. Readers load it and nothing else.
	dir atomic.Pointer[directory]
	_   [cacheLine - 8]byte

	// The writer's fields, together on their own line, so that a write
	// invalidates one line rather than several.

	// mu serialises writers. Readers never take it.
	mu sync.Mutex

	// rev allocates revisions for this shard's keys. It is written only under
	// mu and read nowhere else, so it needs no atomic.
	rev uint64

	// minExp is the earliest expiry in this shard, or zero if nothing expires.
	// It lets the sweeper skip a shard without walking it, which is what makes
	// sweeping affordable when most entries are permanent. It lives here rather
	// than in the directory because correcting it after a sweep would otherwise
	// force a publication that changed nothing else.
	minExp atomic.Int64

	// publications counts the directories this shard has published, which is
	// the cost of this design made visible.
	publications atomic.Uint64

	// resizes counts the directory widenings, each of which rebuilt every
	// segment in this shard. A widening that covers several doublings at once
	// counts as the one rebuild it is, because this counter exists to explain
	// latency outliers and one rebuild is one outlier.
	resizes atomic.Uint64

	// Trailing padding, so that a shard occupies whole cache lines and the next
	// one starts on a fresh line. Without it two shards share a line and two
	// goroutines writing unrelated keys contend for it as surely as if they
	// shared a lock. TestShardFitsWholeCacheLines keeps the arithmetic honest.
	_ [cacheLine - (8+8+8+8+8)%cacheLine]byte
}

// Table is a sharded copy-on-write directory of segments.
type Table struct {
	shards []shard
	hasher ihash.Hasher

	// onChange is the front end's publication hook. It is called from inside
	// the section a change is applied in, because the order a subscriber needs
	// only exists in there; see [engine.ChangeHook]. Nil when nothing is
	// subscribed to the table, which is a plain field rather than an atomic
	// because it is installed before the table is shared.
	onChange engine.ChangeHook
	newSeg   func(hint int) segment
	segSize  int
	// initial is the segment count a shard starts with and returns to on Clear.
	initial int
	// initialHint is what one of those segments is built to hold, which is what
	// ExpectedEntries says a shard will put in it and not the occupancy at
	// which the directory doubles. The two are different numbers and using the
	// occupancy here made a table allocate for a full segment per shard before
	// it held anything: at the top of the range this knob is swept across that
	// is hundreds of megabytes of empty table, and because a write clones the
	// segment it touches, every write in the store's early life would clone
	// that emptiness as well.
	initialHint int
	// segPointers is how many words the collector traces per segment: the
	// directory's interface value, plus whatever the segment type's own
	// structure adds on top of it. It is asked of the segment type at
	// construction rather than assumed equal for both, because it is the only
	// garbage-collector difference between RM-C and RM-D and therefore the one
	// number in Traits that must not be shared by the shared code.
	segPointers int
	name        string
}

// New returns a directory table whose segments are plain Go maps, which is RM-D.
func New(cfg Config) *Table {
	return newTable(cfg, "directory of copy-on-write map segments", newMapSeg)
}

// NewSwiss returns a directory table whose segments are swiss tables, which is
// RM-C.
func NewSwiss(cfg Config) *Table {
	return newTable(cfg, "directory of copy-on-write swiss segments", newSwissSeg)
}

// newTable builds a table around one segment implementation.
//
// The two constructors differ in nothing else, which is the point: a difference
// the bake-off measures between RM-C and RM-D is a difference between the
// segments and cannot be a difference between two engines.
func newTable(cfg Config, name string, newSeg func(int) segment) *Table {
	shards := cfg.Shards
	if shards <= 0 {
		shards = 64
	}
	segSize := cfg.SegmentSize
	switch {
	case segSize == 0:
		segSize = DefaultSegmentSize
	case segSize < 0:
		panic("iqkvs: dir: SegmentSize must not be negative")
	case segSize > maxSegmentSize:
		// Refused rather than reduced: see [maxSegmentSize]. A caller whose
		// number was quietly lowered has a table keeping an occupancy they
		// never named and nothing anywhere to tell them so.
		panic("iqkvs: dir: SegmentSize is past the largest occupancy a directory keeps")
	}
	h := cfg.Hasher
	if h == nil {
		h = ihash.NewMaphash()
	}

	t := &Table{
		shards:  make([]shard, shards),
		hasher:  h,
		newSeg:  newSeg,
		segSize: segSize,
		// One throwaway segment, built once here, so that the collector cost of
		// a segment comes from the segment type rather than from a number
		// copied into this file. It is asked about the size the directory
		// actually builds its segments with, because a map segment's structure
		// depends on that and a swiss segment's does not. Nothing on the read
		// or the write path reads this field.
		segPointers: segmentRefPointers + newSeg(0).gcPointers(segSize),
		name:        name,
	}
	perShard := 0
	if cfg.ExpectedEntries > 0 {
		perShard = cfg.ExpectedEntries/shards + 1
	}
	t.initial = segmentsFor(1, int64(perShard), segSize)
	// Divided by the segments it is spread over, so that a shard expecting
	// nothing builds segments that hold nothing. A segment that fills past its
	// hint grows itself, which costs one rebuild of a segment and never a
	// rehash of the shard.
	t.initialHint = perShard / t.initial
	for i := range t.shards {
		t.shards[i].dir.Store(t.emptyDirectory())
	}
	return t
}

// segmentsFor returns the power-of-two segment count that holds n entries at
// the configured occupancy, never fewer than the count a directory already has.
//
// It counts all the way up rather than one doubling at a time because a single
// batch can add more entries than several doublings would cover, and a
// directory that grew by one doubling per publication would then keep an
// occupancy many times the configured one until enough further writes had
// arrived to double it away. Each of those writes would rehash the shard, so
// the arrears are paid at the worst price there is.
//
// This is a function rather than a table because a table of sizes would be
// package-level mutable state in all but name, and because the answer is three
// instructions.
func segmentsFor(have int, n int64, segSize int) int {
	segs := max(have, 1)
	for segs < maxSegments && n > int64(segs)*int64(segSize) {
		segs *= 2
	}
	return segs
}

// emptyDirectory returns a directory of empty segments.
func (t *Table) emptyDirectory() *directory {
	d := &directory{
		segs: make([]segment, t.initial),
		//nolint:gosec // t.initial is a power of two bounded by maxSegments.
		mask: uint64(t.initial - 1),
	}
	for i := range d.segs {
		d.segs[i] = t.newSeg(t.initialHint)
	}
	return d
}

// Hash returns the hash of a key.
func (t *Table) Hash(key string) uint64 { return t.hasher.String(key) }

func (t *Table) shardFor(h uint64) *shard { return &t.shards[ihash.Shard(h, len(t.shards))] }

// Get returns the record for a key.
//
// This is the whole read path: one atomic load, one mask, one indirect call into
// a segment and one comparison against the expiry. Nothing is written and
// nothing is locked, so readers never interfere with each other.
func (t *Table) Get(h uint64, key string, now int64) (engine.Record, bool) {
	d := t.shardFor(h).dir.Load()
	r, ok := d.segs[d.index(h)].get(h, key)
	if !ok || r.Expired(now) {
		return engine.Record{}, false
	}
	return r, true
}

// mutation is the next generation of one shard's directory, under construction.
//
// It clones a segment the first time it is touched and not again, so that a
// batch writing several keys into one segment copies that segment once. The
// first index is held in a field and only a second distinct one allocates a map,
// because the overwhelmingly common case is a single-key write and an allocation
// there would be paid on every write in the store's life.
type mutation struct {
	dir   *directory
	first uint64
	held  bool
	more  map[uint64]struct{}
}

// begin starts a new generation from a published one.
func begin(published *directory) mutation {
	next := *published
	next.segs = slices.Clone(published.segs)
	return mutation{dir: &next}
}

// segment returns the segment at idx, ready to be written to.
func (m *mutation) segment(idx uint64) segment {
	if m.held && m.first == idx {
		return m.dir.segs[idx]
	}
	if _, ok := m.more[idx]; ok {
		return m.dir.segs[idx]
	}

	// The clone is what keeps the published generation immutable, which is the
	// whole correctness argument of this engine.
	m.dir.segs[idx] = m.dir.segs[idx].clone()
	switch {
	case !m.held:
		m.held, m.first = true, idx
	case m.more == nil:
		m.more = map[uint64]struct{}{idx: {}}
	default:
		m.more[idx] = struct{}{}
	}
	return m.dir.segs[idx]
}

// set writes a record and keeps the generation's totals right.
//
// It takes the entry as it physically was, not as it looked after expiry
// filtering. An expired entry still occupies its slot and its bytes, so counting
// a write over one as an insertion would leak both counters a little on every
// expiry, and a store that has been running for a week would report a size that
// no operation could explain.
func (m *mutation) set(idx, h uint64, key string, next, prev engine.Record, present bool) {
	m.segment(idx).put(h, key, next)
	m.dir.valBytes += int64(len(next.Val))
	if present {
		m.dir.valBytes -= int64(len(prev.Val))
		return
	}
	m.dir.keyBytes += int64(len(key))
	m.dir.n++
}

// remove deletes an entry that is physically present.
func (m *mutation) remove(idx, h uint64, key string, prev engine.Record) {
	m.segment(idx).del(h, key)
	m.dir.keyBytes -= int64(len(key))
	m.dir.valBytes -= int64(len(prev.Val))
	m.dir.n--
}

// noteExpiry moves the shard's expiry hint earlier if this entry expires sooner
// than anything the shard already knows about.
//
// The hint may be earlier than the true minimum once entries are deleted, which
// costs a wasted sweep and never a missed one, and that asymmetry is the whole
// reason a hint is affordable. Every writer to it holds the shard's mutex, so
// the load and the store need no compare-and-swap between them; the field is
// atomic for the sweeper, which reads it without the mutex to decide whether it
// needs one at all.
func (s *shard) noteExpiry(exp int64) {
	if exp == 0 {
		return
	}
	if cur := s.minExp.Load(); cur == 0 || exp < cur {
		s.minExp.Store(exp)
	}
}

// publish installs a generation, growing the directory first if the entries have
// outgrown it.
//
// The grown directory is the one the entries need and not the next size up. A
// single write can only ever outgrow the directory by one doubling, but an
// atomic batch applies every one of its keys into one generation before it is
// published, so an atomic batch of thousands into a young shard outgrows it by
// many. A plain batch arrives here once per key, having taken [Table.Update] for
// each of them, so it is the single-write case repeated and never the other
// one. Growing once per
// publication left such a shard at many times the occupancy it was configured
// to keep, and the reads and writes that followed paid for it until enough
// further writes had doubled the arrears away one rehash at a time.
func (t *Table) publish(s *shard, m *mutation) {
	d := m.dir
	if segs := segmentsFor(len(d.segs), d.n, t.segSize); segs != len(d.segs) {
		d = t.grow(d, segs)
		s.resizes.Add(1)
	}
	s.dir.Store(d)
	s.publications.Add(1)
}

// grow widens a directory to segs segments and redistributes every entry into
// it.
//
// It rehashes every key, because neither segment type hands back the hashes it
// stored, and storing a hash beside every record to avoid this would cost eight
// bytes an entry for ever to save work that happens once per doubling. The cost
// is a write that takes as long as the shard is large, once in every power of
// two, and it is the same cost however many doublings the one widening covers:
// the entries are placed once, into their final segments.
func (t *Table) grow(d *directory, segs int) *directory {
	next := &directory{
		segs: make([]segment, segs),
		//nolint:gosec // segs is a power of two bounded by maxSegments.
		mask:     uint64(segs - 1),
		n:        d.n,
		keyBytes: d.keyBytes,
		valBytes: d.valBytes,
	}
	for i := range next.segs {
		next.segs[i] = t.newSeg(t.segSize)
	}
	for _, seg := range d.segs {
		seg.rang(func(key string, r engine.Record) bool {
			h := t.hasher.String(key)
			next.segs[next.index(h)].put(h, key, r)
			return true
		})
	}
	return next
}

// Update applies fn to a key.
func (t *Table) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	s := t.shardFor(h)
	s.mu.Lock()
	defer s.mu.Unlock()

	published := s.dir.Load()
	idx := published.index(h)
	prev, present := published.segs[idx].get(h, key)

	cur, found := prev, present
	if found && cur.Expired(now) {
		// An expired entry is absent to every operation from the instant it
		// expires, whatever the sweeper has yet to do about it.
		cur, found = engine.Record{}, false
	}

	next, action, err := fn(cur, found, present)
	if err != nil {
		return engine.Result{}, err
	}

	res := engine.Result{Action: action, Prev: cur, PrevFound: found, PrevPresent: present}
	switch action {
	case engine.ActionNone:
		return res, nil

	case engine.ActionSet:
		s.rev++
		next.Ver = s.rev
		res.Next = next

		m := begin(published)
		m.set(idx, h, key, next, prev, present)
		s.noteExpiry(next.Exp)
		t.publish(s, &m)

	case engine.ActionDelete:
		if !present {
			// Nothing to copy and nothing to publish to readers: a generation
			// identical to the one already published would cost a directory
			// clone and tell them nothing.
			//
			// A subscriber is told, because a delete of a key that was not
			// there is what every table here reports and what the front end has
			// always turned into an event. Skipping it only on this table would
			// make the stream depend on which engine was configured.
			t.publishChangeLocked(key, res)
			return res, nil
		}
		m := begin(published)
		m.remove(idx, h, key, prev)
		t.publish(s, &m)
	}
	// Published before the shard is released, so that this change and every
	// other change to this key reach a subscriber in the order the shard
	// applied them; see [engine.ChangeHook].
	t.publishChangeLocked(key, res)
	return res, nil
}

// planned is one key's decided-but-not-yet-applied change within a batch.
type planned struct {
	key     string
	h       uint64
	shard   int
	idx     uint64
	cur     engine.Record
	found   bool
	prev    engine.Record
	present bool
	next    engine.Record
	action  engine.Action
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

	// Two passes: decide everything before applying anything, so that a rejected
	// batch has changed nothing. Applying and unwinding would be visible to a
	// reader in between, which is not atomicity.
	plan := make([]planned, len(keys))
	for i, k := range keys {
		si := ihash.Shard(hs[i], len(t.shards))
		d := t.shards[si].dir.Load()
		idx := d.index(hs[i])
		prev, present := d.segs[idx].get(hs[i], k)
		cur, found := prev, present
		if found && cur.Expired(now) {
			cur, found = engine.Record{}, false
		}

		// A later key in the batch must see what an earlier one did to the same
		// key, or a batch touching a key twice behaves differently from two
		// writes. The physical state has to follow as well, or the second write
		// counts an insertion the first one already counted.
		for j := range i {
			if plan[j].key != k {
				continue
			}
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

		next, action, err := fn(i, cur, found, present)
		if err != nil {
			return results, err
		}
		plan[i] = planned{
			key: k, h: hs[i], shard: si, idx: idx,
			cur: cur, found: found, prev: prev, present: present,
			next: next, action: action,
		}
	}

	// One generation per touched shard, however many keys land in it, and one
	// clone per touched segment within it.
	muts := make(map[int]*mutation, len(order))
	for i, p := range plan {
		results[i] = engine.Result{Action: p.action, Prev: p.cur, PrevFound: p.found, PrevPresent: p.present}
		if p.action == engine.ActionNone || (p.action == engine.ActionDelete && !p.present) {
			continue
		}
		s := &t.shards[p.shard]
		m, ok := muts[p.shard]
		if !ok {
			started := begin(s.dir.Load())
			m = &started
			muts[p.shard] = m
		}

		switch p.action {
		case engine.ActionSet:
			s.rev++
			p.next.Ver = s.rev
			results[i].Next = p.next
			m.set(p.idx, p.h, p.key, p.next, p.prev, p.present)
			s.noteExpiry(p.next.Exp)
		case engine.ActionDelete:
			m.remove(p.idx, p.h, p.key, p.prev)
		case engine.ActionNone:
		}
	}

	for si, m := range muts {
		t.publish(&t.shards[si], m)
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
	sort.Ints(order)
	return order
}

// Range visits every live entry.
func (t *Table) Range(now int64, fn func(string, engine.Record) bool) {
	for i := range t.shards {
		// One directory per shard, loaded once, so a key present throughout
		// cannot be missed by a concurrent write moving it: writes replace
		// segments, they never move an entry between them.
		d := t.shards[i].dir.Load()
		for _, seg := range d.segs {
			done := seg.rang(func(k string, r engine.Record) bool {
				if r.Expired(now) {
					return true
				}
				return fn(k, r)
			})
			if !done {
				return
			}
		}
	}
}

// Len returns the number of entries.
func (t *Table) Len() int64 {
	var n int64
	for i := range t.shards {
		n += t.shards[i].dir.Load().n
	}
	return n
}

// Bytes returns the bytes of keys and of values held, counted apart.
//
// Each shard's pair comes from one published directory, so the two halves of a
// shard's answer belong to the same generation. Across shards they do not, for
// the reason [Table.Len] gives.
func (t *Table) Bytes() (keys, values int64) {
	for i := range t.shards {
		d := t.shards[i].dir.Load()
		keys += d.keyBytes
		values += d.valBytes
	}
	return keys, values
}

// Clear removes every entry.
//
// The directory goes back to the size it was constructed with rather than
// staying as wide as the store ever grew, because a cleared store is usually
// about to be refilled from nothing and a directory sized for the old contents
// would make every write on the way back up clone it.
func (t *Table) Clear() {
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.Lock()
		s.dir.Store(t.emptyDirectory())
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

// SweepShard reclaims expired entries from one shard.
//
// It rebuilds only the segments that actually hold an expired entry, which is
// the whole reason a sweep here is cheaper than RM-B's: a shard with one expired
// key copies one segment rather than the shard.
func (t *Table) SweepShard(idx int, now int64, budget int, onExpire func(string, engine.Record)) (int, int64) {
	s := &t.shards[idx]

	// The cheap path: nothing in this shard expires, or nothing has expired yet,
	// so there is no need to lock it or walk it.
	if minExp := s.minExp.Load(); minExp == 0 || minExp > now {
		return 0, minExp
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	published := s.dir.Load()
	type victim struct {
		seg uint64
		key string
		rec engine.Record
	}
	var (
		victims []victim
		next    int64
	)
	for si, seg := range published.segs {
		seg.rang(func(k string, r engine.Record) bool {
			if r.Exp == 0 {
				return true
			}
			if r.Expired(now) && len(victims) < budget {
				//nolint:gosec // si indexes a slice bounded by maxSegments.
				victims = append(victims, victim{seg: uint64(si), key: k, rec: r})
				return true
			}
			// Either not expired, or expired but past the budget: both are
			// reasons for the sweeper to come back, so both belong in the hint.
			if next == 0 || r.Exp < next {
				next = r.Exp
			}
			return true
		})
	}

	if len(victims) == 0 {
		s.minExp.Store(next)
		return 0, next
	}

	m := begin(published)
	for _, v := range victims {
		if onExpire != nil {
			onExpire(v.key, v.rec)
		}
		// The hash has to be computed again, because a segment yields keys and
		// records and not the hashes it stored. A sweep is off the hot path and
		// bounded by the budget, so this buys the entry layout back eight bytes
		// a key at a cost nobody waits on.
		m.remove(v.seg, t.hasher.String(v.key), v.key, v.rec)
	}
	s.dir.Store(m.dir)
	s.publications.Add(1)
	s.minExp.Store(next)
	return len(victims), next
}

// ExpireKeys removes the named entries whose deadline has really passed.
//
// One mutation and one publication for the batch rather than one per key, which
// is why the shard is named rather than worked out per key: a directory
// publication clones the segment table, so a pass that published per reclaimed
// key would pay that clone per key.
//
// The shard's earliest pending expiry is deliberately left alone; see
// [engine.Engine.ExpireKeys] for why an early hint is the safe direction.
func (t *Table) ExpireKeys(shard int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	s := &t.shards[shard]

	s.mu.Lock()
	defer s.mu.Unlock()

	published := s.dir.Load()
	type victim struct {
		seg uint64
		h   uint64
		key string
		rec engine.Record
	}
	var victims []victim
	for _, k := range keys {
		h := t.hasher.String(k)
		si := published.index(h)
		r, ok := published.segs[si].get(h, k)
		if !ok || !r.Expired(now) {
			continue
		}
		victims = append(victims, victim{seg: si, h: h, key: k, rec: r})
	}
	if len(victims) == 0 {
		return 0
	}

	m := begin(published)
	for _, v := range victims {
		if onExpire != nil {
			onExpire(v.key, v.rec)
		}
		m.remove(v.seg, v.h, v.key, v.rec)
	}
	s.dir.Store(m.dir)
	s.publications.Add(1)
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
		Name:    t.name,
		Ordered: false,
		// A published directory is immutable, so a snapshot is a slice of
		// pointers and nothing is copied to take one.
		Snapshot: true,
		// Range walks one directory per shard, so it sees one instant within a
		// shard but not across them, and a caller can only rely on the weaker
		// of the two.
		RangeIsConsistent: false,
		// This table publishes one partition at a time, so a reader walking
		// between two publications sees the earlier ones changed and the
		// later ones not. The batch is still indivisible against other
		// writers; it is readers it is not isolated from.
		BatchIsolated: false,
		// Two per entry, the key's data pointer and the stored value's, in
		// either segment type. The per-segment term on top of that is what a
		// directory this fine costs the collector over RM-B, and it is where
		// the two candidates part company: the directory holds an interface
		// value per segment, which the collector traces as two words, and on
		// top of that a swiss segment reaches its group and entry slice
		// headers while a map segment reaches the runtime's directory, table
		// and group array. Reporting one word per segment for both erased that
		// difference, and then counting nothing at all for the map inverted it,
		// which is worse: the column named the wrong candidate as the cheaper
		// one. TestGCPointersPerEntryIsCountedFromTheStructure counts every
		// term of this from the types, and
		// TestAMapSegmentCostsTheCollectorMoreThanItReported counts the map's
		// from the runtime.
		GCPointersPerEntry: entryPointers + float64(t.segPointers)/(meanOccupancyShare*float64(t.segSize)),
	}
}

// Stats adds this table's counters to a snapshot.
func (t *Table) Stats(dst *iqkvs.Stats) {
	var (
		publications uint64
		resizes      uint64
		index        int64
	)
	for i := range t.shards {
		publications += t.shards[i].publications.Load()
		resizes += t.shards[i].resizes.Load()
		// The directory's own pointer array, and then what each segment's index
		// costs on top of it. Reporting the directory alone made this column
		// mean one thing for the swiss segments and another for RM-K: measured
		// on two hundred thousand entries the swiss control groups were
		// sixty-four times what the directory was, so the number a candidate
		// was ranked on omitted almost all of its index.
		d := t.shards[i].dir.Load()
		index += int64(len(d.segs)) * segmentRefBytes
		for _, seg := range d.segs {
			index += seg.indexBytes()
		}
	}
	dst.Publications = publications
	// Every write here replaces a directory, so every publication is
	// structural. Reporting it is the point: the number the bake-off wants is
	// how much smaller the copying got, not whether copying stopped.
	dst.StructuralPublications = publications
	// A resize is a directory widening, which rebuilt every segment in one
	// shard and rehashed every key in it. It is reported because it is the only
	// unbounded write in this engine and the only thing that can explain a
	// latency outlier.
	dst.Resizes = resizes
	// The directory plus the segments' own indexes. The directory is the term
	// that grows until it dominates the write cost, so it is worth watching on
	// its own, but a column called IndexBytes has to be the index or it cannot
	// be compared with another engine's.
	//
	// A map segment contributes nothing, because a Go map does not say what
	// its buckets cost. So the two segment types report different things here
	// and the difference is knowability rather than size.
	dst.IndexBytes = index
	dst.GCPointersPerEntry = t.Traits().GCPointersPerEntry
}

// Close releases the table.
func (t *Table) Close() {}

// Snapshot returns a point-in-time view.
//
// It collects one published directory per shard, which is a consistent view of
// each shard for as long as the snapshot is held, and it copies nothing. That is
// the same property RM-B has and it is worth keeping: a directory nobody will
// ever modify is already a snapshot, so what it costs is holding it and the
// moment the writers wait while it is collected.
//
// Every shard's writer lock is held until the last pointer is in hand, as
// [engine.Snapshotter] requires. A writer can therefore wait on shards it is
// not writing to; readers take no lock and wait for nothing.
func (t *Table) Snapshot() engine.Snapshot {
	dirs := make([]*directory, len(t.shards))
	for i := range t.shards {
		t.shards[i].mu.Lock()
		dirs[i] = t.shards[i].dir.Load()
	}
	for i := range t.shards {
		t.shards[i].mu.Unlock()
	}
	return &snapshot{dirs: dirs, shards: len(t.shards)}
}

// snapshot is a set of published directories, one per shard.
type snapshot struct {
	dirs   []*directory
	shards int
}

// Get returns the record for a key as of the snapshot.
func (s *snapshot) Get(h uint64, key string, now int64) (engine.Record, bool) {
	if s.dirs == nil {
		return engine.Record{}, false
	}
	d := s.dirs[ihash.Shard(h, s.shards)]
	r, ok := d.segs[d.index(h)].get(h, key)
	if !ok || r.Expired(now) {
		return engine.Record{}, false
	}
	return r, true
}

// Range visits every live entry as of the snapshot.
func (s *snapshot) Range(now int64, fn func(string, engine.Record) bool) {
	for _, d := range s.dirs {
		for _, seg := range d.segs {
			done := seg.rang(func(k string, r engine.Record) bool {
				if r.Expired(now) {
					return true
				}
				return fn(k, r)
			})
			if !done {
				return
			}
		}
	}
}

// Len returns the number of entries in the snapshot.
func (s *snapshot) Len() int64 {
	var n int64
	for _, d := range s.dirs {
		n += d.n
	}
	return n
}

// Release drops the view, so that the generations it held can be collected.
//
// Until it is called the snapshot pins one directory per shard and every segment
// in it, which on a store being written to is the retention hazard the
// documentation warns about, seen from the holder's side.
func (s *snapshot) Release() { s.dirs = nil }

var (
	_ engine.Engine      = (*Table)(nil)
	_ engine.Snapshotter = (*Table)(nil)
)
