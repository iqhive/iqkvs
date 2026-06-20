package engines

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/VictoriaMetrics/fastcache"
	"github.com/allegro/bigcache/v3"
	"github.com/coocood/freecache"
	"github.com/jellydator/ttlcache/v3"
	"github.com/maypok86/otter/v2"
	"github.com/puzpuzpuz/xsync/v4"
)

// This file holds the adapters over the libraries this repository is measured
// against, which the design calls the competitors. They are
// apart from [All] rather than in it, and the separation is the point: [All]
// is what the ratio sweeps run, every one of its engines is a structure inside
// this library, and a sweep that silently grew a third-party column would be
// changing what every registered suite costs without anybody registering
// anything. [Competitors] is a list a suite asks for by name.
//
// What a competitor is here is narrower than what section 27 lists, and the
// narrowing is deliberate. Three questions decide it, and an entry has to
// answer all three.
//
// Is it maintained? A library whose last release is years old is not a
// competitor, it is a museum piece, and a table that ranks this library
// against one is making a claim that reads worse every year it stays
// published. [CompetitorLock] records each library's last release beside its
// version so that a reader can see the answer rather than take it on trust,
// and the ones below are the ones whose answer was yes when they were wired.
//
// Is it comparable? A store this library's cells can drive is one that holds
// bytes under a string key in this process and answers a read before it
// returns. The raw clients section 27 names are none of those: a benchmark
// against a Redis over a socket measures the socket, and it belongs to the
// driver suites rather than to a comparison of in-process tables. The
// abstraction layers are not either, because what they measure is whichever
// store was put underneath them.
//
// Does it add a design nothing here already covers? Two libraries that shard a
// Go map under a mutex produce one column of information between them, and the
// second is a row a reader has to read past. The set below is one library per
// design, and [CompetitorLock] names the ones that were left out beside the
// design that stood in for them.
//
// Everything here is in the development module. A third-party import anywhere
// in the root module is the one rule this repository has no exception for, and
// this file is as close to the root module as any of them comes.

// CompetitorLock is the path, relative to the repository root, of the file
// that pins every competitor's version and records the structural facts the
// published comparison rests on.
//
// It is named here because the adapters below and that file have to agree and
// nothing else holds them together: the adapter decides what is measured and
// the lock file decides what the table says about it. The test beside this
// file reads the lock file at this path and drives each adapter to check the
// two claims a running program can settle, whether a read allocates and
// whether it hands back a copy, so a lock file that disagrees with the library
// it pins fails there rather than in a published table.
const CompetitorLock = "dev/bench/competitors.lock"

// CompetitorValueLen is the value length the byte-budgeted competitors are
// sized for, in bytes.
//
// Three of the caches below are given a budget in bytes rather than in
// entries, so a budget has to assume how large an entry is, and this is the
// assumption. It is the value length every cell of the ratio, write-type,
// distribution and hit-rate families uses; the one family that varies it is
// the value-size sweep, and that sweep runs the engines of [ClassMap], which
// none of these is.
//
// It matters because a byte-budgeted cache given values longer than its budget
// assumed does not fail, it evicts, and a cell that reads back a key the cache
// discarded is measuring a miss path nobody asked for. A cell that varies the
// value length past this and wants these engines has to size them itself; what
// it must not do is run them at this budget and print the numbers.
const CompetitorValueLen = 64

// competitorEntryBytes is the byte budget one entry of a byte-budgeted
// competitor is given, before the headroom below multiplies it.
//
// It is the key and the value a cell writes, which is sixteen bytes and
// [CompetitorValueLen], plus room for the per-entry header each of these
// libraries writes beside them: freecache's entry header is twenty-four bytes,
// bigcache's is eighteen, and fastcache's length prefix is four. A hundred and
// twenty-eight covers the largest of the three with room left over, and the
// figure is generous on purpose, because the cost of being generous is memory
// on a machine that has it and the cost of being tight is an eviction in the
// middle of a cell.
const competitorEntryBytes = 128

// minCompetitorCacheBytes is the smallest budget a byte-budgeted competitor is
// given whatever its key count.
//
// Each of these libraries has a floor of its own and rounds a smaller request
// up to it: freecache's is half a megabyte and fastcache's is thirty-two, so a
// budget below a few megabytes is not a budget, it is a number the library
// discards. Eight megabytes is the smallest round figure above which two of
// the three behave as configured rather than as forced, and the third says in
// its own note that it cannot be configured below its floor at all.
const minCompetitorCacheBytes = 8 << 20

// competitorStripes is the number of stripes the striped baselines divide
// their keys over when a cell does not name a count.
//
// Sixty-four is the count this repository's tables already sit at: it is the
// floor the bucket-locked table keeps its accounting stripes at, which
// [Factory.ShardsReachTheWritesAbove] is written around, and it is the shard
// count the evicting candidate's bound is divided over. A baseline whose
// default differed from the library's would be measuring the stripe count
// rather than the structure, which is the one thing a baseline exists not to
// do. It is also comfortably above [harness.MaxProcs] going by the campaign's
// own ceiling of sixteen, so a uniform key set rarely puts two of a cell's
// goroutines on one stripe; a cell that wants to measure what happens when it
// does names a count through [Factory.NewSharded].
const competitorStripes = 64

// competitorKeyBuf is how long a key the adapters over the byte-slice APIs
// convert on the stack.
//
// Two of these libraries take the key as a byte slice where every engine in
// this package is driven with a string, so their adapters convert on every
// operation. Converting with a plain []byte(key) allocates, and an allocation
// the adapter makes is charged to the library in the allocs-per-operation
// column, which is a published metric: freecache would show two allocations
// per read where it makes one. Appending into an array of this length keeps
// the conversion off the heap for every key these cells use, which are sixteen
// bytes, and a longer key falls back to the allocation rather than being
// truncated. What the conversion actually costs is not taken on trust: the
// test beside this file measures each adapter's allocations per read and
// checks them against what the lock file claims.
const competitorKeyBuf = 128

// Competitors returns every competitor adapter, ordered by name.
//
// It is a function rather than a table for the reason [All] is: this
// repository forbids package-level state, and building a list per call costs
// nothing next to running a benchmark.
//
// The names do not collide with [All]'s, and the test beside this file holds
// that true, because a table that rendered both lists would otherwise have two
// rows under one name and no way to say which engine either belonged to.
func Competitors() []Factory {
	out := []Factory{
		{
			Name: "stripedmutexmap", Class: ClassMap,
			New:        func(expected int) Engine { return newStripedMutexMap(expected, competitorStripes) },
			NewSharded: newStripedMutexMap,
		},
		{
			Name: "stripedrwmutexmap", Class: ClassMap,
			New:        func(expected int) Engine { return newStripedRWMutexMap(expected, competitorStripes) },
			NewSharded: newStripedRWMutexMap,
		},
		{Name: "xsync", Class: ClassMap, IgnoresShards: true, New: newXsync},
		{Name: "ttlcache", Class: ClassMap, IgnoresShards: true, IgnoresExpectedEntries: true, New: newTTLCache},
		{Name: "otter", Class: ClassEvicting, IgnoresShards: true, New: newOtter},
		{Name: "freecache", Class: ClassEvicting, IgnoresShards: true, New: newFreecache},
		{Name: "bigcache", Class: ClassEvicting, IgnoresShards: true, New: newBigcache},
		{Name: "fastcache", Class: ClassEvicting, IgnoresShards: true, IgnoresExpectedEntries: true, New: newFastcache},
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// CompetitorsOfClass returns the competitors in one class, ordered by name.
//
// An empty class means every competitor, so that a caller who does not care
// about classes writes no special case, which is what [OfClass] does for the
// engines inside this library.
func CompetitorsOfClass(class string) []Factory {
	all := Competitors()
	if class == "" {
		return all
	}
	out := make([]Factory, 0, len(all))
	for _, f := range all {
		if f.Class == class {
			out = append(out, f)
		}
	}
	return out
}

// LookupCompetitor returns the competitor factory with the given name.
func LookupCompetitor(name string) (Factory, bool) {
	for _, f := range Competitors() {
		if f.Name == name {
			return f, true
		}
	}
	return Factory{}, false
}

// competitorCacheBytes returns the byte budget a byte-budgeted competitor is
// given for a key set of this size.
//
// It is [competitorEntryBytes] per entry over [evictionHeadroom] times the key
// count, which is the same headroom the evicting candidate inside this library
// is given and is there for the same reason: a cell writes up to twice its key
// count, once for the set it populates and once for the spare range its insert
// and churn writes draw from, and a bound at the key count would have the
// cell's first half measuring a table and its second half measuring an
// admission path. The floor is [minCompetitorCacheBytes].
func competitorCacheBytes(expected int) int {
	n := expected * competitorEntryBytes * evictionHeadroom
	if n < minCompetitorCacheBytes {
		return minCompetitorCacheBytes
	}
	return n
}

// appendKey writes a string key into a byte buffer for the libraries whose API
// takes one, allocating only when the key is longer than the buffer.
func appendKey(buf []byte, key string) []byte { return append(buf, key...) }

// stripedMutexMapEngine is a set of Go maps, each behind its own plain mutex.
//
// It is the striped baseline the design names first, and it is
// what a reader writes for themselves the moment one mutex over one map stops
// scaling. The library's own mem-mutexmap is this structure behind the full
// store, so the pair says what the store costs on top of it, which is the same
// thing the syncmap and mem-syncmap pair says.
type stripedMutexMapEngine struct {
	stripes []stripedMutexShard
	mask    uint64
}

// stripedMutexShard is one stripe, padded to a cache line so that two stripes
// a cell is using at once are not sharing one.
type stripedMutexShard struct {
	mu sync.Mutex
	m  map[string][]byte
	_  [40]byte
}

func newStripedMutexMap(expected, stripes int) Engine {
	n := roundStripes(stripes)
	e := &stripedMutexMapEngine{stripes: make([]stripedMutexShard, n), mask: uint64(n - 1)}
	for i := range e.stripes {
		e.stripes[i].m = make(map[string][]byte, expected/n+1)
	}
	return e
}

func (e *stripedMutexMapEngine) Name() string { return "stripedmutexmap" }

func (e *stripedMutexMapEngine) shard(key string) *stripedMutexShard {
	return &e.stripes[competitorHash(key)&e.mask]
}

func (e *stripedMutexMapEngine) Get(key string) ([]byte, bool) {
	s := e.shard(key)
	s.mu.Lock()
	v, ok := s.m[key]
	s.mu.Unlock()
	return v, ok
}

func (e *stripedMutexMapEngine) Set(key string, value []byte) {
	s := e.shard(key)
	s.mu.Lock()
	s.m[key] = value
	s.mu.Unlock()
}

func (e *stripedMutexMapEngine) Delete(key string) {
	s := e.shard(key)
	s.mu.Lock()
	delete(s.m, key)
	s.mu.Unlock()
}

func (e *stripedMutexMapEngine) Len() int {
	n := 0
	for i := range e.stripes {
		e.stripes[i].mu.Lock()
		n += len(e.stripes[i].m)
		e.stripes[i].mu.Unlock()
	}
	return n
}

func (e *stripedMutexMapEngine) Close() {}

func (e *stripedMutexMapEngine) Notes() []string {
	return []string{
		"It stores the caller's slice rather than a copy, so its reads do not pay for the copy every iqkvs engine makes and a caller who keeps writing to the slice it stored corrupts the store; that is a difference in what the caller gets and not a difference in speed.",
		"A reader takes the same exclusive lock a writer does, so two goroutines reading different keys in one stripe serialise, and its read scaling is bounded by the stripe count rather than by the core count.",
		"It has no expiry, no versions, no statistics and no capability reporting, so it is doing strictly less work per operation than any engine built on the store.",
	}
}

// stripedRWMutexMapEngine is the same structure under read-write mutexes.
//
// It is here as the pair to stripedmutexmap, and the pair is only meaningful
// read against each other: the two differ in the lock and in nothing else, so
// the difference between their columns is what letting readers overlap is
// worth at a given stripe count and read fraction. the design
// names both for that reason.
type stripedRWMutexMapEngine struct {
	stripes []stripedRWMutexShard
	mask    uint64
}

// stripedRWMutexShard is one stripe, padded like the plain-mutex one.
type stripedRWMutexShard struct {
	mu sync.RWMutex
	m  map[string][]byte
	_  [32]byte
}

func newStripedRWMutexMap(expected, stripes int) Engine {
	n := roundStripes(stripes)
	e := &stripedRWMutexMapEngine{stripes: make([]stripedRWMutexShard, n), mask: uint64(n - 1)}
	for i := range e.stripes {
		e.stripes[i].m = make(map[string][]byte, expected/n+1)
	}
	return e
}

func (e *stripedRWMutexMapEngine) Name() string { return "stripedrwmutexmap" }

func (e *stripedRWMutexMapEngine) shard(key string) *stripedRWMutexShard {
	return &e.stripes[competitorHash(key)&e.mask]
}

func (e *stripedRWMutexMapEngine) Get(key string) ([]byte, bool) {
	s := e.shard(key)
	s.mu.RLock()
	v, ok := s.m[key]
	s.mu.RUnlock()
	return v, ok
}

func (e *stripedRWMutexMapEngine) Set(key string, value []byte) {
	s := e.shard(key)
	s.mu.Lock()
	s.m[key] = value
	s.mu.Unlock()
}

func (e *stripedRWMutexMapEngine) Delete(key string) {
	s := e.shard(key)
	s.mu.Lock()
	delete(s.m, key)
	s.mu.Unlock()
}

func (e *stripedRWMutexMapEngine) Len() int {
	n := 0
	for i := range e.stripes {
		e.stripes[i].mu.RLock()
		n += len(e.stripes[i].m)
		e.stripes[i].mu.RUnlock()
	}
	return n
}

func (e *stripedRWMutexMapEngine) Close() {}

func (e *stripedRWMutexMapEngine) Notes() []string {
	return []string{
		"It stores the caller's slice rather than a copy, so its reads do not pay for the copy every iqkvs engine makes and a caller who keeps writing to the slice it stored corrupts the store.",
		"A read takes the shared side of a read-write mutex, which is a write to the mutex's own state word, so its reads do write to memory two cores contend for even though they change nothing in the map.",
		"It is stripedmutexmap with one line changed, so the two are a controlled pair and reading either against a copy-on-write engine is measuring something else entirely.",
	}
}

// roundStripes rounds a requested stripe count up to a power of two, with a
// floor of one, because the striped baselines select a stripe by masking a
// hash and a mask needs a power of two. A cell that names a count is told what
// reached the structure by the cell's own name, so rounding here is the same
// thing the library's bucket-locked table does with its shard count.
func roundStripes(stripes int) int {
	n := 1
	for n < stripes {
		n <<= 1
	}
	return n
}

// competitorHash is the hash the striped baselines select a stripe with.
//
// It is FNV-1a written out rather than taken from hash/fnv, because the
// standard library's constructor returns an interface whose Write escapes and
// a baseline that allocated once per operation would be measuring the
// allocation. The quality that matters here is only that it spreads a key set
// over the stripes; the library's own hashing is criterion 3 and has a
// suite of its own.
func competitorHash(key string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := range len(key) {
		h ^= uint64(key[i])
		h *= prime64
	}
	return h
}

// xsyncEngine is puzpuzpuz/xsync's concurrent map.
//
// It is the maintained Go concurrent map with the most distinct read path in
// the field: buckets sized to a cache line with a byte of hash metadata per
// slot, read with plain atomic loads and no lock and no announcement, which is
// the design the library's own seqlock and RCU candidates are alternatives to.
type xsyncEngine struct{ m *xsync.Map[string, []byte] }

func newXsync(expected int) Engine {
	return &xsyncEngine{m: xsync.NewMap[string, []byte](xsync.WithPresize(expected))}
}

func (e *xsyncEngine) Name() string { return "xsync" }

func (e *xsyncEngine) Get(key string) ([]byte, bool) { return e.m.Load(key) }

func (e *xsyncEngine) Set(key string, value []byte) { e.m.Store(key, value) }

func (e *xsyncEngine) Delete(key string) { e.m.Delete(key) }

func (e *xsyncEngine) Len() int { return e.m.Size() }

func (e *xsyncEngine) Close() {}

func (e *xsyncEngine) Notes() []string {
	return []string{
		"It stores the caller's slice rather than a copy, so its reads do not pay for the copy every iqkvs engine makes; that is a difference in what the caller gets, and it is the whole of the gap on a read cell where the value is large.",
		"A read is atomic loads of the bucket's metadata word and of an entry pointer, and it writes nothing, so unlike the library's RCU candidate it announces no reader and unlike a read-write mutex it touches no shared state word.",
		"The collector traces three pointers per entry, the bucket's slot pointer and the key and value pointers inside the separately allocated entry, against a Go map's two, so its scan cost per entry is its own and this is the side of the section 27 positioning claim that is zero-copy and full of pointers.",
		"It has no expiry, no versions, no statistics and no capability reporting.",
	}
}

// ttlCacheEngine is jellydator/ttlcache, configured to expire nothing.
//
// It is the maintained library with the shape the incumbent's memory backend
// has, a map with an expiry beside it, and it is here because that shape is
// what a caller migrating to this library is migrating from. It is configured
// with no capacity and no time to live, so it discards nothing and is ranked
// with the maps; what it still carries is the bookkeeping the expiry needs,
// which is the comparison worth making.
type ttlCacheEngine struct {
	c *ttlcache.Cache[string, []byte]
}

func newTTLCache(int) Engine {
	return &ttlCacheEngine{c: ttlcache.New[string, []byte]()}
}

func (e *ttlCacheEngine) Name() string { return "ttlcache" }

func (e *ttlCacheEngine) Get(key string) ([]byte, bool) {
	item := e.c.Get(key)
	if item == nil {
		return nil, false
	}
	return item.Value(), true
}

func (e *ttlCacheEngine) Set(key string, value []byte) { e.c.Set(key, value, ttlcache.NoTTL) }

func (e *ttlCacheEngine) Delete(key string) { e.c.Delete(key) }

func (e *ttlCacheEngine) Len() int { return e.c.Len() }

func (e *ttlCacheEngine) Close() { e.c.Stop() }

func (e *ttlCacheEngine) Notes() []string {
	return []string{
		"It stores the caller's slice rather than a copy, so its reads do not pay for the copy every iqkvs engine makes.",
		"A read takes the one exclusive lock over the whole cache, moves the entry to the front of a least-recently-used list and then takes the entry's own read lock to hand the value back, so every reader serialises with every other reader and with every writer; that is a property of the structure and not of the configuration, and it is why it is in the field.",
		"It is measured at its defaults, with no capacity and no time to live, so it discards nothing and belongs with the maps. Given a capacity it would evict and would have to be ranked apart, and given a time to live it would also be maintaining a heap on the write path; a run that configures either is not comparable with this column.",
		"It is not presized, so its growth is what a Go map's is and the expected entry count a cell passes does not reach it.",
	}
}

// otterEngine is maypok86/otter, the maintained Go cache with the admission
// policy this library's own bounded table is built on.
//
// It is the closest thing in the field to a like-for-like ranking of the
// evicting candidate: both keep a frequency sketch beside the table and both
// decide admission from it, so the difference between their columns is the
// implementation rather than the idea.
type otterEngine struct{ c *otter.Cache[string, []byte] }

func newOtter(expected int) Engine {
	return &otterEngine{c: otter.Must(&otter.Options[string, []byte]{
		MaximumSize:     expected * evictionHeadroom,
		InitialCapacity: expected,
	})}
}

func (e *otterEngine) Name() string { return "otter" }

func (e *otterEngine) Get(key string) ([]byte, bool) { return e.c.GetIfPresent(key) }

func (e *otterEngine) Set(key string, value []byte) { e.c.Set(key, value) }

func (e *otterEngine) Delete(key string) { e.c.Invalidate(key) }

func (e *otterEngine) Len() int { return e.c.EstimatedSize() }

func (e *otterEngine) Close() {}

func (e *otterEngine) Notes() []string {
	return []string{
		"It may discard an entry nobody deleted, so it is ranked apart from every map here: a read that misses may be reading a key the cell wrote and the cache dropped.",
		"It stores the caller's slice rather than a copy, so its reads do not pay for the copy every iqkvs engine makes.",
		"A read appends the entry it found to a striped lossy ring buffer so the policy can learn from it, so unlike every map in this field its read path writes to memory other cores are writing to, and its read scaling is bounded by that rather than by the lookup.",
		"The policy bookkeeping behind that buffer is drained on a goroutine of its own, so a cell's timed loop is charged for the buffer write and not for the work it causes, and a short cell can finish with the drain still owing. Nothing else in this field does background work of that kind, and a memory figure taken the moment a cell ends is taken mid-drain.",
		"Its throughput is a function of the capacity it is given, so it is given three times the cell's key count, which is more than any cell writes; what is measured is the table and the bookkeeping every operation pays for, not which key a policy chooses.",
	}
}

// freecacheEngine is coocood/freecache, a cache whose entries live in a
// preallocated ring of bytes rather than in the heap.
//
// It is one of the three in this field that hold no pointer per entry, which
// is the design the section 27 positioning claim rests on: every maintained
// Go store that keeps the collector away from its entries copies the value out
// on every read, and this is the first of the three that says so.
type freecacheEngine struct{ c *freecache.Cache }

func newFreecache(expected int) Engine {
	return &freecacheEngine{c: freecache.NewCache(competitorCacheBytes(expected))}
}

func (e *freecacheEngine) Name() string { return "freecache" }

func (e *freecacheEngine) Get(key string) ([]byte, bool) {
	var buf [competitorKeyBuf]byte
	v, err := e.c.Get(appendKey(buf[:0], key))
	if err != nil {
		return nil, false
	}
	return v, true
}

func (e *freecacheEngine) Set(key string, value []byte) {
	var buf [competitorKeyBuf]byte
	//nolint:errcheck // A value that does not fit the ring is refused, and the
	// cell's own verification pass is what reports it; a cell that panicked
	// here would lose the run rather than the row.
	_ = e.c.Set(appendKey(buf[:0], key), value, 0)
}

func (e *freecacheEngine) Delete(key string) {
	var buf [competitorKeyBuf]byte
	e.c.Del(appendKey(buf[:0], key))
}

func (e *freecacheEngine) Len() int { return int(e.c.EntryCount()) }

func (e *freecacheEngine) Close() { e.c.Clear() }

func (e *freecacheEngine) Notes() []string {
	return []string{
		"It may discard an entry nobody deleted, so it is ranked apart from every map here. It evicts when its ring wraps rather than on a policy over entry counts, so what decides whether it discards is the bytes a cell writes and not the keys.",
		"It copies the value out of the ring on every read, into a slice it allocates, so its read does the work an iqkvs read does and one allocation besides. That makes it the fair comparison for a copying read and an unfair one for a zero-copy read, which is the distinction the table's copy-on-read column exists to carry.",
		"The collector traces no pointer per entry: the index is a slice of offsets and the entries are bytes in a preallocated ring, so its scan cost does not grow with the entry count at all. This is the half of the section 27 positioning claim that is pointer-free and copying.",
		"A read takes the segment's exclusive lock, not a shared one, and counts a hit into the segment as it goes, so two goroutines reading different keys in one segment serialise where a read-write mutex would let them overlap.",
		"Its API takes the key as a byte slice where every engine here is driven with a string, so the adapter converts on each operation. The conversion is appended into an array on the stack for the key lengths these cells use, so it is not charged to the library as an allocation; a cell using keys longer than a hundred and twenty-eight bytes would be, and its note would have to say so.",
	}
}

// bigcacheEngine is allegro/bigcache, entries in a byte queue per shard with a
// map of hashes to offsets in front of it.
//
// It is the second of the three pointer-free designs, and it is here rather
// than left to freecache because the two reclaim differently: freecache
// overwrites the oldest bytes in a ring, and this appends to a queue and drops
// from its head, which is a different write path and a different shape of
// eviction.
type bigcacheEngine struct{ c *bigcache.BigCache }

func newBigcache(expected int) Engine {
	budget := competitorCacheBytes(expected)
	// The library takes its hard limit in whole megabytes and reads a zero as
	// no limit at all, so a budget below one megabyte has to round up rather
	// than down: an unbounded cache in the evicting class would be a row that
	// never discards sitting beside three that do.
	mb := max(budget>>20, 1)
	c, err := bigcache.New(context.Background(), bigcache.Config{
		Shards: competitorStripes,
		// Long enough that nothing a cell writes reaches it, and paired with
		// no clean window so that the constructor starts no goroutine: a
		// competitor doing background work the others do not is a comparison
		// this package exists to refuse, and this one does not have to.
		LifeWindow:         24 * time.Hour,
		CleanWindow:        0,
		MaxEntriesInWindow: expected * evictionHeadroom,
		MaxEntrySize:       competitorEntryBytes,
		HardMaxCacheSize:   mb,
		StatsEnabled:       false,
		Verbose:            false,
	})
	if err != nil {
		// The configuration above is a constant shape with one computed
		// figure, so an error here is a mistake in this file rather than a
		// condition a cell could recover from, and failing at construction is
		// what the engines test exists to catch before a suite runs.
		panic("bigcache competitor configuration is invalid: " + err.Error())
	}
	return &bigcacheEngine{c: c}
}

func (e *bigcacheEngine) Name() string { return "bigcache" }

func (e *bigcacheEngine) Get(key string) ([]byte, bool) {
	v, err := e.c.Get(key)
	if err != nil {
		return nil, false
	}
	return v, true
}

func (e *bigcacheEngine) Set(key string, value []byte) {
	//nolint:errcheck // Refused for the reason freecache's Set is, and reported
	// the same way, by the cell's verification pass rather than by a panic.
	_ = e.c.Set(key, value)
}

func (e *bigcacheEngine) Delete(key string) {
	//nolint:errcheck // Deleting a key that is not there is not an error a cell
	// can act on, and it is the only error this returns.
	_ = e.c.Delete(key)
}

func (e *bigcacheEngine) Len() int { return e.c.Len() }

func (e *bigcacheEngine) Close() {
	//nolint:errcheck // Close only signals a cleaning goroutine, and this
	// configuration starts none.
	_ = e.c.Close()
}

func (e *bigcacheEngine) Notes() []string {
	return []string{
		"It may discard an entry nobody deleted, so it is ranked apart from every map here. It drops from the head of a shard's queue when the shard reaches its byte limit, so what decides whether it discards is the bytes a cell writes rather than the keys, and the limit is divided evenly across the shards.",
		"It copies the value out of the queue on every read, into a slice it allocates, and it copies the stored key out as well so that it can compare it, so a read of it allocates twice where freecache and fastcache allocate once. The check beside this file reports the count for each of them, and this is the one place in the field where the same design differs from itself.",
		"The collector traces no pointer per entry: the index maps a hash to an offset and the entries are bytes in a queue. It is the second of this field's three pointer-free and copying designs.",
		"A read takes the shard's read lock and then counts a hit with an atomic add outside it, so its read path writes to a word every reader of that shard is writing to even with statistics switched off.",
		"It is keyed by hash alone and compares the key it finds afterwards, so a hash collision is a reported miss on a key that is present; that is a correctness difference from every map here, not a performance one, and it is why its length can disagree with what a cell wrote.",
	}
}

// fastcacheEngine is VictoriaMetrics/fastcache, entries in sixty-four kilobyte
// chunks with a map of hashes to offsets in front of them.
//
// It is the third of the pointer-free designs and the one that goes furthest:
// its chunks are taken from memory mapped outside the heap, so neither the
// entries nor the storage behind them is anything the collector walks.
type fastcacheEngine struct{ c *fastcache.Cache }

func newFastcache(expected int) Engine {
	return &fastcacheEngine{c: fastcache.New(competitorCacheBytes(expected))}
}

func (e *fastcacheEngine) Name() string { return "fastcache" }

func (e *fastcacheEngine) Get(key string) ([]byte, bool) {
	var buf [competitorKeyBuf]byte
	return e.c.HasGet(nil, appendKey(buf[:0], key))
}

func (e *fastcacheEngine) Set(key string, value []byte) {
	var buf [competitorKeyBuf]byte
	e.c.Set(appendKey(buf[:0], key), value)
}

func (e *fastcacheEngine) Delete(key string) {
	var buf [competitorKeyBuf]byte
	e.c.Del(appendKey(buf[:0], key))
}

func (e *fastcacheEngine) Len() int {
	var s fastcache.Stats
	e.c.UpdateStats(&s)
	return int(s.EntriesCount)
}

func (e *fastcacheEngine) Close() { e.c.Reset() }

func (e *fastcacheEngine) Notes() []string {
	return []string{
		"It may discard an entry nobody deleted, so it is ranked apart from every map here. It overwrites the oldest chunk of a bucket when the bucket wraps, so one eviction drops every entry in a sixty-four kilobyte chunk at once rather than one entry, and its hit rate under pressure is a different shape from a cache that evicts one key at a time.",
		"It copies the value out of the chunk on every read, appending into a slice this adapter does not reuse, so its read does the work an iqkvs read does and one allocation besides. Its own API can append into a caller's buffer instead, which is a zero-allocation read no iqkvs engine offers through this interface and which this column therefore does not measure.",
		"The collector traces no pointer per entry, and the chunks are taken from memory mapped outside the heap rather than allocated on it, so neither the entries nor their storage is walked at all. It is the furthest of this field's three pointer-free designs.",
		"A read takes the bucket's read lock and counts the call with an atomic add, so its read path writes to a word every reader of that bucket is writing to.",
		"It is keyed by hash alone and compares the key afterwards, so a collision is a reported miss on a key that is present, and it refuses a key and value that come to more than sixty-four kilobytes together. Its minimum size is thirty-two megabytes, so a cell with few keys gets that whatever budget this file computes, and the expected entry count does not otherwise reach it.",
	}
}
