// Package memory provides the in-process key-value engines.
//
// Two engines rather than one, with predictable behaviour rather than adaptive
// behaviour:
//
//   - [NewReadMostly] targets workloads that read far more than they write, on
//     the order of a hundred thousand reads per write: configuration, feature
//     flags, identifier lookups. Its read path takes no lock and writes nothing
//     to shared memory, so readers do not interfere with one another. Its writes
//     cost the size of a shard.
//   - [NewBalanced] targets workloads around ten reads per write: sessions,
//     rate limits, deduplication. Its writes cost the same at any size, and its
//     reads take a read lock, which is itself a write to a shared cache line.
//
// The crossover between them is a measurement, not a matter of taste, and it is
// published rather than left for people to discover. An adaptive engine that
// switched between the two would be convenient and would introduce a pause
// nobody asked for at a moment nobody chose, which is why there are two.
//
// # Lifetime
//
// A store runs nothing in the background until something asks it to. The first
// write that carries an expiry, a Touch included and even on a key that is not
// there, starts a clock that ticks at [ExpirationConfig.ClockResolution], unless
// that is negative, and a sweeper, unless [ExpirationConfig.Sweeper] names a
// strategy that reclaims nothing in the background, as "lazy" does. A
// [WriterConfig.QueueDepth] starts a [Writer]'s drain goroutine. Close stops
// them all and waits for them, and Close is how a store is released.
//
// A store that is never closed is not leaked for ever. None of those goroutines
// holds the store, so once nothing else refers to it the garbage collector
// frees it and stops what it started, and a queued writer applies every write
// it accepted before its goroutine goes. That is a backstop for a forgotten
// Close, not a replacement for one, and it has limits:
//
//   - It happens when the collector chooses, if the program lives long enough.
//   - Anything that can still reach the store keeps it. That includes every
//     Watch sequence of the store that is still reachable, whether or not
//     anything is ranging over it; one turned into a pull iterator with
//     iter.Pull and abandoned without calling its stop function keeps the
//     store for ever. It includes the [Writer] of a store that has one, and a
//     [Config.Clock] that refers back to the store, which the clock goroutine
//     holds until Close.
//   - The collector's cleanups run outside any testing/synctest bubble, so a
//     store started inside a bubble has to be closed inside it.
package memory

import (
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/bounded"
	"github.com/iqhive/iqkvs/memory/internal/memstats"
)

// Clock supplies time to a store. Injecting one makes expiry tests immediate
// and exact instead of slow and occasionally flaky.
type Clock = clock.Clock

// Hasher supplies the hash. Supplying your own is how a workload with unusual
// keys can be given a hash that suits them, and how the hash bake-off selects
// between candidates.
type Hasher = hash.Hasher

// EngineKind selects the table structure.
//
// The design proposes eleven designs for the read-dominated engine and
// eight for the balanced one, to be measured rather than argued about. They are
// selected here, so that a bake-off is a configuration change rather than a
// fork, and so that a default can be revisited when hardware or Go changes.
//
// Each kind's comment says what the design is and what it gives up, taken from
// the implementing package's own documentation. Not every kind can serve every
// front end; [Config.Validate] works that out from the tables' traits and
// refuses the pairs that cannot work.
type EngineKind uint8

// The table structures.
//
// The identifiers in brackets are the design's register of candidates:
// RM-* for the read-dominated family, B-* for the balanced one.
const (
	// EngineDefault selects the current default for the store being created.
	// It is what almost every caller should use: the default is whatever the
	// measurements chose, and it changes when they do.
	EngineDefault EngineKind = iota

	// EngineCOW is sharded copy-on-write maps, RM-B in the register. One atomic
	// load and one map lookup to read, a shard clone to write. The
	// read-dominated engine's default, and its permanent fallback: it
	// keeps shipping whatever wins, because its correctness argument fits in a
	// paragraph.
	EngineCOW

	// EngineStriped is sharded maps under read-write mutexes, B-A in the
	// register. Writes cost the same at any size; reads take a read lock, which
	// is a write to a shared cache line. The balanced engine's default.
	EngineStriped

	// EngineCOWSingle is one unsharded copy-on-write map, RM-A in the register
	// and the control against which sharding is measured. A read is the
	// shortest of any candidate here, one atomic load and one map lookup with
	// no shard index and no second indirection.
	//
	// It gives up everything sharding buys. A write copies every entry in the
	// store rather than a shard's worth, the store transiently holds two
	// complete maps so peak memory is double the resident set, and one mutex
	// serialises every writer however many are writing disjoint keys.
	EngineCOWSingle

	// EngineDirSwiss is a directory of open-addressed segments, RM-C in the
	// register. Each shard publishes a slice of many small immutable segments
	// behind one atomic pointer, and a write clones only the segment it
	// touches, so copying is bounded by the segment size rather than by the
	// shard size.
	//
	// It gives up a second indirection on every read, a directory clone that
	// grows with the store until it is what a write costs, and a rehash of
	// every key in a shard whenever the directory doubles, which gives the
	// write latency a tail that RM-B does not have.
	EngineDirSwiss

	// EngineDirMap is the same directory with segments that are plain Go maps,
	// RM-D in the register. It differs from [EngineDirSwiss] in the segment
	// type and in nothing else, which is what makes the pair measure the
	// segment rather than the engine around it.
	//
	// It gives up what [EngineDirSwiss] gives up. Where it differs is that a Go
	// map grows itself incrementally and quietly, so a segment here is never
	// rebuilt in one piece.
	EngineDirMap

	// EngineHAMT is a persistent hash array mapped trie, RM-E in the register.
	// A write copies the nodes from the root to the leaf it changes and shares
	// every other node, so it costs about log32(n) nodes rather than a whole
	// shard, and a snapshot is one pointer.
	//
	// It gives up the read path, which is the path a read-dominated engine
	// exists for: a lookup makes a dependent load per level where a flat table
	// makes one probe. It traces about 4.9 pointers per entry against a map's
	// two, so mark time scales worse with the number of entries. It does not
	// shard, so writers serialise on one mutex. And it allocates per write.
	EngineHAMT

	// EngineFreeze is a frozen table with a mutable overlay, RM-F in the
	// register. Writes land in a small overlay and the shard is rebuilt once
	// per overlay limit rather than once per write, on the bet that a
	// read-mostly store's writes arrive in bursts.
	//
	// It gives up a lookup in the overlay before every read of the frozen
	// table, and it frees nothing when a key is deleted: a deletion of a frozen
	// key writes a tombstone that hides the entry and keeps both its memory and
	// the tombstone's until the next merge.
	EngineFreeze

	// EngineDelta is a base map with a chain of immutable delta layers, RM-G in
	// the register. A write allocates one small layer instead of cloning the
	// shard, and the chain collapses into a fresh base once it grows past its
	// bound.
	//
	// It gives up miss latency. A miss must examine every layer before the base
	// can answer, so a chain of length k costs k+1 lookups, and that is the
	// design's worst case rather than an implementation detail. It also holds
	// every superseded value alive until the next collapse, so a hot key
	// rewritten k times keeps k values in memory rather than one.
	EngineDelta

	// EngineCOWRCU is [EngineCOW] with the garbage collector taken out of the
	// publication loop, RM-H in the register and the reason criterion 9
	// exists. Each shard recycles a ring of three generations rather than
	// dropping the map a publication displaced, so once a shard has published
	// three times it allocates nothing per publication at all.
	//
	// It gives up the free read, which is the whole question this engine is
	// here to answer. RM-B's read writes nothing to shared memory; a read here
	// must announce itself on the shard's state word with a compare-and-swap
	// and leave it with an atomic add, so that line moves between cores on
	// every single read.
	EngineCOWRCU

	// EngineRMK is an immutable index over dense identifiers, paged payloads
	// and an arena, RM-K in the register. Nothing in the index or the payload
	// vector is a pointer, so the collector traces almost nothing per entry,
	// and an overwrite copies one page rather than a shard.
	//
	// It gives up space and prompt reclamation. The arena is append-only, so an
	// overwrite leaves the superseded pair behind as waste and a delete leaves
	// an orphan; nothing is reclaimed until a compaction rebuilds the shard,
	// which happens under the writer's lock once the waste exceeds the live
	// bytes. It also gives up read latency, because a value must be resolved
	// out of the arena, and it caps a value at sixteen megabytes.
	EngineRMK

	// EngineSyncMap is the standard library's sync.Map behind the engine
	// interface, RM-I in the register and the baseline every custom table has
	// to beat. It exists to be honest rather than to win: a bake-off that
	// leaves out what most people reach for cannot say whether any of the
	// elaborate candidates is worth its complexity.
	//
	// It gives up write scaling, because every mutation is serialised by one
	// mutex: sync.Map offers no way to run a caller's read-modify-write
	// function atomically. It also gives up the snapshot entirely, because
	// sync.Map has no consistent view of itself at any instant, which is why it
	// cannot serve a [ReadMostly] store however read-dominated the workload.
	EngineSyncMap

	// EngineMutexMap is [EngineStriped] with sync.RWMutex replaced by
	// sync.Mutex and nothing else changed, B-B in the register. It is a
	// control: if the two differ in the bake-off, the lock type is the only
	// thing the difference can be attributed to.
	//
	// It gives up concurrent readers. Under a read-write mutex two goroutines
	// reading different keys in one shard overlap in the critical section;
	// under a plain mutex they serialise on the map lookup as well, so read
	// scaling is bounded by the shard count rather than by the core count.
	EngineMutexMap

	// EngineSwissLock is sharded open-addressed tables under read-write
	// mutexes, B-C in the register, and with it criterion 12a. It is B-A
	// with the Go map replaced, so the pair measures exactly one thing: what
	// SWAR group probing is worth when everything else is held equal.
	//
	// It gives up half the load factor on three of its four growth strategies,
	// because a strategy that owns its own growth must keep the table below the
	// point at which the table would rebuild itself. It also rehashes every
	// entry it migrates, because the table hands entries back without their
	// hashes.
	EngineSwissLock

	// EngineCLHT is the cache-line hash table, B-D in the register. The lock
	// moves from the shard into the bucket, and a bucket is exactly one cache
	// line, so two writes to different keys almost never contend and the
	// granularity grows with the store rather than being chosen in advance.
	//
	// It gives up the shard as a unit of anything but sweeping, and with it the
	// simple accounting a shard lock makes free: the bucket count, not the
	// configured shard count, is what decides write concurrency, so a store
	// tuned by its shard count is not tuned at all.
	EngineCLHT

	// EngineSeqLock is a striped open-addressed table whose reads take no lock,
	// B-E in the register. A reader reads a sequence counter, reads the data
	// and reads the counter again, keeping what it read only if the counter was
	// even and unchanged, so a read becomes plain loads rather than a
	// read-modify-write on a shared line.
	//
	// It gives up wait-free reads: a reader that meets an open window retries,
	// and after four attempts it takes the shard's read lock, which puts back
	// the shared write the design exists to avoid. A write costs more, three
	// atomic stores and two counter increments against one map assignment, and
	// the collector traces three pointers per entry against a map's two.
	EngineSeqLock

	// EngineBounded is the evicting sharded open-addressed table, B-F in the
	// register, and the only candidate here that is a cache rather than a map.
	// A write that would take a shard past its capacity asks an eviction policy
	// for victims first; every other candidate grows until the machine runs out
	// of memory.
	//
	// It gives up the promise that a key given to the store is still there
	// later, which is a different contract rather than a slower one. A caller
	// who requires that nothing is ever silently dropped must not choose it at
	// any speed, and its throughput is not comparable with a non-evicting
	// table's, because it can be made arbitrarily fast by making the capacity
	// arbitrarily small. It is selected by naming a policy in
	// [Config.Eviction], never by defaulting into it.
	EngineBounded
)

// EngineKinds returns every kind [EngineKind.String] names, in declaration
// order and beginning with [EngineDefault].
//
// It is a function rather than a package-level slice because a slice is mutable
// global state whatever the intention, and a caller that sorted or truncated
// the returned value would change what every later caller saw. A bake-off
// harness ranges over this, and so does the test that proves every kind has a
// name and can build a store that conforms.
func EngineKinds() []EngineKind {
	return []EngineKind{
		EngineDefault,
		EngineCOW,
		EngineStriped,
		EngineCOWSingle,
		EngineDirSwiss,
		EngineDirMap,
		EngineHAMT,
		EngineFreeze,
		EngineDelta,
		EngineCOWRCU,
		EngineRMK,
		EngineSyncMap,
		EngineMutexMap,
		EngineSwissLock,
		EngineCLHT,
		EngineSeqLock,
		EngineBounded,
	}
}

// String returns the engine kind's name.
func (e EngineKind) String() string {
	switch e {
	case EngineDefault:
		return "default"
	case EngineCOW:
		return "cow"
	case EngineStriped:
		return "striped"
	case EngineCOWSingle:
		return "cowsingle"
	case EngineDirSwiss:
		return "dirswiss"
	case EngineDirMap:
		return "dirmap"
	case EngineHAMT:
		return "hamt"
	case EngineFreeze:
		return "freeze"
	case EngineDelta:
		return "delta"
	case EngineCOWRCU:
		return "cowrcu"
	case EngineRMK:
		return "rmk"
	case EngineSyncMap:
		return "syncmap"
	case EngineMutexMap:
		return "mutexmap"
	case EngineSwissLock:
		return "swisslock"
	case EngineCLHT:
		return "clht"
	case EngineSeqLock:
		return "seqlock"
	case EngineBounded:
		return "bounded"
	default:
		// The number rather than the word "unknown", because this stringer is
		// formatted into configuration refusals and a caller who set a kind
		// this package does not have needs to see which one they set.
		return "engine(" + strconv.Itoa(int(e)) + ")"
	}
}

// snapshots reports whether the table this kind selects can produce a
// point-in-time view of itself.
//
// It restates each table's Traits.Snapshot, because a role has to be refused
// before the table it names is built and traits are only available afterwards.
// TestEngineSnapshotClaimsMatchTheTables builds every kind and compares the two,
// so a kind added here with the wrong answer fails a test rather than surprising
// a caller of [ReadMostly.Snapshot].
func (e EngineKind) snapshots() bool {
	switch e {
	case EngineDefault, EngineCOW, EngineCOWSingle, EngineCOWRCU,
		EngineDirSwiss, EngineDirMap, EngineHAMT, EngineFreeze,
		EngineDelta, EngineRMK:
		return true
	default:
		return false
	}
}

// evicts reports whether the table this kind selects may discard an entry the
// caller stored.
//
// It restates each table's Traits, for the same reason [EngineKind.snapshots]
// does, and is checked against them by the same test.
func (e EngineKind) evicts() bool { return e == EngineBounded }

// orders reports whether the table this kind selects can visit keys in
// bytewise order when it is asked to, which is what [Config.OrderedScan] asks
// for.
//
// It restates the tables' Traits.Ordered, for the same reason
// [EngineKind.snapshots] restates Traits.Snapshot: the request has to be
// refused before the table it names is built. It is asked of the kind rather
// than of a built table because a table only reports Ordered once it has been
// asked to order, so the traits of a table built from an unordered
// configuration cannot answer it.
//
// One kind orders. RM-K keeps a second, sorted view of each shard's
// identifiers and maintains it on the writes that change the set of keys,
// which is nearly free there because those writes already rebuild the shard's
// index; every other table here visits keys in whatever order it holds them.
func (e EngineKind) orders() bool { return e == EngineRMK }

// segments reports whether the table this kind selects indexes each shard with
// an extendible-hashing directory of segments, which is the arrangement
// [Config.MaxShardEntries] sizes.
//
// It restates which tables have a directory, for the reason
// [EngineKind.snapshots] restates a trait: the field has to be refused before
// the table that would honour it is built. There is no trait to restate here,
// because a segment size is a tuning parameter rather than something a caller
// can be promised, so what keeps this honest is
// TestMaxShardEntriesReachesTheDirectoryAndNoOtherTable, which builds every
// kind at two occupancies and requires exactly the kinds named here to describe
// themselves differently.
func (e EngineKind) segments() bool {
	return e == EngineDirSwiss || e == EngineDirMap
}

// StatsMode says how much read-side accounting a store does.
//
// Counting a read means writing to shared memory on the path that exists not
// to, so this is off by default. When it is off the read-side figures in
// [iqkvs.Stats] are zero and mean unknown, which [iqkvs.Stats.ReadAccounting]
// says explicitly. The two modes that count differ in what a read pays and in
// what the figures are: [StatsExact] counts every read and its figures are
// counts, [StatsSampled] counts one read in a power of two and its figures are
// estimates, which [iqkvs.Stats.Sampled] says and the descriptor repeats. The
// write-side figures are counted exactly whatever this is set to.
//
// Which of the three should be the default is criterion 11, and it is a
// measurement rather than an opinion: the three are built in
// memory/internal/memstats to be compared, and this field is how a caller,
// and the bake-off, selects between them.
type StatsMode uint8

// The statistics modes.
const (
	// StatsOff counts nothing on the read path. The default.
	StatsOff StatsMode = iota
	// StatsExact counts every read, on one of a set of counters padded to
	// their own cache lines, as many as there are processors, in exchange for
	// one atomic increment per read. Which counter a read moves is drawn from
	// a lock-free per-thread generator rather than taken from the processor
	// the read is on, because Go offers no supported way to ask, so the
	// counters spread the writes rather than confining each to one core:
	// under many readers every counter's line is written by many of them.
	// The descriptor's note says the same, in the words a caller reads.
	StatsExact
	// StatsSampled counts one read in a power of two, decided per read by a
	// draw from a lock-free per-thread generator, and multiplies the count
	// back when it is reported. A read the draw does not select touches no
	// shared memory at all, which is the whole of what the mode buys, and the
	// read-side figures are estimates whose error shrinks with the square root
	// of the number of reads: [iqkvs.Stats.Sampled] says so, and the
	// descriptor says by what factor.
	StatsSampled
)

// String returns the mode's name, and reports a value that is neither constant
// as the number it holds.
//
// It has the default arm [QueueFullPolicy.String] has, for the reason given
// there. Nothing formats this one into a refusal today, and the shape is the
// trap rather than the site: a stringer that answers a valid name for every
// value it does not know is a stringer that will lie the first time somebody
// puts it in a message, and it is the same two-valued shape that had already
// done exactly that next door.
func (s StatsMode) String() string {
	switch s {
	case StatsOff:
		return "off"
	case StatsExact:
		return "exact"
	case StatsSampled:
		return "sampled"
	default:
		return "stats-mode(" + strconv.Itoa(int(s)) + ")"
	}
}

// counters builds the read-side accounting [Config.Stats] names, as sparse as
// [Config.StatsSampleShift] asks when the mode samples.
//
// It is the one place a mode becomes something the byte store's read path
// calls, and memory/generic's newCounters is the same switch for the same
// reason, so a mode this switch does not know cannot be given counters that
// quietly count nothing: [Config.ValidateShared] refuses such a value first,
// and the default arm is what says so if a constructor is ever reached without
// it. It is a method on the configuration rather than on the mode because the
// shift travels with the mode, and a switch on the mode alone was how every
// sampled store came to count at the one factor the package defaults to.
func (c Config) counters() memstats.Counters {
	switch c.Stats {
	case StatsOff:
		return memstats.NewOff()
	case StatsExact:
		return memstats.NewExact(memstats.Config{})
	case StatsSampled:
		// The conversion is safe because [Config.ValidateShared] has refused
		// every value outside [StatsSampleShifts] and zero is the default on
		// both sides; the clamp is so that this line stays safe if a caller
		// ever reaches it without validating, rather than wrapping a negative
		// number into a shift wider than the word.
		return memstats.NewSampled(memstats.Config{SampleShift: uint(max(c.StatsSampleShift, 0))})
	default:
		panic("memory: statistics mode " + c.Stats.String() + " reached a constructor without being refused")
	}
}

// StatsSampleShifts returns the values [Config.StatsSampleShift] accepts, in
// ascending order: the shifts whose sampling factors are the two ends of the
// range criterion 11 names, one read in a hundred and twenty-eight and one
// in two hundred and fifty-six. Zero is accepted too and is not in this list,
// because it selects the default rather than a point of its own.
//
// It is a function rather than a package-level slice for the reason
// [SweeperStrategies] is: a slice is mutable global state whatever the
// intention. It is exported so that the sweep which has to decide across the
// range can ask for the range rather than repeat it.
func StatsSampleShifts() []int {
	return []int{7, 8}
}

// ExpirationConfig configures expiry.
type ExpirationConfig struct {
	// Disabled removes expiry support entirely, and the store stops advertising
	// it. Use it when nothing in the workload expires and the descriptor should
	// say so.
	Disabled bool

	// ClockResolution is how coarsely time is tracked on the read path. Zero
	// selects one millisecond; a negative value selects an exact clock read per
	// operation, which is more precise and considerably more expensive.
	//
	// Expiries round up to this, never down, and are measured from a reading
	// of the clock taken at the write, so a coarse clock can only ever keep a
	// value alive too long, never remove it early, however late the goroutine
	// that refreshes it runs. A read may return an entry up to this long past
	// its deadline while that goroutine keeps time, and longer by however late
	// it runs. The operations whose answer is about a deadline, Expiration,
	// Touch, GetAndTouch and Persist, take a reading of the clock as well, and
	// a write that carries a deadline decides whether the key is there at the
	// reading it measured it from, so none of them reports more time left than
	// a key has, or finds, renews or replaces a key past its deadline.
	ClockResolution time.Duration

	// SweepInterval is how often the store looks for expired entries to
	// reclaim. Zero selects one second.
	//
	// Reclamation affects memory, not correctness: an expired entry is
	// invisible from the moment it expires, whether or not anything has
	// reclaimed it yet.
	SweepInterval time.Duration

	// SweepBudget bounds how many entries one sweep removes from one shard, so
	// that reclaiming a large number of simultaneous expiries does not stall
	// writers.  Zero selects a reasonable default.
	SweepBudget int

	// Sweeper names the strategy that reclaims an expired entry, from
	// [SweeperStrategies]. The empty name is the default and selects the sweep
	// every table here already does: one pass over one shard at a time, under
	// that shard's own lock, taking at most SweepBudget entries from each.
	//
	// It changes what reclamation costs and never what an operation sees. An
	// entry whose deadline has passed is invisible from the instant it passes,
	// whatever has or has not reclaimed it, so what a strategy decides is how
	// long the memory behind it is held and who pays to find it. A strategy
	// that keeps the deadlines ordered knows exactly when to wake and pays to
	// keep the order; one that keeps them unordered walks to find out and wakes
	// early; one that keeps none costs nothing and frees nothing. Which of
	// those suits a workload is criterion 14, and B-MEM-03 is the suite
	// that settles it.
	//
	// In a store of this package a strategy is told a key and a deadline as the
	// write happens, and it names the entries a pass reclaims and the moment
	// the store next wakes. So it decides both halves: what the write costs to
	// file, and what the pass costs to reclaim. A store that names none keeps
	// the reclamation every table here always had, a walk of one shard at a
	// time removing whatever it finds expired, which costs a write nothing and
	// a pass the size of the shard.
	//
	// This type is also the configuration of memory/generic, and that store
	// accepts fewer of these names than this one does. Naming a key is what
	// makes the strategies differ from one another, and a strategy files a
	// string where a generic store's key is of type K, which it hashes and
	// compares for equality and never renders as bytes. So a generic store
	// refuses every strategy that reclaims of its own accord, rather than
	// accepting one and giving it a shard where it asked for a key; it honours
	// the empty name and "lazy", and generic.Config.Validate names them in the
	// refusal. Nothing else in this field means anything different in the two,
	// and the two paragraphs below hold for both.
	//
	// Two of them have consequences worth stating here. Naming "lazy" starts no
	// background goroutine at all and files nothing on the write path, so
	// nothing is ever reclaimed until the entries are overwritten, Sweep is
	// called by hand, or a bound would otherwise have refused a write; a store
	// configured that way reports iqkvs.LogicallyEnforced in its descriptor,
	// because filtering on read is all it does. Naming any of them alongside
	// Expiration.Disabled is refused, because a store where nothing expires has
	// nothing for a strategy to reclaim.
	//
	// A strategy costs memory of its own, per shard, whether or not anything
	// expires: the deadlines it holds, plus whatever fixed structure it has.
	// "wheel" is the one where the fixed part dominates, since its buckets
	// exist whether they hold one key or a million.
	Sweeper string
}

// SweeperStrategies returns the strategy names [ExpirationConfig.Sweeper]
// accepts, in a fixed order. The empty name is accepted too and is not in this
// list, because it selects the sweep the tables already do rather than one of
// these.
//
// It is a function rather than a package-level slice for the reason
// [EngineKinds] is: a slice is mutable global state whatever the intention, and
// a caller that sorted or truncated it would change what every later caller
// saw. The names are written out rather than asked of the strategies
// themselves, because building one of each to read their names would allocate a
// timing wheel every time a configuration is validated, which is once per store
// built. TestSweeperStrategiesAreTheOnesTheExpirePackageHas builds them and
// compares, so a strategy added there and not here fails a test rather than
// being unreachable from the configuration.
func SweeperStrategies() []string {
	return []string{"incremental", "wheel", "heap", "lazy"}
}

// AdmissionFilters returns the filter names [Config.Admission] accepts, in a
// fixed order. The empty name is accepted too and is not in this list, because
// it selects no filter at all rather than one of these.
//
// It is a function rather than a package-level slice for the reason
// [SweeperStrategies] is. There is one filter today and it is named here rather
// than read out of memory/internal/evict, because that package keeps no
// register of its filters to walk; a second one is added to this list in the
// commit that adds it there, and
// TestAdmissionFiltersReachEveryFilterTheEvictPackageHas checks the ones that
// exist.
func AdmissionFilters() []string { return []string{"tinylfu"} }

// EvictionPolicies returns the policy names [Config.Eviction] accepts, in a
// fixed order. The empty name is accepted too and is not in this list, because
// it selects no policy at all rather than one of these.
//
// It is a function rather than a package-level slice for the reason
// [EngineKinds] is: a slice is mutable global state whatever the intention, and
// a caller that sorted or truncated it would change what every later caller
// saw. Which policies are here, and why they are measured rather than chosen,
// is criterion 10.
func EvictionPolicies() []string { return bounded.PolicyNames() }

// QueueFullPolicy says what a write does when the managed writer's queue is
// full.
type QueueFullPolicy uint8

// The behaviours when the queue is full.
const (
	// QueueBlock makes the caller wait for room. The default, because it is the
	// only one of the two that keeps the promise a synchronous write already
	// makes: a write that returned without an error was accepted. It converts a
	// writer that cannot keep up into back pressure the caller can see, rather
	// than into data that quietly went nowhere.
	QueueBlock QueueFullPolicy = iota

	// QueueReject returns [iqkvs.ErrCapacity] instead of waiting. Choose it
	// when a late write is worth less than a fast failure, which is true of
	// telemetry and untrue of almost everything else.
	QueueReject
)

// String returns the policy's name, and reports a value that is neither
// constant as the number it holds.
//
// The default arm is not tidiness. This stringer is what a configuration
// refusal formats a caller's field through, and the version that answered
// "block" for everything that was not [QueueReject] told a caller who had set
// forty-two that their field held the one value that would have been fine. A
// stringer used in a diagnostic has to be able to say "this is not one of
// mine", because the caller reading the message is looking at a field they set
// wrongly and needs to see it.
func (p QueueFullPolicy) String() string {
	switch p {
	case QueueBlock:
		return "block"
	case QueueReject:
		return "reject"
	default:
		return "queue-full-policy(" + strconv.Itoa(int(p)) + ")"
	}
}

// WriterConfig configures the managed asynchronous writer.
//
// The writer exists so that a caller whose writes arrive faster than one engine
// can absorb them can hand them to a goroutine the store owns, instead of
// building their own queue and getting the shutdown wrong. It is off by
// default: an asynchronous write changes when a value becomes visible, which is
// a semantic change and not a tuning knob, so nothing gets it without asking.
type WriterConfig struct {
	// QueueDepth is how many writes may be waiting to be applied. Zero, the
	// default, means there is no writer at all and every write is applied on
	// the calling goroutine.
	//
	// Depth is latency: a queue of n writes is n writes of delay before the
	// last of them is visible to a reader, and every one of them is lost if the
	// process dies, because this store is not durable in any sense. Prefer the
	// smallest depth that absorbs the bursts you actually see.
	QueueDepth int

	// WhenFull says what a write does once QueueDepth writes are already
	// waiting. The default is [QueueBlock], which is the behaviour a caller who
	// did not think about it will expect from something that looks like a write.
	WhenFull QueueFullPolicy

	// Coalescing lets writes that are waiting together be merged before they
	// are applied, so that a burst of writes to one key costs one application
	// and one publication rather than one of each per write.
	//
	// Off is the default. What it costs is the intermediate value: a write
	// merged into a later one is never performed, so no reader ever sees it and
	// no subscriber is ever told about it. That is not a weaker watch, and it
	// is not a reason to change the descriptor. What the descriptor promises is
	// that no change the store made is missed while a subscription is live, and
	// a write that was merged away is not a change the store made. What a
	// subscriber gives up is the ability to read the caller's calls back out of
	// the stream: it learns where a key ended up rather than every step it took.
	// The descriptor is byte for byte the same with this on and off, which
	// TestSwitchingCoalescingOnDoesNotChangeTheDescriptor keeps true, so a
	// store switching it on has nothing to change there. What it buys is the
	// applications and the publications a burst no longer makes, which is
	// criterion 33, and B-MEM-07 is the suite that says whether the trade
	// is worth taking.
	//
	// It also changes the order in which writes to two different keys reach the
	// store, and it does not put another order in that one's place. A merged
	// write takes the place its key already holds when the earlier write to it
	// is still waiting, and a fresh place at the back when the drain goroutine
	// has already taken that earlier write out of the queue, so which of two
	// keys the store is asked for first is decided by where that goroutine had
	// got to. [Writer] says so in full, and says what is left to rely on: the
	// order within one key, and what the store holds once the queue has drained.
	//
	// It applies to the managed writer, which is the one thing here that ever
	// holds two writes to one key at once, and never to a synchronous Set,
	// whose whole contract is that the value is in the store when it returns;
	// see the capacity and coalescing rules, which describes an explicit batch as the second place it
	// would apply, and that half is not implemented: a batch is applied as it is
	// called, entry by entry, whatever this field says.
	//
	// It therefore needs a queue to act on, and [Config.Validate] refuses it
	// alongside a QueueDepth of zero rather than accepting a field with nothing
	// to do.
	Coalescing bool
}

// maxShardEntries is the largest mean segment occupancy [Config.MaxShardEntries]
// may name.
//
// A segment holding this many entries is already what a write copies, so a
// directory of them buys nothing that [EngineCOW]'s whole-shard copy does not,
// and what such a configuration describes is that engine with a second
// indirection on the read path rather than the design this field exists to
// tune. The sweep the bake-off runs stops well short of it.
//
// The point of having a bound here is that such a number is refused at the
// field the caller set, in a message that says what a segment that large costs
// them. The directory refuses one past its own bound too, but it does so by
// panicking about a field it calls something else, which tells a caller of this
// package nothing about which of their settings was wrong. This bound is the
// lower of the two, so every value this package accepts is one the directory
// accepts and keeps as it was written, and nothing between here and the table
// alters it. That ordering is the property, not the arithmetic: were this bound
// ever raised past the directory's, validation here would accept a number that
// the constructor then panicked on, which is
// TestEveryOccupancyThisPackageAcceptsIsOneTheDirectoryKeeps.
const maxShardEntries = 1 << 16

// MaxShards is the largest shard count [Config.Validate] accepts.
//
// A shard is a partition for concurrent writers, not a unit of capacity: the
// useful range is around the number of goroutines that write at once, and
// sixty-five thousand is already far past any machine. What is on the other
// side of the bound is not a slow store but an allocation of one table per
// shard made before anything could notice, which is what a connection string
// asking for a trillion of them used to do.
//
// It is a bound rather than a clamp because a configuration that asked for
// something impossible should be told, not quietly given something else: a
// caller who wrote shards=999999999999 meant something, and it was not sixty-four.
const MaxShards = 1 << 16

// Config configures a store.
//
// The zero value is usable. Every field that affects behaviour rather than
// performance is reported in the descriptor, so that a caller can see what they
// configured without reading the configuration back.
//
// A few of its fields also carry a connection string, and the parser for that
// is generated from the tags below rather than written beside them. What the
// generator can reach is what a connection string can set, which is why the
// expiry switch is not among them: it lives inside [ExpirationConfig], the
// generator reads the tags of one struct, and a second top-level field meaning
// the same thing would be the mapping written twice that the generator exists
// to prevent. Section 26's reference grammar is illustrative and names a ttl
// parameter; expiry is on by default and turning it off changes what the
// descriptor advertises, which is a decision worth making in Go.
//
//dsn:generate scheme=memory
type Config struct {
	// Front names which of this package's two stores a configuration is for,
	// and is the selector a connection string puts where a host would go:
	// memory://readmostly or memory://balanced.
	//
	// It exists for the connection string and the four constructors ignore it.
	// A caller writing Go calls [NewReadMostly] or [NewBalanced] and never sets
	// this; what a connection string cannot do is call a function, so the
	// selector has to be a value somewhere, and beside the rest of the
	// configuration is where a reader of the grammar will look for it.
	//
	// Whether the store is bounded follows from [Config.Eviction] rather than
	// from a third and fourth selector, which is the shape section 26's
	// reference grammar has.
	Front string `dsn:"@host,enum=readmostly|balanced"`

	// ExpectedEntries sizes the store's initial tables, so that filling it does
	// not repeatedly grow and rehash them.
	ExpectedEntries int `dsn:"entries"`

	// Shards is the number of independently written partitions. Zero selects a
	// default.
	//
	// More shards mean cheaper writes for the copy-on-write engine and less
	// contention for the striped one, at the cost of memory and of spreading
	// each scan over more places.
	Shards int `dsn:"shards"`

	// MaxShardEntries is the mean number of entries a segment holds before the
	// extendible-hashing directory that indexes it doubles. It is what
	// [EngineDirSwiss] and [EngineDirMap] are built around, and what those
	// tables call their segment size. Zero selects the directory's own default,
	// which is what they used before this field existed.
	//
	// It spends a write to buy a read. A write clones the segment it touches
	// and the directory that indexes it, so a larger occupancy copies more
	// entries per write and leaves a smaller directory for a read to walk and
	// keep in cache, while a smaller one makes the copy cheap until cloning the
	// directory costs more than the shrinking saved. Where the sum is smallest
	// depends on how many entries a shard holds, which is why this is swept
	// against Shards rather than chosen on its own: criterion 5, settled
	// by the B-RM suites.
	//
	// The entries it counts are the ones one shard physically holds, and not the
	// ones a walk of that shard would visit. An entry whose deadline has passed
	// and which no sweep has reached is invisible to every operation and is
	// still occupying its slot, so it brings the next doubling on exactly as a
	// live entry does, and a store sized against what a scan returns has been
	// sized against the smaller of the two numbers.
	//
	// The count is per shard, and the store reports no per-shard number.
	// [iqkvs.Stats.Entries] is the physical count for the whole store, so what
	// this field is compared against is that divided by Shards, and a caller
	// who reads Entries and compares it with this field directly is out by the
	// shard count: at the sixty-four shards a caller who configures nothing
	// gets, a store whose shards are each at the occupancy this names reports
	// sixty-four times it. Len is the other number again, the visible one, and
	// it is store-wide too.
	//
	// Setting it alongside an engine that has no directory is refused by
	// [Config.Validate] rather than ignored, because a bake-off row whose
	// column moved and whose store did not is worse than no row at all.
	MaxShardEntries int

	// MaxKeyBytes and MaxValueBytes reject oversized items before storing
	// them. Zero, the default, asks for no limit of your own and leaves the
	// one the store cannot do without: a store whose contents can be written
	// out as an image cannot keep an item of more than [MaxImageItemBytes]
	// bytes, and every store this package builds can be written out as an
	// image. A zero here is therefore reported in the descriptor as that
	// bound, which is the number the write path actually refuses on, rather
	// than as no limit at all.
	//
	// A limit above that bound is refused by [Config.Validate], and so panics
	// in every constructor, rather than being accepted and quietly narrowed to
	// it. A caller who asks for a larger one has decided something about their
	// workload, and a store that took the field, published a far smaller
	// number and then refused writes far below what was asked would leave that
	// decision looking honoured when nothing honoured it. driver/file refuses
	// the same field for the same reason: a bound the format imposes is a
	// configuration error at the door, not a surprise at the first large
	// write.
	MaxKeyBytes   int
	MaxValueBytes int

	// MaxEntries bounds how many entries the store holds. Zero, the default,
	// means unbounded, which is what every store here is today.
	//
	// Unbounded is the default because it is what callers expect, and it is a
	// memory leak whenever the key space is unbounded. The production checklist
	// in the documentation says so; this field is how you act on it.
	//
	// The entries it bounds are the ones the store is holding, and not the ones
	// a caller can see. An entry whose deadline has passed and which no sweep
	// has reached is invisible to every operation and is still occupying its
	// place, so it counts against this bound. [iqkvs.Stats.Entries] is that
	// count where a caller can read it, and Len is the other one.
	//
	// What happens at the bound depends on [Config.Eviction]. With no policy
	// named, a write that would create a new entry is rejected with
	// [iqkvs.ErrCapacity] and nothing already stored is disturbed, which is why
	// a bounded store still reports that it does not evict. With a policy
	// named, the store discards entries the policy chooses instead.
	//
	// A write that is about to be refused for want of room first gives back
	// whatever has expired, so a store whose entries have all expired serves the
	// next caller rather than turning them away until a sweep gets round to it.
	// [store.reclaimForWrite] is that escape, and it is reached only on a
	// refusal the write was going to be given anyway.
	MaxEntries int64 `dsn:"maxentries"`

	// Eviction names the policy that chooses what to discard once MaxEntries is
	// reached, from [EvictionPolicies].
	//
	// The empty name is the default and means nothing is ever discarded: the
	// store rejects instead. That is the right default because a store that
	// silently drops a key it accepted answers a different question from a map,
	// and a caller has to ask for that rather than be given it by a field they
	// left blank. Naming a policy selects [EngineBounded], because it is the
	// only table here that can keep a bound, and it requires MaxEntries: a
	// policy with no bound has nothing to decide.
	//
	// Which policy wins is a property of the trace rather than of the policy,
	// which is why there are seven of them and no recommendation: see decision
	// point 29. Naming one alongside an Engine that never discards an entry is
	// refused by [Config.Validate] rather than ignored, because the store's
	// descriptor is built from this field and would otherwise tell a caller
	// that their keys might be discarded by a store that keeps every one.
	Eviction string `dsn:"evict,enum=s3fifo|fifo|clock|lru|approxlru|sampledlfu|reject"`

	// Admission names the filter that decides whether a new entry is worth the
	// entry it would displace, from [AdmissionFilters]. The empty name is the
	// default and is what bounded mode does today: every write the policy can
	// make room for is admitted.
	//
	// A filter is what a cache defends its resident set with, and eviction on
	// its own cannot. To a policy every new key looks as good as the entries it
	// pushes out, so one pass over cold data empties a cache that took hours to
	// fill; a filter answers the other half of the question, whether the
	// candidate has been asked for often enough to be worth the victim. Which
	// filter earns its keep depends on the trace rather than on the filter,
	// which is criterion 10 and what B-EV-01 measures.
	//
	// Asked for often enough counts reads as well as writes, which is the
	// question a read-through cache is actually asking: such a store writes its
	// working set once and reads it for the rest of its life, so a filter that
	// weighed writes alone would rank a resident nobody has stopped asking for
	// level with a scan key written once.
	//
	// So this option has a price on the read path, and it is the only option
	// here that has one. A read of a filtered store that finds an entry adds
	// one to a counter its shard's readers share, and one such read in a fixed
	// power of two goes on to be counted in the filter itself, which is several
	// atomic read-modify-writes on lines chosen by the key. Neither is
	// avoidable while the sampling is even: something has to vary per read for a
	// sampler to be a sampler, and a thing that varies per read is a word
	// written per read. Nothing is refused or delayed by it, and a store that
	// leaves this field empty pays none of it at all.
	// BenchmarkGetWithAndWithoutAnAdmissionFilter is the pair of numbers that
	// says how much, and the descriptor says that this store's reads pay it, so
	// that a caller choosing a filter knows they are choosing that too.
	//
	// What it costs a write is the sketch to keep, and the gate on the writes
	// that displace a resident entry. A store below its bound displaces nothing
	// and never reaches the gate at all. The gate weighs a candidate against a
	// resident, so it is only ever asked about a write that would really
	// displace one: a store whose entries have all expired holds nothing an
	// operation can see, and takes writes rather than refusing them on behalf of
	// entries that are not there.
	//
	// It means something only where something is displaced, so naming one
	// alongside an engine that never discards an entry, or alongside the
	// eviction policy that refuses the write instead of discarding anything, is
	// refused by [Config.Validate] rather than ignored.
	Admission string

	// EvictionSeed seeds the eviction policy and the admission filter of the
	// bounded table, so that a run of a bounded store can be repeated.
	//
	// What it decides is every choice bounded mode makes by drawing a number.
	// The "approxlru" and "sampledlfu" policies choose a victim among a
	// handful of entries drawn at random, and the seed is what their draws
	// come from; the "tinylfu" filter counts keys in a sketch whose rows are
	// hashed under the seed, so it decides which keys collide in the sketch's
	// counters and so which candidates the filter over-estimates. Two stores
	// built with one seed, one Hasher and one bound, and given one sequence of
	// operations from one goroutine, therefore make the same choice at every
	// step and report the same hits, evictions and refusals. That is what the
	// design's benchmark rules ask of a seed, fixed and printed beside
	// the figure it produced, so that a hit ratio in a decision is a
	// number somebody else can get again rather than a draw.
	//
	// What it does not decide matters as much. It does not seed the hash: a
	// nil Hasher is seeded afresh for every store, and the hash is what puts a
	// key in a shard and what a policy knows an entry by, so two stores that
	// are to behave alike need the same Hasher as well as the same seed. It
	// does not decide the order in which concurrent callers reach the store,
	// so a trace replayed from several goroutines repeats only as far as their
	// interleaving does. And it changes nothing on a policy that never draws a
	// number: the default policy, the plain queue, the clock and the list
	// choose the same victims whatever this holds, given the same hasher, and
	// they accept the field so that a sweep across every policy can set it
	// once and print it beside every column.
	//
	// Every shard's policy and filter are given this one number. Zero is the
	// default and means each of them draws a seed of its own when the store is
	// built, which is what bounded mode did before this field existed: two
	// stores built alike then do not sample in lockstep, and no run of either
	// can be repeated.
	//
	// It is refused by [Config.Validate] outside bounded mode rather than
	// ignored, because a store that never discards an entry builds no policy
	// and no filter for a seed to reach, and a field a caller set that the
	// store never reads is a belief about the store that nothing corrects.
	// Bounded mode is what Eviction and MaxEntries select, and what the two
	// cache constructors select by being asked for.
	EvictionSeed uint64

	// Clock supplies time. A nil clock means the system clock.
	//
	// Unless [ExpirationConfig.ClockResolution] is negative, a store that has
	// used an expiry reads this clock from a goroutine of its own, which holds
	// the clock until the store is closed. A clock that refers back to the
	// store it was given to therefore keeps that store reachable, and a store
	// that is reachable is never collected, so the backstop that stops a store
	// nobody closed never runs for it: close such a store. See the package
	// documentation's section on lifetime.
	Clock Clock

	// Hasher supplies the hash. A nil hasher means a randomly seeded one, which
	// is what makes a key set that floods one process useless against another.
	Hasher Hasher

	// Expiration configures expiry.
	Expiration ExpirationConfig

	// Stats selects how much read-side accounting to do, and so what a read
	// pays and what the read-side figures of [iqkvs.Stats] are; see
	// [StatsMode]. Off by default, because the read path exists not to write.
	Stats StatsMode

	// StatsSampleShift is how sparse sampled counting is: one read in two to
	// the power of it is counted, and the count is multiplied back when it is
	// reported. Zero selects the package's default, which is the low end of
	// the range below. Any other value has to be one [StatsSampleShifts]
	// lists, and is refused otherwise; and a value set beside a Stats that is
	// not [StatsSampled] is refused as well, whatever the value, because a
	// shift on a store that counts every read, or none, is a field nothing
	// reads.
	//
	// criterion 11 names the sampled candidate as a range rather than a
	// point, one read in a hundred and twenty-eight to one in two hundred and
	// fifty-six, and this is how a caller, and the bake-off, run both ends of
	// it. The sparser the sample, the fewer reads pay the atomic increment and
	// the more reads it takes for the figures to settle, and which end is the
	// right trade is what the record has to decide. The descriptor's note
	// names the factor a store was actually built with, so two stores that
	// differ only here do not describe their figures in the same words.
	StatsSampleShift int

	// CheckContext makes every operation reject an already-cancelled context
	// before doing any work. A nil pointer, the zero value, means on.
	//
	// On is the default, and the reasoning is the memory engines' context semantics, which records criterion 4 as
	// provisional and its criterion as a measurement of what reading ctx.Err()
	// on a cancellable context costs, against a threshold that the decision is the place
	// for rather than this comment. That measurement has not run on an
	// authoritative reference machine, so the default is the leading candidate
	// rather than a conclusion, and it is this one because an
	// in-process store is exactly where honouring cancellation is cheapest and
	// a store that ignored it would make a cancelled request's remaining work
	// invisible. Set it to false if the measurement on your machine disagrees.
	//
	// A nil context is always [iqkvs.ErrInvalidArgument] whatever this says,
	// because that check is a nil comparison rather than a load.
	CheckContext *bool

	// Writer configures the managed asynchronous writer, which is off unless
	// [WriterConfig.QueueDepth] is set.
	//
	// Two constructors read it. [NewReadMostly] and [NewBalanced] build the
	// queue, own its goroutine, drain it on the store's own Flush and drain it
	// again when the store is closed, and the queue itself is reached through
	// [ReadMostly.Writer] or [Balanced.Writer].
	// [NewReadMostlyCache] and [NewBalancedCache] build no writer at all, so a
	// queue depth alongside an eviction policy is refused by [Config.Validate]
	// rather than accepted and dropped: naming the constructors here and
	// refusing there are the same statement, because a field a caller set and
	// the store never read is a belief about the store that nothing corrects.
	// A caller who wants a queue in front of a cache builds one with
	// [NewWriter] and owns its lifetime.
	Writer WriterConfig

	// Engine selects the table structure. Leave it as the default unless you
	// are running a bake-off.
	Engine EngineKind

	// OrderedScan asks for a table that visits keys in bytewise order.
	//
	// It is a promise about every enumeration the store offers, and not about
	// the plain ascending one alone: a scan, a key enumeration, an iterator, a
	// prefix scan, a bounded range, a limited scan, a reverse scan and the
	// snapshot walk a consistent scan is served from all hand keys back in
	// bytewise order. It holds after single writes, after deletions, after a
	// plain batch and after an atomic one, and it holds while other goroutines
	// are writing, so there is no arrangement of keys, of shards or of
	// concurrent operations under which a walk hands back a key smaller than one
	// it has already handed back. That is the same promise the engine seam's
	// Traits.Ordered makes to the table behind this store, in the same words,
	// because a caller reads this field and the author of the next ordered table
	// reads that one and the two have to be the same thing.
	//
	// TestAnOrderedStoreEnumeratesInBytewiseOrder holds the enumerations in both
	// roles, TestAnOrderedSnapshotWalksInBytewiseOrder holds the snapshot walk
	// and the consistent scan served from it, and
	// TestAnOrderedScanIsBytewiseWhileWritesAreInFlight holds the case that
	// cannot be got right by sorting the result. The write paths the order has to
	// survive are held at the engine seam, by the contract every table claiming
	// the trait is run through, so a table added later is held to these words
	// without anybody remembering to copy a test.
	//
	// It says nothing about time. Whether an enumeration observes one instant is
	// [iqkvs.ScanOptions.Consistent] and the capability behind it, which is a
	// separate promise this field neither makes nor strengthens, so a key
	// written while a scan runs may or may not appear in that scan. What it may
	// not do is appear out of order.
	//
	// Off is the default and off is what every table here does. What ordering
	// costs is the write: a structure that keeps its keys in order does work on
	// every write that a hash table does not, and it does that work whether or
	// not anything ever scans, which is why this is asked for rather than
	// always on. Which structure pays least for it is criterion 15.
	//
	// What the store actually does is in the descriptor rather than in this
	// field. When this is on and the table really does order, the descriptor
	// reports bytewise ordering, the ordered-scan capability and what the order
	// costs a write; when it is off it reports what an unordered store reports.
	// A caller reads it there, because a request is not a promise.
	//
	// [EngineRMK] is the table that honours it, and [Config.Validate] refuses
	// it for every other kind rather than accepting a request the table will
	// not meet. What it costs there is a second copy of four bytes per live
	// entry on the writes that insert or remove a key, which are the writes
	// that already rebuild the shard's index; a write that only changes a value
	// pays nothing, and neither does a read.
	//
	// The generic front end refuses it outright, because a key there is a K it
	// hashes and compares for equality and never renders as bytes, so there is
	// no bytewise sequence for a walk to visit. That refusal is a property of
	// the key type rather than of the structures, and generic.Config.Validate
	// says so where a caller meets it.
	OrderedScan bool

	// WatchBuffer is how many events a subscriber may fall behind by before its
	// oldest are dropped. Zero selects [iqkvs.DefaultWatchBuffer].
	WatchBuffer int

	// Name appears in the descriptor, so that two stores in one process can be
	// told apart in diagnostics.
	Name string
}

// checkContext reports whether contexts are checked, applying the default.
func (c Config) checkContext() bool {
	if c.CheckContext == nil {
		return true
	}
	return *c.CheckContext
}

// ValidateShared keeps common resource bounds independent of byte-store features.
//
// Reusing configuration must not force a caller to support images, managed
// writers, watches or eviction. Constructors validate common bounds first and
// then enforce the features their own representation can actually provide.
func (c Config) ValidateShared() error {
	switch {
	case c.ExpectedEntries < 0:
		return configErr("ExpectedEntries must not be negative")
	case c.Shards < 0:
		return configErr("Shards must not be negative")
	case c.Shards > MaxShards:
		return configErr("Shards is above " + strconv.Itoa(MaxShards) +
			", and a shard is a partition for concurrent writers rather than a unit of capacity: " +
			"more of them than a machine could ever have writers is a configuration mistake, and " +
			"this store would try to allocate one table per shard before finding out")
	case c.MaxEntries < 0:
		return configErr("MaxEntries must not be negative")
	case c.Expiration.SweepInterval < 0:
		return configErr("Expiration.SweepInterval must not be negative")
	case c.Expiration.SweepBudget < 0:
		return configErr("Expiration.SweepBudget must not be negative")
	case c.Stats > StatsSampled:
		// The one enumerated field both stores honour, and the check belongs
		// here for the same reason the numbers above do: a mode no constant
		// names means the same nothing to either store. Refused rather than
		// treated as [StatsOff], because both stores select their counters by
		// it through [StatsMode.counters], and the only counters a value no
		// constant names could be given without lying are the ones that count
		// nothing: the descriptor would then report no read accounting, and a
		// caller who asked for counting would be given a store that counts
		// nothing and says so nowhere they will look.
		return configErr("Stats must be StatsOff, StatsExact or StatsSampled, not " +
			strconv.Itoa(int(c.Stats)))
	case c.StatsSampleShift != 0 && !slices.Contains(StatsSampleShifts(), c.StatsSampleShift):
		// Outside the range before beside the wrong mode, so that a caller who
		// got both wrong is told about the number first: the number is wrong
		// whatever the mode, and the mode refusal below names the number in a
		// sentence that presumes it is one the store could use.
		shifts := StatsSampleShifts()
		return configErr("StatsSampleShift is " + strconv.Itoa(c.StatsSampleShift) +
			", and criterion 11 names one read in " + strconv.Itoa(1<<shifts[0]) +
			" to one in " + strconv.Itoa(1<<shifts[len(shifts)-1]) + ", which is a shift of " +
			joinInts(shifts, " or ") + "; zero selects the default")
	case c.StatsSampleShift != 0 && c.Stats != StatsSampled:
		// Refused rather than ignored, for the reason every other field here
		// is: the shift is read by the sampled counters and by nothing else,
		// so beside any other mode it is a field the caller set and the store
		// never reads, and the caller would believe their store was sampling
		// one read in what they asked for while it counted every read, or
		// none, and said so nowhere they would look.
		return configErr("StatsSampleShift is " + strconv.Itoa(c.StatsSampleShift) + " and Stats is " +
			c.Stats.String() + ": the shift is how sparse sampled counting is, and a store that " +
			"counts every read, or none, never reads it; set Stats to StatsSampled or leave the " +
			"shift at zero")
	}
	return nil
}

// joinInts renders a list of numbers with sep between them, for a refusal that
// names the values a caller could have written.
func joinInts(values []int, sep string) string {
	parts := make([]string, len(values))
	for i, v := range values {
		parts[i] = strconv.Itoa(v)
	}
	return strings.Join(parts, sep)
}

// Validate reports whether the configuration is usable for a store of bytes.
//
// The constructors panic on a configuration that cannot work, because that is a
// programming error and finding it at the first failing operation would be far
// worse. This function is for callers who would rather have the error.
//
// forEngine names the front end the configuration is destined for, by the
// engine kind that front end defaults to: [EngineCOW] for a [ReadMostly] store
// and [EngineStriped] for a [Balanced] one. Some of the checks depend on it,
// because a table that cannot serve one role serves the other perfectly well.
//
// This is the byte store's door. It asks the shared questions through
// [Config.ValidateShared] and then the ones that are about a store of bytes in
// particular: the length a key or a value may have, the managed writer, the
// eviction policy, the watch, and which of this package's tables can serve
// which front end. A caller building something else out of this type asks
// [Config.ValidateShared] and then its own questions, which is what
// memory/generic does.
func (c Config) Validate(forEngine EngineKind) error {
	if err := c.ValidateShared(); err != nil {
		return err
	}

	switch {
	case c.MaxKeyBytes < 0:
		return configErr("MaxKeyBytes must not be negative")
	case c.MaxValueBytes < 0:
		return configErr("MaxValueBytes must not be negative")
	case c.WatchBuffer < 0:
		return configErr("WatchBuffer must not be negative")
	}

	// A limit the store cannot keep is refused here rather than narrowed in
	// silence, and it is asked through the same predicate the descriptor and
	// the write path publish their bound from, so that the largest item a
	// configuration may name and the largest item the store will take are one
	// expression. The rule used to be written out twice, once here against
	// [storeCapabilities] and once in [checkItemBytes] against the
	// capabilities it was handed, and the two had drifted to different words
	// with the caller reaching the one that asked the wrong question.
	//
	// The capabilities are this package's byte store's, because this function
	// is that store's door and nothing else reaches it.
	//
	// Narrowing was the alternative and it is the worse of the two. The
	// caller's number survives in the field they set, the descriptor publishes
	// a much smaller one, and the first notice they get is a write refused far
	// under the limit they asked for, which is a field set and never honoured.
	if err := checkItemBytes(c, storeCapabilities()); err != nil {
		return err
	}

	if c.Writer.QueueDepth < 0 {
		return configErr("Writer.QueueDepth must not be negative")
	}
	if c.Writer.WhenFull > QueueReject {
		return configErr("Writer.WhenFull must be QueueBlock or QueueReject, not " +
			strconv.Itoa(int(c.Writer.WhenFull)))
	}
	if c.Writer.QueueDepth == 0 && c.Writer.WhenFull != QueueBlock {
		// Choosing what happens when a queue that does not exist fills up is a
		// caller who believes they switched the writer on and did not.
		return configErr("Writer.WhenFull is " + c.Writer.WhenFull.String() +
			" but Writer.QueueDepth is zero, so there is no writer and no queue to fill")
	}

	if c.Eviction != "" {
		if !isEvictionPolicy(c.Eviction) {
			return configErr("Eviction " + strconv.Quote(c.Eviction) +
				" is not one of EvictionPolicies()")
		}
		if c.MaxEntries <= 0 {
			return configErr("Eviction is " + strconv.Quote(c.Eviction) +
				" but MaxEntries is zero, so there is no bound for the policy to keep")
		}
	}

	// A table that cannot serve the role it was asked for is a configuration
	// mistake worth naming, rather than a store that quietly performs unlike
	// the one its constructor promised or quietly drops a capability the
	// constructor's documentation offers.
	kind := c.engineKind(forEngine)
	if !canServe(kind, forEngine) {
		how := "Engine is " + kind.String()
		if c.Engine == EngineDefault {
			how = "Eviction selects " + kind.String()
		}
		return configErr(how + ", but this store is " + roleName(forEngine) + ", and a " +
			roleName(forEngine) + " store promises a snapshot of itself while " +
			kind.String() + " has none")
	}
	switch {
	case kind.evicts():
		if c.Eviction == "" {
			return configErr("Engine is " + kind.String() +
				", which discards entries, so Eviction must name the policy that chooses them")
		}
		if c.MaxEntries <= 0 {
			return configErr("Engine is " + kind.String() +
				", which discards entries, so MaxEntries must set the bound it keeps")
		}
		if c.Writer.QueueDepth != 0 {
			// Three constructors build an evicting store: [NewBalanced] with a
			// policy named, and the two cache constructors, which build no
			// writer at all. Which of them is asking is not visible from here,
			// so the field is refused for all three rather than honoured by one
			// and dropped in silence by the others. That is the same rule
			// memory/generic applies to this field, and for the same reason: a
			// field a caller set and the store never read is a belief about the
			// store that nothing will correct.
			return configErr("Writer.QueueDepth is " + strconv.Itoa(c.Writer.QueueDepth) +
				" and this configuration selects " + kind.String() +
				", which the cache constructors build and which carries no queue; " +
				"put a NewWriter in front of the store instead, and close it before the store")
		}
	default:
		if c.Eviction != "" {
			// The mirror of the block above, and the pair of fields it refuses is
			// reachable only through an explicit Engine: naming a policy selects
			// the evicting table, and an explicit kind overrides that selection, so
			// what the caller has described is a store that keeps its bound by
			// refusing while the policy they named chooses nothing.
			//
			// Refused rather than ignored, because everything downstream reads the
			// pair as one answer. [newStore] stands the store's own admission gate
			// down for a table that evicts, and [store.descriptor] publishes
			// [iqkvs.MayEvict] and a cache profile, so a store built from this
			// promised a caller that it might discard their keys and then kept
			// every one of them. The two cache constructors already refuse the same
			// pair, in [newCache]; this is the other two doors onto it.
			return configErr("Eviction is " + strconv.Quote(c.Eviction) +
				" but Engine is " + kind.String() +
				", which never discards an entry, so the policy would choose nothing " +
				"and the bound would be kept by refusing instead")
		}
	}

	// The options the bake-off has to sweep. Each is refused where this
	// configuration cannot honour it, and only there: a refusal left standing
	// over an option that works is a column the bake-off cannot sweep at all,
	// which is a worse failure than the one these checks exist to prevent,
	// because a store that took the field and did nothing at least still runs.
	// Both have now happened here once each. They are asked after the engine is
	// resolved because most of them name it, and the two that do not say why.
	for _, check := range []func(EngineKind) error{
		c.checkShardEntries,
		c.checkOrderedScan,
		c.checkSweeper,
		c.checkCoalescing,
		c.checkAdmission,
		c.checkEvictionSeed,
	} {
		if err := check(kind); err != nil {
			return err
		}
	}
	return nil
}

// engineIs names the engine a refusal is about, and says whether the caller
// chose it or the configuration resolved to it.
//
// A refusal that reports "Engine is striped" to a caller who never set Engine
// sends them to a field they left alone. The distinction is the one
// [Config.Validate] already draws when it refuses a table that cannot serve a
// role, kept in one place here because every refusal that names the engine
// needs it.
func (c Config) engineIs(kind EngineKind) string {
	if c.Engine == EngineDefault {
		return "this configuration selects " + kind.String()
	}
	return "Engine is " + kind.String()
}

// checkShardEntries reports whether the configured segment occupancy can be
// honoured by the table this configuration selects.
//
// Like [Config.checkEvictionSeed], it is honoured rather than refused where the
// engine has somewhere to put the value: [newTable] hands it to the directory
// as its segment size, so a directory table is built with the occupancy the
// caller asked for. Every other table here has no directory and would ignore
// it.
func (c Config) checkShardEntries(kind EngineKind) error {
	switch {
	case c.MaxShardEntries < 0:
		return configErr("MaxShardEntries must not be negative")
	case c.MaxShardEntries == 0:
		return nil
	case c.MaxShardEntries > maxShardEntries:
		return configErr("MaxShardEntries is " + strconv.Itoa(c.MaxShardEntries) +
			", and a segment holding more than " + strconv.Itoa(maxShardEntries) +
			" entries is already the whole cost of a write, so this store keeps at most that " +
			"many entries in a segment")
	case !kind.segments():
		return configErr("MaxShardEntries is " + strconv.Itoa(c.MaxShardEntries) +
			", which is the mean occupancy of an extendible-hashing directory's segments, but " +
			c.engineIs(kind) + ", which has no directory to size")
	}
	return nil
}

// checkOrderedScan reports whether ordered iteration can be honoured by the
// table this configuration selects.
//
// One table keeps its keys in bytewise order, and the rest visit keys in
// whatever order they hold them. The refusal names the engine and the one that
// orders rather than letting the request land nowhere: a store that accepted
// this and then scanned in hash order would answer a caller who asked for order
// with results that look right and are not, which is exactly what [store.Scan]
// refuses to do for a reverse scan.
func (c Config) checkOrderedScan(kind EngineKind) error {
	if !c.OrderedScan || kind.orders() {
		return nil
	}
	return configErr("OrderedScan is set, but " + c.engineIs(kind) +
		", whose Range visits keys in the order it holds them; " + EngineRMK.String() +
		" is the table that keeps its keys in bytewise order, and Engine selects it")
}

// checkSweeper reports whether the named reclamation strategy can be honoured.
//
// Every strategy is honoured now, on every table, because the reclamation a
// strategy asks for is [engine.Engine.ExpireKeys] and every engine here
// implements it; see [sweepDriver]. The two arms that remain are the ones that
// stay true whatever is wired: a name this package does not have is wrong
// however the store is built, and a strategy asked for in a store with expiry
// switched off has nothing to reclaim however well it is implemented.
//
// The engine is deliberately not named in either message. Neither refusal is
// about the table, and a message that named one would send a caller to a field
// they were right to leave alone.
func (c Config) checkSweeper(EngineKind) error {
	name := c.Expiration.Sweeper
	switch {
	case name == "":
		return nil
	case !slices.Contains(SweeperStrategies(), name):
		return configErr("Expiration.Sweeper " + strconv.Quote(name) +
			" is not one of SweeperStrategies()")
	case c.Expiration.Disabled:
		return configErr("Expiration.Sweeper is " + strconv.Quote(name) +
			" but Expiration.Disabled is set, so nothing in this store expires and there is " +
			"nothing for a strategy to reclaim")
	}
	return nil
}

// checkCoalescing reports whether write coalescing can be honoured.
//
// The managed writer merges, on every table, so the only thing left to ask is
// whether this configuration has a managed writer at all. Coalescing happens in
// the queue in front of the store rather than in the store, so no table can
// fail to support it and none is asked.
//
// A queue depth of zero is refused rather than accepted as a no-op. There is
// then nothing that ever holds two writes to one key at once, so the field
// would be set and never read, which is the shape [Config.checkSweeper] refuses
// for a strategy in a store with nothing to reclaim. The refusal names
// QueueDepth because that is the field that fixes it, and a caller who wanted
// the merge and forgot the queue would otherwise be handed a store that saved
// them nothing and never said so.
//
// The engine is deliberately not named in the message. The refusal is not about
// the table, and naming one would send a caller to a field they were right to
// leave alone.
func (c Config) checkCoalescing(EngineKind) error {
	if !c.Writer.Coalescing || c.Writer.QueueDepth > 0 {
		return nil
	}
	return configErr("Writer.Coalescing is set but Writer.QueueDepth is zero, so there is no " +
		"queue, no two writes to one key are ever waiting together and there is nothing to " +
		"merge; set a queue depth or clear Writer.Coalescing")
}

// checkAdmission reports whether the named admission filter can be honoured.
//
// The arms are ordered from the value being wrong anywhere to the value being
// wrong here. A filter this package does not have is wrong for any store; a
// filter asked for outside bounded mode has nothing to weigh a candidate
// against, because nothing is ever displaced; and a filter alongside
// [bounded.RejectPolicy] is the same objection inside bounded mode, because
// that policy is the one that never gives a slot up. The name is taken from
// there rather than written again here, so that the refusal cannot come to
// mean a different policy from the one the table refuses to run a filter for.
//
// There is no arm that refuses a filter the bounded table could run. There was
// one, and it survived the change that made the table run filters, which left
// the option implemented, tested and documented while every constructor
// refused it. TestEveryPublicConstructorReachesAnAdmissionFilter is what would
// have caught that and is what keeps it caught.
func (c Config) checkAdmission(kind EngineKind) error {
	switch {
	case c.Admission == "":
		return nil
	case !slices.Contains(AdmissionFilters(), c.Admission):
		return configErr("Admission " + strconv.Quote(c.Admission) +
			" is not one of AdmissionFilters()")
	case !kind.evicts():
		return configErr("Admission is " + strconv.Quote(c.Admission) + ", but " +
			c.engineIs(kind) + ", which never discards an entry, so there is no victim for a " +
			"filter to weigh a new entry against; a filter belongs to bounded mode, which " +
			"Eviction and MaxEntries select")
	case c.Eviction == bounded.RejectPolicy:
		return configErr("Admission is " + strconv.Quote(c.Admission) + ", but Eviction is " +
			strconv.Quote(bounded.RejectPolicy) + ", which discards nothing and refuses the write " +
			"instead, so there is no victim for a filter to weigh a new entry against; a " +
			"filter needs a policy that evicts")
	}
	return nil
}

// checkEvictionSeed reports whether the eviction seed can be honoured by the
// table this configuration selects.
//
// One table has anything a seed can reach. The bounded table hands it to every
// shard's policy and filter, and [newTable] is where; every other table keeps
// each entry it is given, so it builds no policy and no filter, and a seed set
// beside one is a field the caller set and nothing read. The refusal names the
// engine, as [Config.checkAdmission] does, because the correction is the same:
// bounded mode, which Eviction and MaxEntries select.
//
// It is not refused beside a policy that never draws a number, though the seed
// changes nothing there. The bake-off sets one seed across every policy column
// and prints it beside each, so a refusal that depended on the policy would
// leave the columns that cannot be seeded unable to be swept with the rest;
// and the value still reaches the table on every policy, which is the property
// [Config.MaxShardEntries] is refused for want of.
func (c Config) checkEvictionSeed(kind EngineKind) error {
	if c.EvictionSeed == 0 || kind.evicts() {
		return nil
	}
	return configErr("EvictionSeed is " + strconv.FormatUint(c.EvictionSeed, 10) + ", but " +
		c.engineIs(kind) + ", which never discards an entry, so it builds no eviction policy " +
		"and no admission filter and there is nothing for a seed to seed; a seed belongs to " +
		"bounded mode, which Eviction and MaxEntries select")
}

// engineKind resolves the table structure this configuration selects for a
// role.
//
// It is a resolution rather than a substitution: an explicit Engine always
// wins, and the only thing that moves the default is asking for eviction, which
// no table but [EngineBounded] can do.
func (c Config) engineKind(forEngine EngineKind) EngineKind {
	switch {
	case c.Engine != EngineDefault:
		return c.Engine
	case c.Eviction != "":
		return EngineBounded
	default:
		return forEngine
	}
}

// evicts reports whether the store this configuration builds discards entries
// the caller stored.
//
// It is [EngineKind.evicts] asked of the resolved kind, and it is asked without
// being told which front end is asking, because neither role's default table
// evicts: an explicit Engine answers for itself, a named policy resolves to
// [EngineBounded], and what is left is the role's own default, which is
// [EngineCOW] or [EngineStriped] and discards nothing either way. So the answer
// does not depend on the role, which is what lets [newStore] and
// [store.descriptor] ask it in the places the role is no longer known.
func (c Config) evicts() bool { return c.engineKind(EngineStriped).evicts() }

// canServe reports whether a table structure can serve the front end whose
// default engine is forEngine.
//
// The rule comes from the tables' own traits rather than from taste. A
// [ReadMostly] store exposes [ReadMostly.Snapshot], which promises a
// point-in-time view, so a table whose Traits.Snapshot is false cannot serve
// that role: it would hand back nothing, and the descriptor built from its
// traits would not claim the capability the method's documentation offers.
// [Balanced] makes no such promise, so every structure can serve it.
func canServe(kind, forEngine EngineKind) bool {
	if forEngine == EngineStriped {
		return true
	}
	return kind.snapshots()
}

// roleName names the front end a role default stands for, for error messages.
func roleName(forEngine EngineKind) string {
	if forEngine == EngineStriped {
		return "balanced"
	}
	return "read-mostly"
}

// isEvictionPolicy reports whether name is one of [EvictionPolicies].
func isEvictionPolicy(name string) bool {
	return slices.Contains(EvictionPolicies(), name)
}

func configErr(msg string) error {
	return &iqkvs.OpError{
		Operation: iqkvs.OpOpen,
		Driver:    "memory",
		Kind:      iqkvs.KindInvalid,
		Retry:     iqkvs.RetryNever,
		Err:       configError{msg},
	}
}

type configError struct{ msg string }

func (e configError) Error() string { return "memory: " + e.msg }
func (e configError) Unwrap() error { return iqkvs.ErrInvalidArgument }

// defaults fills in the values a zero configuration leaves unset.
func (c Config) defaults() Config {
	if c.Shards <= 0 {
		// Enough that a handful of writers rarely collide, few enough that the
		// directory stays small. The calibrated value is criterion 5 and
		// 28; this is the placeholder those measurements will replace.
		c.Shards = 64
	}
	if c.Expiration.ClockResolution == 0 {
		c.Expiration.ClockResolution = time.Millisecond
	}
	if c.Expiration.SweepInterval == 0 {
		c.Expiration.SweepInterval = time.Second
	}
	if c.Expiration.SweepBudget == 0 {
		c.Expiration.SweepBudget = 128
	}
	if c.WatchBuffer == 0 {
		c.WatchBuffer = iqkvs.DefaultWatchBuffer
	}
	return c
}
