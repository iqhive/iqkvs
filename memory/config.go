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
package memory

import (
	"slices"
	"strconv"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/bounded"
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
		return "engine(unknown)"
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

// StatsMode says how much read-side accounting a store does.
//
// Counting a read means writing to shared memory on the path that exists not
// to, so this is off by default. When it is off the read-side figures in
// [iqkvs.Stats] are zero and mean unknown, which [iqkvs.Stats.ReadAccounting]
// says explicitly.
type StatsMode uint8

// The statistics modes.
const (
	// StatsOff counts nothing on the read path. The default.
	StatsOff StatsMode = iota
	// StatsExact counts every read, in exchange for a shared write per read.
	StatsExact
)

// String returns the mode's name.
func (s StatsMode) String() string {
	if s == StatsExact {
		return "exact"
	}
	return "off"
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
	// Expiries round up to this, never down, so a coarse clock can only ever
	// keep a value alive slightly too long.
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
}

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

// Config configures a store.
//
// The zero value is usable. Every field that affects behaviour rather than
// performance is reported in the descriptor, so that a caller can see what they
// configured without reading the configuration back.
type Config struct {
	// ExpectedEntries sizes the store's initial tables, so that filling it does
	// not repeatedly grow and rehash them.
	ExpectedEntries int

	// Shards is the number of independently written partitions. Zero selects a
	// default.
	//
	// More shards mean cheaper writes for the copy-on-write engine and less
	// contention for the striped one, at the cost of memory and of spreading
	// each scan over more places.
	Shards int

	// MaxKeyBytes and MaxValueBytes reject oversized items before storing them.
	// Zero means no limit, which is reported honestly rather than as a very
	// large number.
	MaxKeyBytes   int
	MaxValueBytes int

	// MaxEntries bounds how many entries the store holds. Zero, the default,
	// means unbounded, which is what every store here is today.
	//
	// Unbounded is the default because it is what callers expect, and it is a
	// memory leak whenever the key space is unbounded. The production checklist
	// in the documentation says so; this field is how you act on it.
	//
	// What happens at the bound depends on [Config.Eviction]. With no policy
	// named, a write that would create a new entry is rejected with
	// [iqkvs.ErrCapacity] and nothing already stored is disturbed, which is why
	// a bounded store still reports that it does not evict. With a policy
	// named, the store discards entries the policy chooses instead.
	MaxEntries int64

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
	// point 29.
	Eviction string

	// Clock supplies time. A nil clock means the system clock.
	Clock Clock

	// Hasher supplies the hash. A nil hasher means a randomly seeded one, which
	// is what makes a key set that floods one process useless against another.
	Hasher Hasher

	// Expiration configures expiry.
	Expiration ExpirationConfig

	// Stats selects how much read-side accounting to do.
	Stats StatsMode

	// CheckContext makes every operation reject an already-cancelled context
	// before doing any work. A nil pointer, the zero value, means on.
	//
	// On is the default, and the reasoning is the memory engines' context semantics, which records criterion 4 as
	// provisional and its criterion as a measurement: if reading ctx.Err() on a
	// cancellable context costs under a nanosecond, the check is on by default,
	// and otherwise it is off and documented. That measurement has not run on
	// an authoritative reference machine, so the default is the leading
	// candidate rather than a conclusion, and it is this one because an
	// in-process store is exactly where honouring cancellation is cheapest and
	// a store that ignored it would make a cancelled request's remaining work
	// invisible. Set it to false if the measurement on your machine disagrees.
	//
	// A nil context is always [iqkvs.ErrInvalidArgument] whatever this says,
	// because that check is a nil comparison rather than a load.
	CheckContext *bool

	// Engine selects the table structure. Leave it as the default unless you
	// are running a bake-off.
	Engine EngineKind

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

// Validate reports whether the configuration is usable.
//
// The constructors panic on a configuration that cannot work, because that is a
// programming error and finding it at the first failing operation would be far
// worse. This function is for callers who would rather have the error.
//
// forEngine names the front end the configuration is destined for, by the
// engine kind that front end defaults to: [EngineCOW] for a [ReadMostly] store
// and [EngineStriped] for a [Balanced] one. Some of the checks depend on it,
// because a table that cannot serve one role serves the other perfectly well.
func (c Config) Validate(forEngine EngineKind) error {
	switch {
	case c.ExpectedEntries < 0:
		return configErr("ExpectedEntries must not be negative")
	case c.Shards < 0:
		return configErr("Shards must not be negative")
	case c.MaxKeyBytes < 0:
		return configErr("MaxKeyBytes must not be negative")
	case c.MaxValueBytes < 0:
		return configErr("MaxValueBytes must not be negative")
	case c.MaxEntries < 0:
		return configErr("MaxEntries must not be negative")
	case c.Expiration.SweepInterval < 0:
		return configErr("Expiration.SweepInterval must not be negative")
	case c.Expiration.SweepBudget < 0:
		return configErr("Expiration.SweepBudget must not be negative")
	case c.WatchBuffer < 0:
		return configErr("WatchBuffer must not be negative")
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
	if kind.evicts() {
		if c.Eviction == "" {
			return configErr("Engine is " + kind.String() +
				", which discards entries, so Eviction must name the policy that chooses them")
		}
		if c.MaxEntries <= 0 {
			return configErr("Engine is " + kind.String() +
				", which discards entries, so MaxEntries must set the bound it keeps")
		}
	}
	return nil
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
