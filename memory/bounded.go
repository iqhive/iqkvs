package memory

import (
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/bounded"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// cache is the machinery the two bounded front ends share.
//
// # What bounded mode costs, before anything else
//
// A bounded store answers a different question from a map, and the difference
// is not a tuning parameter. A key written into one of these and read back a
// moment later may not be there, because a write of some other key needed the
// room and the policy chose this one. Nothing warns the reader beforehand and
// nothing distinguishes the result from a key that was never written: a miss is
// a miss. Two things follow that a caller has to weigh before choosing one of
// these constructors over [NewReadMostly] or [NewBalanced].
//
// The first is that a throughput figure from a bounded store is not comparable
// with one from an unbounded store, and the design is emphatic about
// ranking the two separately. Any cache can be made arbitrarily fast by making
// its bound arbitrarily small, and the resulting store would be useless, so the
// figure that ranks these is hit-rate-adjusted throughput on a trace and the
// comparison is against other caches.
//
// The second is that a caller who cannot lose a key must be able to refuse one
// of these without reading the constructor's name, because in a program of any
// size the store arrives as an [iqkvs.Store] from somewhere else. That is what
// the descriptor is for: these report [iqkvs.MayEvict] and [iqkvs.ProfileCache],
// so [iqkvs.Require] with NoEviction set fails against them and succeeds against
// the unbounded constructors. Check it at startup rather than discovering the
// difference from a value that went missing in production.
//
// Beyond that, both of these give up the point-in-time snapshot, because the
// evicting table cannot produce one, and [ReadMostlyCache] additionally gives up
// the lock-free read path that gives [ReadMostly] its name: a read here takes
// the shard's read lock and then records the read with the eviction policy, and
// the policy is the whole reason the bound can be kept at all.
type cache struct {
	*store

	// maxEntries is the bound the table is actually keeping, held here because
	// the store's own copy of it is deliberately zero; see [newCache].
	maxEntries int64
}

// newCache builds the store both bounded front ends wrap.
//
// It panics on a configuration that cannot work, for the reason the unbounded
// constructors do: that is a programming error, and finding it at the first
// eviction rather than at construction would be far worse. Use [Config.Validate]
// if you would rather have the error.
func newCache(cfg Config) *cache {
	// Asking for one of these constructors is asking for eviction, so the two
	// fields that say so are filled in rather than demanded. The policy default
	// is the table's own, so that a store built from a zero configuration runs
	// the policy its descriptor names. The bound's default is the table's own
	// too, and for the reason the table gives: zero cannot mean unbounded in a
	// store whose whole claim is a capacity it keeps.
	if cfg.Eviction == "" {
		cfg.Eviction = bounded.DefaultPolicy
	}
	if cfg.MaxEntries == 0 {
		cfg.MaxEntries = bounded.DefaultMaxEntries
	}

	// Validated in the role that promises no snapshot of itself, which is the
	// role [Config.Validate] names by [EngineStriped]. No evicting table here
	// can produce a snapshot, so validating in the read-mostly role would
	// reject every configuration this constructor exists to accept. The role
	// only decides that one check, and the checks that remain say nothing about
	// which front end asked.
	if err := cfg.Validate(EngineStriped); err != nil {
		panic(err.Error())
	}
	kind := cfg.engineKind(EngineBounded)
	if !kind.evicts() {
		// Reached only by a caller who named a non-evicting Engine and then
		// asked for a cache. Saying which two things disagree is worth more
		// than a store that quietly kept every key it was given while its
		// descriptor said it might drop them.
		panic("memory: Engine is " + kind.String() +
			", which never evicts, but this constructor builds a cache")
	}

	prepared := cfg.defaults()

	c := &cache{maxEntries: cfg.MaxEntries}
	table := bounded.New(bounded.Config{
		Shards:          prepared.Shards,
		Hasher:          prepared.Hasher,
		ExpectedEntries: prepared.ExpectedEntries,
		MaxEntries:      prepared.MaxEntries,
		Policy:          prepared.Eviction,
		OnEvict:         c.evicted,
	})

	// newStore stands the admission gate down for any table that enforces its
	// own bound, which this one does, so the bound reaches the caller through
	// [cache.maxEntries] and the descriptor rather than through a gate that
	// would refuse the write the policy exists to make room for.
	c.store = newStore(table, cfg)
	return c
}

// evicted is called by the table once for every entry a policy discards, with
// the shard's write lock held.
//
// Two things happen here and both are deliberately cheap, because this runs on
// the write path of a full store, which is every write. The entry count falls
// by one, on the same rule the expiry sweeper follows: the callback fires for an
// entry that has physically gone, whether or not an operation could still see
// it, so it is physical removals that the count follows. Then the eviction is
// published, if anything is listening.
//
// Publishing from under the lock is safe because publishing never blocks: each
// subscriber owns a bounded ring, and one that has fallen behind loses its
// oldest events and is told how many rather than holding the writer up. That is
// the same path the sweeper's expiry callback takes, and it is why the front end
// rather than the table is where an eviction becomes an event.
//
// [iqkvs.EventEvict] and not [iqkvs.EventDelete]: a subscriber that saw a
// deletion would conclude somebody asked for the key to go, and the difference
// between the two is the whole reason a caller subscribes to a cache. The
// previous value travels as Prev, as it does on an expiry, because there is no
// new value for an entry that has gone.
func (c *cache) evicted(key string, r engine.Record) {
	c.entries.Add(-1)

	// The check comes first so that a store with no subscribers, which is the
	// usual case, pays one relaxed load rather than copying a value nobody
	// wants.
	if !c.hub.hasSubscribers() {
		return
	}
	c.hub.publish(iqkvs.Event{
		Type: iqkvs.EventEvict,
		Key:  key,
		Prev: []byte(r.Val),
		Time: time.Unix(0, c.clock.NowNanos()),
	})
}

// cacheDescriptor is the store's description with the three things bounded mode
// changes about it put right.
//
// It amends the shared descriptor rather than replacing it, so that a capability
// added or removed for every engine is added or removed here too. What it
// changes is what evicting changes: the profile becomes a cache, because values
// may disappear through intentional eviction and that is the definition of the
// profile; retention becomes [iqkvs.MayEvict], which is the field
// [iqkvs.Require] reads for a caller who stated NoEviction; and the entry limit
// is reported, because the store's own copy of it is zero by construction and a
// limit that is being kept but not published is a limit a caller cannot plan
// against.
func (c *cache) cacheDescriptor(kind string) iqkvs.Descriptor {
	d := c.descriptor(kind)
	d.Profile = iqkvs.ProfileCache
	d.Retention = iqkvs.MayEvict
	d.Limits.MaxEntries = c.maxEntries
	return d
}

// ReadMostlyCache is the bounded counterpart of [ReadMostly].
//
// It evicts when it is full rather than growing, so a key it was given may be
// gone when it is next asked for, and it is ranked against other caches rather
// than against the unbounded engines: see [cache] for what that costs and for
// how a caller who cannot accept it finds out. Against [ReadMostly] in
// particular it gives up two things, the point-in-time snapshot and the
// lock-free read path, because the evicting table has neither.
//
// It implements the portable [iqkvs.Store] and every optional interface it can
// honour, and offers the same context-free fast paths on the concrete type.
type ReadMostlyCache struct {
	*cache
}

// NewReadMostlyCache returns a bounded store for read-dominated workloads.
//
// What it costs is eviction: a write that does not fit discards an entry the
// policy chooses instead of failing, so this store may lose a key it accepted.
// A caller who cannot accept that must use [NewReadMostly] and must be able to
// check it without reading this name, which is what the descriptor is for:
// [iqkvs.Require] with NoEviction set fails against this store. Its throughput
// is not comparable with an unbounded engine's, because a cache can be made
// arbitrarily fast by making its bound arbitrarily small.
//
// An empty [Config.Eviction] selects the table's default policy and a zero
// [Config.MaxEntries] selects its default bound, because asking for this
// constructor is asking for both. Which policy is the right one is a property
// of the trace and not of the policy, which is criterion 10.
//
// It panics if the configuration cannot work. Use [Config.Validate] if you would
// rather have the error.
func NewReadMostlyCache(cfg Config) *ReadMostlyCache {
	return &ReadMostlyCache{cache: newCache(cfg)}
}

// Descriptor describes this store, including that it may evict.
func (r *ReadMostlyCache) Descriptor() iqkvs.Descriptor {
	return r.cacheDescriptor("read-mostly cache")
}

// BalancedCache is the bounded counterpart of [Balanced].
//
// It evicts when it is full rather than growing, so a key it was given may be
// gone when it is next asked for, and it is ranked against other caches rather
// than against the unbounded engines: see [cache] for what that costs and for
// how a caller who cannot accept it finds out. Against [Balanced] it gives up
// the promise that a stored key stays stored, and nothing else: both take a
// lock per read.
type BalancedCache struct {
	*cache
}

// NewBalancedCache returns a bounded store for balanced workloads.
//
// What it costs is eviction: a write that does not fit discards an entry the
// policy chooses instead of failing, so this store may lose a key it accepted.
// A caller who cannot accept that must use [NewBalanced] and must be able to
// check it without reading this name, which is what the descriptor is for:
// [iqkvs.Require] with NoEviction set fails against this store. Its throughput
// is not comparable with an unbounded engine's, for the reason
// [NewReadMostlyCache] gives.
//
// An empty [Config.Eviction] selects the table's default policy and a zero
// [Config.MaxEntries] selects its default bound, because asking for this
// constructor is asking for both.
//
// It panics if the configuration cannot work. Use [Config.Validate] if you would
// rather have the error.
//
// This and [NewReadMostlyCache] resolve to the same table today, because there
// is one evicting table here. They are separate constructors because the role a
// caller names is the role their store should keep when a second evicting table
// arrives, and because each one's documentation has to say what it gives up
// against the unbounded constructor of the same name, which is a different list
// for each.
func NewBalancedCache(cfg Config) *BalancedCache {
	return &BalancedCache{cache: newCache(cfg)}
}

// Descriptor describes this store, including that it may evict.
func (b *BalancedCache) Descriptor() iqkvs.Descriptor {
	return b.cacheDescriptor("balanced cache")
}
