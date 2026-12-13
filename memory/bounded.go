package memory

import (
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/bounded"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/testhook"
)

// ErrNotAdmitted reports that [Config.Admission]'s filter turned a write away:
// the shard was full, the filter judged the new entry not worth the resident it
// would have displaced, and so nothing was stored and nothing was evicted.
//
// It is here so that a caller can name it. The refusal is produced deep inside
// this package's evicting table, which nothing outside can import, so without
// this a caller could see the message and never match it with [errors.Is]. It
// is the same value the table produces rather than a copy, so a store's error
// matches this whichever front end it came through.
//
// It wraps [iqkvs.ErrCapacity], because to a caller it is the same class of
// refusal as a store whose policy will not make room, and code that already
// tests for that goes on working. What it adds is which of the two happened,
// and they are answered differently: a capacity refusal wants a larger bound or
// a policy that evicts, and this one wants a key the workload asks for more
// than once. [iqkvs.Stats] separates the two the same way, under Rejected and
// NotAdmitted.
var ErrNotAdmitted = bounded.ErrNotAdmitted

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

	// expiredOnEvict counts the entries the policy discarded that had already
	// expired. The table counts every entry it discards as an eviction, because
	// from the table's side they are the same removal, and [cache.Stats] takes
	// these back off that count; see [cache.evicted] for why they are not the
	// same thing to a caller.
	expiredOnEvict atomic.Uint64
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

	// Built through [newTable] and not by calling the table's own constructor
	// here, so that there is one place an evicting table is ever built and it is
	// the place that takes the callback. Two ways in is how the constructor
	// named for eviction wired the callback and a configuration that asked for
	// eviction on any other constructor did not.
	c := &cache{maxEntries: cfg.MaxEntries}
	table := newTable(kind, prepared, c.evicted)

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
// Publishing from under the lock does not hold the shard, because publishing
// never blocks: each subscriber owns a bounded ring, and one that has fallen
// behind loses its oldest events and is told how many rather than holding the
// writer up. That is the same path the sweeper's expiry callback takes, and it
// is why the front end rather than the table is where an eviction becomes an
// event.
//
// The order a subscriber sees is now the order the shard applied, and this
// callback is half of why. It publishes from inside the section the entry was
// removed in, and since a write of that same key is applied and published in
// the same section, an eviction can no longer overtake the write that put the
// entry there. It used to: the write was published after the lock was released
// and the eviction from inside it, so a subscriber was told to remove a key it
// had never been told about. That is fixed on the other side, in
// [store.publishChange], and this end was already right; what was missing was
// anything for it to be right against.
//
// [iqkvs.EventEvict] and not [iqkvs.EventDelete]: a subscriber that saw a
// deletion would conclude somebody asked for the key to go, and the difference
// between the two is the whole reason a caller subscribes to a cache. The
// previous value travels as Prev, as it does on an expiry, because there is no
// new value for an entry that has gone.
//
// An entry whose expiry had already passed is the exception, and it is the
// second place the same rule applies. The removal and the entry count follow
// what was physically there, so they happen either way; the event and the
// counters follow what an operation could see, and an expired entry is absent
// to every operation. So the policy discarding one is the expiry it always was
// rather than an eviction: nothing a caller could still have read was lost.
// Reported as an eviction it did two things, and both mislead. It handed a
// subscriber a value that had already expired under an event type meaning the
// bound displaced it, and it raised the number that says the bound is too small
// for the key set on behalf of an entry the key set had already finished with.
func (c *cache) evicted(key string, r engine.Record) {
	c.entries.freed(1)

	// The expiry is tested before the clock is read, so that a store whose
	// entries never expire pays a register comparison here rather than a clock
	// read on every eviction, which is every write once it is full.
	if r.Exp != 0 && r.Expired(c.clock.NowNanos()) {
		c.expiredOnEvict.Add(1)
		c.expired.Add(1)
		c.publishRemoval(iqkvs.EventExpire, key, r)
		return
	}
	c.publishRemoval(iqkvs.EventEvict, key, r)
}

// publishRemoval tells subscribers that an entry has gone and what it held.
//
// The subscriber set is read once, into a snapshot, and both the copy and the
// delivery are decided from that one read. This used to ask the hub two
// separate questions from two separate loads, whether anybody was listening and
// then whether anybody wanted the previous value, and to deliver to whoever was
// listening by the time it published. A subscriber that asked for the previous
// value and joined between the second question and the delivery was therefore
// delivered to on terms settled before it existed, and was handed an eviction
// or an expiry carrying nothing where the entry had held a value. That is worse
// for a subscriber rebuilding state than not being told: an empty previous
// value is a statement about what was lost, and it was false. It is not a
// theoretical interleaving: a bounded store with several writers on their own
// key spaces, one subscriber on the default options already attached and
// further subscribers joining with PrevValue, produced removals carrying no
// previous value in every run through the public API, with the race detector
// and without it. See
// TestAJoiningSubscriberIsNeverHandedARemovalWithNoPreviousValue.
//
// [watchHub.changeSnapshot] rather than a bare question about whether anybody
// is listening, which is the second thing that changes here: a removal is
// suspended by [watchHub.silenceChanges] like every other per key event. It was
// not, so a store being replaced wholesale announced the evictions a concurrent
// writer caused, inside the silence that exists to stop exactly that, and those
// events describe a store that the [iqkvs.EventReset] following them has
// already told the subscriber to forget. A writer running against a store at
// its bound while images were loaded into it announced removals from inside
// every load's silence, far past the one delivery a load's own reset can
// account for. See TestARemovalIsSilencedWhileTheStoreIsBeingReplaced.
//
// An eviction is not the only removal, and for one round this was the only
// removal it was true of. The sweeper published its expiries from a decision
// taken once for a whole pass and outside the silence, until
// [store.publishExpiry] was brought onto this same snapshot; all three per key
// sites read the set the same way now, which is what the reasoning in
// [watchHub.changeSnapshot] rests on.
//
// The nil test still comes first so that a store with no subscribers, which is
// the usual case, pays one relaxed load rather than copying a value nobody
// wants, and the copy is still made only for a set that asked for it, because
// this runs inside the shard lock on every write to a full cache and a
// subscription that did not ask for the previous value has that copy nilled out
// again in [subscriber.requested].
func (c *cache) publishRemoval(kind iqkvs.EventType, key string, r engine.Record) {
	snap := c.hub.changeSnapshot()
	if snap == nil {
		return
	}
	e := iqkvs.Event{
		Type: kind,
		Key:  key,
		Time: time.Unix(0, c.clock.NowNanos()),
	}
	if snap.prev {
		e.Prev = []byte(r.Val)
	}
	// The event is built and not yet delivered, which is where a subscriber
	// used to be able to join and be handed it on terms decided before it
	// existed. A test parks the eviction here and subscribes while it waits;
	// the site is the removal's counterpart of "watch.built" in
	// [store.publishChange]. It compiles to nothing without the build tag; see
	// [testhook].
	testhook.At("watch.removalBuilt")
	c.hub.publishTo(snap, e)
}

// Stats returns the store's counters with bounded mode's correction applied.
//
// The table counts every entry its policy discarded as an eviction, and one
// that had already expired is not one to a caller: [cache.evicted] says why,
// and counts it under Expired instead. Leaving it in both would report a store
// evicting steadily, which is the signal that a bound is too small for its key
// set, about a key set that fits perfectly well and merely expires.
//
// The correction is read before the snapshot rather than after it. The table
// counts the removal first and this counts it second, so a figure read
// afterwards could name an eviction the snapshot had not yet counted, and
// taking that off an unsigned counter is not a small error.
func (c *cache) Stats() iqkvs.Stats {
	corrected := c.expiredOnEvict.Load()
	st := c.store.Stats()
	st.Evicted -= corrected
	return st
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

// Features returns the optional interfaces this store offers.
func (r *ReadMostlyCache) Features() iqkvs.FeatureSet { return r.featureSet(r) }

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

// Features returns the optional interfaces this store offers.
func (b *BalancedCache) Features() iqkvs.FeatureSet { return b.featureSet(b) }

// Descriptor describes this store, including that it may evict.
func (b *BalancedCache) Descriptor() iqkvs.Descriptor {
	return b.cacheDescriptor("balanced cache")
}
