package memory

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/internal/unsafeutil"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/expire"
	"github.com/iqhive/iqkvs/memory/internal/memstats"
	"github.com/iqhive/iqkvs/memory/internal/testhook"
)

// store is the machinery both engines share.
//
// Everything that is not the table lives here exactly once: argument
// validation, context handling, expiry scheduling, statistics, notifications,
// version tokens and the translation from portable operations into the table's
// single update primitive. A new table therefore inherits all of it, and cannot
// implement any of it subtly differently.
type store struct {
	table engine.Engine
	cfg   Config

	// clock is read only when an entry actually has an expiry, so a store with
	// no expiring entries never consults it.
	clock  clock.Source
	coarse *clock.Coarse

	hub *watchHub

	// instance distinguishes this store's version tokens from another's, so
	// that a token used against the wrong store is rejected rather than
	// misinterpreted.
	instance uint64

	closed atomic.Bool

	// reclaimsInBackground is whether the strategy [ExpirationConfig.Sweeper]
	// named ever gives memory back of its own accord. It is asked of the
	// strategy at construction rather than of its name, and it is what the
	// descriptor's expiration model is built from: a store whose backend never
	// removes an expired entry is filtering on read, which is exactly what
	// [iqkvs.LogicallyEnforced] means, however precise its clock is.
	//
	// It is settled here rather than when the sweeper is built because a
	// caller may ask for the descriptor of a store that has not yet been
	// written to, and the answer must not depend on whether anything has
	// expired yet.
	reclaimsInBackground bool

	// exactClock is whether this store's clock reports a resolution of nothing,
	// which is what [ExpirationConfig.ClockResolution] asks for when it is
	// negative. It is settled at construction and never written again, so it
	// sits among the fields a write only reads.
	//
	// It decides which of the two ways of closing [store.reclaimGate] this
	// store uses. A coarse clock lets a look conclude that nothing can be due
	// for one tick, because a time to live is rounded up to the tick; an exact
	// clock has no tick, so what a look concludes there is the earliest
	// deadline it saw. Both are conclusions about the entries a look walked
	// over, and neither of them is a claim the write path has to help with; see
	// [store.closeReclaimGate].
	exactClock bool

	// gated is whether this store's writes have to keep [store.reclaimGate],
	// which is whether the store has a bound of its own to escape from. It is
	// settled at construction and never written again, so it sits among the
	// fields a write only reads.
	//
	// It is a field rather than a test of the configured bound, for the reason
	// filesDeadlines below is one: the bound sits in the configuration, which
	// is a wide structure a write that overwrites an existing key has no other
	// reason to touch, so testing it there is a cache line fetched to find out
	// that there is nothing to do. A store whose table evicts has no gate
	// either, because the bound stood down when the table took it over; see
	// [newStore].
	gated bool

	// filesDeadlines is whether a write has to tell a strategy about a deadline
	// at all, which is true only for a store that named a strategy that
	// reclaims. It is settled at construction and never written again, so it
	// sits here among the fields a write only reads.
	//
	// It is what [store.noteDeadline] tests first, and the ordering is not a
	// preference. The obvious test, whether the sweeper pointer is nil, is an
	// atomic load from the same region as the counters every writer increments,
	// so on a store with several writers it is a coherence miss rather than a
	// load, and it was measurable on a store that had named no strategy at all.
	// Reading a field nothing writes costs the store that is not using the
	// option nothing, which is what the option being free when it is off means.
	filesDeadlines bool

	// countsReads is whether the read path records anything at all, which is
	// [Config.Stats] being anything but [StatsOff]. It is settled at
	// construction and never written again, so it sits here among the fields
	// a read only reads.
	//
	// It is a field of its own and not a test of the configuration or of the
	// counters, for the reason filesDeadlines above is one: the configuration
	// is a wide structure a read has no other reason to touch, and asking the
	// counters through their interface is an indirect call to an empty method
	// on a store that asked for nothing, which is a cost the read path pays
	// for a feature that is off. A store with statistics off never reaches
	// the counters, and TestASingleKeyReadWithStatisticsOffMovesNoCounterAtAll
	// and its batch counterpart are what hold that.
	countsReads bool

	// counters is the read-side accounting [Config.Stats] selected, built once
	// by [StatsMode.counters]. Every read that countsReads lets through records
	// itself here, and [store.Stats] reports from here, so the mode decides
	// what a read pays and what the read-side figures mean in one place.
	counters memstats.Counters

	// usesExpiry becomes true on the first write that carries an expiry, and
	// never returns to false. It gates two things: whether the read path reads
	// a clock at all, and whether the sweeper goroutine exists. A store that
	// never sets an expiry therefore pays nothing for the feature and starts
	// nothing in the background.
	usesExpiry atomic.Bool

	// expiryRefusal is what a caller asking for an expiry is told when the
	// configuration disabled expiry, and nil when it did not. It is built once
	// at construction because building it where it is returned puts an
	// allocation on the write path's escape report, which the gate in
	// dev/gates/escape.golden holds to what the hot paths did before.
	expiryRefusal error

	// sweeper is started on the first write that carries an expiry.
	sweeperOnce sync.Once
	sweeperStop chan struct{}
	sweeperDone chan struct{}

	// backstop stops what sweeperOnce started if the store becomes unreachable
	// without being closed; see [store.releaseOnCollection]. It is registered
	// inside that Once and taken down by Close, and a store that never started
	// anything keeps the zero value, whose Stop does nothing. Nothing but Close
	// reads it.
	backstop runtime.Cleanup

	// sweepLocks makes reclamation one sweeper per shard, one lock per shard.
	//
	// Three things reclaim: the background goroutine, [store.Sweep] from
	// wherever the program calls it, and [store.reclaimForBound] from a write
	// that would otherwise have been refused. An engine supports one sweeper
	// per shard at a time and says so, because a table that reconciles the
	// expiry hint against writers who moved it during the walk does so with
	// state one sweeper consumes; two of them can strand an entry for ever.
	// These also make one sweeper at a time over each strategy's reused key
	// buffer, which is per shard for the same reason the strategies are.
	//
	// One lock per shard rather than one for the store, and that is what makes
	// the escape from [Config.MaxEntries] affordable. It used to be a single
	// mutex, so a refusal took a store-wide lock and swept every shard under
	// it, and a bounded store that is full is a store whose writers are all
	// refusing at once: they queued behind one another to do serially what the
	// shards had always done in parallel. Measured by
	// BenchmarkRefusalAtTheBound, whose arm with nothing expiring is the same
	// refusal with the escape switched off.
	//
	// They are not padded to cache lines. A refusal that finds nothing holds
	// one of these for a compare against the shard's earliest deadline and
	// nothing else, so what two refusals in shards that share a line contend
	// for is a line neither of them dirties for long; the benchmark above puts
	// every writer in one shard as well as spreading them, and the two arms do
	// not separate. Padding one per shard to the unit the tables here pad to
	// would cost kilobytes on every store built.
	//
	// They are not on the read or the write path. A write reaches one only on
	// the error it was going to return anyway.
	sweepLocks []sync.Mutex

	// sweepSinks holds the callback a reclamation hands the table, one per
	// shard, already built; see [sweepSink]. It is built alongside the locks
	// above and for the same reason, and it is a few words per shard beside a
	// shard's own map.
	sweepSinks []sweepSink

	// reclaimGate is an instant before which a look for room knows it would
	// find nothing, so that a refusal on a store where nothing has expired
	// reads one word and stops.
	//
	// It is what a look that examined every shard and found nothing due learned
	// while it was there. A bounded store that is full refuses continuously,
	// and every one of those refusals used to repeat that look, which is what
	// made the escape cost an order of magnitude more than the refusal it was
	// escaping. Both escapes read it: the refusal a single key withdraws and
	// the room a batch makes before it starts, which is one look for the store
	// rather than one per write path.
	//
	// It holds one of three things. A positive value is an instant nothing in
	// the store can come due before. Zero is open, which is where it starts and
	// where anything that cannot describe what it has just done puts it back.
	// A negative value is the mark of a look that is walking the shards right
	// now, and it is negative so that every refusal arriving during that walk
	// looks for itself rather than trusting an answer nobody has finished
	// working out.
	//
	// On a coarse clock a look's answer never reaches past one tick from the
	// instant it read, however far away the earliest deadline it saw was,
	// because [store.expiryFor] rounds a time to live up to the clock's
	// resolution. A store whose clock is exact has no tick, and that used to
	// leave it with no gate at all and a walk of every shard per refused write.
	// There the gate goes to the earliest deadline a whole look saw, which
	// nothing already in the store can come due before; see
	// [store.closeReclaimGate].
	//
	// Neither answer covers a deadline that was written while the look was
	// walking, and neither the tick nor the earliest deadline it saw ever
	// could, because the entry carrying it was not there to be seen. What
	// covers it is the write itself: an entry becomes present under its shard's
	// lock, and the write that made it present then either lowers the gate to
	// its deadline or takes away the mark of a look that cannot have seen it.
	// See [store.noteWrittenDeadline], which is the write side of this word,
	// and [store.markLook], which is what a look leaves behind while it walks.
	//
	// The one thing that can put an already expired entry into the store
	// without a write path computing a deadline for it is a load, whose entries
	// carry the deadlines they were saved with; [store.applyImage] reopens this
	// for that reason.
	reclaimGate atomic.Int64

	// reclaimLooks numbers the looks, so that each one can leave a mark on
	// [store.reclaimGate] that no other look can be mistaken for.
	//
	// A single shared mark would be enough to tell a refusal to look, and not
	// enough to publish an answer safely: a write that took one look's mark
	// away, followed by a second look leaving the same mark, would let the
	// first look's answer land as though nothing had happened to it. That is
	// the same stranded write with two more goroutines in it. Numbering the
	// looks costs one increment on a word only a look touches, and looks happen
	// on a refusal rather than on a write.
	reclaimLooks atomic.Uint64

	// reclaimWaits counts, per shard, the times a look had to wait for that
	// shard because another reclaimer was already inside it.
	//
	// It is here because the wait is a branch and a branch nothing can see is a
	// branch nobody can show was taken. A test that means to hold the gate to
	// what a contended look concludes has to prove its look really was
	// contended, and without this it can only wait a while and hope; see
	// TestALookThatCannotGetIntoAShardStillSeesTheDeadlineInIt, which spins on
	// these words to hand the lock over at a known moment.
	//
	// One per shard rather than one for the store, and that is not tidiness. A
	// single word would be the one thing every refusing writer in the store
	// writes to, on the path they all take together, so it would have added a
	// contended cache line to the escape from [Config.MaxEntries] and it was
	// measurable when it did. A shard's word is written only by a writer that
	// has just failed that shard's lock, which is a line that writer has
	// already dirtied, so it adds no sharing the locks did not have.
	//
	// It costs an uncontended look nothing at all, because it is written only
	// where the first attempt at the lock has already failed.
	reclaimWaits []atomic.Uint64

	// sweeping is the reclamation strategy [ExpirationConfig.Sweeper] named,
	// built by [store.startSweeper] alongside the goroutine that drives it. It
	// stays nil for a store that named none, which runs the pass over every
	// shard that every table here always had.
	//
	// It is an atomic pointer because [store.Sweep] is exported and may be
	// called from any goroutine while the first write to carry an expiry is
	// still building it. Only the sweep paths ever load it, so neither a read
	// nor a write pays anything for the option, on or off.
	sweeping atomic.Pointer[sweepDriver]

	// replacing serialises the operations that replace the whole store against
	// each other and against the counting the rest of the store does out of
	// line.
	//
	// A swap enumerates the keys it is going to remove and then removes them,
	// and it removes only what it enumerated, so a key another swap wrote in
	// between is a key neither of them removes. Two loads running together
	// therefore left the store holding the union of both images rather than
	// either of them. It is a real interleaving and not a theoretical one: with
	// this removed, TestTwoLoadsAtOnceLeaveTheStoreHoldingOneWholeImage catches
	// the union within a few rounds. How many rounds it takes depends on the
	// machine and what else is running on it, so that test is written to run
	// enough of them rather than to expect a rate.
	//
	// [store.Clear] takes it too, because a clear is the same thing a load is:
	// a replacement of everything the store holds, which settles the occupancy
	// count by stating it rather than by moving it. Two of those at once, or
	// one of those beside a count movement made from outside a table section,
	// is a count that ends up describing neither. See [occupancy] for which
	// movements are made in the section that moves the slot and which are not.
	//
	// It is a read-write lock and not a mutex because the two operations that
	// have to be excluded from a replacement are not replacements themselves.
	// A batch holds it while it claims, writes and gives back, which is once
	// per batch rather than once per key, and a single write that has to give
	// back a place the table refused holds it for the subtraction alone.
	// Neither excludes the other, and both exclude a replacement in flight.
	//
	// It is not on the read path and not on the single-key write path. An
	// ordinary Get or Set never touches it.
	replacing sync.RWMutex

	// Write-side counters. They are written under a table lock or by the
	// sweeper, never by a reader, so they cannot slow the read path down. The
	// read side has no counter here: it is in counters above, striped when it
	// exists at all, so that a read never writes to a line every other reader
	// of this store shares.
	sets, deletes, batches, batchKeys atomic.Uint64
	expired, rejected                 atomic.Uint64
	sweepRuns, sweepReclaimed         atomic.Uint64

	// entries is how many slots are in use or spoken for, and the bound is kept
	// against it; see [occupancy] for the rules every movement of it obeys.
	entries occupancy

	// accountants lends a bounded store the wrapper each of its writes needs;
	// see [accountant]. It stays empty on a store with no bound, which never
	// asks for one, so an unbounded store carries a pool it never touches and
	// nothing else.
	accountants sync.Pool

	// setters lends every unconditional write the update it hands the table;
	// see [setter].
	setters sync.Pool
}

// admission is what a claim on a place came back with.
type admission uint8

const (
	// admitted means the place is the caller's until it gives it back.
	admitted admission = iota
	// noRoom means the store is at [Config.MaxEntries].
	noRoom
	// replacing means a load or a clear holds every place in the store and the
	// caller should ask again once it has finished. It is not a refusal: the
	// store is not full, it is being replaced, and answering a write with
	// capacity because a clear was running would be a lie about the bound.
	replacing
)

// barred is added to an occupancy's count while the whole store is being
// replaced, so that no claim can be admitted for the duration.
//
// It is far above any bound a store can be given, so the ordinary comparison a
// claim already makes refuses while it is there and the fast path pays nothing
// for the mechanism. Bounds are held below it by [newOccupancy], and the sum of
// the two cannot overflow, which is why the two constants are a quarter and a
// half of the range rather than round numbers.
const (
	barred     = int64(1) << 62
	largestCap = int64(1) << 61
)

// occupancy is how many slots the store is holding or has promised, and the
// only vocabulary in which that number moves.
//
// It is a type and not a bare counter because the number was moved by four
// paths that each moved it their own way, and the bound was walked past through
// three of them. A single-key write claimed a place just before the table was
// entered; a batch claimed one per key inside it; a load credited what its swap
// had done once the swap was over; and a clear simply stated that the store now
// held nothing. The last two decide, or assert, an occupancy that the writes
// already in flight settle after the decision, and the first leaves a gap
// between the promise and the entry for those two to land in. Each of the eight
// rounds this checkpoint has run closed the instance it was handed and left the
// shape. The methods below are the whole of what a caller may do, so a path
// that adds entries has no way to say so except by claiming, and a path that
// replaces everything has no way to say so except by barring the claims first.
//
// # Where each movement is made
//
// Every movement that follows a slot is made inside the table section that
// moved the slot: [occupancy.claim] from an update callback that has decided to
// create an entry, [occupancy.freed] from the callback of a delete, from the
// sweeper's expiry callback and from an evicting table's victim callback, all
// of which the table calls with the shard held. That is what makes a
// replacement exact rather than approximate. A clear empties one shard at a
// time under that shard's lock, so a movement made in a section either happened
// before that shard was emptied, and describes an entry the clear then removed,
// or happens after it, and is barred. There is no third case, and so there is
// nothing in flight for [occupancy.settle] to lose.
//
// A load has no such lock to lean on, because it decides what to remove by
// walking the table and a walk does not wait for a writer inside a section. It
// waits for them itself, once, before it walks; see [store.fence]. What it does
// to the count afterwards is a movement rather than a statement, which keeps
// the count equal to what the table physically holds however the walk went. It
// does not make the bound hold: a fence that failed to reach part of a table
// leaves the entry it missed in the store and counted, so the count is exact
// and the store is over its bound by one place per entry the walk missed. That
// was the argument this paragraph used to make, and the table it was wrong
// about was the one that locks per bucket. The bound is kept by the fence
// covering the whole table, not by the arithmetic that follows it.
//
// Two movements are made from outside a section, and both are held under
// [store.replacing] for exactly as long as they take: a batch's, because a
// batch claims per key inside the table and can only find out afterwards which
// of those keys it filled, and the withdrawal a single write makes when the
// table refuses after the callback has already claimed. Holding the lock is
// what stops a replacement settling the count between reading it and moving it.
//
// # The count is exact where it is claimed
//
// On a store with no bound nothing claims, and the count is credited after the
// write it describes; see [store.entriesDelta]. Nothing reads it there: the
// bound is the only thing decided from it, statistics are answered by counting
// the table, and the count on such a store exists because the sweeper's own
// tests watch it move. A clear racing writers leaves it below what the store
// holds, by as much as the writes that were in flight across the clears, and
// the mark comparison narrows that rather than closing it. Closing it would
// mean claiming a place on a store that has no bound to claim it under, which
// is a read-modify-write on a shared word added to the write path of the
// default store to keep a number nothing consults.
//
// On a bounded store every place is claimed in the section that fills it and
// the number is exact, which is the whole reason the bound holds.
type occupancy struct {
	// n is the count itself, plus [barred] while the store is being replaced.
	//
	// One word and not two. Two counters have to be read one after the other,
	// and a claim decided from a sum read that way is decided from a pair of
	// numbers that were never both true at once: a claim taken and given back
	// between the two reads leaves the pending count where it started while the
	// settled count has moved, the compare-and-swap that guards only the
	// pending count then succeeds, and the store is one entry over. That was
	// measured with a batch and single-key writers racing on a store bounded at
	// a hundred, which settled at a hundred and one and a hundred and two.
	n atomic.Int64

	// replacements counts the loads and clears that have settled the count.
	//
	// It is read by the two movements made from outside a table section, which
	// take [store.replacing] and then compare this against what it was when
	// they claimed. A movement whose replacement has been and gone is a
	// movement about a store that no longer exists, and applying it is how a
	// bounded store came out of a clear holding one place fewer than it had.
	replacements atomic.Uint64

	// limit is [Config.MaxEntries], or zero for a store that keeps no bound and
	// therefore claims nothing.
	limit int64
}

// newOccupancy prepares the count for a store bounded at limit, or for one with
// no bound at all when limit is zero.
//
// A bound larger than [largestCap] is held at that, so that [barred] is always
// above anything a claim can compare against and the two cannot overflow when
// added. No machine holds that many entries, and the descriptor still reports
// the bound the caller asked for, so nothing observable is clamped.
func newOccupancy(o *occupancy, limit int64) {
	o.limit = min(limit, largestCap)
}

// bounded reports whether this count is kept against a bound.
func (o *occupancy) bounded() bool { return o.limit > 0 }

// held is the count as it stands.
func (o *occupancy) held() int64 { return o.n.Load() }

// mark is the number of whole-store replacements that have settled the count,
// read before a table call by anything that will move the count afterwards.
func (o *occupancy) mark() uint64 { return o.replacements.Load() }

// claim takes one place under the bound, and says why when it cannot.
//
// It is called from inside the table section that is about to fill the place,
// which is what makes the claim and the entry one event: a writer holding a
// shard either claimed before that shard was replaced, and its entry went with
// the replacement, or it is claiming afterwards and is refused. Claiming
// outside the section left a window between the promise and the entry that a
// clear could land in, and the place then belonged to nobody: the store held an
// entry it had forgotten it was holding, permanently, once per write in flight.
//
// Compare-and-swap and not an addition that withdraws what did not fit. The two
// keep the bound equally exactly on their own, and the addition is shorter, but
// a withdrawal is a second movement and a replacement can settle the count
// between the two. The retry a compare-and-swap pays is bounded by the writers
// that can be inside a table section at once, which is one per shard, and not
// by the writers in the store.
func (o *occupancy) claim() admission {
	for {
		held := o.n.Load()
		if held >= o.limit {
			if held >= barred {
				return replacing
			}
			return noRoom
		}
		if o.n.CompareAndSwap(held, held+1) {
			return admitted
		}
	}
}

// took records places an unbounded store has filled.
//
// It is the whole of what an unbounded store does to this number, and it is
// done after the write rather than during it, because there is no bound for the
// answer to be needed before. See [occupancy] for what that costs the exactness
// of the count and why nothing rests on it.
func (o *occupancy) took(n int64) { o.n.Add(n) }

// freed records slots the store is no longer holding.
func (o *occupancy) freed(n int64) { o.n.Add(-n) }

// release gives back places that were claimed and not filled.
//
// The caller holds [store.replacing] and has checked [occupancy.mark], because
// this is one of the two movements made outside a table section; see
// [occupancy].
func (o *occupancy) release(n int64) { o.n.Add(-n) }

// bar puts every place in the store beyond reach of a claim, for a replacement
// that is about to decide what the store holds.
//
// The caller holds [store.replacing] for writing, so only one bar is ever up.
func (o *occupancy) bar() { o.n.Add(barred) }

// moveBy moves the count by what an operation did to the store, for the one
// operation that acts on every slot at once and can say exactly what it
// changed.
//
// The caller holds [store.replacing] for writing and has barred claims, so what
// it did is the whole of what changed.
func (o *occupancy) moveBy(n int64) { o.n.Add(n) }

// unbar lifts the bar without settling anything, for a replacement that turned
// out not to replace anything.
//
// The mark is deliberately left alone. The store is the one the movements
// waiting behind [store.replacing] were made about, so they are owed their
// turn; bumping it would drop them and leave the count describing neither
// store. The caller holds [store.replacing] for writing.
func (o *occupancy) unbar() { o.n.Add(-barred) }

// settle states what the store holds now that a replacement has finished, and
// lifts the bar in the same movement.
//
// Stating it rather than moving it by what the replacement did is what the bar
// buys: with claims barred for the whole of the replacement, nothing was
// created during it, so what the table holds afterwards is exactly what the
// replacement put there. The caller holds [store.replacing] for writing.
func (o *occupancy) settle(n int64) {
	o.n.Store(n)
	o.replacements.Add(1)
}

func newStore(table engine.Engine, cfg Config) *store {
	cfg = cfg.defaults()

	// A table that keeps its own bound by evicting owns it, and the store's
	// admission gate must stand down. The two cannot both be right: the gate
	// fires first, inside the same shard lock and before the table is ever
	// asked to make room, so a full cache refuses every new key while a policy
	// sits underneath it with victims to offer and no way to offer them. That
	// is measured rather than argued: with this line disabled, a cache built
	// with a policy and a bound settles at exactly the bound and returns a
	// capacity error for every new key after that, at every shard count tried.
	// Which key is the first to be refused moves between runs, because the hash
	// is seeded per store and it is the shard the key lands in that fills, so
	// no count is stated here.
	//
	// The question is whether the table evicts. It used to be whether the table
	// reported a bound of any kind, and those are different questions. A
	// structural ceiling is a number a table cannot exceed, not a bound it
	// keeps: [EngineRMK] reports the shard count times the largest number of
	// entries a shard's index can address, and discards nothing. So on that one
	// engine of the sixteen the gate stood down and nothing took its place, and
	// a store asked for a hundred entries took five thousand through Set,
	// SetMany and AtomicSetMany alike, with no error and all five thousand
	// still in it. TestEveryEngineKeepsTheConfiguredEntryBound asks every kind
	// rather than every caller, which is how that one engine was missed.
	//
	// Nothing is lost from the caller's view when the gate does stand down. The
	// bound is still reported, by [cache.cacheDescriptor], and the table is the
	// only thing here that can keep it by evicting rather than by refusing.
	if cfg.evicts() {
		cfg.MaxEntries = 0
	}

	// Asked once. The answer builds a sweeper of the named strategy to ask it,
	// and for the timing wheel that is its whole bucket array, so asking twice
	// would allocate one of them for nothing.
	reclaims := expire.Reclaims(cfg.Expiration.Sweeper)

	s := &store{
		table:                table,
		cfg:                  cfg,
		hub:                  newWatchHub(cfg.WatchBuffer),
		instance:             rand.Uint64(),
		reclaimsInBackground: reclaims,
		filesDeadlines:       reclaims && cfg.Expiration.Sweeper != "" && !cfg.Expiration.Disabled,
		countsReads:          cfg.Stats != StatsOff,
		counters:             cfg.counters(),
		expiryRefusal:        expiryRefusalFor(cfg),

		// Built here rather than alongside the sweeper, because [store.Sweep]
		// is exported and reclaims on a store that has never expired anything,
		// and a lock that appeared when the first deadline was written would
		// leave that call with nothing to hold. It is one word per shard.
		sweepLocks:   make([]sync.Mutex, table.Shards()),
		reclaimWaits: make([]atomic.Uint64, table.Shards()),
	}
	s.sweepSinks = newSweepSinks(s, table.Shards())

	// The table publishes change events, from inside the section it applies
	// them in, because that is the only place the order a subscriber needs
	// still exists; see [engine.ChangeHook] and [store.publishChange]. Wired
	// here rather than at each constructor so that no way of building a store
	// can produce one whose events arrive in an order nothing decided.
	table.SetChangeHook(s.publishChange)

	base := cfg.Clock
	if base == nil {
		base = clock.System{}
	}
	switch {
	case cfg.Expiration.ClockResolution < 0:
		s.clock = clock.Precise{Clock: base}
	default:
		s.coarse = clock.NewCoarse(base, cfg.Expiration.ClockResolution)
		s.clock = s.coarse
	}
	// Asked of the clock rather than of the configuration, so that a source
	// which reports itself exact for any other reason is treated as one.
	s.exactClock = s.clock.Resolution() == 0
	// Asked of the bound as it stands after the stand-down above, so that a
	// store whose table keeps the bound by evicting does not keep a gate for an
	// escape it can never take. The count is given the same bound from the same
	// line, so the two cannot come to disagree about which stores claim.
	newOccupancy(&s.entries, cfg.MaxEntries)
	s.gated = s.entries.bounded()
	return s
}

// check validates the context and the store's state.
func (s *store) check(ctx context.Context, op iqkvs.Operation) error {
	if ctx == nil {
		return s.err(op, iqkvs.KindInvalid, iqkvs.ErrInvalidArgument)
	}
	if s.closed.Load() {
		return s.err(op, iqkvs.KindClosed, iqkvs.ErrClosed)
	}
	if s.cfg.checkContext() {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}

func (s *store) err(op iqkvs.Operation, kind iqkvs.ErrorKind, err error) error {
	retry := iqkvs.RetryNever
	if kind == iqkvs.KindCapacity {
		retry = iqkvs.RetryBackoff
	}
	return &iqkvs.OpError{
		Operation: op, Driver: "memory", Kind: kind, Retry: retry, Err: err,
	}
}

// validate refuses a key or a value this store cannot keep, before any work is
// done. It is the byte-shaped door onto [store.validateSizes].
//
// It used to carry its own copy of the test, which is how the batch path came
// to accept, on every store in this package, a value that the single-key path
// would have refused. A refusal written down twice is a refusal that holds in
// one of the two places.
func (s *store) validate(op iqkvs.Operation, key string, value []byte) error {
	return s.validateSizes(op, len(key), len(value))
}

// reserveEntry claims one place under [Config.MaxEntries] for a batch position
// that is about to create an entry, and reports whether there was one to claim.
//
// The claim is what makes a bound a bound. Asking whether there is room and
// taking it are otherwise two events, and every writer that arrives while the
// others are between the two reads a count that cannot yet include them, so
// each of them passes and each of them adds an entry. The claim makes the
// question and the answer one event: a writer can only raise a count it has
// just read, so the bound holds however many writers are at the gate together.
// It is the same argument for a batch, whose keys are otherwise all admitted
// against the count as it stood before the batch began.
//
// It is called from inside the table's own batch callback, which is where
// [accountant.account] claims for a single key, so the two paths take their
// places in the same place. The caller holds [store.replacing] for reading,
// which is what makes the places it gives back afterwards safe to give back
// from out there; see [occupancy].
//
// A store with no bound of its own leaves at the first comparison and touches
// nothing, so an unbounded store, which is the default, pays for none of this
// and keeps counting its entries where it always did. The comparison is against
// [store.gated] rather than against the configured bound, so such a store does
// not fetch the configuration to find out that it has nothing to do.
func (s *store) reserveEntry() bool {
	return !s.gated || s.entries.claim() == admitted
}

// releaseEntries gives back places claimed by [store.reserveEntry] that the
// writes which claimed them did not fill.
//
// Called once the outcome of those writes is known and not before. A place
// given back before that is a place two writers can hold at once, which is the
// defect the claim exists to close.
//
// The caller holds [store.replacing] for reading, so no load or clear can have
// settled the count between the places being claimed and being given back; see
// [occupancy] for why a movement made outside a table section needs that and a
// movement made inside one does not.
//
// An unbounded store claimed nothing, so there is nothing here to give back and
// the count it keeps is moved by [store.entriesDelta] alone.
func (s *store) releaseEntries(n int64) {
	if n > 0 && s.gated {
		s.entries.release(n)
	}
}

// undoPlace takes back a movement a single-key write made to the count inside
// the table when the table then refused the write.
//
// It is the one movement of the count a single-key write makes from outside a
// table section, and it is reachable only where a table fails after the
// callback has decided, which is a table with a structural ceiling meeting it.
// Under [store.replacing] and against the mark the write read before it entered
// the table: a replacement that has been and gone has already stated what the
// store holds, and moving that by a change which never happened would leave the
// store believing it has room it does not have, or refusing on room it does.
func (s *store) undoPlace(mark uint64, by int64) {
	s.replacing.RLock()
	defer s.replacing.RUnlock()
	if s.entries.mark() != mark {
		return
	}
	if by > 0 {
		s.entries.release(by)
		return
	}
	s.entries.took(-by)
}

// fence waits for every write that was admitted before the bar went up to have
// finished putting its entry where a walk can find it.
//
// It exists because a claim and the entry it is for are one event to the store
// and two events to the table. [accountant.account] claims from inside the
// update callback, which the table runs inside its own critical section, and
// the table publishes the entry after that callback returns and before it lets
// the section go. A whole-store replacement that bars claims and then walks the
// table has therefore closed the door on new writes and not on that gap, and
// the walk misses the entry: on the tables whose readers take no lock, a walk
// does not wait for a writer inside a section, so the entry is neither
// enumerated for removal nor left alone deliberately. It survives the load,
// uncounted by the image's own arithmetic, and the store finishes over its
// bound by one place per write that was in that gap. Every door that empties or
// replaces the store wholesale was raced against a load and each of them left
// survivors, so the wait belongs here rather than in the one door somebody
// happened to test.
//
// The wait is the table's own, because only a table knows where its sections
// are; see [engine.Engine.Fence]. This used to be a probe of one key per value
// of the hash's shard function, which is a fence over every table that locks
// per shard and a partial one over the table that locks per bucket, whose
// partitions the hash's shard function says nothing about. That table then
// finished a load over its bound while every other kind passed the same rounds,
// which is what a mechanism that assumes how a table divides its keys looks
// like from the outside: right everywhere the assumption holds.
//
// It runs once per load, which is a lifecycle operation, so the pass costs
// nothing worth measuring against the walk of the contents that follows it.
// Nothing else calls it: [store.Clear] needs no fence because the table's own
// Clear takes each section, which is the same wait made by the removal itself.
func (s *store) fence() { s.table.Fence() }

// --- reads -----------------------------------------------------------------

// Get returns the value stored under key.
//
// The returned bytes are a copy and belong to the caller. Reading without the
// copy is [GetString] or [View], which say so in their names because the saving
// comes with an obligation.
func (s *store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return nil, false, err
	}
	r, ok := s.lookup(key)
	if !ok {
		return nil, false, nil
	}
	return []byte(r.Val), true, nil
}

// GetString returns the value as a string, without copying it.
//
// Retention hazard: a zero-copy result keeps the backing memory alive. With
// arena or struct-of-arrays layouts a 20-byte value may pin a multi-megabyte
// arena or a whole superseded table for as long as the result is referenced.
// Copy (Get/Append) before long-term storage.
func (s *store) GetString(ctx context.Context, key string) (string, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return "", false, err
	}
	r, ok := s.lookup(key)
	if !ok {
		return "", false, nil
	}
	return r.Val, true, nil
}

// LoadString is the context-free form of [store.GetString].
//
// Retention hazard: a zero-copy result keeps the backing memory alive. With
// arena or struct-of-arrays layouts a 20-byte value may pin a multi-megabyte
// arena or a whole superseded table for as long as the result is referenced.
// Copy (Get/Append) before long-term storage.
func (s *store) LoadString(key string) (string, bool) {
	if s.closed.Load() {
		return "", false
	}
	r, ok := s.lookup(key)
	return r.Val, ok
}

// Append appends the value to dst, allocating only if dst is too small.
func (s *store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return dst, false, err
	}
	r, ok := s.lookup(key)
	if !ok {
		return dst, false, nil
	}
	return append(dst, r.Val...), true, nil
}

// AppendValue is the context-free form of [store.Append].
func (s *store) AppendValue(key string, dst []byte) ([]byte, bool) {
	if s.closed.Load() {
		return dst, false
	}
	r, ok := s.lookup(key)
	if !ok {
		return dst, false
	}
	return append(dst, r.Val...), true
}

// View calls fn with the value, borrowed for the duration of the call.
//
// This is the zero-copy read that carries no retention hazard: the borrow ends
// when fn returns, so nothing outlives the call. fn must not retain or modify
// the slice.
func (s *store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return false, err
	}
	r, ok := s.lookup(key)
	if !ok {
		return false, nil
	}
	return true, fn(unsafeutil.Bytes(r.Val))
}

// ViewValue is the context-free form of [store.View].
func (s *store) ViewValue(key string, fn func([]byte) error) (bool, error) {
	if s.closed.Load() {
		return false, s.err(iqkvs.OpGet, iqkvs.KindClosed, iqkvs.ErrClosed)
	}
	r, ok := s.lookup(key)
	if !ok {
		return false, nil
	}
	return true, fn(unsafeutil.Bytes(r.Val))
}

// Exists reports whether key is present, without transferring the value.
func (s *store) Exists(ctx context.Context, key string) (bool, error) {
	if err := s.check(ctx, iqkvs.OpExists); err != nil {
		return false, err
	}
	_, ok := s.lookup(key)
	return ok, nil
}

// lookup is the read path.
//
// One hash, one table lookup, and a clock read only when the entry found
// actually has an expiry. With statistics off, nothing here writes to memory
// that another core reads.
func (s *store) lookup(key string) (engine.Record, bool) {
	h := s.table.Hash(key)

	// Passing zero means "no expiry has passed", which is correct for the
	// overwhelmingly common case of a store with no expiring entries, and lets
	// the table decide whether the clock is needed at all.
	r, ok := s.table.Get(h, key, s.nowIfNeeded())

	// Gated on a field of the store's own rather than on the counters, so that
	// a store with statistics off pays a predictable branch and never makes
	// the indirect call; see [store.countsReads].
	if s.countsReads {
		switch {
		case ok:
			s.counters.Hit()
		default:
			s.counters.Miss()
		}
	}
	return r, ok
}

// nowIfNeeded returns the current time, or zero when the store has never had an
// expiring entry.
//
// A zero time makes every expiry comparison false, so a store that never uses
// expiry never reads a clock, which is the difference between an expiry feature
// that is free and one that is merely cheap.
func (s *store) nowIfNeeded() int64 {
	if !s.usesExpiry.Load() {
		return 0
	}
	return s.clock.NowNanos()
}

// freshIfNeeded is [store.nowIfNeeded] read from the clock underneath, for an
// operation whose answer is about a deadline rather than a read that compares
// against one; see [clock.Source.Fresh]. A store that has never held a deadline
// has nothing for such an answer to be about, so it still reads no clock.
func (s *store) freshIfNeeded() int64 {
	if !s.usesExpiry.Load() {
		return 0
	}
	return s.clock.Fresh()
}

// catchUp raises the store's clock to now, a fresh reading an operation has
// just answered against, once that operation has found an entry past its
// deadline at now that the store's clock still shows.
//
// Reads compare deadlines against the store's clock, which on a coarse clock is
// a word that lags the clock underneath, and the operations that answer about a
// deadline take a fresh reading instead; see [store.Expiration] and
// [store.Touch], as does a write that measures a deadline; see
// [store.updateMeasured]. Without this a key such an operation had just
// reported gone, or declined to give a new deadline or value because its own
// had passed, was still found by the next read, for as long as the word lagged. Raising the word is
// what the refresh would have done, so it shows nothing the clock underneath
// has not reached; see [clock.Coarse.CatchUp] for why it is kept to this
// disagreement. An exact clock has no word to raise, and every read on it is a
// reading of its own.
func (s *store) catchUp(now int64) {
	if s.coarse != nil {
		s.coarse.CatchUp(now)
	}
}

// catchUpIfShown is [store.catchUp] for an update decided at now, which knows
// only that it found key physically present and past its deadline, and not
// whether the store's clock still shows it. It asks the table once more against
// that clock, which it does only on that outcome, and only when the update left
// the entry where it was: one that wrote over it put a live entry in its place,
// which a read is right to find.
//
// The test of the outcome is kept small enough to be inlined into the writes
// that call it, so that the result is not copied into a call on every write
// that has nothing to catch up.
func (s *store) catchUpIfShown(key string, now int64, res engine.Result) {
	if res.Action == engine.ActionNone && !res.PrevFound && res.PrevPresent {
		s.catchUpIfStillShown(key, now)
	}
}

// catchUpIfStillShown is the rest of [store.catchUpIfShown]. A now of zero is
// an update that took no reading, which was decided against the store's clock,
// so there is nothing for the two to disagree about.
func (s *store) catchUpIfStillShown(key string, now int64) {
	if s.coarse == nil || now == 0 {
		return
	}
	if _, shown := s.table.Get(s.table.Hash(key), key, s.coarse.NowNanos()); shown {
		s.coarse.CatchUp(now)
	}
}

// --- version tokens --------------------------------------------------------

func (s *store) version(rev uint64) iqkvs.Version {
	token := make([]byte, 16)
	binary.BigEndian.PutUint64(token[:8], s.instance)
	binary.BigEndian.PutUint64(token[8:], rev)
	return iqkvs.Version{Driver: "memory", Token: token}
}

func (s *store) parseVersion(v iqkvs.Version) (uint64, error) {
	if v.IsZero() {
		return 0, nil
	}
	if v.Driver != "memory" || len(v.Token) != 16 ||
		binary.BigEndian.Uint64(v.Token[:8]) != s.instance {
		return 0, iqkvs.ErrInvalidVersion
	}
	return binary.BigEndian.Uint64(v.Token[8:]), nil
}

// --- helpers ---------------------------------------------------------------

// featureSet is what this store offers a caller who asks through
// [iqkvs.FeaturesOf], and the reason each exported store has a Features method.
//
// It is built from the whole store rather than from this embedded part, because
// the types that embed it add methods of their own, such as Flush and Stats,
// and a set built from the part would withdraw them.
//
// What it takes out is the expiry family when the configuration disabled
// expiry. Those methods exist whatever the configuration says and now refuse,
// but a caller reaches them through this set rather than by asking whether the
// receiver happens to implement them, and offering an interface whose every
// call refuses is how a caller ends up with no working path at all. The
// descriptor advertises no CapTTL for such a store, so this is also what keeps
// the two answers the same.
func (s *store) featureSet(self iqkvs.Store) iqkvs.FeatureSet {
	f := iqkvs.FeatureSetOf(self)
	if s.cfg.Expiration.Disabled {
		f = f.Without(iqkvs.CapTTL)
	}
	return f
}

// refuseExpiry is the answer a store whose configuration disabled expiry owes a
// caller who asks for one.
//
// The store used to take the expiry and keep the entry for ever, while its
// descriptor advertised no CapTTL. A wrapper that asks the descriptor and a
// caller that asks the method therefore disagreed about the same store, and
// iqkvs.DefaultTTL built over it made every write permanent, which is what that
// wrapper exists to prevent. A configuration that turns a feature off is a
// refusal rather than a silent change of meaning at another entry point.
//
// A time to live of zero is no expiry at all and is what every write on such a
// store carries, so it passes.
func (s *store) refuseExpiry(op iqkvs.Operation, ttl time.Duration) error {
	if ttl <= 0 || s.expiryRefusal == nil {
		return nil
	}
	return s.err(op, iqkvs.KindUnsupported, s.expiryRefusal)
}

// expiryRefusalFor builds that refusal for a configuration, or nil when the
// configuration keeps deadlines.
func expiryRefusalFor(cfg Config) error {
	if !cfg.Expiration.Disabled {
		return nil
	}
	return fmt.Errorf(
		"%w: memory: this store was built with Expiration.Disabled, so it keeps no deadlines",
		iqkvs.ErrUnsupported)
}

// expiryFor turns a time to live into the deadline an entry carries, measured
// from now, a fresh reading of the clock underneath, and does nothing else. ttl
// is positive; a write with none carries no deadline and takes no reading.
//
// It is the one place a time to live becomes a deadline, on every write path
// there is, and that used to make it the place where the gate a refusal reads
// was lowered as well. It is the wrong place, and a stranded write is what it
// cost. The deadline is known here, and the entry carrying it is not in the
// store yet: a look walking the shards at this moment cannot see that entry,
// so it may conclude that nothing is due for an hour and write that conclusion
// down after this has spoken. The gate belongs to the entries the store really
// holds, so it is moved by the write that made one of them present; see
// [store.noteWrittenDeadline].
//
// The reading is the caller's, so that a batch measures all its deadlines from
// one; a single write takes its own through [store.expiryAndReading].
func (s *store) expiryFor(now int64, ttl time.Duration) int64 {
	// Rounded up to the clock's resolution, never down. Saturating, because the
	// rounding is an addition like the one below and the longest time to live a
	// caller may ask for is within a tick of the end of the range.
	res := s.clock.Resolution()
	if res > 0 {
		if rem := ttl % res; rem != 0 {
			ttl = time.Duration(saturatingAdd(int64(ttl), int64(res-rem)))
		}
	}
	exp := saturatingAdd(now, int64(ttl))
	if exp == 0 {
		// The one sum that lands on the sentinel, and one line of configuration
		// reaches it: a clock set before the epoch and a time to live that
		// reaches exactly to it. Zero is what an entry with no deadline at all
		// carries, everywhere a deadline is stored, so an entry that took this
		// sum away would quietly outlive the time to live it was written with
		// instead of expiring at the epoch. A nanosecond later is the nearest
		// instant that is a deadline, and later rather than earlier for the
		// reason the rounding above is upwards.
		exp = 1
	}
	return exp
}

// expiryAndReading takes the fresh reading of the clock underneath a write's
// deadline is measured from, and returns the deadline [store.expiryFor] makes
// of ttl from it together with the reading, which the write decides the rest of
// its operation at; see [store.updateMeasured]. A ttl that is not positive is
// no deadline, and takes no reading: both results are zero.
//
// It is one function with two results rather than a reading taken by the
// caller and handed to [store.expiryFor], because every write calls it and the
// second shape made what the writes called small enough to be inlined into
// the write path, which put the clock's interface call and the call to the
// arithmetic into every writer's frame, where they cost a plain write as well
// as an expiring one. This shape leaves a write making the one call it always
// made.
func (s *store) expiryAndReading(ttl time.Duration) (exp, now int64) {
	if ttl <= 0 {
		return 0, 0
	}
	// Measured from a fresh reading of the clock underneath, and not from the
	// reading every read compares against, which is what keeps an entry from
	// disappearing before the caller asked; rounding the time to live up does
	// not. On a coarse clock that reading lags by up to a tick while the
	// refresh keeps time, by however long the refresh waits for a processor
	// when it does not, and, on the write that carries a store's first
	// deadline, which gets here before it starts the refresh, by however long
	// the store has existed. A deadline measured from it was early by the lag:
	// a key written with a minute to live on a store that had been idle for an
	// hour was gone at the next read. See [clock.Source.Fresh].
	now = s.clock.Fresh()
	exp = s.expiryFor(now, ttl)
	// A deadline exists here and the entry carrying it does not, which is the
	// window every stranded write in this file has come out of: a look walking
	// the shards now cannot see that entry, and what it concludes about the
	// store is about to be wrong. A test parks a write here and takes the look
	// while it waits.
	testhook.At("expiry.deadline")
	return exp, now
}

func parseCounter(v string) (int64, error) {
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, iqkvs.ErrNotAnInteger
	}
	// Canonical form only: "007" parses as seven but would not round-trip.
	if strconv.FormatInt(n, 10) != v {
		return 0, iqkvs.ErrNotAnInteger
	}
	return n, nil
}

func addChecked(a, delta int64) (int64, error) {
	sum := a + delta
	if (a > 0 && delta > 0 && sum < 0) || (a < 0 && delta < 0 && sum >= 0) {
		return 0, iqkvs.ErrOverflow
	}
	return sum, nil
}
