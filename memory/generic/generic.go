package generic

import (
	"iter"
	"math"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/internal/memstats"
)

// Store is what both engines here offer, for a caller that wants to hold either
// one behind a name.
//
// It is the design's three operations plus Close. Set returns an error
// because a write here can genuinely be refused: a store with
// [memory.Config.MaxEntries] set rejects a write that would create an entry
// beyond the bound, and a store that silently dropped it would answer a
// different question from a map. Delete returns nothing because there is
// nothing it can be refused for: removing frees space rather than needing it,
// and removing a key that is not there is not an error. Close is here because a
// store that has used a time-to-live owns a goroutine, and the caller who
// created it is the one who can end it. A store nobody closes has its
// goroutines stopped when the collector frees it, which is a backstop for a
// forgotten Close and not a replacement for one; see either engine's Close.
type Store[K comparable, V any] interface {
	// Get returns the value stored under key, and whether it was there.
	Get(key K) (V, bool)
	// Set stores value under key.
	Set(key K, value V) error
	// Delete removes key.
	Delete(key K)
	// Close releases the store.
	Close() error
}

// ReadMostly is the generic engine for workloads that read far more than they
// write.
//
// Its read path takes no lock and writes nothing to shared memory, so readers
// do not interfere with one another however many cores are reading. Its writes
// replace a shard, which is affordable at a hundred thousand reads per write
// and ruinous at ten, and here the shard being replaced holds K and V inline
// rather than two words per entry. [Balanced] is the engine for the other end.
type ReadMostly[K comparable, V any] struct {
	*genericStore[K, V]
}

// NewReadMostly returns a generic store for read-dominated workloads.
//
// It panics if the configuration cannot work, or if
// [Config.RequirePointerFree] is set and K or V contains a pointer, because
// both are programming errors that a constructor is the right place to find.
// [Config.Validate] and [DescribeType] answer the same questions without
// panicking.
func NewReadMostly[K comparable, V any](cfg Config[V]) *ReadMostly[K, V] {
	return &ReadMostly[K, V]{genericStore: newStore[K, V](cfg, memory.EngineCOW)}
}

// Balanced is the generic engine for workloads that read and write in similar
// proportions.
//
// Its writes cost the same whatever the store holds, because nothing is copied.
// Its reads take a read lock, which is itself a write to a shared cache line,
// so readers do interfere with one another as the core count rises.
// [ReadMostly] is the engine for the other end.
type Balanced[K comparable, V any] struct {
	*genericStore[K, V]
}

// NewBalanced returns a generic store for balanced workloads.
//
// It panics on the same two programming errors [NewReadMostly] does.
func NewBalanced[K comparable, V any](cfg Config[V]) *Balanced[K, V] {
	return &Balanced[K, V]{genericStore: newStore[K, V](cfg, memory.EngineStriped)}
}

// genericStore is the machinery both engines share.
//
// Everything that is not the table lives here exactly once: admission, expiry
// scheduling, cloning, statistics and the description. A second structure
// therefore inherits all of it and cannot implement any of it subtly
// differently.
type genericStore[K comparable, V any] struct {
	tbl   table[K, V]
	desc  Descriptor
	clone func(V) V

	// release is [genericStore.releaseSlot] bound once, at construction.
	//
	// A sweep hands it to the table through an interface method, so the
	// compiler cannot prove it stays on the stack and allocates a function
	// value wherever one is written. A method value written at the call site is
	// no different from the closure literal it replaced: both are evaluated
	// afresh every time, which was an allocation per shard on every pass, and
	// on the pass a refused write forces it was the whole of what the refusal
	// cost. Bound here there is one of it for the life of the store, so a pass
	// allocates nothing however many shards it walks. See
	// TestASweepAllocatesNothingHoweverManyShardsItWalks.
	release func(K, entry[V])

	// clock is read only when an entry actually has an expiry, so a store with
	// no expiring entries never consults it.
	clock  clock.Source
	coarse *clock.Coarse

	sweepInterval time.Duration
	sweepBudget   int
	expiryOff     bool

	maxEntries int64

	// countsReads is whether the read path records anything at all, which is
	// [memory.Config.Stats] being anything but [memory.StatsOff]. It is settled
	// at construction and never written again. The read path asks this field
	// and not the counters, because asking the counters is an indirect call to
	// an empty method on a store that asked for nothing; a store with
	// statistics off never reaches them, and
	// TestAReadWithStatisticsOffMovesNoCounterAtAll holds that.
	countsReads bool

	// counters is the read-side accounting the mode selected, built once by
	// [newCounters]. Every read countsReads lets through records itself here,
	// and [genericStore.Stats] reports from here, so the mode decides what a
	// read pays and what the read-side figures mean in one place.
	counters memstats.Counters

	closed atomic.Bool

	// usesExpiry becomes true on the first write that carries an expiry and
	// never returns to false. It gates whether the read path reads a clock at
	// all and whether the sweeper goroutine exists, so a store that never sets
	// an expiry pays nothing for the feature and starts nothing in the
	// background.
	usesExpiry atomic.Bool

	sweeperOnce sync.Once
	sweeperStop chan struct{}
	sweeperDone chan struct{}

	// backstop stops what sweeperOnce started if the store becomes unreachable
	// without being closed; see [genericStore.releaseOnCollection]. It is
	// registered inside that Once and taken down by Close, and a store that
	// never started anything keeps the zero value, whose Stop does nothing.
	backstop runtime.Cleanup

	// Write-side counters, written by a writer or by the sweeper and never by
	// a reader, so they cannot slow the read path down. The read side has no
	// counter here: it is in counters above, striped when it exists at all, so
	// that a read never writes to a line every other reader of this store
	// shares.
	sets, deletes             atomic.Uint64
	expired, rejected         atomic.Uint64
	sweepRuns, sweepReclaimed atomic.Uint64

	// occupied is how many slots are in use, counted from what is physically
	// there rather than from what is visible. An entry whose expiry has passed
	// and which no sweep has reached still occupies its slot, so it still
	// counts here and still counts against MaxEntries; it is invisible to Get
	// and to All regardless.
	occupied atomic.Int64

	// What the chosen reclamation strategy comes to. It is settled at
	// construction and never changes, so it needs no atomic and no lock:
	// [Config.Validate] has already refused every strategy this store cannot
	// honour, and what is left decides one thing, which is whether anything
	// reclaims in the background. Both fields are last because no operation
	// reads either, so putting them here leaves every field a read or a write
	// does touch where it already was.
	//
	// sweeperName is empty for the pass over every shard this store has always
	// made, and is kept for the descriptor.
	sweeperName          string
	reclaimsInBackground bool
}

// newStore builds a store over the structure a role names.
func newStore[K comparable, V any](cfg Config[V], forEngine memory.EngineKind) *genericStore[K, V] {
	if err := cfg.Validate(forEngine); err != nil {
		panic(err.Error())
	}

	// The reflect walk happens here, once, and its answer is kept. It is not
	// cached per type: a package-level cache is package-level mutable state
	// whatever it is called, and this library does not have any. The cost is
	// therefore one walk of K and one of V per store constructed, which for
	// almost every program is once.
	key, value := DescribeType[K](), DescribeType[V]()
	if cfg.RequirePointerFree {
		if err := checkPointerFree(key, value); err != nil {
			panic(err.Error())
		}
	}

	// The other question that needs K: whether the hasher the caller named
	// can hash one. Validate has answered for the hasher's type; this answers
	// for the key's, and a finaliser asked to hash a K that is not one word
	// is refused here, naming the type, rather than hashing it badly.
	hasher, hasherName, err := keyHasher[K](cfg.Memory.Hasher)
	if err != nil {
		panic(err.Error())
	}

	cfg = cfg.defaults()
	m := cfg.Memory

	var tbl table[K, V]
	switch forEngine {
	case memory.EngineStriped:
		tbl = newStriped[K, V](m.Shards, m.ExpectedEntries, hasher)
	default:
		tbl = newCOW[K, V](m.Shards, m.ExpectedEntries, hasher)
	}

	s := &genericStore[K, V]{
		tbl:           tbl,
		clone:         cfg.CloneValue,
		sweepInterval: m.Expiration.SweepInterval,
		sweepBudget:   m.Expiration.SweepBudget,
		expiryOff:     m.Expiration.Disabled,
		sweeperName:   m.Expiration.Sweeper,
		maxEntries:    m.MaxEntries,
		countsReads:   m.Stats != memory.StatsOff,
		counters:      newCounters(m),
	}
	s.reclaimsInBackground = reclaimsInBackground(s.sweeperName)
	s.release = s.releaseSlot

	base := m.Clock
	if base == nil {
		base = clock.System{}
	}
	switch {
	case m.Expiration.ClockResolution < 0:
		s.clock = clock.Precise{Clock: base}
	default:
		s.coarse = clock.NewCoarse(base, m.Expiration.ClockResolution)
		s.clock = s.coarse
	}

	s.desc = describeStore(cfg, roleName(forEngine), tbl.traits(), key, value, s.counters, hasherName)
	return s
}

// newCounters builds the read-side accounting [memory.Config.Stats] names, as
// sparse as [memory.Config.StatsSampleShift] asks when the mode samples, which
// is the same accounting the byte store builds for the same configuration: a
// caller who runs one workload through both front ends expects one mode at one
// shift to mean one thing.
//
// Every mode is named, so a mode added to the memory package fails to build
// here rather than being given counters that quietly count nothing; the default
// arm is for a value [memory.Config.ValidateShared] refuses, and says so if a
// constructor is ever reached without it. It takes the configuration rather
// than the mode because the shift travels with the mode, and a switch on the
// mode alone was how every sampled store here came to count at the one factor
// the package defaults to.
func newCounters(m memory.Config) memstats.Counters {
	switch m.Stats {
	case memory.StatsOff:
		return memstats.NewOff()
	case memory.StatsExact:
		return memstats.NewExact(memstats.Config{})
	case memory.StatsSampled:
		// Safe for the reason the byte store's conversion is: Validate has
		// refused every value outside memory.StatsSampleShifts, and the clamp
		// keeps the line safe for a caller who somehow reaches it unvalidated.
		return memstats.NewSampled(memstats.Config{SampleShift: uint(max(m.StatsSampleShift, 0))})
	default:
		panic("memory/generic: statistics mode " + m.Stats.String() + " reached a constructor without being refused")
	}
}

// roleName names the front end a role default stands for.
func roleName(forEngine memory.EngineKind) string {
	if forEngine == memory.EngineStriped {
		return "balanced"
	}
	return "read-mostly"
}

// --- reads -----------------------------------------------------------------

// Get returns the value stored under key.
//
// The value is the one that was stored, not a copy of it, unless
// [Config.CloneValue] was supplied. For a pointer-free V there is no difference:
// the assignment copied all of it. For any other V the caller and the store now
// share whatever it points at.
//
// A closed store reports every key as absent rather than panicking.
func (s *genericStore[K, V]) Get(key K) (V, bool) {
	var zero V
	if s.closed.Load() {
		return zero, false
	}

	e, ok := s.tbl.get(s.tbl.hash(key), key, s.nowIfNeeded())
	if s.countsReads {
		switch {
		case ok:
			s.counters.Hit()
		default:
			s.counters.Miss()
		}
	}
	if !ok {
		return zero, false
	}
	return s.out(e.val), true
}

// Len returns how many entries are visible.
//
// It is counted from what the table holds rather than read from a counter,
// because a counter holds what is physically there and an entry whose expiry
// has passed is not there as far as any operation is concerned.
// [genericStore.Stats] reports the physical count, and the difference between
// the two is what a sweep has yet to reclaim.
//
// It asks the table to count rather than walking it, because a walk has to hand
// every entry to a callback and one of the structures copies a shard to do that
// safely. Counting wants a number, not the entries, and should not pay for
// them.
func (s *genericStore[K, V]) Len() int64 {
	if s.closed.Load() {
		return 0
	}
	return s.tbl.count(s.nowIfNeeded())
}

// All returns an iterator over every visible entry.
//
// The order is unspecified and varies between walks. Neither structure here is
// ordered, and neither walk is one instant: it proceeds shard by shard, so a
// write to a shard it has already passed is not seen. Stopping early stops the
// walk.
//
// A callback may write to the store. It must not assume the write is or is not
// then visited.
func (s *genericStore[K, V]) All() iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		if s.closed.Load() {
			return
		}
		s.tbl.walk(s.nowIfNeeded(), func(k K, e entry[V]) bool {
			return yield(k, s.out(e.val))
		})
	}
}

// out returns a value to the caller, cloned when the caller asked for cloning.
func (s *genericStore[K, V]) out(v V) V {
	if s.clone == nil {
		return v
	}
	return s.clone(v)
}

// nowIfNeeded returns the current time, or zero when the store has never held
// an expiring entry.
//
// A zero time makes every expiry comparison false, so such a store never reads
// a clock, which is the difference between an expiry feature that is free and
// one that is merely cheap.
//
// Every operation here decides whether an entry is there against this, and
// only the write that measures a deadline reads the clock underneath; see
// [genericStore.expiryFor]. That is the choice the byte store makes for its
// reads and its plain writes, and this store has nothing else: no operation
// here reports how long an entry has left or gives one a new deadline, which
// are the answers the byte store takes a fresh reading for.
func (s *genericStore[K, V]) nowIfNeeded() int64 {
	if !s.usesExpiry.Load() {
		return 0
	}
	return s.clock.NowNanos()
}

// --- writes ----------------------------------------------------------------

// Set stores value under key, with no expiry.
//
// It returns [iqkvs.ErrCapacity] when the store is at
// [memory.Config.MaxEntries] and the key is not already occupying a slot, and
// [iqkvs.ErrClosed] when the store is closed. Both are wrapped in an
// [iqkvs.OpError].
//
// The store keeps the value it was given, not a copy of it, unless
// [Config.CloneValue] was supplied.
func (s *genericStore[K, V]) Set(key K, value V) error {
	return s.set(key, value, 0)
}

// SetTTL stores value under key and makes it disappear after ttl.
//
// A ttl of zero means no expiry, which is [genericStore.Set]. A negative one is
// [iqkvs.ErrInvalidArgument]: a value that has already expired is a mistake at
// the call site rather than an instruction. The expiry is rounded up to the
// clock's resolution, never down, and measured from a fresh reading of the
// clock, which is what keeps an entry from disappearing before it was asked
// to; see [genericStore.expiryFor].
//
// A ttl reaching past the year 2262 is capped there, because a deadline here is
// a signed count of nanoseconds since the epoch and that is as far as one goes.
// Such an entry is one that will not expire in any run of the program, which is
// the nearest thing there is to what was asked for.
//
// The first such write is what starts the coarse clock's ticker, and, under a
// strategy that reclaims of its own accord, the sweeper goroutine. A store that
// never calls this runs nothing in the background, and neither does one whose
// [memory.ExpirationConfig.Sweeper] reclaims nothing: there the ticker starts
// because a read still filters against the clock, and no goroutine does,
// because there would be nothing for it to wake for. [genericStore.Descriptor]
// reports which of the two a store is.
func (s *genericStore[K, V]) SetTTL(key K, value V, ttl time.Duration) error {
	if ttl < 0 {
		return s.err(iqkvs.OpSet, iqkvs.KindInvalid, iqkvs.ErrInvalidArgument)
	}
	return s.set(key, value, ttl)
}

// set is the one write path, so that admission, expiry and accounting happen
// once rather than once per entry point.
func (s *genericStore[K, V]) set(key K, value V, ttl time.Duration) error {
	const op = iqkvs.OpSet
	if s.closed.Load() {
		return s.err(op, iqkvs.KindClosed, iqkvs.ErrClosed)
	}
	if ttl > 0 && s.expiryOff {
		return s.err(op, iqkvs.KindUnsupported, iqkvs.ErrUnsupported)
	}

	var exp int64
	if ttl > 0 {
		// The flag is set before the deadline is computed, so that the deadline
		// and every comparison against it are read from a clock that is
		// running.
		s.markExpiryInUse()
		exp = s.expiryFor(ttl)
	}

	// Cloned before the critical section, because CloneValue is the caller's
	// code and the table's lock is not the place to run it.
	if s.clone != nil {
		value = s.clone(value)
	}

	admit := func(_ entry[V], _, present bool) (entry[V], action, error) {
		// Admission is decided on what is physically there. A slot held by an
		// entry that has expired and not been swept is a slot this write
		// reuses, so refusing it would refuse a write that needs no room, and
		// only the critical section knows which of the two this is.
		//
		// The claim is made here, in the same breath as the decision, and not
		// after this returns. It reads and writes one atomic counter and takes
		// no lock, so it obeys the rule this callback is under: it cannot
		// re-enter the table and it cannot block.
		if !present && !s.claimSlot() {
			return entry[V]{}, actionNone, iqkvs.ErrCapacity
		}
		return entry[V]{val: value, exp: exp}, actionSet, nil
	}

	h := s.tbl.hash(key)
	res, err := s.tbl.update(h, key, s.nowIfNeeded(), admit)
	if err != nil && s.reclaimForBound() {
		// The bound refused a write over entries that have expired and not been
		// reclaimed, and the pass has just given some of them back. The clock
		// is read afresh because the pass took time, and the write is tried
		// once more rather than in a loop: a second refusal is a store that
		// really is full, and a caller who is told so can act on it, where a
		// writer spinning against other writers could not.
		res, err = s.tbl.update(h, key, s.nowIfNeeded(), admit)
	}
	if err != nil {
		s.rejected.Add(1)
		return s.err(op, iqkvs.KindCapacity, err)
	}

	if res.action == actionSet {
		s.sets.Add(1)
	}
	return nil
}

// claimSlot takes the slot a write is about to fill, and reports whether there
// was one to take.
//
// Checking the occupancy and raising it have to be one event. While they were
// two, with the check inside the table's critical section and the rise after
// the lock had been released, every writer that arrived at a store one entry
// short of full saw the same free slot and every one of them took it: a store
// bounded at eight finished holding nine. The compare-and-swap loop means a
// writer can only raise a count it has just read, so the bound holds however
// many writers are at the gate together.
//
// An unbounded store has nothing to check and only counts, which is the single
// atomic addition the old code did after the lock.
func (s *genericStore[K, V]) claimSlot() bool {
	if s.maxEntries <= 0 {
		s.occupied.Add(1)
		return true
	}
	for {
		cur := s.occupied.Load()
		if cur >= s.maxEntries {
			return false
		}
		if s.occupied.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// Delete removes key. Removing a key that is not there is not an error, and on
// a closed store this does nothing.
func (s *genericStore[K, V]) Delete(key K) {
	if s.closed.Load() {
		return
	}
	s.remove(key)
}

// Take removes key and returns the value it held.
//
// It is the one read-modify-write here, and it is atomic against every other
// writer: no other goroutine can observe or change the entry between the read
// and the removal. Whether a key was there is reported from what an operation
// could see, so an entry that had expired reports absent even though a slot was
// physically freed by the same call.
func (s *genericStore[K, V]) Take(key K) (V, bool) {
	var zero V
	if s.closed.Load() {
		return zero, false
	}
	res := s.remove(key)
	if !res.prevFound {
		return zero, false
	}
	return s.out(res.prev.val), true
}

// remove is the one removal path, so that Delete and Take cannot account for
// the same event differently. A second copy of this reasoning is exactly how a
// slot gets returned twice or not at all.
func (s *genericStore[K, V]) remove(key K) result[V] {
	res, err := s.tbl.update(s.tbl.hash(key), key, s.nowIfNeeded(),
		func(_ entry[V], _, _ bool) (entry[V], action, error) {
			return entry[V]{}, actionDelete, nil
		})
	if err != nil {
		// Unreachable: the callback above cannot fail. Handled rather than
		// ignored so that a future callback which can fail is not silently
		// swallowed here.
		return result[V]{}
	}
	if res.prevPresent {
		// The slot is given back from what was physically there. An entry whose
		// deadline has passed and which no sweep has reached is occupying its
		// slot whatever it is invisible to, so this is the count that has to
		// see it.
		s.occupied.Add(-1)
	}
	if res.prevFound {
		// And the operation is counted from what the caller could see, which is
		// a different question with a different answer on exactly that entry:
		// Delete removed nothing anybody could observe and Take said so to the
		// caller's face by returning absent. Counting either as a delete told a
		// caller their key set was turning over when what was really behind was
		// the sweeper. The byte front end has always counted this from what
		// could be seen; see TestARemovalCountsWhatTheCallerCouldSee.
		s.deletes.Add(1)
	}
	return res
}

// Clear removes everything.
//
// It empties one shard at a time and is not atomic against concurrent writers:
// a walk running alongside it may see some shards emptied and others not, and a
// write racing with it may survive or may be counted against a store that no
// longer holds it. Clearing a store other goroutines are writing to is a race
// the caller has to arbitrate, and this says so rather than implying an
// atomicity no structure here offers.
func (s *genericStore[K, V]) Clear() {
	if s.closed.Load() {
		return
	}
	s.tbl.clear()
	s.occupied.Store(0)
}

// maxExpiry is the furthest deadline a nanosecond count reaches, which is in
// the year 2262. A time-to-live that asks for longer gets this.
const maxExpiry = int64(math.MaxInt64)

// expiryFor turns a duration into a deadline, rounded up to the clock's
// resolution and measured from a fresh reading of the clock underneath, so that
// the imprecision can only keep a value alive too long. It is the fresh reading
// that does that, not the rounding: the coarse reading every read compares
// against lags by up to a tick while its refresh keeps time and by however long
// the refresh waits for a processor when it does not, and a deadline measured
// from it was early by the lag; see [clock.Source.Fresh].
//
// It saturates rather than wrapping, in both of the places the arithmetic can
// leave the range: rounding the duration up, and adding it to the current time.
// A wrap here was the worst kind of failure this store can have, because it
// produced a deadline in the past out of a request for one centuries ahead. The
// write then reported success and was counted as a set, and the entry it had
// just made was invisible to every read from that moment on. Saturating keeps
// the one promise a deadline makes, which is that an entry never disappears
// before it was asked to.
func (s *genericStore[K, V]) expiryFor(ttl time.Duration) int64 {
	if res := s.clock.Resolution(); res > 0 {
		if rem := ttl % res; rem != 0 {
			up := res - rem
			if ttl > time.Duration(maxExpiry)-up {
				return maxExpiry
			}
			ttl += up
		}
	}
	now := s.clock.Fresh()
	if now > 0 && int64(ttl) > maxExpiry-now {
		return maxExpiry
	}
	exp := now + int64(ttl)
	if exp == 0 {
		// The one sum that lands on the sentinel, and one line of configuration
		// reaches it: a clock set before the epoch and a time to live that
		// reaches exactly to it. Zero is what an entry with no deadline carries
		// everywhere a deadline is stored here, so an entry that took this sum
		// away would become permanent instead of expiring at the epoch, and a
		// bounded store would then refuse writes it has the room for. A
		// nanosecond later is the nearest instant that is a deadline, and later
		// rather than earlier for the reason the rounding above is upwards. The
		// byte store's [store.expiryFor] does the same thing for the same
		// reason.
		exp = 1
	}
	return exp
}

func (s *genericStore[K, V]) err(op iqkvs.Operation, kind iqkvs.ErrorKind, err error) error {
	retry := iqkvs.RetryNever
	if kind == iqkvs.KindCapacity {
		retry = iqkvs.RetryBackoff
	}
	return &iqkvs.OpError{
		Operation: op, Driver: "memory/generic", Kind: kind, Retry: retry, Err: err,
	}
}

// --- description and counters ----------------------------------------------

// Descriptor describes this store and what its entries cost.
//
// The notes are copied out on the way. Every other field of a descriptor is a
// value, so a caller who takes one takes their own; the notes are a slice, and
// handing back the store's own header meant a caller who wrote to their own
// copy changed what the store told every later caller for the rest of its life.
// A descriptor is a report about a store, and a report its reader can edit is
// not one.
//
// Only a store with something to say pays for the copy. The notes are empty
// otherwise, and copying an empty slice allocates nothing, which is what keeps
// the description free to read; see TestDescriptionCostsNothingToRead and
// TestADescriptorIsAReportItsHolderCannotWriteBackTo.
func (s *genericStore[K, V]) Descriptor() Descriptor {
	d := s.desc
	d.Notes = slices.Clone(d.Notes)
	return d
}

// Stats returns the store's counters.
//
// The write-side figures are this store's own and are counted exactly in every
// mode. The read-side figures are whatever [memory.Config.Stats] selected:
// nothing, and [iqkvs.Stats.ReadAccounting] says so; every read, counted; or
// one read in a power of two, multiplied back, and [iqkvs.Stats.Sampled] says
// so.
//
// Entries is the physical count, expired-but-unreclaimed entries included,
// because that is what is occupying memory and what a capacity bound is kept
// against. [genericStore.Len] is the visible count.
//
// That is true of the byte front end's Entries as well, and it used not to be
// said anywhere but here, which left a caller holding one of the two numbers
// with nothing to tell them which. [iqkvs.Stats.Entries] says it now, at the
// field, where somebody reading a store's counters to explain a capacity
// refusal will actually be looking.
//
// KeyBytes and ValueBytes are left at zero, which for those two fields means
// unknown. A key here is of type K and a value of type V, and neither has a
// size in bytes that this store could count: a caller may store a struct, a
// pointer or an integer. The byte front end knows both numbers because
// everything it holds is bytes, and it reports them apart; this one would have
// to guess, and a guessed size is worse than no size for the one thing either
// number is for, which is sizing memory.
func (s *genericStore[K, V]) Stats() iqkvs.Stats {
	st := iqkvs.Stats{
		Sets:               s.sets.Load(),
		Deletes:            s.deletes.Load(),
		Expired:            s.expired.Load(),
		Rejected:           s.rejected.Load(),
		Entries:            s.tbl.occupied(),
		SweepRuns:          s.sweepRuns.Load(),
		SweepReclaimed:     s.sweepReclaimed.Load(),
		GCPointersPerEntry: s.desc.GCPointersPerEntry,
		PointerFreeValues:  s.desc.Value.PointerFree,
	}
	// After the writes, because the snapshot takes the read-write ratio
	// against the writes it finds; see [memstats.Counters.Snapshot].
	s.counters.Snapshot(&st)
	s.tbl.stats(&st)
	return st
}

// --- lifecycle -------------------------------------------------------------

// Close releases the store and stops whatever it started.
//
// It is idempotent. Afterwards every read reports absence, every write reports
// [iqkvs.ErrClosed], and nothing of this store is left running.
//
// It is the way to release a store and should always be called. A store that
// is never closed is not leaked for ever, because once nothing can reach it the
// collector stops what it started and frees it; but that happens at a moment
// the collector chooses, if the program lives long enough for it at all. It is
// a backstop for a forgotten Close and not a substitute for one. See
// [genericStore.releaseOnCollection].
func (s *genericStore[K, V]) Close() error {
	if s.closed.Swap(true) {
		return nil
	}
	s.stopSweeper()
	if s.coarse != nil {
		s.coarse.Stop()
	}
	return nil
}
