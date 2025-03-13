package memory

import (
	"errors"
	"math"
	"runtime"
	"sync"
	"time"
	"weak"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/expire"
	"github.com/iqhive/iqkvs/memory/internal/testhook"
)

// physicalNow is the instant to hand a table when the answer wanted is what is
// physically in it rather than what an operation can see.
//
// A table is told an instant and filters against it, so an instant that no
// deadline can be at or before is how the front end asks for the physical view
// through an interface that only takes a time. That is what a load asks for
// when it enumerates the entries it is about to remove and when it removes
// them, because an entry whose deadline has passed and which no sweep has
// reached is exactly the space a load exists to reclaim; see
// [store.applyImage].
//
// The zero time was used for it, on the argument that a deadline is never zero
// and every comparison against zero is therefore false. The first half is true
// and the second is not: a deadline is an instant, [Config.Clock] may be set to
// one before the epoch, and a store whose clock reads 1900 writes deadlines
// that are negative integers, which a zero time reports as long past. At the
// zero time such an entry is the visible view under another name.
//
// [math.MinInt64] is the smallest instant there is, so [engine.Record.Expired]
// answers false for every deadline except that one exactly. That one exception
// is why this instant is reserved rather than merely chosen: an entry whose
// deadline is [math.MinInt64] has expired at every instant there is, including
// this one, so the physical view cannot see it, a load cannot enumerate the
// slot it is holding and the count kept against [Config.MaxEntries] never gets
// it back. No entry in a store carries it, and two doors keep it that way. A
// written deadline is a clock reading plus a strictly positive duration and
// [store.expiryFor] saturates rather than wraps, so a write cannot reach the
// bottom of the range at all. An image can name any of the sixty-four bits it
// likes, and [decodeImage] raises that one deadline by a nanosecond on the way
// in, which changes nothing a caller can observe, since an entry that far
// before the epoch is invisible at every clock reading either way, and leaves
// the slot enumerable.
const physicalNow = math.MinInt64

// saturatingAdd returns a plus b, held at the ends of the range rather than
// wrapped through them.
//
// A deadline is a clock reading plus a time to live, and both are int64
// nanoseconds, so their sum can leave the range: [iqkvs.ValidateTTL] accepts
// any strictly positive duration and the largest of those is nearly three
// centuries, which is past the end of the range from any clock reading in this
// one. Wrapping put the deadline before the write that produced it, which is an
// entry that is invisible at every instant there is: the write returned
// success, the entry was counted against [Config.MaxEntries], and no read at
// any clock reading could find it. Holding at the end answers the only thing a
// caller asking for a deadline past the last representable instant can be
// asking for, which is the last representable instant.
//
// Both directions are here although every caller today adds a strictly positive
// duration, because a function named for saturation that saturates one way only
// is wrong for the first caller that subtracts, and the way it would be wrong is
// the way this one was: silently, and towards a deadline the store then treats
// as long past.
func saturatingAdd(a, b int64) int64 {
	sum := a + b
	switch {
	case b > 0 && sum < a:
		return math.MaxInt64
	case b < 0 && sum > a:
		return math.MinInt64
	default:
		return sum
	}
}

// saturatingInterval returns how long there is from one instant to another,
// held at the ends of the range rather than wrapped through them.
//
// The two instants come from opposite ends of the same range for the same
// reason [saturatingAdd] exists: a deadline held at the top of it and a clock
// set before the epoch are further apart than the difference can say, and the
// wrap makes the furthest deadline there is read as one long past. What that
// cost was a schedule that armed its timer for the clock's own resolution
// instead of sleeping, and a caller told that an entry it had just written with
// the longest time to live it could ask for had a negative time remaining.
//
// It answers for an instant in the past as well as one in the future, for the
// reason [saturatingAdd] handles both directions.
func saturatingInterval(from, to int64) time.Duration {
	d := to - from
	switch {
	case to > from && d < 0:
		return math.MaxInt64
	case to < from && d > 0:
		return math.MinInt64
	default:
		return time.Duration(d)
	}
}

// markExpiryInUse records that this store now holds, or has held, an entry with
// an expiry.
//
// Two things follow from it, and both are the reason the flag exists rather
// than the store simply always running a sweeper. The read path starts
// consulting the clock, which it did not need to before. And the sweeper
// goroutine is created, which it was not before: a store that never sets an
// expiry runs nothing in the background, which is what lets the package promise
// that it starts no goroutines unless asked to.
//
// It is one-way. A store that once used expiry keeps its sweeper, because
// deciding it is no longer needed would mean proving no entry anywhere still
// has one.
//
// The strategy is built before the flag is raised, and that order is the whole
// of what this function has to get right. Raising the flag first published
// "expiry is running here" to every other writer, and a writer that read it
// went straight on to the table while the driver was still being built, so
// [store.noteDeadline] found nowhere to file its deadline and dropped it. A
// scheduled pass reclaims the keys its strategy names and no longer walks the
// shard, so a dropped deadline is not a late reclamation any more, it is an
// entry nothing in the background will ever take back. Reproduced at the
// default configuration by releasing a few dozen goroutines together, each
// writing keys with a time to live, as a server's first burst does: under every
// strategy that reclaims, deadlines were filed nowhere and the entries behind
// them outlived every background pass, with only a Sweep by hand recovering
// them. TestAFirstBurstOfExpiringWritesFilesEveryDeadlineItWrote is what holds
// the order now.
//
// A writer that arrives during the construction waits for it on the [sync.Once]
// rather than racing past it. That is a wait of one driver construction, once in
// a store's life, paid by the writers of its first burst, and the alternative is
// the leak above.
func (s *store) markExpiryInUse() {
	if s.usesExpiry.Load() {
		// The flag was raised by a writer that had already finished building
		// the strategy, so there is somewhere to file a deadline.
		return
	}
	s.startSweeper()
	s.usesExpiry.Store(true)
}

// startSweeper builds the reclamation strategy and creates the goroutine that
// drives it, once.
func (s *store) startSweeper() {
	if s.cfg.Expiration.Disabled {
		return
	}
	s.sweeperOnce.Do(func() {
		// Whatever this starts, a store nobody closes has to be able to stop.
		// Deferred so that it covers both ways out of here, and so that it runs
		// once everything it has to stop exists.
		defer s.releaseOnCollection()

		if s.coarse != nil {
			// The coarse clock's ticker is started for the same reason and at
			// the same moment: nothing needs the time until something expires.
			s.coarse.Start()
		}

		// The strategy is built before anything can be filed with it, which is
		// the whole reason this runs before the write that carries the first
		// expiry rather than after it: a deadline written while there was
		// nowhere to file it would be a key nothing in the background ever
		// reclaims. Every caller of [store.markExpiryInUse] calls it before it
		// touches the table, and every writer waits here rather than racing
		// past on a flag somebody else raised; see [store.markExpiryInUse].
		// TestTheStrategyIsToldEveryKeyThatGainsADeadline holds the callers to
		// the first of those and
		// TestAFirstBurstOfExpiringWritesFilesEveryDeadlineItWrote to the
		// second.
		d := newSweepDriver(s.cfg.Expiration.Sweeper, s.table.Shards())
		if d != nil {
			s.sweeping.Store(d)
			if !d.wakes {
				// A strategy that never asks to be woken reclaims nothing in
				// the background, so a goroutine whose only job is to wake it
				// would be a goroutine this package promises not to start. The
				// clock above is started regardless, because a read enforces
				// expiry under every strategy and a clock that never ticks
				// would keep an expired entry visible.
				return
			}
		}

		s.sweeperStop = make(chan struct{})
		s.sweeperDone = make(chan struct{})
		go sweep(weak.Make(s), d, s.cfg.Expiration.SweepInterval, s.sweeperStop, s.sweeperDone)
	})
}

// background is what [store.startSweeper] started, held apart from the store
// so that the cleanup which stops it does not keep the store reachable.
//
// Either field may be nil: an exact clock has no ticker, and a strategy that
// never wakes has no sweeper. The channel is the sweeper's stop channel, the one
// Close closes, and the two never both close it: Close takes the cleanup down
// before it closes anything, while the store is still reachable, which is the
// one moment [runtime.Cleanup.Stop] is guaranteed to work; and the cleanup runs
// only once the store is unreachable, when nothing can call Close any more.
type background struct {
	sweeper chan struct{}
	clock   *clock.Coarse
}

// stop ends what a store nobody closed started. It is the cleanup
// [store.releaseOnCollection] registers, and it runs on the runtime's cleanup
// goroutine once the store has been found unreachable.
//
// It waits for nothing, because a cleanup must not block. It does not wait for
// the sweeper, which has nothing left to finish: a pass holds the store for as
// long as it runs, so a store that has been collected is one no pass was in,
// and the sweeper leaves at its next wake, which closing its stop channel makes
// immediate. Nor does it wait for the clock's goroutine, which is why it halts
// the clock rather than stopping it: that goroutine may be inside
// [Config.Clock], which is the program's code, and a cleanup that waited for it
// would be waiting on whatever that code waits on. The goroutine leaves when it
// comes back.
func (bg background) stop() {
	if bg.sweeper != nil {
		close(bg.sweeper)
	}
	if bg.clock != nil {
		bg.clock.Halt()
	}
}

// releaseOnCollection arranges for what [store.startSweeper] started to be
// stopped if the store becomes unreachable without having been closed.
//
// Close is how a store is released, and it stays the only way that says when:
// it stops everything at the moment it is called and waits for it. This is the
// backstop for a program that never calls it, which a caller holding the store
// through an interface with no Close, as the legacy adapter's callers do, is
// one mistake away from. Before it, a store that had ever set an expiry kept
// two goroutines for the life of the process, its sweeper and a clock ticking
// every millisecond, and because they held the store nothing it held was ever
// freed either; a fuzz worker that opened a store per program and forgot Close
// piled up thousands of them.
//
// Two things make the store collectable and one makes collection stop it. The
// sweeper holds the store weakly and takes it only for the length of a pass
// (see [sweep]), and the clock never held it; so once the caller's last
// reference goes, nothing reaches the store. Collecting it then runs this
// cleanup, which closes the sweeper's stop channel and halts the clock, waiting
// for neither. The cleanup's argument holds the channel and the clock and not
// the store, because an argument that reached the store would keep it
// reachable for ever. The runtime's checker for that, GODEBUG=checkfinalizers=1,
// does not see a store: it misreads objects of a store's size in this Go
// release. TestAStoreNobodyClosesStopsItsGoroutinesWhenCollected is what holds
// the argument off the store, since it fails unless every store it drops is
// collected.
//
// A Watch sequence holds the store too, for as long as the sequence is
// reachable (see [watchHub.watch]), so a store that is still being watched is
// not collected and its subscriber goes on hearing its expiries. That includes
// a sequence nobody ranges over, and a pull iterator abandoned without its stop
// function, which keeps the store for ever.
//
// So does a [Config.Clock] that refers back to the store. The clock's goroutine
// holds the clock, and so does this cleanup's argument, so such a store is
// reachable until Close, and this backstop never runs for it.
//
// None of this touches an operation. The cleanup is registered here, once, when
// the first expiry starts the goroutines, so a store that never sets one
// registers nothing; beyond that the price is a weak handle made once and a
// strong one taken once per sweep pass, and neither is on a read or a write.
// What taking the strong one can cost the pass itself is in [sweep].
//
// A cleanup runs outside any synctest bubble, and a bubble's channels and timers
// cannot be touched from outside it without a fatal error, so a store started
// inside a bubble has to be closed inside it. The bubble demands that anyway: it
// waits for the goroutines the store started, and they end only when the store
// does.
func (s *store) releaseOnCollection() {
	bg := background{sweeper: s.sweeperStop, clock: s.coarse}
	if bg.sweeper == nil && bg.clock == nil {
		// An exact clock and a strategy that never wakes start nothing.
		return
	}
	s.backstop = runtime.AddCleanup(s, background.stop, bg)
}

// sweep reclaims expired entries a shard at a time.
//
// Reclamation affects memory, not correctness: an expired entry is invisible
// from the moment it expires, whatever this has or has not got to. So it is
// deliberately unhurried, taking a bounded number of entries per shard per
// pass, because the alternative, reclaiming a million simultaneous expiries in
// one go, would stall every writer at once for no correctness benefit at all.
//
// A store that named no strategy keeps the fixed ticker it always had, and with
// it the walk of every shard, rather than being routed through the scheduled
// loop with a strategy that happens to behave the same way. The two loops arm
// their timers differently, so sharing one would have moved the pass rate of
// every existing caller by however long a pass takes.
//
// It holds the store weakly, which is what lets a store nobody closed be
// collected at all: a goroutine that held it would keep it reachable for as
// long as the goroutine ran, and the goroutine ran until Close. A pass takes
// the store for as long as the pass lasts and lets go of it again, and a wake
// that finds it gone ends the loop; [store.releaseOnCollection] is what makes
// that wake come at once rather than at the next pass. d is the strategy
// [ExpirationConfig.Sweeper] named, or nil for none, and holds nothing of the
// store's.
//
// Garbage collection and scheduling can delay a reclamation pass. That
// changes retention, while expiry checks determine whether a value is visible.
// Holding the store strongly here would prevent collection of an unclosed store.
func sweep(ref weak.Pointer[store], d *sweepDriver, interval time.Duration, stop <-chan struct{}, done chan<- struct{}) {
	defer close(done)

	if d != nil {
		sweepOnSchedule(ref, d, interval, stop)
		return
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if !sweepIfReachable(ref) {
				return
			}
		case <-stop:
			return
		}
	}
}

// sweepIfReachable takes one pass over every shard of the store ref names, or
// reports that the store has been collected and does nothing.
//
// It is a function of its own so that the store is held for the pass and no
// longer: the strong pointer is in this frame and goes with it.
func sweepIfReachable(ref weak.Pointer[store]) bool {
	s := ref.Value()
	if s == nil {
		return false
	}
	s.sweepOnce()
	return true
}

// sweepOnSchedule drives a chosen strategy, waking when it says to.
//
// This is the reclamation half of [ExpirationConfig.Sweeper]. The strategy is
// asked which keys are due, those are removed, and it is then asked when the
// store should next look; the loop sleeps until then rather than on a fixed
// period. A strategy that knows the exact earliest deadline reclaims close
// behind it and touches only the entries that are due, and one that only knows
// a lower bound wakes early and pays a pass to find out, which is the trade
// criterion 14 exists to measure.
//
// A timer rather than a ticker, because the wait is recomputed after every
// step and a ticker's period is fixed when it is made.
func sweepOnSchedule(ref weak.Pointer[store], d *sweepDriver, interval time.Duration, stop <-chan struct{}) {
	timer := time.NewTimer(interval)
	defer timer.Stop()

	for {
		select {
		case <-timer.C:
			wait, reachable := stepIfReachable(ref, d, interval)
			if !reachable {
				return
			}
			timer.Reset(wait)
		case <-stop:
			return
		}
	}
}

// stepIfReachable takes one scheduled pass over the store ref names and says
// how long to sleep before the next, or reports that the store has been
// collected and does nothing. It holds the store for the pass alone, for the
// reason [sweepIfReachable] does.
func stepIfReachable(ref weak.Pointer[store], d *sweepDriver, interval time.Duration) (time.Duration, bool) {
	s := ref.Value()
	if s == nil {
		return 0, false
	}
	now := s.clock.NowNanos()
	return s.sweepWait(s.sweepStep(d, now), now, interval), true
}

// sweepWait turns the moment a strategy named into how long to sleep for.
//
// It is bounded at both ends, and both bounds are about the store rather than
// about the strategy. It never sleeps longer than the configured interval,
// which is the safety net rather than the schedule: the strategy is told every
// deadline as it is written, so it does know when to wake, and the ceiling is
// there so that a store which somehow acquired an expiring entry the strategy
// was never told about still gives the memory back at the rate a store with no
// strategy would have. Waking to find nothing due costs a step per shard that
// offers no keys. And it never sleeps for less than the clock's own resolution,
// because two steps inside one tick of a coarse clock are taken at the same
// instant and see the same entries, so the second is a pass spent learning
// nothing.
func (s *store) sweepWait(next, now int64, interval time.Duration) time.Duration {
	if next <= now {
		// Either nothing is pending, or something is already due and this pass
		// could not finish it. Both are answered by the ordinary interval: the
		// first has nothing to wake for, and the second has just taken its
		// budget from the shard and should let writers have it back.
		return interval
	}
	wait := saturatingInterval(now, next)
	if res := s.clock.Resolution(); wait < res {
		wait = res
	}
	if wait > interval {
		wait = interval
	}
	return wait
}

// sweepOnce makes one pass over every shard, walking each of them.
//
// It is the reclamation a store with no chosen strategy runs on its ticker, and
// it is what [store.Sweep] and [store.reclaimBeforeBound] run whatever the
// strategy, because both of those are a caller asking for the memory back now
// rather than the schedule deciding when. A refusal is the one reclamation that
// does not come here; see [store.reclaimForWrite] for why a whole pass is the
// wrong size for it.
//
// Whether anybody is listening is asked once per entry reclaimed rather than
// once for the pass, and that is not a detail of style. A pass walks every
// shard and may take its whole budget from each of them, so it is long where a
// write is short, and it used to ask before the first shard: a subscription
// that began while a pass was running was told about none of the entries the
// rest of that pass reclaimed. Those removals happen after the subscription
// began, so they are events the subscriber is owed rather than history from
// before it arrived, which is the only thing a subscription is documented not
// to carry; see [watchHub]. Asking per entry costs a store nobody is watching
// one relaxed load per entry reclaimed, which is nothing beside removing the
// entry, and it leaves no window at all. See [store.publishExpiry].
func (s *store) sweepOnce() {
	now := s.clock.NowNanos()
	budget := s.cfg.Expiration.SweepBudget

	var reclaimed int
	for i := range s.table.Shards() {
		// One shard at a time, and the lock is released before the next one is
		// taken. Holding them all would be a store-wide stop for the length of
		// a pass, and what the engine asks for is one sweeper per shard rather
		// than one per store; see [store.sweepLocks].
		s.sweepLocks[i].Lock()
		n, _ := s.sweepShard(i, now, budget)
		s.sweepLocks[i].Unlock()
		reclaimed += n
	}

	s.finishSweep(reclaimed)
}

// sweepStep takes one scheduled pass, in which the strategy chooses the keys.
//
// The keys are taken out from under the strategy's own lock and that lock is
// released before the table is asked for anything, because a write holds the
// table's lock and then takes the strategy's, and the two orders together are a
// deadlock. What holds still across the two halves is the shard's sweep lock,
// which is also what makes the buffer the keys are carried in safe to reuse.
func (s *store) sweepStep(d *sweepDriver, now int64) int64 {
	budget := s.cfg.Expiration.SweepBudget

	var (
		reclaimed int
		next      int64
	)
	for i := range d.parts {
		s.sweepLocks[i].Lock()
		n, when := s.reclaimNamed(d, i, now, budget)
		s.sweepLocks[i].Unlock()
		reclaimed += n
		next = earlierDeadline(next, when)
	}

	s.finishSweep(reclaimed)
	return next
}

// reclaimNamed removes the keys one shard's strategy says are due, and reports
// how many went and when that shard is next worth looking at.
//
// The caller holds that shard's entry in [store.sweepLocks], which is what
// makes the strategy's reused key buffer one pass at a time.
func (s *store) reclaimNamed(d *sweepDriver, shard int, now int64, budget int) (int, int64) {
	var reclaimed int
	if due := d.takeDue(shard, now, budget); len(due) > 0 {
		reclaimed = s.expireKeys(shard, now, due)
		d.dropDue(shard)
	}
	return reclaimed, d.nextDue(shard, now)
}

// sweepSink is the callback a reclamation hands the table, built once instead
// of written at the call site.
//
// The table is reached through an interface, so a function value written where
// it is passed cannot be proved not to escape and is allocated afresh every
// time that expression is evaluated, which is once per shard on every pass.
// Writing it as a method value rather than as a closure literal does not help:
// a method value is a function value too, and evaluating one allocates the same
// funcval. What removes the allocation is binding it once, which is what
// [newSweepSinks] does, so a pass costs the walk and nothing else.
//
// There is one per shard, and what varies per pass is written into it rather
// than captured. That is safe because every caller that reaches
// [store.sweepShard] or [store.expireKeys] holds that shard's entry in
// [store.sweepLocks], so the pass writing here is the only one that can be
// reading; it is the same lock that makes a strategy's reused key buffer one
// pass at a time. They are not padded, for the reason the locks are not:
// neighbours are written twice per shard per pass, which is nothing beside
// walking the shard.
type sweepSink struct {
	s *store

	// now is what the pass using this sink read from the clock, and it is what
	// an expiry event is stamped with.
	now int64

	// withdrawFrom is the strategy a reclaimed key has to be taken out of, or
	// nil where there is nothing to take it out of; see [store.sweepShard] and
	// [store.expireKeys], which want opposite answers.
	withdrawFrom *sweepDriver

	// expire is this sink's own method, bound at construction so that a pass
	// has a function value to hand over rather than one to make.
	expire func(key string, r engine.Record)
}

// newSweepSinks builds one sink per shard with its callback already bound.
func newSweepSinks(s *store, shards int) []sweepSink {
	sinks := make([]sweepSink, shards)
	for i := range sinks {
		sink := &sinks[i]
		sink.s = s
		sink.expire = sink.reclaimed
	}
	return sinks
}

// reclaimed accounts for one entry a sweep has just removed from the table.
func (k *sweepSink) reclaimed(key string, r engine.Record) {
	s := k.s
	s.entries.freed(1)
	if d := k.withdrawFrom; d != nil {
		d.forget(d.partFor(s.table.Hash(key)), key)
	}
	// A reclaimed entry whose event has not yet been decided on, which is the
	// window a subscription used to be able to open in and hear nothing about
	// the rest of the pass. A test parks the sweeper here and subscribes while
	// it waits. It compiles to nothing without the build tag; see [testhook].
	testhook.At("sweep.reclaimed")
	s.publishExpiry(key, r, k.now)
}

// sweepShard reclaims from one shard by walking it, and announces what it took.
//
// Every key it takes is withdrawn from the strategy as well. The strategy is
// what decides which entries a scheduled pass reclaims, so a key this walk has
// already removed would otherwise be offered again, looked up in a table that
// no longer has it and dropped there; withdrawing it here keeps a strategy that
// a caller sweeps by hand from accumulating records for entries that have gone.
//
// The caller holds this shard's entry in [store.sweepLocks], which is what
// makes arming the shard's sink safe; see [sweepSink].
func (s *store) sweepShard(shard int, now int64, budget int) (int, int64) {
	sink := &s.sweepSinks[shard]
	sink.now = now
	sink.withdrawFrom = s.sweeping.Load()
	return s.table.SweepShard(shard, now, budget, sink.expire)
}

// expireKeys reclaims the entries a strategy named, and announces what it took.
//
// It is [store.sweepShard] for the targeted half of reclamation, and it exists
// so that the scheduled pass and the pass over everything cannot come to differ
// about what reclaiming an entry means. Nothing is withdrawn from the strategy
// here, because the strategy dropped each of these keys at the moment it
// offered them, which is why the sink is armed with no strategy at all.
func (s *store) expireKeys(shard int, now int64, keys []string) int {
	sink := &s.sweepSinks[shard]
	sink.now = now
	sink.withdrawFrom = nil
	return s.table.ExpireKeys(shard, now, keys, sink.expire)
}

// finishSweep records that a pass happened and what it recovered.
//
// A pass is a look at every shard, which is what the background loop takes and
// what [store.Sweep] takes. Neither escape from [Config.MaxEntries] is one: not
// the refusal that reclaims from the shard it was aimed at, and not the batch
// that makes room before it starts. Counting either made [iqkvs.Stats.SweepRuns]
// useless to the caller, because a bounded store under pressure refuses
// continuously, so the counter came to count refused writes and a reader could
// no longer tell how often the store had actually looked. The batch was still
// counting them one round after the single key stopped. What both reclaim is
// still reported, by [store.countReclaimed], because the entries really did
// expire and really were recovered. See TestARefusedWriteIsNotASweepPass and
// TestARefusedBatchIsNotASweepPass.
func (s *store) finishSweep(reclaimed int) {
	s.sweepRuns.Add(1)
	s.countReclaimed(reclaimed)
}

// countReclaimed records entries that expired and were recovered, whoever asked
// for the recovery.
func (s *store) countReclaimed(reclaimed int) {
	if reclaimed > 0 {
		s.sweepReclaimed.Add(uint64(reclaimed))
		s.expired.Add(uint64(reclaimed))
	}
}

// noteDeadline tells the chosen strategy that a key gained, changed or lost a
// deadline.
//
// This is the write-path half of [ExpirationConfig.Sweeper], and it is the half
// criterion 14 is actually about: a strategy that is told a deadline when
// the write happens can name the entries a pass should reclaim, and one that is
// not can only ask for a walk. What that costs the write is what the decision
// weighs against what it buys, so the cost is paid here where a benchmark can
// see it rather than hidden.
//
// It is called from [store.publishChange], which every table calls for every
// change it applies, from inside the section that applied it. That is the one
// place a store hears about every write on every path, single key, batch and
// image alike, so a path added later cannot forget to file its deadlines. The
// order that section gives is not needed here, and the strategy's own lock is
// taken inside the table's, never the other way round: a scheduled pass reads
// the due keys out from under that lock and releases it before it asks the
// table for anything, which is what keeps the two from meeting head on.
//
// A store with no strategy, which is the default, leaves at a field nothing
// writes; see [store.filesDeadlines] for why that is not the nil check it looks
// like it should be. A store with one pays two comparisons on a write that
// touches no deadline, which is what a store whose keys mostly do not expire
// pays, and a hash and an uncontended mutex on one that does.
func (s *store) noteDeadline(key string, res engine.Result) {
	if !s.filesDeadlines {
		return
	}

	// The previous record is the one an operation could see, so it is zero for
	// an entry that had already expired. That is the right question to ask: an
	// entry the strategy still holds a passed deadline for is one it will offer
	// and the table will refuse, which drops it, so nothing has to be withdrawn
	// for it here.
	gained := res.Action == engine.ActionSet && res.Next.Exp != 0
	lost := res.PrevFound && res.Prev.Exp != 0
	if !gained && !lost {
		return
	}

	d := s.sweeping.Load()
	if d == nil {
		// The strategy is built before the write that carries the first expiry
		// touches the table, so this is a store built without validating a
		// configuration that switched expiry off while naming a strategy.
		return
	}

	part := d.partFor(s.table.Hash(key))
	if gained {
		d.record(part, key, res.Next.Exp)
		return
	}
	d.forget(part, key)
}

// reclaimForBound withdraws a refusal that [Config.MaxEntries] made on entries
// that are no longer really there, and reports whether the write should be
// tried again.
//
// The bound counts what the store holds, and an entry whose deadline has passed
// is still held until something reclaims it. So a bounded store that filled up
// with entries which have since expired refuses every new key until a pass has
// been over them, and under a strategy that reclaims nothing of its own accord
// it refuses them for ever. That made [ExpirationConfig.Sweeper], which is
// documented to decide when memory comes back and nothing else, decide what an
// operation is allowed to do. Reclaiming here is what keeps that promise: the
// strategy still chooses when the background gives memory back, and a caller
// who has actually run out of room gets the memory back at the moment they
// would otherwise have been refused.
//
// It starts with the shard the write is aimed at. The write needs one place and
// that is where it will use it, so a pass that began at the far end of the
// store did the work of every other shard first, on a store whose every writer
// is refusing at once. What it used to do, a whole pass under a store-wide
// lock, cost a multiple of the refusal it was escaping, and more again when the
// writers were spread over the shards rather than sharing one, because the lock
// serialised what the shards do in parallel. BenchmarkRefusalAtTheBound is what
// settles the quantity, and its arm with nothing expiring is the same refusal
// with the escape switched off.
//
// A store where nothing has expired therefore pays for one shard's answer. A
// strategy that was told the deadlines answers from what it holds, which is the
// knowledge criterion 14 buys; a store with no strategy asks the table,
// which keeps the earliest deadline in each shard and answers a comparison
// without walking anything.
//
// It costs a store that is not bounded, and a bounded store that is not full,
// exactly nothing: the write path reaches this only on an error it was going to
// return anyway.
//
// The rejection [accountant.account] counted is withdrawn with the refusal. A
// caller that is about to be served was not rejected, and a counter that said
// otherwise would report a bound biting on a store where it never did.
func (s *store) reclaimForBound(h uint64, err error) bool {
	if s.cfg.MaxEntries <= 0 || !s.usesExpiry.Load() {
		return false
	}
	// Only the store's own bound is withdrawn, never a table's. A table that
	// runs out of room has nothing an expiry could give back, and its refusal
	// arrives here unwrapped. An update function can answer with an
	// [iqkvs.OpError] of its own, as Increment's does for a value that is not a
	// counter or a sum that does not fit, but [accountant.account] is the only
	// thing inside an update that answers with one of [iqkvs.KindCapacity], and
	// it is the only thing that counted a rejection for it.
	var oe *iqkvs.OpError
	if !errors.As(err, &oe) || oe.Kind != iqkvs.KindCapacity {
		return false
	}
	if !s.reclaimForWrite(ihash.Shard(h, s.table.Shards())) {
		return false
	}
	s.rejected.Add(^uint64(0))
	return true
}

// reclaimForWrite gives back whatever has expired, starting with the shard the
// write is aimed at, and reports whether it found anything.
//
// The aimed shard first, because that is where the write is going and the
// entry it displaces there is the one it can certainly use. The bound is the
// store's rather than the shard's, though, so a place given back anywhere is a
// place the write can have, and a store whose expired entries all landed
// elsewhere would be refused for ever if this stopped at one shard. So it goes
// on, and it stops at the first shard that gives something back, because the
// write needs one place and not a tidy store.
//
// Each shard it passes over answers a comparison rather than a walk: a table
// keeps the earliest deadline in each of its shards and returns without taking
// the write lock when that deadline has not passed, and a strategy that was
// told the deadlines answers from what it holds. So the store where nothing has
// expired, which is the state a bounded store spends its life in, pays for a
// look and not for a pass.
func (s *store) reclaimForWrite(aimed int) bool {
	now := s.clock.NowNanos()
	if s.gateHolds(now) {
		// A look already established that nothing in the store is due yet, and
		// no entry can have become due since; see [store.reclaimGate].
		return false
	}
	// Claimed before the first shard is read, because what this walk is about
	// to conclude is only true of the entries that were there while it walked;
	// see [store.markLook].
	mark := s.markLook()

	shards := s.table.Shards()
	var earliest int64
	for i := range shards {
		shard := aimed + i
		if shard >= shards {
			shard -= shards
		}
		n, next := s.reclaimShard(shard, now)
		if n > 0 {
			return true
		}
		earliest = earlierDeadline(earliest, next)
	}

	// Every shard, and that is what makes the answer below an answer at all;
	// see [store.reclaimShard] for what a look does when another reclaimer is
	// already inside a shard, and why it no longer walks past it.
	//
	// The walk is over and the answer is not published, which is the other half
	// of the window a stranded write comes out of: a write that lands now is
	// one this walk cannot have seen and is about to be answered for anyway. A
	// test parks the look here and writes.
	testhook.At("expiry.look.walked")
	s.closeReclaimGate(mark, now, earliest)
	return false
}

// closeReclaimGate records that a look over the shards found nothing due, so
// that the refusals behind this one need not repeat it.
//
// mark is what [store.markLook] left on the gate for this look, and earliest is
// the earliest deadline the look saw anywhere, or zero if it saw none. Both
// answers below are about every entry the store holds, which is why a look
// waits for a shard rather than walking past it; see [store.reclaimShard].
//
// On a coarse clock the gate is that moment or one tick from now, whichever
// comes first, because a time to live is rounded up to the resolution by
// [store.expiryFor], so no deadline this store issues from this instant onwards
// is nearer than one tick. That is an argument about deadlines issued from now
// and says nothing whatever about one issued earlier, which is why the look has
// to have seen the entries carrying those: a deadline in a shard the look never
// entered was issued before this instant and may already have passed.
//
// An exact clock has no tick, so that arithmetic leaves the gate at the instant
// the look had just read and the store gets no gate at all: every refusal walks
// every shard, which is what a caller who asked to be able to tell nanoseconds
// apart was being charged for the privilege. What answers there instead is the
// deadline. Nothing the look saw can come due before the earliest deadline
// among the entries it saw, so that is where the gate goes.
//
// Both answers are about the entries that were there to be seen, and neither
// says anything about a deadline written into a shard the look had already
// left. That is why this is a compare and swap against the look's own mark
// rather than a store: a write that made an entry present while this look was
// walking has taken the mark away, this swap fails, and the gate stays where
// that write left it. It used to be a store, and the walk it clobbered had
// already been walked: a store bounded at sixty-four on an exact clock,
// refusing while another goroutine shortened a key's deadline, went on
// refusing writes it had the room for because the look wrote an hour-long
// answer over the twenty milliseconds it had not seen.
// TestALookDoesNotOutliveADeadlineWrittenWhileItWalked is that write.
//
// Two looks at once fail one another's swap in the same way, and all that costs
// is the walk of whichever of them lands second. That is a look repeated, not
// an entry stranded, and it is the direction a hint is allowed to be wrong in.
func (s *store) closeReclaimGate(mark, now, earliest int64) {
	gate := now + int64(s.clock.Resolution())
	if s.exactClock {
		gate = neverDue
	}
	if earliest != 0 && earliest < gate {
		gate = earliest
	}
	if gate < gateOpen {
		// An instant before the epoch cannot be told from a look's mark, and
		// the word has room for only one meaning at a time, so the answer is
		// given up rather than written down where it would be read as a mark;
		// see [store.gateHolds].
		gate = gateOpen
	}
	s.reclaimGate.CompareAndSwap(mark, gate)
}

// markLook claims the gate for a look that is about to walk the shards, and
// returns the mark it left there.
//
// The mark is negative, so every refusal that arrives while the walk is under
// way looks for itself: an unfinished answer is no answer, and the alternative
// is a refusal reading a gate that describes the store as it was before the
// look that is still running started. It is also what a write that lands during
// the walk takes away, which is how the look finds out that its answer is about
// a store that no longer exists; see [store.noteWrittenDeadline].
//
// Each look's mark is its own. A shared one would let a look publish an answer
// a write had already invalidated, as long as a second look happened to leave
// the same mark in between; see [store.reclaimLooks].
//
// It replaces whatever the gate held, which is never an answer worth keeping: a
// look only starts when the gate has already passed or is open.
func (s *store) markLook() int64 {
	// One less than the negated count, so that the first look marks the gate
	// rather than leaving it open, and so that no count can produce a mark that
	// is not negative.
	mark := -int64(s.reclaimLooks.Add(1)&math.MaxInt64) - 1
	s.reclaimGate.Store(mark)
	return mark
}

// neverDue is the gate a look over the whole store closes when it found no
// deadline anywhere on a store whose clock is exact.
//
// Nothing in such a store can ever come due, because there is nothing in it
// with a deadline, and the write that gives one to a key lowers the gate to it;
// see [store.noteWrittenDeadline]. It is the largest instant rather than a long
// interval so that no arithmetic on it can be read as a real moment.
const neverDue = math.MaxInt64

// noteWrittenDeadline moves the gate for a deadline that has just been written
// into the store, and is the write side of [store.reclaimGate].
//
// It runs where a change that really happened is accounted, which is after the
// table has applied it and released the key, and that placement is the whole
// point rather than a convenience. A look concludes what it concludes from the
// entries it walked over. An entry written before the look started is one the
// look saw; an entry written after it published is one this lowers the gate
// for; and an entry that appeared while the look was walking is the case that
// neither covers, so the write that made it appear takes the look's mark away
// and the answer never lands. Announcing the deadline earlier, where it is
// computed, does not close that window: the entry is not in the table yet, so a
// look running at that moment misses it and then writes its own answer over the
// announcement.
//
// Its one caller tests both of the things that make this unnecessary before
// calling it, so a write with no deadline and a store with no bound to escape
// from do not reach it: neither has a gate to move, and a store with no bound
// never reads the word on either escape either. See [store.gated] for why the
// bound is asked of a field beside the write path rather than of the
// configuration, and [store.notify] for where the two tests are.
//
// What is left is one relaxed load per write that carries a deadline into a
// bounded store, and a swap only when there is something to move. A gate that
// is already at or before this deadline is left alone, which is the ordinary
// state of a store whose deadlines are all in the same distant place.
// BenchmarkAWriteThatCarriesADeadline is the three of those.
//
// Both clocks come here. The coarse one used not to, on the argument that its
// gate never reaches past a tick while every deadline is at least a tick away,
// and that argument compares two instants read by two goroutines: a write that
// reads the clock in one tick and lands during a look that read it in the next
// carries a deadline the look's answer is allowed to sit past. The window is a
// tick rather than an hour, which is why it was invisible, and a write refused
// for a tick it had the room for is the same defect.
func (s *store) noteWrittenDeadline(exp int64) {
	if exp < gateOpen {
		// A deadline before the epoch cannot be told from a look's mark, so
		// what is announced for it is the open gate, which is the answer that
		// makes the next refusal look for itself; see [store.gateHolds].
		exp = gateOpen
	}
	gate := s.reclaimGate.Load()
	if gate >= 0 && gate <= exp {
		// Nothing to lower, and no look whose answer this entry could outlive.
		return
	}
	s.moveReclaimGate(gate, exp)
}

// moveReclaimGate is the part of [store.noteWrittenDeadline] that writes, kept
// out of it so that the write path of a store with nothing to do here is a load
// and a comparison rather than a loop.
//
// The loop ends because every round either returns or replaces the word with
// one of two values that end it: this deadline, which the next round returns
// on, or the open gate, which the next round also returns on. Only a fresh look
// can put a mark back, and a look marks the gate once.
func (s *store) moveReclaimGate(gate, exp int64) {
	for {
		switch {
		case gate < 0:
			// A look is walking the shards and cannot have seen this entry, so
			// its answer is about a store that no longer exists. Taking the
			// mark away is what makes its swap fail; see
			// [store.closeReclaimGate]. The gate is left open rather than set
			// to this deadline, because a writer knows its own entry and not
			// what else the store holds, and only a look may raise the gate.
			if s.reclaimGate.CompareAndSwap(gate, gateOpen) {
				return
			}
		case gate <= exp:
			return
		default:
			// Compare and swap rather than a store, because two writers with
			// different deadlines must leave the earlier of the two behind and
			// a plain store would let the later one win.
			if s.reclaimGate.CompareAndSwap(gate, exp) {
				return
			}
		}
		gate = s.reclaimGate.Load()
	}
}

// gateOpen is the gate of a store that knows nothing about what has expired, so
// the next refusal looks. It is where the gate starts, and where anything that
// cannot describe what it has just done puts it back.
const gateOpen = 0

// gateHolds reports whether a look may be skipped at now, and is the one place
// the gate's word is read as an answer about what is due.
//
// The word holds three different things and only one of them is an instant: a
// look's mark, which [store.markLook] makes negative; [gateOpen]; and the
// instant a finished look wrote down. Only the third says anything about what
// is due, so only the third is compared against the clock.
//
// It used to be that comparison alone, which works while every instant is
// positive and stops working the moment one is not. [Config.Clock] set before
// the epoch makes now negative, an open gate is then above it, and every
// refusal read "nothing is due yet" off a word that says the opposite: the
// escape from [Config.MaxEntries] was never taken at all, so a bounded store
// whose entries had all expired went on refusing writes it had the room for,
// for as long as it lived. Measured at the default engine through the balanced
// front end: a store bounded at four on a clock reading 1900, holding four
// entries whose deadlines had passed, refused a fifth key that the same store
// on a clock reading 2000 took.
//
// A store whose clock is before the epoch is a store with no gate, because the
// instants a look would write down cannot be told from a mark and are put back
// as [gateOpen]; see [store.closeReclaimGate]. That costs it a look per
// refusal, which is what every store paid before the gate existed, and it is
// the direction a hint is allowed to be wrong in.
func (s *store) gateHolds(now int64) bool {
	gate := s.reclaimGate.Load()
	return gate > gateOpen && now < gate
}

// openReclaimGate makes the next refusal look again.
//
// It is for the one caller that can put an entry whose deadline has already
// passed into the store without any write path computing a deadline for it,
// which is a load: the deadlines in an image are the ones it was saved with,
// and an image saved an hour ago carries entries that were due before it was
// opened.
//
// A look in flight loses its mark to this, exactly as it does to a write, so an
// answer worked out from the store as it was before the load cannot land after
// it; see [store.closeReclaimGate].
func (s *store) openReclaimGate() { s.reclaimGate.Store(gateOpen) }

// reclaimShard gives back whatever has expired in one shard, and reports how
// much that was.
//
// It waits for a shard another reclaimer is already inside, and the wait is
// what the look is for. Trying the lock and walking on is what this did first,
// and it strands a write: a look that could not get into a shard never saw the
// deadlines in it and then wrote down a conclusion about the whole store
// anyway, so the gate closed past a deadline that had already passed and the
// write behind it was refused a place that was free. Leaving the gate open on a
// skip instead, on the reasoning that a look which saw part of the store may
// conclude nothing about it, is correct and is a feedback loop: every refusing
// writer walks every shard, so they collide, so no gate ever closes, so they
// all keep walking, which is the cost of a look on every refusal rather than on
// the first one of each tick. Waiting breaks the loop by finishing the look,
// and what is waited for is one shard's reclamation and not the store's. See
// [store.closeReclaimGate] for what a completed walk buys, and
// TestALookThatCannotGetIntoAShardStillSeesTheDeadlineInIt for the defect.
//
// The budget is the one a scheduled pass takes from a shard, so a refusal
// costs at most what the background would have spent there anyway, and a store
// that has just expired a great many entries recovers them a shard at a time
// instead of one entry per refusal.
//
// What the budget bounds is how many entries go, and on the walking path it
// does not bound how long this lock is held. Finding the entries there is a
// walk of the whole shard, so the section is as long as the shard is large
// however small the budget is: one shard holding a hundred thousand permanent
// entries and a single expired one holds this lock for the length of that walk
// to reclaim the one, and a budget of one changes nothing about it. A reclaimer
// waiting for this lock is therefore waiting on the size of the shard.
// TestTheSweepBudgetBoundsWhatAReclamationRemovesAndNotWhatItLooksAt holds both
// halves of that, and BenchmarkAReclamationOfOneShard prices the section at two
// shard sizes.
//
// The other path is bounded: a strategy that names its keys hands over at most
// the budget of them and the table acts on those alone, which is the whole
// reason [engine.Engine.ExpireKeys] exists beside
// [engine.Engine.SweepShard]. Which of the two a store takes is the strategy's
// doing and not the budget's.
//
// Nothing here counts a sweep pass; see [store.finishSweep].
func (s *store) reclaimShard(shard int, now int64) (reclaimed int, next int64) {
	if !s.sweepLocks[shard].TryLock() {
		// Another reclaimer is inside, so this look waits for it. The attempt
		// first, rather than a plain lock, is what makes the wait countable:
		// see [store.reclaimWaits] for why a branch a test cannot see is a
		// branch nobody can show was taken.
		s.reclaimWaits[shard].Add(1)
		s.sweepLocks[shard].Lock()
	}
	defer s.sweepLocks[shard].Unlock()

	budget := s.cfg.Expiration.SweepBudget

	switch d := s.sweeping.Load(); {
	case d != nil && d.wakes:
		reclaimed, next = s.reclaimNamed(d, shard, now, budget)
	default:
		// Either no strategy was named, or the one that was reclaims nothing
		// and was therefore told nothing, so it can name nothing. The entries
		// such a store is holding are exactly the ones this exists to give
		// back, so it walks: a bound that could be made permanent by choosing a
		// strategy would be the strategy deciding what an operation may do. See
		// TestABoundedStoreTakesAWriteAfterItsEntriesExpire.
		reclaimed, next = s.sweepShard(shard, now, budget)
	}
	s.countReclaimed(reclaimed)
	return reclaimed, next
}

// reclaimBeforeBound reclaims expired entries when a batch writing these keys
// would not fit under [Config.MaxEntries].
//
// It is [store.reclaimForBound] for a caller that cannot be told no and then
// asked again. A batch decides every one of its keys inside the table, and by
// the time the refusal is known some of the batch may already be written, so
// there is no refusal to withdraw; the room is made first instead.
//
// A store with no bound, and a bounded store with room, leave at a load and a
// comparison. It is once per batch rather than once per key.
//
// What it asks for is the places the batch is short of and not a tidy store.
// The batch needs a known number of them, which is the one thing that separates
// this from the single key's escape: that one stops at the first shard which
// gives anything back, because a single key needs one place, and a batch that
// stopped there would go on to be refused for the rest.
//
// The places it is short of are counted against the keys and not against the
// length of the batch, and that is the difference between what this reclaims
// and what the same writes reclaim one at a time. A position whose key already
// holds a slot needs no place at all: the write reuses the slot, which is what
// [engine.UpdateFunc]'s physical view is for and what [store.set] has done
// since the seam carried it. Counting every position as a place asked for
// rooms that were already the batch's own, and a bounded store rewriting the
// keys it already held then reclaimed and announced expiries that the same
// writes done singly did not. Measured on every engine kind through both front
// ends: a store bounded at four holding four of its own expired entries, given
// those four keys again, moved [iqkvs.Stats.Expired] from zero to four and
// published four [iqkvs.EventExpire] events where four Sets published none.
//
// The count is taken at [physicalNow] because a slot held by an entry whose
// deadline has passed is a slot the write reuses, which is the whole of what
// this is asking. It costs one lookup per key and it is taken last, after the
// arithmetic and after the gate, so it is paid only by a batch that a bounded
// store would otherwise have gone looking for room for; a batch that fits, and
// a store where nothing anywhere is due, never reach it.
//
// A key the batch names twice is counted once for each occurrence when it is
// absent, so such a batch can still ask for one place too many. That is the
// direction that is safe: it reclaims what has expired anyway and the reserve
// inside the batch is what actually holds the bound.
func (s *store) reclaimBeforeBound(keys []string, hashes []uint64) {
	if s.cfg.MaxEntries <= 0 || !s.usesExpiry.Load() {
		return
	}
	short := s.entries.held() + int64(len(keys)) - s.cfg.MaxEntries
	if short <= 0 {
		return
	}
	now := s.clock.NowNanos()
	if s.gateHolds(now) {
		// A look already established that nothing in the store is due yet, and
		// no entry can have become due since, so there is nothing to reclaim
		// and no reason to ask which keys are resident; see
		// [store.reclaimGate].
		return
	}
	for i, key := range keys {
		if _, held := s.table.Get(hashes[i], key, physicalNow); held {
			short--
			if short <= 0 {
				return
			}
		}
	}
	s.reclaimPlaces(now, short)
}

// reclaimPlaces gives back expired entries until want places are free or every
// shard has been looked at, and is the batch's half of the escape from
// [Config.MaxEntries].
//
// It goes through the same gate a refused single key does, and that is the
// whole of what a bounded store under batch pressure is spared. A store that
// has ever written one entry with a deadline used to pay a pass over every
// shard for every batch it was given, whether or not anything had expired, and
// a batch touches many shards rather than the one a single key is aimed at, so
// there was more of it to repeat. The gate is the store's rather than a shard's
// and says that nothing anywhere is due yet, which is exactly the question a
// batch is asking; see [store.reclaimGate].
//
// There is no shard to start at. A single key's escape starts where the write
// is going, because the place it frees there is the one that key can certainly
// use, and a batch's keys are spread over the shards it touches, so any place
// anywhere is one it can have.
//
// Nothing here counts a sweep pass, for the reason [store.finishSweep] gives: a
// bounded store under pressure refuses continuously, and a pass counted per
// refusal turns the count of passes into a count of refusals.
//
// The gate is read by the caller rather than here, because the caller has a
// question of its own to ask between the two and asking it first would put a
// lookup per key in front of the one word that spares a batch everything; see
// [store.reclaimBeforeBound]. now is the instant that reading gave, so that the
// gate and the walk are decided against one clock reading rather than two.
func (s *store) reclaimPlaces(now, want int64) {
	// Claimed before the first shard is read, for the reason
	// [store.reclaimForWrite] gives: this walk's conclusion is only about the
	// entries that were there while it walked.
	mark := s.markLook()

	var (
		earliest int64
		freed    int64
	)
	for shard := range s.table.Shards() {
		n, next := s.reclaimShard(shard, now)
		freed += int64(n)
		if freed >= want {
			return
		}
		earliest = earlierDeadline(earliest, next)
	}

	if freed == 0 {
		// The gate closes only on a look that found nothing at all, because
		// only then did every shard contribute the deadline it is holding. A
		// look that freed something and still came up short has an earliest
		// deadline gathered from the shards that gave nothing, which is not the
		// store's, and the batch behind this one is better off looking.
		s.closeReclaimGate(mark, now, earliest)
	}
}

// sweepDriver runs one of the strategies in memory/internal/expire over this
// store's keys.
//
// What the seam carries. A strategy is told a key and a deadline by
// [store.noteDeadline] at the moment the write happens, and it names the keys a
// pass reclaims; [engine.Engine.ExpireKeys] is what turns those names into
// removals. That is what makes the four strategies four different things at a
// store rather than four names for one walk: the wheel files a key in O(1) and
// cascades it, the heap sifts it, the incremental list appends it and walks to
// find it again, and lazy does none of that and reclaims nothing. Before that
// seam existed the only reclamation an engine offered was a walk of a whole
// shard, so every strategy held one deadline per shard however many keys
// expired, and a benchmark comparing them was comparing the same behaviour four
// times.
//
// What it costs. The knowledge is not free and is not meant to be: a write that
// carries a deadline pays a hash of the key and an uncontended mutex to reach
// its strategy, and then whatever that strategy charges to file a deadline.
// That is the write side of the trade criterion 14 exists to settle, and
// expiry reclamation is the suite that settles it.
//
// One strategy instance per table shard, rather than one for the store. The
// filing happens inside the table's own critical section, so writers to one
// shard are already serialised against each other and a per shard strategy adds
// no contention they did not already have; a single strategy behind a single
// mutex would have put one lock across every shard on the write path, and a
// benchmark run on it would have measured that lock rather than the strategies.
// The cost is a strategy's fixed overhead per shard, which for the wheel is its
// buckets, so a store that chooses the wheel holds one wheel per shard whether
// or not any key expires.
//
// A pass never holds a strategy's lock while it touches the table. It takes the
// due keys out under that lock, releases it, and only then asks the table to
// remove them, because a write holds the table's lock and then takes the
// strategy's, and the two orders together are a deadlock.
type sweepDriver struct {
	// parts holds one strategy per table shard, in shard order. It is nil for a
	// strategy that reclaims nothing, which has nothing to hold.
	parts []sweepPart

	// strategy is the name the store asked for, kept so that a message or a
	// test can say which strategy a store is running without having to reach
	// into a shard that a non-reclaiming strategy does not have.
	strategy string

	// wakes is whether this strategy ever reclaims of its own accord, which is
	// asked of the strategy rather than of its name; see [expire.Reclaims]. It
	// gates both the goroutine and the filing, because a strategy that will
	// never offer a key has no use for one.
	wakes bool
}

// sweepPart is one shard's strategy and the lock that serialises the writers
// filing into it against the pass reading out of it.
type sweepPart struct {
	mu sync.Mutex
	sw expire.Sweeper

	// due is the keys the current pass took out, reused between passes so that
	// a pass which reclaims nothing allocates nothing. It is only ever touched
	// by a pass, and [store.sweepMu] is what makes that one pass at a time.
	due []string

	// Padding to a whole number of cache lines, so that a writer filing into
	// one shard's strategy does not invalidate the line another shard's writer
	// is using. Without it the sharding buys nothing on the write path, which
	// is the path the option is being measured on.
	// TestSweepPartFitsWholeCacheLines keeps the arithmetic honest.
	_ [sweepPartPad]byte
}

// sweepPartCacheLine is the false-sharing unit this pads to. It is 128 rather
// than 64 because the pairs of lines Intel's prefetcher pulls in behave as one
// unit for sharing purposes, which is the same figure the tables here pad to.
const sweepPartCacheLine = 128

// sweepPartPad is what a [sweepPart] needs to reach a whole number of cache
// lines: a mutex, an interface and a slice header.
const sweepPartPad = sweepPartCacheLine - (8+16+24)%sweepPartCacheLine

// newSweepDriver builds the named strategy, one instance per shard, or returns
// nil when the store should run the pass over every shard that every table
// already had.
func newSweepDriver(name string, shards int) *sweepDriver {
	if name == "" {
		return nil
	}
	if !expire.Has(name) {
		// [Config.Validate] refuses a name this package has not got, so getting
		// here means a store was built without validating its configuration.
		// Running the pass over everything reclaims; panicking here would turn
		// a configuration mistake into a crash inside a write.
		return nil
	}

	d := &sweepDriver{
		parts:    make([]sweepPart, shards),
		strategy: name,
		wakes:    expire.Reclaims(name),
	}
	if !d.wakes {
		// Nothing will ever be filed, so nothing needs building. A strategy
		// that reclaims nothing would otherwise cost one instance per shard to
		// hold state it never uses.
		d.parts = nil
		return d
	}
	for i := range d.parts {
		d.parts[i].sw, _ = expire.New(name)
	}
	return d
}

// partFor returns the strategy a key's deadline belongs in.
//
// It is the same partition of the hash space the tables use, so a key's
// deadline is filed under the shard that holds the key and a pass over one
// part asks the table about one shard; see [engine.Engine.ExpireKeys].
func (d *sweepDriver) partFor(h uint64) int { return ihash.Shard(h, len(d.parts)) }

// record files a key's deadline with the strategy for its shard.
func (d *sweepDriver) record(part int, key string, deadline int64) {
	p := &d.parts[part]
	p.mu.Lock()
	p.sw.Record(key, deadline)
	p.mu.Unlock()
}

// forget withdraws a key from the strategy for its shard.
func (d *sweepDriver) forget(part int, key string) {
	if d.parts == nil {
		return
	}
	p := &d.parts[part]
	p.mu.Lock()
	p.sw.Forget(key)
	p.mu.Unlock()
}

// takeDue asks one shard's strategy which keys are due and hands them back.
//
// The strategy's own lock is taken and released here rather than held across
// the removal, because a write holds the table's lock and then takes the
// strategy's, so a caller holding the strategy's lock while it asked the table
// for anything would be the other half of a deadlock.
//
// The keys are in a buffer the part reuses, so they are the caller's only until
// it calls [sweepDriver.dropDue] and only while it holds that shard's entry in
// [store.sweepLocks]. A pass that reclaims nothing therefore allocates nothing,
// which matters on the path whose whole purpose is to give memory back.
//
// The count a strategy computes for itself is not asked for. A strategy counts
// what its expire callback confirmed, and that callback cannot confirm anything
// from in here: it runs under the strategy's own lock and the answer needs the
// table's. The store counts what the table removed instead, which is the same
// number arrived at from the side that knows.
func (d *sweepDriver) takeDue(part int, now int64, budget int) []string {
	p := &d.parts[part]

	p.mu.Lock()
	due := p.due[:0]
	p.sw.Step(now, budget, func(key string) bool {
		due = append(due, key)
		return true
	})
	p.due = due
	p.mu.Unlock()

	return due
}

// dropDue releases the keys [sweepDriver.takeDue] handed out, once the caller
// has finished removing them.
//
// The keys are the strategy's strings. Left in the buffer they would keep a
// reclaimed key's bytes alive until the next pass filled the slot, which on a
// store that expires in bursts is until the next burst.
func (d *sweepDriver) dropDue(part int) { clear(d.parts[part].due) }

// reset empties every shard's strategy, for a table that was cleared.
//
// A strategy holds a record and a key string per expiring entry, so a store
// whose table has been emptied and whose strategy has not is a store holding
// the keys of entries that are gone. It is one lock per shard and it happens
// once per clear, which is a whole-store operation already.
func (d *sweepDriver) reset() {
	for i := range d.parts {
		p := &d.parts[i]
		p.mu.Lock()
		p.sw.Reset()
		p.mu.Unlock()
		// The buffer a pass carries due keys in is the strategy's strings too,
		// and it is cleared rather than freed so that the next pass still
		// allocates nothing. Only a pass touches it, and a pass holds this
		// shard's entry in [store.sweepLocks] while it does; a clear that ran
		// alongside one would be clearing a buffer that pass is reading, so
		// this leaves it to [sweepDriver.dropDue] and takes only the strategy.
	}
}

// nextDue reports the earliest deadline one shard's strategy still holds, or
// zero when it holds none.
func (d *sweepDriver) nextDue(part int, now int64) int64 {
	p := &d.parts[part]
	p.mu.Lock()
	_, next := p.sw.Step(now, 0, nil)
	p.mu.Unlock()
	return next
}

// earlierDeadline returns the earlier of two deadlines, treating zero as "no
// deadline" rather than as the earliest possible one.
func earlierDeadline(a, b int64) int64 {
	switch {
	case a == 0:
		return b
	case b == 0:
		return a
	default:
		return min(a, b)
	}
}

// publishExpiry tells subscribers that an entry has gone because its time was
// up, and what it held.
//
// Expiry is its own event. A subscriber handed a deletion would conclude
// somebody asked for the key to go, and the difference between a key somebody
// removed and a key whose deadline passed is most of the reason to watch a
// store that sets expiries at all.
//
// The subscriber set is read once, into a snapshot, and both what is copied and
// who it is delivered to are decided from that one read. It is the third per
// key publication site and the last to be brought onto that snapshot, so what
// the other two gained it gains here: an expiry is suspended by
// [watchHub.silenceChanges] like every other per key event, where before a
// wholesale replacement announced the expiries reclaimed inside its own silence
// and then told the subscriber to forget the store they described; and a
// subscriber that joins between two questions can no longer be handed a removal
// stripped of the previous value it asked for. See
// [watchHub.changeSnapshot] for why one read rather than two.
//
// The previous value is copied only for a set that asked for it, as it is at
// the other two sites. It was copied for every entry reclaimed and nilled out
// again in [subscriber.offer] for a subscription that had not asked, which is a
// copy of a value per entry on a pass whose whole purpose is to give memory
// back.
//
// The instant is the pass's own rather than a fresh reading of the clock. It is
// the instant the entries were judged expired against, so it is the one a
// subscriber should be told, and the pass reads no clock per entry to say it.
func (s *store) publishExpiry(key string, r engine.Record, now int64) {
	snap := s.hub.changeSnapshot()
	if snap == nil {
		return
	}
	e := iqkvs.Event{
		Type: iqkvs.EventExpire,
		Key:  key,
		Time: time.Unix(0, now),
	}
	if snap.prev {
		e.Prev = []byte(r.Val)
	}
	s.hub.publishTo(snap, e)
}

// stopSweeper ends the reclamation goroutine and waits for it to finish, so
// that a closed store leaves nothing running.
//
// It takes the backstop down first. The store is reachable here, since this is
// running on it, so [runtime.Cleanup.Stop] is certain to cancel the cleanup
// rather than race it, and a cleanup cancelled before anything is closed can
// never close the same channel a second time. The clock the backstop would also
// have stopped is stopped by the caller, which is Close.
func (s *store) stopSweeper() {
	s.sweeperOnce.Do(func() {
		// Nothing was ever started. Consuming the Once here means a write that
		// races with Close cannot start a sweeper after it.
	})
	s.backstop.Stop()
	if s.sweeperStop == nil {
		return
	}
	select {
	case <-s.sweeperStop:
		// Already stopped.
	default:
		close(s.sweeperStop)
	}
	<-s.sweeperDone
}

// Sweep reclaims expired entries now, rather than waiting for the next pass.
//
// It exists so that a test can observe reclamation at a known moment, and so
// that a program which has just expired a great many entries can return the
// memory without waiting.
//
// It walks every shard under every strategy, including one that reclaims
// nothing of its own accord and one that would have named a smaller set of
// keys. A strategy chooses when the store looks by itself and what it looks at
// then; it is not a veto over a caller asking for the memory back, and a Sweep
// that returned without sweeping because the schedule said nothing was due yet
// would be a call that did nothing on the second of two consecutive uses.
func (s *store) Sweep() { s.sweepOnce() }
