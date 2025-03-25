package generic

import (
	"runtime"
	"time"
	"weak"

	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/memory/internal/expire"
)

// markExpiryInUse records that this store now holds, or has held, an entry with
// an expiry.
//
// Two things follow from it, and both are why the flag exists rather than the
// store simply always sweeping. The read path starts consulting the clock,
// which it did not need to before, and the sweeper goroutine is created, which
// it was not before. A store that never sets an expiry therefore runs nothing
// in the background.
//
// It is one-way. A store that once used expiry keeps its sweeper, because
// deciding it is no longer needed would mean proving that no entry anywhere
// still has one.
func (s *genericStore[K, V]) markExpiryInUse() {
	if s.usesExpiry.Load() {
		return
	}
	s.usesExpiry.Store(true)
	s.startSweeper()
}

// reclaimsInBackground reports whether a store running the named strategy frees
// an expired entry of its own accord.
//
// The empty name is this store's own reclamation, a pass over every shard on a
// fixed interval, which does. Every other name is asked of the strategy itself
// rather than tested against a list, so a strategy added to
// memory/internal/expire and forgotten here cannot come to be described
// wrongly; see [expire.Reclaims].
//
// It is the one question this store asks about a strategy, and it is the only
// one it can answer honestly. [Config.Validate] refuses a strategy that
// reclaims of its own accord, because honouring one means naming the keys a
// pass takes and this store cannot name them; see the refusal there. What is
// left is the strategies that reclaim nothing, and reclaiming nothing is
// something a store can do exactly.
func reclaimsInBackground(sweeper string) bool {
	return sweeper == "" || expire.Reclaims(sweeper)
}

// startSweeper starts the clock, and the goroutine that reclaims, once.
func (s *genericStore[K, V]) startSweeper() {
	if s.expiryOff {
		return
	}
	s.sweeperOnce.Do(func() {
		// Whatever this starts, a store nobody closes has to be able to stop.
		// Deferred so that it covers both ways out of here, and so that it runs
		// once everything it has to stop exists.
		defer s.releaseOnCollection()

		if s.coarse != nil {
			// The coarse clock's ticker starts for the same reason and at the
			// same moment: nothing needs the time until something expires. It
			// starts under every strategy, including the one that reclaims
			// nothing, because a read filters against it either way and a clock
			// that never ticked would keep an expired entry visible.
			s.coarse.Start()
		}

		if !s.reclaimsInBackground {
			// The chosen strategy frees nothing of its own accord, so a
			// goroutine whose only job is to wake it would be a goroutine
			// nobody asked for. Memory comes back when the key is overwritten,
			// when [genericStore.Sweep] is called, or when a bound would
			// otherwise have refused a write; the descriptor says so.
			return
		}

		s.sweeperStop = make(chan struct{})
		s.sweeperDone = make(chan struct{})
		go sweepLoop(weak.Make(s), s.sweepInterval, s.sweeperStop, s.sweeperDone)
	})
}

// background is what [genericStore.startSweeper] started, held apart from the
// store so that the cleanup which stops it does not keep the store reachable.
//
// Either field may be nil: an exact clock has no ticker, and a strategy that
// reclaims nothing has no sweeper. The channel is the sweeper's stop channel,
// the one Close closes, and the two never both close it: Close takes the
// cleanup down before it closes anything, while the store is still reachable,
// which is the one moment [runtime.Cleanup.Stop] is guaranteed to work; and the
// cleanup runs only once the store is unreachable, when nothing can call Close
// any more.
type background struct {
	sweeper chan struct{}
	clock   *clock.Coarse
}

// stop ends what a store nobody closed started. It is the cleanup
// [genericStore.releaseOnCollection] registers, and it waits for nothing,
// because a cleanup must not block: not for the sweeper, which holds the store
// only for the length of a pass and so has nothing left to finish once the
// store has been collected, and not for the clock's goroutine, which may be
// inside the program's own [memory.Config.Clock]. It halts the clock rather
// than stopping it for that reason.
func (bg background) stop() {
	if bg.sweeper != nil {
		close(bg.sweeper)
	}
	if bg.clock != nil {
		bg.clock.Halt()
	}
}

// releaseOnCollection arranges for what [genericStore.startSweeper] started to
// be stopped if the store becomes unreachable without having been closed.
//
// It is the parent package's backstop, for the same reason and on the same
// terms; its store.releaseOnCollection says both at length. Close is how a
// store is released. A store nobody closes used to keep its sweeper and its
// clock for the life of the process, and because the sweeper held the store,
// nothing the store held was ever freed. Now the sweeper holds it weakly and
// takes it only for a pass, and the clock never held it, so once the caller's
// last reference goes the store is collected, and collecting it runs this
// cleanup, which closes the sweeper's stop channel and stops the clock. The
// cleanup's argument holds those two and not the store, because an argument
// that reached the store would keep it reachable for ever.
//
// It is registered once, when the first expiry starts the goroutines, and costs
// no operation anything. A cleanup runs outside any synctest bubble, so a store
// started inside a bubble has to be closed inside it, which the bubble demands
// anyway.
func (s *genericStore[K, V]) releaseOnCollection() {
	bg := background{sweeper: s.sweeperStop, clock: s.coarse}
	if bg.sweeper == nil && bg.clock == nil {
		// An exact clock and a strategy that reclaims nothing start nothing.
		return
	}
	s.backstop = runtime.AddCleanup(s, background.stop, bg)
}

// sweepLoop reclaims expired entries a shard at a time.
//
// Reclamation affects memory, not correctness: an expired entry is invisible
// from the moment it expires, whatever this has or has not got to. So it is
// deliberately unhurried, taking a bounded number of entries per shard per
// pass, because reclaiming a million simultaneous expiries in one go would
// stall every writer at once for no correctness benefit at all.
//
// It holds the store weakly, so that a store nobody closed can be collected: a
// goroutine that held it would keep it reachable for as long as it ran, and it
// ran until Close. A pass takes the store for as long as the pass lasts, and a
// wake that finds it gone ends the loop; [genericStore.releaseOnCollection] is
// what makes that wake come at once rather than at the next tick.
//
// Taking the store costs a pass what it costs the parent package's sweeper,
// whose comment says what the runtime does: it parks a weak pointer's upgrade
// from a collection's first attempt to end its marking until that collection's
// mark termination is over, through any concurrent marking the collector goes
// back to in between, so a pass that wakes in that stretch starts late by as
// long as the rest of the collection's marking takes. It delays reclamation
// and not correctness, and it is the price of a store nobody closed being
// collectable.
func sweepLoop[K comparable, V any](ref weak.Pointer[genericStore[K, V]], interval time.Duration, stop <-chan struct{}, done chan<- struct{}) {
	defer close(done)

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

// sweepIfReachable takes one pass over the store ref names, or reports that the
// store has been collected and does nothing. It is a function of its own so
// that the store is held for the pass and no longer.
func sweepIfReachable[K comparable, V any](ref weak.Pointer[genericStore[K, V]]) bool {
	s := ref.Value()
	if s == nil {
		return false
	}
	s.sweepOnce()
	return true
}

// Sweep reclaims expired entries now, rather than waiting for the next pass.
//
// It exists so that a test can observe reclamation at a known moment, and so
// that a program which has just expired a great many entries can return the
// memory, and the room under a capacity bound, without waiting.
//
// It sweeps under every strategy, including one that reclaims nothing of its
// own accord. A strategy decides when the store gives memory back by itself; it
// is not a veto over a caller asking for it.
func (s *genericStore[K, V]) Sweep() {
	if s.closed.Load() {
		return
	}
	s.sweepOnce()
}

// sweepOnce makes one pass over the shards and reports what it reclaimed.
//
// Several goroutines may be in here at once: the background loop on its ticker,
// [genericStore.Sweep] from wherever the program calls it, and a write that a
// bound is about to refuse. Nothing serialises them, deliberately. Both
// structures reclaim under the shard's own lock, so a shard is swept by one
// goroutine at a time whatever arrives; a store-wide lock over the whole pass
// would add nothing to that but a place for a refusal to queue behind a
// ticker's pass, and the refusal is the path a store under pressure takes.
// Two passes that overlap take at most the budget each from a shard and
// otherwise duplicate work that finds nothing.
func (s *genericStore[K, V]) sweepOnce() int {
	reclaimed := s.sweepShards()
	s.finishSweep(reclaimed)
	return reclaimed
}

// sweepShards walks every shard, reclaims what has expired in each of them and
// reports how much that was.
//
// It is the walk alone, with no opinion about what the walk counts as. Two
// callers make it and only one of them has taken a pass, which is the whole
// reason it is separate from [genericStore.sweepOnce]; see
// [genericStore.finishSweep].
func (s *genericStore[K, V]) sweepShards() int {
	now := s.clock.NowNanos()

	var reclaimed int
	for i := range s.tbl.shards() {
		n, _ := s.sweepShard(i, now)
		reclaimed += n
	}
	return reclaimed
}

// sweepShard reclaims from one shard and accounts for what it took.
//
// It is the one place a reclamation becomes an accounting change, so that the
// scheduled pass, the pass a caller asks for and the pass a bound forces cannot
// come to differ about what reclaiming an entry means.
//
// The callback is read out of the store rather than written here. The table is
// reached through an interface, so a function value written at this call site
// cannot be proved not to escape and is allocated every time this runs, which
// is once per shard on every pass; writing it as a method value instead of a
// closure literal changes nothing, because a method value is a function value
// too. [genericStore.release] is bound once and costs the walk nothing.
func (s *genericStore[K, V]) sweepShard(shard int, now int64) (int, int64) {
	return s.tbl.sweepShard(shard, now, s.sweepBudget, s.release)
}

// finishSweep records that a pass happened and what it recovered.
//
// A pass is the store looking because its schedule said so or because a caller
// asked it to, which is the background loop's tick and [genericStore.Sweep].
// The walk a refused write makes to withdraw its own refusal is not one, and
// counting it as one made the SweepRuns [genericStore.Stats] reports useless to
// the caller: a bounded store under pressure refuses continuously, so the
// counter came to count refused writes and a reader could no longer tell how
// often the store had actually looked. It said so most loudly on a store whose strategy
// reclaims nothing in the background, whose descriptor note promises no pass at
// all and whose counter climbed anyway. What such a walk recovers is still
// reported, by [genericStore.countReclaimed], because those entries really did
// expire and really were given back. See TestARefusedWriteIsNotASweepPass.
func (s *genericStore[K, V]) finishSweep(reclaimed int) {
	s.sweepRuns.Add(1)
	s.countReclaimed(reclaimed)
}

// countReclaimed records entries that expired and were recovered, whoever asked
// for the recovery.
func (s *genericStore[K, V]) countReclaimed(reclaimed int) {
	if reclaimed > 0 {
		s.sweepReclaimed.Add(uint64(reclaimed))
		s.expired.Add(uint64(reclaimed))
	}
}

// reclaimForBound withdraws a refusal that [memory.Config.MaxEntries] made on
// entries that are no longer really there, and reports whether the write should
// be tried again.
//
// The bound counts what the store holds, and an entry whose deadline has passed
// is still held until something reclaims it. So a bounded store that filled up
// with entries which have since expired refuses every new key until a pass has
// been over them, and under a strategy that reclaims nothing of its own accord
// it refuses them for ever: sixty-four keys at a short time-to-live in a store
// bounded at sixty-four left it visibly empty, physically full and permanently
// closed to writes. That made [memory.ExpirationConfig.Sweeper], which is
// documented to decide when memory comes back and nothing else, decide what an
// operation is allowed to do. Reclaiming here is what keeps that promise: the
// strategy still chooses when the background gives memory back, and a caller
// who has actually run out of room gets it back at the moment they would
// otherwise have been refused.
//
// What it costs a refusal that has nothing to reclaim is two loads and a walk of
// the shards' own deadline hints, which touches no entry and takes no lock; see
// [table.earliestExpiry]. Without that guard a refusal paid for a whole pass,
// which on a store whose entries all expire far in the future is a walk of every
// shard to reclaim nothing, and it is a store under pressure that takes this
// path over and over. BenchmarkSetRefusedAtBound times both cases and is what
// holds the cost down.
//
// The hints are the shards' rather than one for the store, and that is not an
// accident of where they already were. A store-wide hint has to be raised again
// after a pass, and a raise that races with a write into a shard the pass has
// already left puts the hint later than a deadline the store really holds,
// which is this same defect with a smaller window. A shard's hint is maintained
// under the same lock as the writes it describes, so it cannot drift that way.
//
// What it recovers is counted as expired and as reclaimed, because those
// entries really did expire and really were given back. What it does not do is
// count a pass: a refusal is a writer taking the memory back for itself, not
// the store looking, and a bounded store under pressure refuses over and over.
// See [genericStore.finishSweep].
//
// A store with no bound, and a store that has never held an expiring entry,
// leave at two loads.
func (s *genericStore[K, V]) reclaimForBound() bool {
	if s.maxEntries <= 0 || !s.usesExpiry.Load() {
		return false
	}
	if next := s.tbl.earliestExpiry(); next == 0 || s.clock.NowNanos() < next {
		// Nothing in the store has passed its deadline, so a walk would visit
		// every shard to reclaim nothing and the refusal is a real one.
		return false
	}
	reclaimed := s.sweepShards()
	s.countReclaimed(reclaimed)
	return reclaimed > 0
}

// releaseSlot gives back the slot an entry occupied, and is the store's half of
// a reclamation.
//
// A sweep does not call it through this name. It is bound once, into
// [genericStore.release], because the function value a sweep hands the table
// has to already exist for the walk to be free; see [genericStore.sweepShard].
// The slot is physically gone, so the physical count gives it back here and
// nowhere else. The entry stopped being visible when it expired, which is a
// different moment and is not accounted here.
func (s *genericStore[K, V]) releaseSlot(K, entry[V]) { s.occupied.Add(-1) }

// stopSweeper ends the reclamation goroutine and waits for it, so that a closed
// store leaves nothing running.
//
// It takes the backstop down first, while the store is certainly reachable,
// which is when [runtime.Cleanup.Stop] is certain to cancel the cleanup rather
// than race it; a cleanup cancelled before anything is closed can never close
// the same channel a second time. The clock the backstop would also have
// stopped is stopped by the caller, which is Close.
func (s *genericStore[K, V]) stopSweeper() {
	s.sweeperOnce.Do(func() {
		// Nothing was ever started. Consuming the Once here means a write that
		// races with Close cannot start a sweeper after it.
	})
	s.backstop.Stop()
	if s.sweeperStop == nil {
		// Either no entry ever expired, or the chosen strategy reclaims nothing
		// in the background, so there is no goroutine to end.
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
