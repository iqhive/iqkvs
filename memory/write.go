package memory

import (
	"context"
	"errors"
	"runtime"
	"strconv"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/testhook"
)

// Set stores value under key, without an expiry.
//
// The value is copied before this returns, so the caller may reuse their
// buffer. It is copied into a string, which is what makes it safe to hand back
// later without copying again.
func (s *store) Set(ctx context.Context, key string, value []byte) error {
	return s.set(ctx, key, string(value), iqkvs.WriteOptions{})
}

// SetString stores value under key, without an expiry.
func (s *store) SetString(ctx context.Context, key, value string) error {
	return s.set(ctx, key, value, iqkvs.WriteOptions{})
}

// StoreString is the context-free form of [store.SetString].
func (s *store) StoreString(key, value string) error {
	return s.set(context.Background(), key, value, iqkvs.WriteOptions{})
}

// SetTTL stores value under key with an expiry.
func (s *store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := iqkvs.ValidateTTL(ttl); err != nil {
		return err
	}
	return s.set(ctx, key, string(value), iqkvs.WriteOptions{TTL: ttl})
}

// set is the one write path. Every unconditional write funnels through it, so
// validation, capacity admission, expiry handling and notification happen once.
func (s *store) set(ctx context.Context, key, value string, o iqkvs.WriteOptions) error {
	const op = iqkvs.OpSet
	if err := s.check(ctx, op); err != nil {
		return err
	}
	if err := s.validateString(op, key, value); err != nil {
		return err
	}
	if o.TTL < 0 {
		return iqkvs.ValidateTTL(o.TTL)
	}
	if err := s.refuseExpiry(op, o.TTL); err != nil {
		return err
	}

	exp, now := s.expiryAndReading(o.TTL)
	if exp != 0 {
		s.markExpiryInUse()
	}

	w := s.takeSetter(value, exp, o.TTL == 0 && o.PreserveTTL)
	res, err := s.updateMeasured(op, key, exp, now, w.apply)
	s.putSetter(w)
	if err != nil {
		return s.tableErr(op, err)
	}
	s.recordSet(res)
	return nil
}

// setter is the update an unconditional write hands the table.
//
// It is pooled rather than written as a closure over the value because the
// table is an interface, so the compiler cannot see that the table does not
// keep the function, and a closure would be a second allocation on every write
// beside the copy of the value. the acceptance requirements asks for at most one, and
// TestAllocationsPerBalancedWrite holds it there. Every table calls the
// function inside Update and keeps nothing of it, which is what makes handing
// the setter back afterwards safe.
type setter struct {
	val      string
	exp      int64
	preserve bool

	// apply is [setter.set] bound to this setter, made once when the setter
	// is and handed to the table on every write that uses it.
	apply engine.UpdateFunc
}

// set is the write itself: the value, with the expiry the write asked for or,
// when it asked to keep the key's own, the one the key already has.
func (w *setter) set(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
	next := engine.Record{Val: w.val, Exp: w.exp}
	if w.preserve && found {
		next.Exp = cur.Exp
	}
	return next, engine.ActionSet, nil
}

// takeSetter fetches a setter for one write.
func (s *store) takeSetter(val string, exp int64, preserve bool) *setter {
	w, _ := s.setters.Get().(*setter)
	if w == nil {
		w = &setter{}
		w.apply = w.set
	}
	w.val, w.exp, w.preserve = val, exp, preserve
	return w
}

// putSetter returns a setter once its write has finished. The value is dropped
// first, so that a pooled setter does not keep the last value it wrote alive.
func (s *store) putSetter(w *setter) {
	w.val = ""
	s.setters.Put(w)
}

// validateString refuses a key or a value this store cannot keep. It is the
// string-shaped door onto [store.validateSizes].
func (s *store) validateString(op iqkvs.Operation, key, value string) error {
	return s.validateSizes(op, len(key), len(value))
}

// validateSizes is the one size refusal in this package.
//
// It takes two lengths rather than the key and the value, because the entry
// points arrive holding a string on one path and a byte slice on the other, and
// a shared refusal that took either would make one of them copy. Only the
// lengths decide anything.
//
// The bound is [store.maxItemBytes] rather than the configured limit alone, so
// what is refused here is exactly what the descriptor publishes. A default
// store used to publish no value limit at all and then accept sixteen megabytes
// that SaveImage afterwards refused: the store took what it could not save, and
// the caller found out at the save rather than at the write, with the whole
// store already holding it.
func (s *store) validateSizes(op iqkvs.Operation, keyLen, valueLen int) error {
	if limit := s.maxItemBytes(s.cfg.MaxKeyBytes); limit > 0 && keyLen > limit {
		return s.err(op, iqkvs.KindInvalid, iqkvs.ErrKeyTooLarge)
	}
	if limit := s.maxItemBytes(s.cfg.MaxValueBytes); limit > 0 && valueLen > limit {
		return s.err(op, iqkvs.KindInvalid, iqkvs.ErrValueTooLarge)
	}
	return nil
}

// maxItemBytes is the limit this store enforces for one key or one value,
// which is the limit its descriptor publishes for it.
//
// The capabilities are the ones every store here has, taken from the same
// function [store.descriptor] starts from, so the two cannot disagree about
// whether the image format's bound applies. It costs the write path nothing
// worth measuring: [storeCapabilities] is a constant expression and the whole
// of this is two comparisons on values already in registers, with no lock, no
// allocation and no call into the table.
func (s *store) maxItemBytes(configured int) int {
	return maxItemBytes(configured, storeCapabilities())
}

// update applies one change to one key and moves the store's occupancy count by
// what it did.
//
// It is the single door every single-key write goes through, creating or not,
// and that is deliberate. [Config.MaxEntries] is kept here, on the writes that
// can create an entry, and the slots that deletes free are given back here too,
// so there is one place that knows what a write did to the number the bound is
// kept against; see [accountant.account] for why both directions are decided
// inside the table's own critical section rather than after it.
//
// # What the claim being in the section buys
//
// The admission this replaces read the settled entry count from inside the
// table's critical section while the entry it admitted was credited after that
// section had been left, so two writers in different shards read the same
// number and each of them added an entry to it. The bound therefore held only
// when the writers took turns: with writers creating keys of their own at once,
// nothing expiring and no eviction anywhere, a store settled permanently above
// the bound it was given, on every registered engine that does not evict and in
// both roles. TestTheEntryBoundHoldsWhenWritersRace is that race.
//
// Claiming just before the section rather than inside it closed that and left a
// second window, which is why the claim moved the rest of the way in. A place
// claimed outside leaves a gap between the promise and the entry, and a
// whole-store replacement can land in the gap: a clear empties the table,
// states that the store holds nothing, and the write then puts its entry in
// with nobody counting it. The damage is one place per write in flight, it
// never comes back, and it is not the clear's to repair, because from out there
// a clear cannot tell a write that landed before it from one that landed after.
// In the section there is no gap: a writer holding a shard either claimed
// before that shard was emptied, in which case its entry went with the rest, or
// it is claiming after and the bar refuses it. The same argument is what lets a
// delete give its slot back in there.
// TestABoundedStoreKeepsItsBoundAcrossEveryWholeStoreOperation is that
// arrangement.
//
// # What it costs
//
// Measured rather than argued, because the write path is what this library
// exists for. On a bounded store a write that creates pays one compare-and-swap
// on a word every shard's writers share, made with the shard held, and a write
// that creates nothing pays nothing at all where it used to pay a claim and a
// withdrawal. The word is contended by at most one writer per shard rather than
// by every writer in the store, which is where the change pays for itself: the
// more writers a bounded store has, the further ahead it is. Against that, a
// creating write pays for the compare-and-swap being inside the section rather
// than before it. The wrapper the accounting needs allocates nothing, because
// it is lent from a pool and its function value is bound once; see
// [accountant]. A store with no bound builds none of it, claims nothing, and
// reaches the table through the same two lines it always did.
// BenchmarkBoundedWrite prices all of that, arm by arm, and the figures belong
// in a report rather than here.
//
// # The escape and the deferral
//
// [store.reclaimForBound] is still the escape and is still needed. A write to a
// key the store has never held needs a place of its own, and every place may be
// held by an entry whose deadline has passed; the retry claims afresh, because
// the pass has just given places back.
//
// A write that arrives while the store is being replaced is not refused. It
// waits and asks again, because a store being cleared is not a store that is
// full, and answering with capacity would be a lie about the bound.
//
// A store with no bound takes the short path: no wrapper, no claim, and the
// count moved afterwards by [store.entriesDelta] as it always was.
//
// # The instant
//
// Whether the key is there is decided against the store's clock, as a read
// decides it, and each attempt reads that clock as it starts. A write that
// measures a deadline decides it at the fresh reading it measured the deadline
// from instead, through [store.updateMeasured], and an operation whose answer
// is about the key's deadline at one of its own, through [store.updateFresh].
func (s *store) update(op iqkvs.Operation, key string, fn engine.UpdateFunc) (engine.Result, error) {
	return s.updateAt(op, key, false, 0, fn)
}

// updateFresh is [store.update] decided at now, a reading of the clock
// underneath, rather than at the store's clock, which on a coarse clock lags
// it; see [clock.Source.Fresh]. It is decided at the store's clock instead if
// that has passed the reading by the time the table is asked; see
// [store.updateAt].
//
// It is for Touch, GetAndTouch and Persist, whose answer is whether the key is
// there to be given a new deadline or none, and which would otherwise give one
// to a key whose own the clock underneath had already passed and the store's
// clock had not. None of them creates an entry, so none of them is refused for
// room or deferred by a replacement, and the attempts after the first are not
// reached.
func (s *store) updateFresh(op iqkvs.Operation, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	return s.updateAt(op, key, true, now, fn)
}

// updateMeasured is the update of a write that carries exp, a deadline
// [store.expiryAndReading] measured from now: it is decided at now when exp is
// a deadline, and at the store's clock, as [store.update] is, when the write
// carries none and so took no reading.
//
// Decided at the store's clock, which lags now, a write found a key whose
// deadline now had passed for as long as the clock lagged, and what it found
// is what a caller of Create, Replace, the compare-and-swaps, Swap and
// Increment is answered: a lease its holder had let lapse was refused to the
// next holder, renewed by its old one for a whole new time to live, and a
// counting window that had closed counted on. Deciding at now costs nothing,
// since the write took the reading for its deadline, and it is the instant the
// write's deadline says it was made at, unless the store's clock has passed it
// by the time the table is asked; see [store.updateAt]. A write that creates
// may be refused for room or deferred by a replacement and try again, and
// every attempt is decided at the same instant as the first.
func (s *store) updateMeasured(op iqkvs.Operation, key string, exp, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	return s.updateAt(op, key, exp != 0, now, fn)
}

// updateAt is the body of [store.update], [store.updateFresh] and
// [store.updateMeasured]. fixed says whether every attempt is decided at the
// instant at, a reading of the clock underneath, rather than at the store's
// clock as the attempt starts; see [store.instant].
//
// A fixed instant is no earlier than the store's clock as the update reaches
// the table. The reading was taken before the update got here, and a read made
// between the two compares against the store's clock as it then stood, which
// on an exact clock is a later reading and on a coarse one is a word whose
// refresh may have run since. Decided at the reading alone, an update found a
// key such a read had just missed, and Touch renewed it. On a coarse clock the
// instant is raised to the word if the word has passed it, which is a load.
// On an exact clock every reading is fresh, so the update is decided at the
// store's clock as the attempt starts, a second reading and a later one, as
// every update there was before any was decided at a reading of its own.
// retryInstant is the instant a retried attempt of a fixed update is decided
// at: no earlier than the store's clock as the retry starts. A retry follows a
// refusal for room or a deferral by a replacement, which can last as long as
// the replacement takes, and an attempt decided at the first attempt's instant
// would find live a key the replacement loaded already past its deadline, or a
// key a read made meanwhile had missed.
func (s *store) retryInstant(fixed bool, at int64) int64 {
	if !fixed {
		return at
	}
	return max(at, s.coarse.NowNanos())
}

func (s *store) updateAt(op iqkvs.Operation, key string, fixed bool, at int64, fn engine.UpdateFunc) (engine.Result, error) {
	if fixed {
		switch {
		case s.coarse != nil:
			at = max(at, s.coarse.NowNanos())
		default:
			fixed = false
		}
	}
	h := s.table.Hash(key)
	if !s.gated {
		// Read before the table is entered, because what it says is whether the
		// store this write describes is still the store that exists by the time
		// the count is moved; see [occupancy.mark].
		mark := s.entries.mark()
		res, err := s.table.Update(h, key, s.instant(fixed, at), fn)
		if err != nil && s.reclaimForBound(h, err) {
			mark = s.entries.mark()
			at = s.retryInstant(fixed, at)
			res, err = s.table.Update(h, key, s.instant(fixed, at), fn)
		}
		if err != nil {
			return res, err
		}
		s.notify(mark, key, res)
		return res, nil
	}

	a := s.takeAccountant(op, fn)
	defer s.putAccountant(a)
	for reclaimed, first := false, true; ; first = false {
		if !first {
			at = s.retryInstant(fixed, at)
		}
		mark := s.entries.mark()
		a.by, a.deferred = 0, false
		res, err := s.table.Update(h, key, s.instant(fixed, at), a.apply)
		if err != nil && a.by != 0 {
			// The callback moved the count and the table then refused, which is
			// a table meeting a ceiling of its own after the callback had
			// decided. The movement described a change that did not happen.
			s.undoPlace(mark, a.by)
		}
		if err == nil {
			s.notify(mark, key, res)
			return res, nil
		}
		if a.deferred {
			// The store was being replaced, so this is not a refusal and must
			// not be reported as one. The yield is what keeps a writer from
			// spinning against a replacement that is walking every shard.
			runtime.Gosched()
			continue
		}
		if !reclaimed && s.reclaimForBound(h, err) {
			// The bound counted entries whose deadline had passed and which
			// nothing had reclaimed, so the refusal was about memory nobody was
			// using. It has been given back; see [store.reclaimForBound] for
			// why a reclamation strategy must not be able to decide this.
			reclaimed = true
			continue
		}
		return res, err
	}
}

// instant is the time one attempt at an update is decided at: at, when the
// caller fixed it, and otherwise the store's clock as the attempt starts, which
// is what every write that carries no deadline is decided at.
//
// It is [store.nowIfNeeded] with the fixed case folded into its first branch
// rather than a call to it, because it is on every write and has to stay
// within the compiler's inlining budget, which the call put it over: an
// unfixed update passes zero, which is what nowIfNeeded answers on a store that
// has never held a deadline.
func (s *store) instant(fixed bool, at int64) int64 {
	if fixed || !s.usesExpiry.Load() {
		return at
	}
	return s.clock.NowNanos()
}

// accountant is one write's accounting state and the function value the table
// is given, kept together so that a bounded store builds neither of them.
//
// A bounded store has to wrap the caller's update function, because the
// occupancy has to move in the same critical section as the slot; see
// [accountant.account]. Written as a closure over a local, that is two
// allocations on every write to a bounded store, one for the function value and
// one for the variable it writes its answer to, and both of them escape because
// the table is reached through an interface and nothing can prove the function
// value does not outlive the call. Keeping the pair in one structure and taking
// it from a pool makes it none: the function value is bound to the structure
// once, when the structure is first made, and every write after that reuses
// both. The figures for what that is worth belong in a report rather than here.
//
// One accountant is in use per write in flight, and it is put back before the
// write returns, so a store's pool holds about as many as it has concurrent
// writers.
type accountant struct {
	s  *store
	op iqkvs.Operation
	fn engine.UpdateFunc

	// apply is [accountant.account] bound to this accountant, made once when
	// the accountant is and handed to the table on every write that uses it.
	apply engine.UpdateFunc

	// by is what the callback moved the count by, which the caller undoes if
	// the table then refuses the change the movement described.
	by int64

	// deferred says the callback found every place held by a load or a clear.
	// It is not a refusal; see [admission].
	deferred bool
}

// takeAccountant fetches an accountant for one write.
func (s *store) takeAccountant(op iqkvs.Operation, fn engine.UpdateFunc) *accountant {
	a, _ := s.accountants.Get().(*accountant)
	if a == nil {
		a = &accountant{s: s}
		a.apply = a.account
	}
	a.op, a.fn = op, fn
	return a
}

// putAccountant returns an accountant once its write has finished.
//
// The caller's update function is dropped first, because it closes over the
// value that write carried and a pooled structure holding it would keep that
// value alive until the next write reused the accountant.
func (s *store) putAccountant(a *accountant) {
	a.fn = nil
	s.accountants.Put(a)
}

// account is the wrapper itself: it asks the caller's update function what the
// write does, and then does to the occupancy count what that answer means.
//
// fn is asked first and the accounting is done on what fn decided, which is the
// only order that refuses what the bound is about and nothing else. A
// compare-and-swap whose version does not match creates nothing, and asked the
// other way round it came back as a store with no room rather than as a swap
// that did not happen. The two questions the decision rests on are both the
// table's and both are answered in here: whether the write sets anything, and
// whether the slot is physically occupied. An entry whose deadline has passed
// and which no sweep has reached is holding its slot, so a write over one
// creates nothing, is not refused and reclaims nothing, which is the route
// TestAWriteOverAnExpiredEntryNeitherRefusesNorReclaims holds and the outcome
// TestABoundedStoreTakesAWriteOverItsOwnExpiredEntry holds.
//
// Both directions are here and not only the refusal, and that is what lets a
// whole-store replacement state what the store holds rather than guess. A
// delete either ran before its shard was emptied, and gave its place back
// before the clear stated anything, or it ran after and found nothing to free.
// Freeing the slot after the section was the same window the claim used to
// have, in the other direction.
//
// The rejection is counted here because this is the one place a single-key
// write is refused for want of room, and it is the classified error
// [store.reclaimForBound] recognises, withdraws and retries behind. A write
// deferred by a replacement is not counted, because nothing was refused.
func (a *accountant) account(cur engine.Record, found, present bool) (engine.Record, engine.Action, error) {
	next, action, err := a.fn(cur, found, present)
	if err != nil {
		return next, action, err
	}
	switch action {
	case engine.ActionSet:
		if present {
			// The slot is already the store's, so the write reuses it and the
			// bound has nothing to say about it.
			return next, action, nil
		}
		switch a.s.entries.claim() {
		case admitted:
			a.by = 1
			return next, action, nil
		case replacing:
			a.deferred = true
		case noRoom:
			a.s.rejected.Add(1)
		}
		return engine.Record{}, engine.ActionNone, a.s.err(a.op, iqkvs.KindCapacity, iqkvs.ErrCapacity)
	case engine.ActionDelete:
		if present {
			a.s.entries.freed(1)
			a.by = -1
		}
	case engine.ActionNone:
	}
	return next, action, nil
}

// notify records what a completed change did to the store's occupancy count.
//
// The count is of slots and not of visible entries; see [store.entriesDelta]
// for which of the two views that is and why the bound needs that one.
//
// It used to publish the event as well, and that is the defect this no longer
// has. Publishing here means publishing after the table has released the key,
// so two writers of one key raced to the subscriber and reached it in whichever
// order the scheduler picked, while an eviction, which the table publishes from
// inside the same section it removed the entry in, could overtake the write
// that created the entry entirely. Both were reproduced on a store with one
// shard and eight goroutines writing one key: put events arrived carrying a
// lower revision than the event before them, and a four entry cache announced
// evictions of keys whose writes had not arrived. No count is kept here,
// because the arm that produced them cannot be built in this tree any more:
// publication happens inside [engine.ChangeHook] now, so the figure could
// never be re-taken to check it. The publication moved into the critical
// section; see
// [engine.ChangeHook] for why that is the only place the order survives, and
// TestOneKeysChangesReachASubscriberInTheOrderTheyWereApplied for the property
// it now keeps.
//
// The count a bounded store keeps does not come through here at all any more:
// it is moved in the section the slot moved in, by [accountant.account], because
// that is the only place a whole-store replacement can be told apart from a
// write that landed either side of it. What is left here is the count an
// unbounded store keeps, which nothing decides anything from; see [occupancy].
//
// The deadline is announced from here for the same reason the count is kept
// here: this is the one call the front end makes when a change has completed,
// on every write path there is, so what is said here is said about an entry the
// store really holds. Said any earlier it is a claim about a deadline that may
// never be written, and a look walking the shards at that moment would not find
// the entry to agree with it; see [store.noteWrittenDeadline].
//
// The key is still taken because the batch paths pass it and this is the one
// call the front end makes when a change has completed. Naming it would be
// claiming it is used.
func (s *store) notify(mark uint64, _ string, res engine.Result) {
	switch res.Action {
	case engine.ActionSet:
		s.entriesDelta(mark, res, +1)
		// Both tests are made here rather than inside, so that a write with no
		// deadline and a store with no bound to escape from make no call at
		// all: what they pay for the gate is two comparisons on words this
		// switch has already fetched. See [store.noteWrittenDeadline], which is
		// the only thing behind them.
		if res.Next.Exp != 0 && s.gated {
			s.noteWrittenDeadline(res.Next.Exp)
		}
	case engine.ActionDelete:
		s.entriesDelta(mark, res, -1)
	case engine.ActionNone:
	}
}

// publishChange is the store's [engine.ChangeHook]. It turns one applied
// mutation into one event, from inside the table's own critical section.
//
// Being in there is the whole point. Every change to one key is applied under
// the same lock, so publishing before that lock is released puts the events for
// a key in the order the changes were applied, and puts an eviction after the
// write of the entry it displaced rather than racing it. A subscriber can
// therefore rebuild state from the stream: it never applies a stale value over
// a fresh one, and for a key the store took after it subscribed it is never
// told to remove something it was never given. What a subscription cannot know
// about is what the store already held when it arrived, which is a property of
// subscribing rather than of publishing; [watchHub] says so.
//
// The subscriber check comes first so that a store nobody is watching, which is
// the usual case, pays one relaxed load inside the section and builds nothing.
// That load replaces the one the front end used to do outside it, so a write on
// an unwatched store costs what it did before.
//
// The two values are copied only for a subscription that asked for one. Both
// copies happen inside the shard lock, and both were being made unconditionally
// and then thrown away by [subscriber.offer], which nils out what the
// subscription did not request. A zero [iqkvs.WatchOptions] requests neither,
// so that was the ordinary case rather than a corner of it.
//
// Which subscribers to copy for and which to deliver to are one question asked
// once. Both used to be asked separately, and a subscriber that joined asking
// for values in between was handed puts with no value in them; [watchSnapshot]
// says why the store order the hub used could not have prevented that.
//
// [watchHub.changeSnapshot] is asked rather than a bare question about whether
// anybody is listening, because a wholesale replacement suspends per key events
// and because the copy and the delivery have to be decided on one membership;
// see [watchHub.silenceChanges].
func (s *store) publishChange(key string, res engine.Result) {
	// Filed before anything is published, and unconditionally, because this is
	// the one place a store hears about every change every table applies and a
	// deadline that reached no strategy is an entry nothing reclaims. It is not
	// a publication and does not depend on anybody watching; see
	// [store.noteDeadline].
	s.noteDeadline(key, res)

	snap := s.hub.changeSnapshot()
	if snap == nil {
		return
	}

	e := iqkvs.Event{Key: key, Time: time.Unix(0, s.clock.NowNanos())}
	switch res.Action {
	case engine.ActionSet:
		e.Type = iqkvs.EventPut
		if snap.values {
			e.Value = []byte(res.Next.Val)
		}
		e.Version = s.version(res.Next.Ver)
	case engine.ActionDelete:
		e.Type = iqkvs.EventDelete
	case engine.ActionNone:
		return
	}
	if res.PrevFound && snap.prev {
		e.Prev = []byte(res.Prev.Val)
	}
	// The event is built and not yet delivered, which is where a subscriber
	// used to be able to join and be delivered to on terms decided before it
	// existed. A test parks a publisher here and subscribes while it waits.
	testhook.At("watch.built")
	s.hub.publishTo(snap, e)
}

// entriesDelta moves the occupancy count of a store that keeps no bound.
//
// It reads the physical view and not the visible one, and that is the whole of
// this function. An entry whose deadline has passed and which no sweep has
// reached is holding its slot and is invisible to every operation, so a write
// over one reuses a slot rather than taking a new one, and a delete of one
// frees a slot rather than nothing. Deciding either from [engine.Result.PrevFound]
// gets both backwards, and neither is repairable afterwards: the entry is out
// of the table by then, so the escape from [Config.MaxEntries] that reclaims
// when a bound would otherwise refuse has nothing left to give back. What that
// cost is TestABoundedStoreKeepsTakingWritesWhileItsKeysExpireAndAreRewritten
// and the two beside it.
//
// sign is the direction the action takes rather than a second decision. It is
// passed in because [store.notify] has already read the action, and reading it
// twice would be two places to disagree about what an action means.
//
// A bounded store never reaches here: both directions were moved inside the
// table's own critical section, where the claim and the entry are one event and
// a whole-store replacement can be told from a write that landed beside it; see
// [accountant.account]. Moving the count in both places would move it twice, and
// moving it only out here is what let racing writers past the bound and what
// let a clear forget the entries that were in flight while it ran.
//
// mark is the count's state as this write found it, and a movement a
// replacement has since settled over is dropped: the load or the clear has
// already stated what the store holds, and adding to that would describe a
// store that no longer exists. It is a comparison of two words and no lock,
// because this is the default store's write path and the number it guards is
// one nothing reads. The comparison narrows the drift a replacement racing
// writers can leave here and does not close it, and closing it would mean
// claiming a place on a store that has no bound to claim it under; see
// [occupancy] for where the count is exact and why it is exact only there.
func (s *store) entriesDelta(mark uint64, res engine.Result, sign int64) {
	if s.gated || s.entries.mark() != mark {
		return
	}
	switch {
	case sign > 0 && !res.PrevPresent:
		s.entries.took(1)
	case sign < 0 && res.PrevPresent:
		s.entries.freed(1)
	}
}

func (s *store) recordSet(res engine.Result) {
	if res.Action == engine.ActionSet {
		s.sets.Add(1)
	}
}

// Delete removes key. Deleting a key that is not there is not an error.
func (s *store) Delete(ctx context.Context, key string) error {
	if err := s.check(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	res, err := s.update(iqkvs.OpDelete, key, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		return s.tableErr(iqkvs.OpDelete, err)
	}
	if res.PrevFound {
		s.deletes.Add(1)
	}
	return nil
}

// Remove is the context-free form of [store.Delete].
func (s *store) Remove(key string) error { return s.Delete(context.Background(), key) }

// Create stores value only if the key does not exist.
func (s *store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return s.conditional(ctx, iqkvs.OpCreate, key, string(value), o, func(found bool) bool { return !found })
}

// Replace stores value only if the key already exists.
func (s *store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return s.conditional(ctx, iqkvs.OpReplace, key, string(value), o, func(found bool) bool { return found })
}

// conditional performs a write whose condition is evaluated inside the table's
// critical section, so that the check and the write are one indivisible step.
func (s *store) conditional(ctx context.Context, op iqkvs.Operation, key, value string, o iqkvs.WriteOptions, want func(found bool) bool) (bool, error) {
	if err := s.check(ctx, op); err != nil {
		return false, err
	}
	if err := s.validateString(op, key, value); err != nil {
		return false, err
	}
	if o.TTL < 0 {
		return false, iqkvs.ValidateTTL(o.TTL)
	}
	if err := s.refuseExpiry(op, o.TTL); err != nil {
		return false, err
	}

	exp, now := s.expiryAndReading(o.TTL)
	if exp != 0 {
		s.markExpiryInUse()
	}

	apply := func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		if !want(found) {
			// The condition not holding is an outcome, not a failure.
			return engine.Record{}, engine.ActionNone, nil
		}
		next := engine.Record{Val: value, Exp: exp}
		if o.TTL == 0 && o.PreserveTTL && found {
			next.Exp = cur.Exp
		}
		return next, engine.ActionSet, nil
	}

	// Both conditions go through the same door, and only one of them can create
	// an entry. Replace writes only where the caller could already see one, and
	// a key an operation can see is a key whose slot is occupied, so it needs
	// no place under [Config.MaxEntries] and is not made to claim one: the
	// decision is taken inside the table from the slot itself rather than out
	// here from which operation asked, which is why there is nothing to choose
	// between here. See [accountant.account].
	//
	// With a deadline, whether the key is there is decided at the reading the
	// deadline was measured from; see [store.updateMeasured].
	res, err := s.updateMeasured(op, key, exp, now, apply)
	if err != nil {
		return false, s.tableErr(op, err)
	}
	s.catchUpIfShown(key, now, res)
	s.recordSet(res)
	return res.Action == engine.ActionSet, nil
}

// Swap stores value and returns the previous one.
func (s *store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if err := s.check(ctx, iqkvs.OpSwap); err != nil {
		return nil, false, err
	}
	str := string(value)
	if err := s.validateString(iqkvs.OpSwap, key, str); err != nil {
		return nil, false, err
	}
	if o.TTL < 0 {
		return nil, false, iqkvs.ValidateTTL(o.TTL)
	}
	if err := s.refuseExpiry(iqkvs.OpSwap, o.TTL); err != nil {
		return nil, false, err
	}

	exp, now := s.expiryAndReading(o.TTL)
	if exp != 0 {
		s.markExpiryInUse()
	}

	res, err := s.updateMeasured(iqkvs.OpSwap, key, exp, now, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		next := engine.Record{Val: str, Exp: exp}
		if o.TTL == 0 && o.PreserveTTL && found {
			next.Exp = cur.Exp
		}
		return next, engine.ActionSet, nil
	})
	if err != nil {
		return nil, false, s.tableErr(iqkvs.OpSwap, err)
	}
	s.recordSet(res)
	if !res.PrevFound {
		return nil, false, nil
	}
	return []byte(res.Prev.Val), true, nil
}

// CompareAndSwap replaces the value if the version matches.
func (s *store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	if err := s.check(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, iqkvs.Version{}, err
	}
	rev, err := s.parseVersion(expected)
	if err != nil {
		return false, iqkvs.Version{}, s.err(iqkvs.OpCompareAndSwap, iqkvs.KindInvalid, err)
	}
	str := string(replacement)
	if err := s.validateString(iqkvs.OpCompareAndSwap, key, str); err != nil {
		return false, iqkvs.Version{}, err
	}
	if o.TTL < 0 {
		return false, iqkvs.Version{}, iqkvs.ValidateTTL(o.TTL)
	}
	if err := s.refuseExpiry(iqkvs.OpCompareAndSwap, o.TTL); err != nil {
		return false, iqkvs.Version{}, err
	}

	exp, now := s.expiryAndReading(o.TTL)
	if exp != 0 {
		s.markExpiryInUse()
	}

	res, err := s.updateMeasured(iqkvs.OpCompareAndSwap, key, exp, now, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		// The zero version means "I expect this key not to exist".
		switch {
		case expected.IsZero():
			if found {
				return engine.Record{}, engine.ActionNone, nil
			}
		default:
			if !found || cur.Ver != rev {
				return engine.Record{}, engine.ActionNone, nil
			}
		}
		next := engine.Record{Val: str, Exp: exp}
		if o.TTL == 0 && o.PreserveTTL && found {
			next.Exp = cur.Exp
		}
		return next, engine.ActionSet, nil
	})
	if err != nil {
		return false, iqkvs.Version{}, s.tableErr(iqkvs.OpCompareAndSwap, err)
	}
	s.catchUpIfShown(key, now, res)
	if res.Action != engine.ActionSet {
		return false, iqkvs.Version{}, nil
	}
	s.recordSet(res)
	return true, s.version(res.Next.Ver), nil
}

// CompareAndDelete removes the key if the version matches.
func (s *store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	if err := s.check(ctx, iqkvs.OpCompareAndDelete); err != nil {
		return false, err
	}
	rev, err := s.parseVersion(expected)
	if err != nil {
		return false, s.err(iqkvs.OpCompareAndDelete, iqkvs.KindInvalid, err)
	}

	res, err := s.update(iqkvs.OpCompareAndDelete, key, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		if !found || cur.Ver != rev || expected.IsZero() {
			return engine.Record{}, engine.ActionNone, nil
		}
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		return false, s.tableErr(iqkvs.OpCompareAndDelete, err)
	}
	if res.Action == engine.ActionDelete {
		s.deletes.Add(1)
		return true, nil
	}
	return false, nil
}

// CompareAndSwapValue replaces the value if the current value matches.
func (s *store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.check(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, err
	}
	oldStr, newStr := string(old), string(replacement)
	if err := s.validateString(iqkvs.OpCompareAndSwap, key, newStr); err != nil {
		return false, err
	}
	if o.TTL < 0 {
		return false, iqkvs.ValidateTTL(o.TTL)
	}
	if err := s.refuseExpiry(iqkvs.OpCompareAndSwap, o.TTL); err != nil {
		return false, err
	}

	exp, now := s.expiryAndReading(o.TTL)
	if exp != 0 {
		s.markExpiryInUse()
	}

	res, err := s.updateMeasured(iqkvs.OpCompareAndSwap, key, exp, now, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		// An absent key matches no old value, including an empty one:
		// otherwise "replace the empty value" would silently create keys.
		if !found || cur.Val != oldStr {
			return engine.Record{}, engine.ActionNone, nil
		}
		next := engine.Record{Val: newStr, Exp: exp}
		if o.TTL == 0 && o.PreserveTTL {
			next.Exp = cur.Exp
		}
		return next, engine.ActionSet, nil
	})
	if err != nil {
		return false, s.tableErr(iqkvs.OpCompareAndSwap, err)
	}
	s.catchUpIfShown(key, now, res)
	s.recordSet(res)
	return res.Action == engine.ActionSet, nil
}

// Increment adds delta to the value under key.
func (s *store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := s.check(ctx, iqkvs.OpIncrement); err != nil {
		return 0, err
	}
	if ttl < 0 {
		return 0, iqkvs.ValidateTTL(ttl)
	}
	if err := s.refuseExpiry(iqkvs.OpIncrement, ttl); err != nil {
		return 0, err
	}

	exp, now := s.expiryAndReading(ttl)
	if exp != 0 {
		s.markExpiryInUse()
	}

	var result int64
	res, err := s.updateMeasured(iqkvs.OpIncrement, key, exp, now, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		// Both refusals here are the caller's, a value that is not a counter
		// and a sum that does not fit, so they are classified where they are
		// made. Anything else out of the update, the admission gate's refusal
		// or a failure of the table's, goes through [store.tableErr] as every
		// other write's does. Classifying everything but a capacity refusal
		// as invalid told a caller that a table's failure was a bad argument.
		var current int64
		if found {
			parsed, err := parseCounter(cur.Val)
			if err != nil {
				return engine.Record{}, engine.ActionNone, s.err(iqkvs.OpIncrement, iqkvs.KindInvalid, err)
			}
			current = parsed
		}

		next, err := addChecked(current, delta)
		if err != nil {
			// The counter it failed to advance is left exactly as it was.
			return engine.Record{}, engine.ActionNone, s.err(iqkvs.OpIncrement, iqkvs.KindInvalid, err)
		}
		result = next

		out := engine.Record{Val: strconv.FormatInt(next, 10)}
		switch {
		case found:
			// An expiry passed to Increment applies only on creation, so an
			// existing counter keeps whatever expiry it had. Refreshing it on
			// every increment is Touch, and conflating the two makes a counter
			// immortal.
			out.Exp = cur.Exp
		default:
			out.Exp = exp
		}
		return out, engine.ActionSet, nil
	})
	if err != nil {
		return 0, s.tableErr(iqkvs.OpIncrement, err)
	}
	s.recordSet(res)
	return result, nil
}

// tableErr turns an error raised inside the table into the one this package
// promises its callers.
//
// Everything that comes out of this package is an [iqkvs.OpError] naming the
// operation and classifying the failure, which is what lets a caller decide
// whether to retry without knowing which engine it is talking to. An update
// function's own error is already one of those and is passed through unchanged,
// because rewrapping it would bury the operation it was raised for.
//
// What reaches here bare is the table's, and today that is one error: the
// capacity refusal an evicting table makes when its policy will not give up the
// room. It was reaching callers as the sentinel alone, so a caller matching on
// the kind saw nothing and a caller reading the operation had no operation to
// read. Anything else bare is a table raising an error this front end has not
// been taught about, which is a defect in the driver and says so.
func (s *store) tableErr(op iqkvs.Operation, err error) error {
	if err == nil {
		return nil
	}
	if errors.As(err, new(*iqkvs.OpError)) {
		return err
	}
	kind := iqkvs.KindInternal
	if errors.Is(err, iqkvs.ErrCapacity) {
		kind = iqkvs.KindCapacity
	}
	return s.err(op, kind, err)
}

// Touch sets a new expiry on an existing key.
//
// The key is there if its deadline is ahead of a fresh reading of the clock
// underneath, the same reading the new deadline is measured from, and not if it
// is ahead of the store's own clock, which every read compares against and
// which on a coarse clock lags that reading; see [clock.Source.Fresh]. Decided
// against the store's clock, a touch found a key whose deadline had passed for
// as long as the word lagged, by the published resolution or by however late
// the refresh ran, and gave it a whole new time to live. It costs nothing more:
// the reading is the one the deadline already needed. A key this finds past its
// deadline while the store's clock still shows it is hidden from the reads that
// follow; see [store.catchUp].
func (s *store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if err := s.check(ctx, iqkvs.OpTouch); err != nil {
		return false, err
	}
	if err := iqkvs.ValidateTTL(ttl); err != nil {
		return false, err
	}
	if err := s.refuseExpiry(iqkvs.OpTouch, ttl); err != nil {
		return false, err
	}
	exp, now := s.expiryAndReading(ttl)
	s.markExpiryInUse()

	res, err := s.updateFresh(iqkvs.OpTouch, key, now, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		if !found {
			return engine.Record{}, engine.ActionNone, nil
		}
		cur.Exp = exp
		return cur, engine.ActionSet, nil
	})
	if err != nil {
		return false, s.tableErr(iqkvs.OpTouch, err)
	}
	s.catchUpIfShown(key, now, res)
	return res.Action == engine.ActionSet, nil
}

// Persist removes a key's expiry.
//
// The key is there if its deadline is ahead of a fresh reading of the clock
// underneath, for the reason [store.Touch] gives, and here the reading is one
// more clock read than this made before. Decided against the store's clock, it
// made a key whose deadline had already passed permanent, for as long as the
// clock lagged, and permanent is not a mistake anything later corrects. A store
// that has never held a deadline has nothing to decide and reads no clock.
func (s *store) Persist(ctx context.Context, key string) (bool, error) {
	if err := s.check(ctx, iqkvs.OpPersist); err != nil {
		return false, err
	}
	now := s.freshIfNeeded()
	res, err := s.updateFresh(iqkvs.OpPersist, key, now, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		if !found {
			return engine.Record{}, engine.ActionNone, nil
		}
		cur.Exp = 0
		return cur, engine.ActionSet, nil
	})
	if err != nil {
		return false, s.tableErr(iqkvs.OpPersist, err)
	}
	s.catchUpIfShown(key, now, res)
	return res.Action == engine.ActionSet, nil
}

// GetAndTouch reads a value and sets a new expiry.
//
// The key is there if its deadline is ahead of the fresh reading the new
// deadline is measured from, for the reason [store.Touch] gives: decided
// against the store's clock, it served the value of a key whose deadline had
// passed and kept it for another time to live.
func (s *store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	if err := s.check(ctx, iqkvs.OpGetAndTouch); err != nil {
		return nil, false, err
	}
	if err := iqkvs.ValidateTTL(ttl); err != nil {
		return nil, false, err
	}
	if err := s.refuseExpiry(iqkvs.OpGetAndTouch, ttl); err != nil {
		return nil, false, err
	}
	exp, now := s.expiryAndReading(ttl)
	s.markExpiryInUse()

	res, err := s.updateFresh(iqkvs.OpGetAndTouch, key, now, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		if !found {
			return engine.Record{}, engine.ActionNone, nil
		}
		cur.Exp = exp
		return cur, engine.ActionSet, nil
	})
	if err != nil {
		return nil, false, s.tableErr(iqkvs.OpGetAndTouch, err)
	}
	s.catchUpIfShown(key, now, res)
	if res.Action != engine.ActionSet {
		return nil, false, nil
	}
	return []byte(res.Next.Val), true, nil
}

// Expiration returns the key's expiry state.
//
// The key is looked up as a read looks it up, against the store's clock, and an
// entry with a deadline is then answered for against a fresh reading of the
// clock underneath: Remaining is the deadline less that reading, and an entry
// whose deadline the reading has passed is missing. On a coarse clock the
// store's clock is a word that lags the clock underneath by up to a tick while
// its refresh keeps time and by however late the refresh runs when it does
// not, and the deadline was measured from a fresh reading when it was written;
// see [clock.Source.Fresh]. Measured from the word, Remaining was the time to
// live plus the lag, which is more than the key had, and disagreed with
// ExpiresAt, the deadline itself, by the lag; and a key past its deadline was
// reported scheduled for as long as the word had not reached it. The reading
// is one clock read on an answer about a key that has a deadline, and none on
// any other. A key this reports missing while the store's clock still shows it
// is hidden from the reads that follow; see [store.catchUp].
func (s *store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if err := s.check(ctx, iqkvs.OpExpiration); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	r, ok := s.table.Get(s.table.Hash(key), key, s.nowIfNeeded())
	var now int64
	if ok && r.Exp != 0 {
		now = s.clock.Fresh()
		if r.Expired(now) {
			s.catchUp(now)
			ok = false
		}
	}
	// Counted as [store.lookup] counts a read, on what this answers.
	if s.countsReads {
		switch {
		case ok:
			s.counters.Hit()
		default:
			s.counters.Miss()
		}
	}
	if !ok {
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationMissing}, nil
	}
	if r.Exp == 0 {
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationPersistent}, nil
	}
	return iqkvs.ExpirationInfo{
		State:     iqkvs.ExpirationScheduled,
		Remaining: saturatingInterval(now, r.Exp),
		ExpiresAt: time.Unix(0, r.Exp),
		Precision: s.clock.Resolution(),
	}, nil
}

// GetVersioned returns the value with its version.
//
// It is a read, and finds the key against the store's clock as every read
// does, so on a coarse clock it can return a key whose deadline is up to the
// clock's lag behind it, which is the imprecision the descriptor publishes
// while the refresh keeps time. What it reports of the expiry is the deadline
// itself, which was measured from a fresh reading at the write, so it never
// claims more time than the key has: a key returned past its deadline carries
// an ExpiresAt that has already passed. It reads no clock of its own, for the
// reason the read path reads none; [store.Expiration] is the answer that does.
func (s *store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	r, ok := s.lookup(key)
	if !ok {
		return iqkvs.VersionedValue{}, false, nil
	}
	vv := iqkvs.VersionedValue{Value: []byte(r.Val), Version: s.version(r.Ver)}
	if r.Exp != 0 {
		vv.ExpiresAt = time.Unix(0, r.Exp)
	}
	return vv, true, nil
}

// Revision returns the key's revision, without the allocation a version token
// costs.
func (s *store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return 0, false, err
	}
	r, ok := s.lookup(key)
	if !ok {
		return 0, false, nil
	}
	return r.Ver, true, nil
}
