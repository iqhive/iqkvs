package tiered

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/errkind"
	"hash/maphash"
	"maps"
	"sync"
	"sync/atomic"
	"time"
)

// This file is the write-back experiment.
//
// It is off by default and it is reached only through [WithWriteBack], because
// what it costs is stated in that function's name: until something flushes it,
// an acknowledged write has reached L1 and this process and not L2, so the
// store may lose a write it told a caller it had taken. The descriptor says so
// rather than the documentation saying it: its retention and durability are the
// weaker of the two tiers', its durability no better than [iqkvs.ProcessLocal],
// and its retention [iqkvs.MayEvict] when a feed invalidates L1, so
// [iqkvs.Require] refuses a caller who asked for either when one of the tiers
// does not promise it or a feed can discard a waiting write, and a caller who
// asked for a write to reach more than this process's memory.
//
// The write and its record in the pending map, a fill, the removal an expiry
// call makes, and a read's decision that a waiting write has gone are each
// made under the key's lock (keylock.go), so none of them sees another half
// done.
//
// Nothing here runs on a timer. A pending write reaches L2 when the limit is
// reached, when Flush is called, before an enumeration, a DeletePrefix or an
// operation on a key's expiry (settle), and at Close; Clear discards it
// instead. A tier that started a goroutine to flush would be a tier whose
// acknowledged writes reach L2 at a moment nobody can name.

// recordPending holds a write in L1 and remembers that L2 does not have it.
//
// A write of the key that was waiting is replaced, and kept behind this one
// with every write it kept in turn ([pendingWrite.replaced]), so that a flush
// that drops this one because L2 refused it for good can write the newest of
// those that L2 takes in its place. The write is counted against the limit,
// so that a key written many times between flushes flushes before it keeps
// more writes than the limit. A key keeps more only where flushes have failed
// to write it for now; then the oldest is let go, in place, and the one before
// it marked ([pendingWrite.shed]), and a flush that drops every write the key
// kept reports that what was let go was lost with them.
//
// It returns the number it gave the write, by which the write's own call can
// tell whether the flush it makes dropped this write or another, and whether
// the caller must flush, which the caller does outside this function's lock:
// flushing under it would hold every other write out for the length of an L2
// round trip per key.
//
// A write recorded once Close has begun must flush as well. It passed the
// closed check before Close began, and Close's flush may have taken the
// pending writes before this one was among them; nothing flushes after Close,
// so the write would return success and never reach L2. Close marks itself
// closed before its flush takes the pending writes under mu, so a write
// recorded after that take sees the mark here.
func (s *Store) recordPending(key string, w pendingWrite) (seq uint64, mustFlush bool) {
	if s.recording != nil {
		s.recording()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	w.seq = s.seq
	w.n = 1
	if old, waiting := s.pending[key]; waiting {
		w.replaced = &old
		w.n = old.n + 1
		if w.n > s.keep {
			// The chain is in pending, where nothing walks it, so its
			// oldest write is let go in place rather than by copying it.
			tail := &w
			for range s.keep - 1 {
				tail = tail.replaced
			}
			letGo(tail, []pendingWrite{*tail.replaced})
			w.n = s.keep
		}
	}
	s.pending[key] = w
	s.counted++
	return w.seq, s.counted >= s.opts.WriteBackLimit || s.closedFlag.Load()
}

// takeForFlush removes everything waiting and returns it, and goes on showing
// each write it took as waiting until the flush has written it to L2, or,
// when Clear took it, until L2 has been cleared; see [Store.written] and
// [Store.flushed].
//
// Taken rather than iterated, so that a write made while the flush is in
// progress is a new pending write rather than one this flush silently claimed
// to have written. The flush walks a copy, because each key leaves s.inflight,
// under mu, as soon as it has been written, while the flush is still walking.
func (s *Store) takeForFlush() map[string]pendingWrite {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) == 0 {
		return nil
	}
	s.inflight = s.pending
	s.pending = map[string]pendingWrite{}
	s.counted = 0
	return maps.Clone(s.inflight)
}

// written records that one of the flush's writes is no longer waiting: L2
// has it, or refused holds what the flush dropped of it. Counted until then
// and not after, so that [Store.Pending] during a flush does not count what L2
// already has.
//
// A write the flush dropped takes with it the delete a read left waiting in
// its place because it had expired ([Store.expirePending]), whether that
// delete is waiting or is kept behind newer writes of the key made since.
// The delete stood for the dropped write's expiry, and the write did not take
// effect. Kept, it removed from L2 at the next flush what the drop had left
// there, which is the write the dropped one replaced where the flush wrote
// that one in its place, and the key read as absent; kept behind newer writes
// that L2 then refused for good as well, it was what that flush wrote in
// their place. It is taken away here, under mu and with the flush lock held,
// so that no other flush takes it first, and the dropped write's number is
// kept, so that a read that found the write waiting and decides after this
// that it has expired records no delete for it; see [Store.dropsDecided].
//
// Where the oldest write a newer write of the key kept has let that delete go
// to keep the key within the limit, and all it let go was the delete
// ([pendingWrite.shedExpiryOf]), the mark that it let a write go is taken away
// too. Left, it had a flush that dropped every newer write report that an
// earlier write was lost with them, when what was let go was a delete the drop
// would have taken away.
func (s *Store) written(key string, refused []refusal) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.inflight, key)
	if len(refused) == 0 {
		return
	}
	if s.dropping == nil {
		s.dropping = map[uint64]struct{}{}
	}
	for _, f := range refused {
		if f.w.seq != 0 {
			s.dropping[f.w.seq] = struct{}{}
		}
	}
	w, waiting := s.pending[key]
	if !waiting {
		return
	}
	changed := false
	kept := make([]pendingWrite, 0, w.n)
	for _, write := range w.list() {
		if s.expiryOfDropped(write) {
			changed = true
			continue
		}
		kept = append(kept, write)
	}
	if n := len(kept); n > 0 && kept[n-1].shed && s.isDropping(kept[n-1].shedExpiryOf) {
		kept[n-1].shed, kept[n-1].shedExpiryOf = false, 0
		changed = true
	}
	switch {
	case !changed:
	case len(kept) == 0:
		delete(s.pending, key)
	default:
		s.pending[key] = *chained(kept)
	}
}

// expiryOfDropped reports whether w is a delete a read recorded for the
// expiry of a write a flush has dropped. The caller holds mu.
func (s *Store) expiryOfDropped(w pendingWrite) bool {
	return s.isDropping(w.expiryOf)
}

// isDropping reports whether seq is the number of a write a flush has
// dropped and whose key the removal that follows has not yet held; zero is
// the number of no write. The caller holds mu.
func (s *Store) isDropping(seq uint64) bool {
	_, dropped := s.dropping[seq]
	return seq != 0 && dropped
}

// dropsDecided forgets the numbers [Store.written] kept of the writes a flush
// dropped, once the removal from L1 that follows the drop has held each of
// their keys' locks. A read that found one of them waiting held its key's
// lock until it had decided, and a read that takes the lock after the drop
// finds none of them waiting.
func (s *Store) dropsDecided(refused []refusal) {
	if len(refused) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, f := range refused {
		delete(s.dropping, f.w.seq)
	}
}

// flushed ends a flush, or a Clear. What it could not write, or what a Clear
// that failed took, is waiting again, so that the next flush tries again and
// Close does not report success over a write nobody has.
//
// A key written again while the flush was in progress wins, because it is the
// later value and the earlier one is what the caller replaced. The earlier
// one, with what it kept, is kept behind the last of the writes recorded
// since, which are all newer than it, as a write it replaced while both
// waited is, as far as the key's limit allows ([pendingWrite.over]). The
// earlier one may be a delete a read left for an expiry, but not one whose
// write a flush can still drop: a flush that dropped that write took the
// delete away before any other flush could take it ([Store.written]).
// Discarded outright, a drop of the newer write at the next flush had nothing
// to give way to, and the key read as L2 had it before both.
//
// A key put back with nothing newer waiting counts once against the limit,
// however many writes it keeps, as it did when the limit counted keys; one
// with newer writes waiting has been counted by them. Counted whole, a key L2
// went on failing to take kept the count at the limit, so that every write of
// every key flushed, and failed.
func (s *Store) flushed(unwritten map[string]pendingWrite) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inflight = nil
	for key, w := range unwritten {
		newer, again := s.pending[key]
		if !again {
			s.pending[key] = w
			s.counted++
			continue
		}
		s.pending[key] = newer.over(w, s.keep)
	}
}

// flushPending writes everything L1 is holding through to L2, takes what L2
// refused for good out of L1, and reports both, for Close; see
// [Store.flush], [Store.unserve] and [flushResult.err].
func (s *Store) flushPending(ctx context.Context) error {
	r := s.flush(ctx)
	return r.err(-1, s.unserve(ctx, r.refused))
}

// join is [errors.Join] that returns a lone failure as itself, so that a
// flush with one thing to report reports it as it was.
func join(errs ...error) error {
	var only error
	n := 0
	for _, err := range errs {
		if err != nil {
			only = err
			n++
		}
	}
	if n <= 1 {
		return only
	}
	return errors.Join(errs...)
}

// flush writes everything L1 is holding through to L2, and reports what it
// could not write.
//
// One flush at a time, from taking the waiting writes to the last of them
// reaching L2. Two flushes that overlapped could each hold a write of the same
// key, the second the newer, and write them to L2 in either order: L2 could
// end with the older value after both had returned, and serve it once L1 lost
// the newer one. A flush that waits for another also means that what a flush
// returns covers every write taken before it began, which settle relies on: an
// enumeration or a DeletePrefix after it does not race a flush still writing.
//
// So every operation that settles waits for a flush another caller has in
// progress, whether or not it has anything of its own waiting, until that
// flush ends or the caller's context does; see [Store.lockFlush].
//
// Each write it has taken goes on counting as waiting until L2 has it. Taken
// and invisible, a waiting delete was nowhere a read could see it: L1 no
// longer had the key and L2 still had the value, so a read made during the
// flush returned the deleted value and filled L1 with it, and L1 went on
// serving it after the flush had deleted it from L2.
//
// A write L2 fails to take is waiting again for the next flush, unless L2's
// driver classified the refusal as one retrying cannot help ([refusedForGood]).
// Kept waiting, a write L2 refused every time failed every later flush with
// L2's error, and every operation that flushes before it asks L2, and L1 went
// on serving a value L2 had refused. It is dropped instead, whether or not the
// refusal would have cleared: no longer waiting, and reported by this flush as
// a write that did not take effect, and the newest of the writes it replaced
// while they waited that L2 takes is written in its place ([Store.flushKey]).
// Taking it out of L1 needs the key's lock, which a caller holding the flush
// lock must not take, so the caller does it once this returns; see
// [Store.unserve]. An operation that flushes before it asks L2 and whose flush
// did nothing worse than drop writes reports that it did not run, see
// [Store.settle], and Flush pushes L2's buffers and returns the reports, see
// [Store.Flush].
func (s *Store) flush(ctx context.Context) flushResult {
	if err := s.lockFlush(ctx, iqkvs.OpFlush); err != nil {
		return flushResult{failed: []error{err}, untaken: true}
	}
	defer s.unlockFlush()
	waiting := s.takeForFlush()
	if len(waiting) == 0 {
		return flushResult{}
	}

	var r flushResult
	unwritten := map[string]pendingWrite{}
	for key, w := range waiting {
		refused, failed := s.flushKey(ctx, key, w)
		if failed != nil {
			r.failed = append(r.failed, failed)
			unwritten[key] = w
			continue
		}
		r.refused = append(r.refused, refused...)
		s.written(key, refused)
	}
	s.flushed(unwritten)
	return r
}

// flushKey is the flush's write to L2 of one key's waiting write, and what it
// dropped of it, or the failure after which the write waits again.
//
// Where L2 refuses the write for good, the write it replaced while both
// waited, if it kept one, is written to L2 in its place, and where L2 refuses
// that one for good as well, the one that one replaced, and so on, newest
// first, until L2 takes one or none is left, so that the key ends as the
// newest of them that L2 takes, as it does under write-through, where a
// refused write leaves what the one before it wrote. Each L2 refuses for good
// is dropped and reported. The flush's caller then takes the key out of L1,
// which holds the newest dropped write, and a read fills L1 from what L2 now
// has. Dropped with nothing written in its place, the refused write took with
// it an earlier write that L2 would have taken, or a delete, which nothing had
// reported, and the key read as L2 had it before both. Kept one deep, a write
// took with it, where L2 refused both it and the one it kept, a still earlier
// write the kept one had let go, and the key read as L2 had it before all
// three, which the report of the second drop said and nothing could undo.
//
// If L2 fails to take one of them for now, none is dropped, and the refused
// write waits again with every write it kept behind it, so that the next flush
// tries them again, unless a write of the key recorded while this flush had
// them is still waiting when it ends ([Store.flushed]): a newer write, or the
// delete a read left because the refused write's expiry had passed
// ([Store.expirePending]). Then those wait behind that one, which the next
// flush writes first. A newer write that a read has forgotten by then,
// because L1 no longer had it ([Store.forgetPending]), is not waiting, and
// leaves them waiting as they were. Where the one waiting ahead of them is
// the read's delete and L2 takes it, the key ends absent, and none of them is
// written to L2 or reported, as where no read found the refused write expired
// and the next flush reaches it after its deadline, and so makes a delete in
// its place ([Store.flushWrite]).
func (s *Store) flushKey(ctx context.Context, key string, w pendingWrite) (refused []refusal, failed error) {
	for cur := &w; cur != nil; cur = cur.replaced {
		err := s.flushWrite(ctx, key, *cur)
		switch {
		case err == nil:
			return refused, nil
		case !refusedForGood(err):
			return nil, s.classified(cur.op(), s.l2Driver, err)
		}
		refused = append(refused, refusal{key: key, w: *cur, report: s.dropped(*cur, err)})
	}
	return refused, nil
}

// flushResult is what one flush did not write.
type flushResult struct {
	// refused is each write L2 refused for good, which the flush dropped. A
	// key can appear more than once: a dropped write, and each write it
	// replaced that L2 refused for good as well.
	refused []refusal
	// failed is every other failure, each carrying a classification: each
	// write it names is waiting again, and a failure to take the flush lock
	// names none.
	failed []error
	// untaken is whether the flush ended waiting for the flush lock, having
	// taken nothing: failed holds the caller's context error.
	untaken bool
}

// and is r and then o: what two flushes one call made did not write.
func (r flushResult) and(o flushResult) flushResult {
	return flushResult{
		refused: append(r.refused, o.refused...),
		failed:  append(r.failed, o.failed...),
		untaken: r.untaken || o.untaken,
	}
}

// refusal is one write the flush dropped, and what it reports about it.
type refusal struct {
	key    string
	w      pendingWrite
	report error
}

// err is everything the flush reports, with unserved, the failure of the
// removals from L1 that followed it ([Store.unserve]).
//
// The order decides the classification a caller reads from the joined error,
// which is the first classification in it: the error model's readers,
// [iqkvs.IsRetryable], [iqkvs.IsAmbiguous] and the wrappers' reading of a
// kind, walk a joined error's branches in order and take the first that
// carries an [iqkvs.OpError]. Every part carries one: a drop's report does,
// and a failure of L2's or L1's that had none is given one ([Store.classified]);
// without one it was read past, and the error took the drop's classification.
// refused[first] comes first when first is an index into it, because that is
// the caller's own write, which did not take effect. Then every failure after
// which a retry may still do something: the writes L2 failed to take, which
// are waiting again, and the removals L1 failed to make, which the next flush
// makes again. The other drops come last: put first, they had the error say
// that a retry cannot help, of a flush after which a retry could still write
// what was waiting or take a dropped write out of L1.
func (r flushResult) err(first int, unserved error) error {
	errs := make([]error, 0, len(r.refused)+len(r.failed)+1)
	if first >= 0 {
		errs = append(errs, r.refused[first].report)
	}
	errs = append(errs, r.failed...)
	errs = append(errs, unserved)
	for i, f := range r.refused {
		if i != first {
			errs = append(errs, f.report)
		}
	}
	return join(errs...)
}

// refusedForGood reports whether L2's failure to take a write is a refusal of
// the write that its driver says retrying cannot help.
//
// Anything else leaves the write waiting for the next flush: a timeout, an L2
// that could not be reached or is closed, a conflict or a corrupt value, a
// refusal whose retry class is not never, as one from a store full for now
// is, a failure classified unknown or classified by nothing, and one that
// says the write may have taken effect. Unknown is left waiting even where the retry
// class is never, because unknown is the kind a driver gives a failure it
// does not recognise, and never is the class [driverutil.Classify] and the
// drivers that classify for themselves give it then, which says nothing about
// this write: dropping on it would drop writes on any failure a driver did not
// anticipate, those that clear included.
func refusedForGood(err error) bool {
	var opErr *iqkvs.OpError
	if errors.As(err, &opErr) {
		if opErr.Ambiguous || opErr.Retry != iqkvs.RetryNever {
			return false
		}
		switch opErr.Kind {
		case iqkvs.KindInvalid, iqkvs.KindUnsupported, iqkvs.KindInternal, iqkvs.KindCapacity:
			return true
		default:
			return false
		}
	}
	switch errkind.Of(err) {
	case iqkvs.KindInvalid, iqkvs.KindUnsupported:
		return true
	default:
		return false
	}
}

// dropped is what a flush reports about a waiting write L2 refused for good:
// the write's own operation, a write that did not take effect, and L2's
// refusal, and, where the write had let go of earlier ones to keep its key
// within the limit ([pendingWrite.shed]), that those were lost with it. Not
// the key, which an error never carries.
func (s *Store) dropped(w pendingWrite, err error) error {
	what := "a waiting write L2 refused was dropped at the flush"
	if w.shed {
		what += ", and earlier waiting writes of the key, let go to keep it within the write-back limit, were lost with it"
	}
	return driverutil.Wrap(w.op(), s.desc.Driver, fmt.Errorf("%s: %w", what, err),
		driverutil.Classification{Kind: errkind.Of(err), Retry: iqkvs.RetryNever})
}

// classified is a failure of a tier's, to a write the flush sent, to the
// removal from L1 that follows a drop, or to the Flush of L2's own buffers
// that [Store.Flush] makes after a flush that dropped writes, as it is
// reported beside the drops' reports: as it was where it carries an
// [iqkvs.OpError], and otherwise wrapped in one naming op and the tier's
// driver, as a driver classifies what it cannot recognise
// ([driverutil.Classify]): the kind of a context's error or of a network
// failure, or else the kind the error model gives its sentinel, and, because
// the request was sent, one that may have taken effect, with the retry class
// that goes with that. Joined unclassified, it was read past, and the error
// took the classification of a drop's report beside it.
func (s *Store) classified(op iqkvs.Operation, driver string, err error) error {
	if errors.As(err, new(*iqkvs.OpError)) {
		return err
	}
	c := driverutil.Classify(err, true, true)
	if c.Kind == iqkvs.KindUnknown {
		c.Kind = errkind.Of(err)
	}
	c.Retry, c.Ambiguous = iqkvs.RetryUnsafe, true
	return driverutil.Wrap(op, driver, err, c)
}

// unserve takes each write a flush dropped out of L1, under the key's lock,
// so that the key reads as L2 has it, which is the write the dropped one
// replaced where the flush wrote that in its place, and makes again each
// removal L1 failed to make before. A write of the key recorded since is what
// L1 now holds for it, and is left alone.
//
// The removal counts as a change, so that a fill that read L2 before it does
// not land after it. It is made under [Store.removalContext] and not under
// the caller's context: made under a context that had ended during the flush,
// as a deadline does while the flush makes its round trips, L1's Delete
// failed, nothing made it again because the write was no longer waiting, and
// L1 went on serving the dropped value after later flushes as well. A failure
// is returned, because an entry that could not be removed goes on being
// served, and the key is kept, so that the next flush makes the removal again
// ([Store.unserveHeld]).
func (s *Store) unserve(ctx context.Context, refused []refusal) error {
	keys := s.toUnserve(refused)
	if len(keys) == 0 {
		return nil
	}
	rctx, cancel := s.removalContext(ctx)
	defer cancel()
	errs := make([]error, 0, len(keys))
	for _, key := range keys {
		st := s.keys.of(key)
		st.mu.Lock()
		errs = append(errs, s.unserveHeld(rctx, key))
		st.changed()
		st.mu.Unlock()
	}
	s.dropsDecided(refused)
	return join(errs...)
}

// toUnserve is the keys [Store.unserve] takes out of L1: those of the writes
// the flush dropped, and those whose removal L1 failed to make before, which
// it takes from the record of them, each once.
//
// Each once by a set and not by searching the keys gathered so far. It holds
// mu, which every write-back write, every read that asks whether a write is
// waiting and Pending take, and a search made the time it held mu grow with
// the square of the writes a flush dropped, which nothing bounds: a flush
// that dropped forty thousand held every write-back write out for seconds.
func (s *Store) toUnserve(refused []refusal) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(refused)+len(s.unserving))
	seen := make(map[string]struct{}, len(refused)+len(s.unserving))
	add := func(key string) {
		if _, dup := seen[key]; !dup {
			seen[key] = struct{}{}
			keys = append(keys, key)
		}
	}
	for _, f := range refused {
		add(f.key)
	}
	for key := range s.unserving {
		add(key)
	}
	clear(s.unserving)
	return keys
}

// unserveHeld is [Store.unserve]'s removal of one key, for a caller that
// holds the key's lock and counts the change.
//
// A key whose removal fails is recorded, and the next flush makes it again,
// until L1 makes it or a write of the key is waiting, which L1 then holds for
// it. Until then L1 may go on serving the dropped value.
func (s *Store) unserveHeld(ctx context.Context, key string) error {
	if _, waiting := s.pendingFor(key); waiting {
		return nil
	}
	if err := s.l1.Delete(ctx, key); err != nil {
		s.mu.Lock()
		if s.unserving == nil {
			s.unserving = map[string]struct{}{}
		}
		s.unserving[key] = struct{}{}
		s.mu.Unlock()
		return s.classified(iqkvs.OpDelete, s.l1Driver, err)
	}
	return nil
}

// removalContext is the context a dropped write is taken out of L1 under: the
// caller's values without its cancellation or deadline, bounded by the fill
// timeout, so that a caller whose context has ended does not leave the value
// in L1, and an L1 that does not answer does not hold the key's lock for
// longer than a fill may take.
func (s *Store) removalContext(ctx context.Context) (context.Context, context.CancelFunc) {
	parent := context.Background()
	if ctx != nil {
		parent = context.WithoutCancel(ctx)
	}
	return context.WithTimeout(parent, s.opts.FillTimeout)
}

// lockFlush takes the lock one flush holds at a time. Or, having taken and
// discarded nothing, it refuses a nil context as an invalid argument, and
// returns the caller's context error if that context has ended or ends while
// another caller's flush holds the lock.
//
// A mutex here made every operation that flushes wait for another caller's
// flush however long it took, a caller whose context was cancelled before the
// call included, and return that context's error only once the other flush had
// ended. The context error is wrapped as the error model says, with op as the
// operation: the flush for a flush, and Clear for Clear.
//
// A nil context is refused here because this is the first thing that asks it
// anything in Clear, under every policy, and in every operation that flushes
// first under write-back; asked whether it had ended, it panicked.
func (s *Store) lockFlush(ctx context.Context, op iqkvs.Operation) error {
	if ctx == nil {
		return driverutil.Invalid(op, s.desc.Driver, iqkvs.ErrInvalidArgument)
	}
	if err := ctx.Err(); err != nil {
		return s.interrupted(op, err)
	}
	select {
	case s.flushing <- struct{}{}:
		return nil
	case <-ctx.Done():
		return s.interrupted(op, ctx.Err())
	}
}

// unlockFlush releases what lockFlush took.
func (s *Store) unlockFlush() { <-s.flushing }

// interrupted reports a caller's context ending before, or while, it waited
// for the lock a flush and a Clear take.
//
// The flush or the Clear whose wait ended has taken nothing and sent nothing
// to either tier, so the error says nothing was applied: not ambiguous. The
// call it belongs to may have done something first. A write that flushes,
// because it reached the limit or recorded itself once Close had begun, has
// written L1 and been recorded as waiting, and [Store.writeBack] reports that
// as a write that may have taken effect. A DeletePrefix over an L1 that
// cannot delete by prefix may have made its first flush, of writes made
// before it began, and has deleted nothing.
func (s *Store) interrupted(op iqkvs.Operation, err error) error {
	return driverutil.Wrap(op, s.desc.Driver, err, driverutil.Classify(err, false, false))
}

// flushWrite is the flush's write of one waiting write to L2.
//
// A write with an expiry is given what is left of it on the tier's clock,
// counted from the deadline its acknowledgement set, and a delete when nothing
// is left. Given its whole expiry, it was kept by L2 for as long after the
// flush as the caller had asked for after the write, and a read found it once
// L1's copy had expired, or in place of the value it replaced when its expiry
// had passed before the flush. L2 then measures what it was given on its own
// clock.
func (s *Store) flushWrite(ctx context.Context, key string, w pendingWrite) error {
	if !w.deadline.IsZero() {
		left := w.deadline.Sub(s.clock.Now())
		if left <= 0 {
			return s.l2.Delete(ctx, key)
		}
		w.ttl = left
	}
	return s.writeL2(ctx, key, w)
}

// writeL2 applies one pending write.
func (s *Store) writeL2(ctx context.Context, key string, w pendingWrite) error {
	switch {
	case w.deleted:
		return s.l2.Delete(ctx, key)
	case w.hasTTL:
		tw, ok := s.l2f.TTLWriter()
		if !ok {
			return s.unsupported(iqkvs.OpSet)
		}
		// Through the TTL writer even where the expiry is zero or negative,
		// so that L2 refuses it. A wrapper that turned an invalid expiry into
		// a plain Set would store for ever what the caller asked to have
		// expire, and would return no error saying so.
		return tw.SetTTL(ctx, key, w.value, w.ttl)
	default:
		return s.l2.Set(ctx, key, w.value)
	}
}

// writeBack is the write path under [WriteBack]: L1 takes it and L2 hears about
// it later.
func (s *Store) writeBack(ctx context.Context, key string, w pendingWrite) error {
	if w.hasTTL && w.ttl <= 0 {
		// Refused before anything is written, by asking L2 what it thinks of
		// the expiry. Under every other policy L2 refuses this on the way
		// past; here nothing would reach L2 until the flush, and a write
		// acknowledged now and refused at a flush nobody is watching is the
		// worst of both.
		tw, ok := s.l2f.TTLWriter()
		if !ok {
			return s.unsupported(iqkvs.OpSet)
		}
		return tw.SetTTL(ctx, key, w.value, w.ttl)
	}
	if err := s.refuseWhatL2CannotHold(key, w); err != nil {
		return err
	}

	l1w, ok := s.l1f.TTLWriter()
	if w.ttl > 0 && !ok {
		return s.unsupported(iqkvs.OpSet)
	}

	first, firstUnserved, err := s.makeRoomFor(ctx, key, w)
	if err != nil {
		return err
	}
	seq, mustFlush, err := s.holdInL1(ctx, key, w, l1w)
	if err != nil {
		// Under every other policy an L1 failure is survivable because L2 has
		// the write. Here L1 is where the write was going, so a failure is the
		// write failing, and what the flush made first reported comes after.
		return join(err, first.err(-1, firstUnserved))
	}
	if !mustFlush {
		return s.heldButNotFlushed(w, first, firstUnserved)
	}
	r := s.flush(ctx)
	unserved := join(firstUnserved, s.unserve(ctx, r.refused))
	r = first.and(r)
	for i, f := range r.refused {
		if f.key == key && f.w.seq == seq {
			// This flush dropped this very write, so it did not take effect,
			// and its report comes first, so that the error says so. By the
			// number and not the key: a newer write of the key that replaced
			// this one before the flush took it is another write, and a flush
			// that drops that one writes this one in its place.
			return r.err(i, unserved)
		}
	}
	return s.heldButNotFlushed(w, r, unserved)
}

// makeRoomFor is the flush a write-back write makes before it is written
// anywhere, where its key already keeps as many waiting writes as it may
// (Store.keep), and what that flush did not write, with the failure of the
// removals from L1 that followed it; see [Store.unserve].
//
// The flush writes the key's waiting writes to L2, so that the write keeps
// them behind it only where L2 failed to take them for now; recorded without
// it, the write let the oldest go ([Store.recordPending]), and a key written
// more times than the limit while a flush was in progress, which the counted
// writes' own flushes wait for, lost that one where L2 then refused for good
// every write the key kept. Where the flush fails to write the key, the write
// is made all the same and the oldest is let go: refusing it would leave a key
// L2 fails to take for now no way to be written again, smaller or as a
// delete, which L2 may take. What the flush reports goes to this write's
// caller, with the write's own flush's, if it makes one ([Store.writeBack]).
//
// A write whose context ends while it waits for another caller's flush is not
// made, and its error says so: not ambiguous, the kind of its context's end.
func (s *Store) makeRoomFor(ctx context.Context, key string, w pendingWrite) (r flushResult, unserved, err error) {
	s.mu.Lock()
	full := s.pending[key].n >= s.keep
	s.mu.Unlock()
	if !full {
		return flushResult{}, nil, nil
	}
	r = s.flush(ctx)
	if r.untaken {
		return flushResult{}, nil, driverutil.Wrap(w.op(), s.desc.Driver,
			fmt.Errorf("the key keeps as many waiting writes as the write-back limit, "+
				"and this write was not made while it waited for the flush in progress: %w", r.failed[0]),
			driverutil.Classify(r.failed[0], false, false))
	}
	return r, s.unserve(ctx, r.refused), nil
}

// refuseWhatL2CannotHold refuses, before it is acknowledged, a write-back
// write that L2's descriptor says L2 refuses: a key beyond the key limit L2
// publishes, or empty where L2 offers no empty key ([iqkvs.CapEmptyKey]), in
// a value written or in a delete; a value beyond the value limit L2
// publishes; an expiry longer than the longest L2 publishes
// ([iqkvs.TTLDescriptor.Max]); or an expiry where L2 takes none.
//
// Acknowledged, such a write was refused at the flush: where L2 refused it
// for good the flush dropped it and reported it to whichever call made that
// flush, an unrelated operation included, and otherwise every later flush
// failed with L2's error, and so did every operation that flushes before it
// asks L2. A refusal L2's descriptor does not predict is left to the flush;
// see [Store.flush]. An L2 that takes a delete its descriptor says it
// refuses, as the memory engine takes a delete of a key beyond its key limit,
// is refused here where write-through passes the delete on and it succeeds.
func (s *Store) refuseWhatL2CannotHold(key string, w pendingWrite) error {
	if w.deleted {
		return driverutil.ValidateKey(iqkvs.OpDelete, s.l2Driver, key, s.l2Limits, s.l2EmptyKey)
	}
	if w.hasTTL {
		if _, ok := s.l2f.TTLWriter(); !ok {
			return s.unsupported(iqkvs.OpSet)
		}
	}
	if err := driverutil.ValidateKey(iqkvs.OpSet, s.l2Driver, key, s.l2Limits, s.l2EmptyKey); err != nil {
		return err
	}
	if err := driverutil.ValidateValue(iqkvs.OpSet, s.l2Driver, w.value, s.l2Limits); err != nil {
		return err
	}
	if w.hasTTL && s.l2TTLMax > 0 && w.ttl > s.l2TTLMax {
		return driverutil.Invalid(iqkvs.OpSet, s.l2Driver, iqkvs.ErrInvalidTTL)
	}
	return nil
}

// heldButNotFlushed is the error of a write-back write that has been written
// to L1 and recorded as waiting, and whose flush then reported something
// other than dropping this write: L2 failed to take some of what the flush
// sent or refused other writes for good, L1 failed to take a write the flush
// dropped out, or the caller's context ended while the flush waited for
// another caller's. Nil when the flush reported nothing.
//
// Ambiguous, as the error model has a write that may have taken effect say,
// because this one has. It was written to L1 and recorded as waiting, where a
// read through this store finds it, and from then on it fares as any waiting
// write does. L2 has it already, or has it once the flush in progress that took
// it has written it, or it waits for a later flush, which writes it there if L2
// accepts it and drops it if L2 refuses it for good. A read that finds it gone
// from L1 forgets it (see [Store.forgetPending]), unless its expiry has passed
// on the tier's clock or is no further ahead than the expiry resolution L1
// publishes, when a delete of the key waits in its place (see
// [Store.expirePending]). And a newer write of the key replaces it. Where that
// was before the flush took what was waiting, the flush may have dropped newer
// writes. Where it dropped every write of the key newer than this one, it wrote
// to L2 in their place the newest of the key's older waiting writes that L2
// took, which is this one unless a read's delete for an expiry waited between
// them, and took the key out of L1 ([Store.unserve]), unless L2 refused this
// one for good as well, when this one's error says that it did not take effect
// ([Store.writeBack]). Where the key was given more writes than it keeps while
// flushes failed to write it, this one may have been let go
// ([Store.recordPending]), and is lost where the flush drops every write the
// key kept, which its report says. A caller told that its write did
// not happen would otherwise be told something untrue, and a write's error that
// is not ambiguous says that. So would one that said L2 had the write. The
// retry class is the one for a write that may have been applied: unsafe for
// anything that is not idempotent.
//
// The kind is that of the first failure the flush reports ([flushResult.err]),
// which always carries one. Where the flush failed in no way but dropping
// other writes, it is a conflict, as it is for an operation whose flush did
// nothing worse ([Store.settled]), with [iqkvs.ErrConflict] ahead of the
// reports: taken from the first report, it was the other write's refusal, so
// a caller reading the kind was told that its own valid write was invalid.
// The reports stay reachable, their sentinels included, so a caller reads
// the kind and [iqkvs.IsAmbiguous] rather than matching a sentinel.
//
// The exception is a write the flush dropped because L2 refused it for good,
// which [Store.writeBack] reports as not having taken effect when it is the
// caller's own.
func (s *Store) heldButNotFlushed(w pendingWrite, r flushResult, unserved error) error {
	err := r.err(-1, unserved)
	if err == nil {
		return nil
	}
	kind := errkind.Of(err)
	if len(r.failed) == 0 && unserved == nil {
		kind = iqkvs.KindConflict
		err = fmt.Errorf("%w: the flush this write made dropped other waiting writes that L2 refused: %w",
			iqkvs.ErrConflict, err)
	}
	return driverutil.Wrap(w.op(), s.desc.Driver, err, driverutil.Classification{
		Kind:      kind,
		Retry:     iqkvs.RetryUnsafe,
		Ambiguous: true,
	})
}

// holdInL1 writes a write-back write to L1 and records it as waiting, both
// under the key's lock.
//
// Together, because a fill or an expiry call that changed the key's L1 entry
// between the two would leave the pending map saying the write is waiting for
// a value L1 does not have, and a read would then take the write to be gone.
// The flush, if one is due, is the caller's, outside the lock: it is an L2
// round trip per waiting key.
func (s *Store) holdInL1(ctx context.Context, key string, w pendingWrite, l1w iqkvs.TTLWriter) (seq uint64, mustFlush bool, err error) {
	st := s.keys.of(key)
	st.mu.Lock()
	defer st.mu.Unlock()
	// Counted whether or not the write succeeds, because a write L1 refused
	// may still have changed the entry, and a fill skipped for nothing costs
	// one refill.
	defer st.changed()

	if w.ttl > 0 {
		// Taken before L1 is written, so that on a clock L1 shares the
		// deadline is no later than L1's own expiry: a read that finds the
		// value gone from L1 then finds the deadline passed, and does not
		// take an expired write for one that was evicted.
		w.deadline = s.clock.Now().Add(w.ttl)
	}

	switch {
	case w.deleted:
		err = s.l1.Delete(ctx, key)
	case w.ttl > 0:
		// The caller's expiry and not the bound. Everywhere else in this
		// wrapper an L1 entry is a copy and bounding it costs a refill; here
		// a read before the flush that finds it gone takes the write to be
		// gone and forgets it, so shortening its life would discard a write
		// this store has acknowledged.
		err = l1w.SetTTL(ctx, key, w.value, w.ttl)
	default:
		err = s.l1.Set(ctx, key, w.value)
	}
	if err != nil {
		return 0, false, err
	}

	// The value is copied because the caller owns theirs and this one outlives
	// the call: a caller who reuses their buffer would otherwise change what
	// this store later writes to L2.
	if !w.deleted {
		w.value = append([]byte(nil), w.value...)
	}
	seq, mustFlush = s.recordPending(key, w)
	return seq, mustFlush, nil
}

// pendingFor reports what write-back is holding for a key: its newest write
// that L2 does not have yet, whether it is waiting or is being written by the
// flush in progress.
//
// Under write-back the pending map is part of this store's state rather than a
// buffer beside it: a key deleted through this store is gone from L1 and still
// in L2, so a read that fell through to L2 without asking here would serve the
// value the caller had just deleted.
func (s *Store) pendingFor(key string) (pendingWrite, bool) {
	if s.opts.Write != WriteBack {
		return pendingWrite{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if w, ok := s.pending[key]; ok {
		return w, true
	}
	w, ok := s.inflight[key]
	return w, ok
}

// readWaiting answers a read of a key write-back is holding a write for, which
// L2 cannot answer, and reports answered false when it is holding none.
//
// A waiting delete is absent. A waiting value is what L1 has, and L1 is asked
// again, under the key's lock, rather than the read that sent the caller here
// being taken as the answer. That read may have missed before a write that
// was being made put the value in L1, or it may have failed, or, for Exists,
// there may have been no read of L1 at all because L1 cannot answer Exists;
// taking any of those as L1 having lost the value forgot a write L1 still had,
// and the flush left it out. Under the lock no write-back write of the key is
// between its L1 write and its record in the pending map, so what L1 says now
// is about the waiting write.
//
// If L1 does not have it and it has a deadline no further ahead on the tier's
// clock than the expiry resolution L1 publishes, it has expired rather than
// gone: the key is absent, and a delete of the key waits in its place, so that
// the next flush removes what L2 holds, including what a flush in progress
// that had taken the write gives L2, unless that flush drops the write (see
// [Store.expirePending]). The resolution is allowed for because an L1 whose
// clock reading lags by up to it, as a coarse clock's does, can stamp the
// write's expiry up to that much early and so expire it that much before the
// deadline the tier took. Otherwise, if L1 does not have it, it has gone, and
// it is forgotten, unless the flush in progress has already taken it, which
// will write it to L2 whatever this read decides, or a Clear in progress has,
// which puts it back to wait again if L2's Clear fails; either way the read is
// answered absent and L1 is not filled. If L1 fails to say, the failure is
// returned and the write kept.
//
// Whether anything is waiting is asked once without the lock first, and a key
// with nothing waiting is answered false there. Most reads that miss L1 are of
// such a key, and taking the lock for them made each wait for any L1 round
// trip made under its stripe, and for the whole of a DeletePrefix that holds
// every stripe. A write that records itself after that first look is one this
// read began before: the read may answer with what L2 had, as a read that
// overlapped a write may, and the fill it starts either writes before the
// write, which holds the key's lock until it has replaced that value and
// recorded itself, or finds the stripe's count moved and does not write.
func (s *Store) readWaiting(ctx context.Context, st *stripe, key string) (value []byte, found, answered bool, err error) {
	if _, waiting := s.pendingFor(key); !waiting {
		return nil, false, false, nil
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	w, waiting := s.pendingFor(key)
	switch {
	case !waiting:
		return nil, false, false, nil
	case w.deleted:
		return nil, false, true, nil
	}
	value, found, err = s.l1.Get(ctx, key)
	switch {
	case err != nil:
		return nil, false, true, err
	case found:
		return value, true, true, nil
	case w.expiredBy(s.clock.Now().Add(s.l1Resolution)):
		s.expirePending(key, w.seq)
		return nil, false, true, nil
	}
	s.forgetPending(key)
	return nil, false, true, nil
}

// expiredBy reports whether a write with an expiry has reached its deadline.
func (w pendingWrite) expiredBy(now time.Time) bool {
	return !w.deadline.IsZero() && !now.Before(w.deadline)
}

// expirePending records a waiting delete of a key whose waiting write's
// expiry has passed, for a read that holds the key's lock and found L1
// without it.
//
// Forgotten, as a write L1 lost is, the write left the key to be read from
// L2, which still held the value the write had replaced: the read after the
// one that forgot it returned that value, and the flush left it in L2. As a
// delete, the key reads as absent without L1 being asked again, and the flush
// removes the replaced value from L2.
//
// The delete is recorded whether the write is waiting or the flush in
// progress has taken it. That flush may already have worked out what is left
// of the expiry, or may do so on a clock reading just short of the deadline
// when L1 expired the write within its resolution, and then gives L2 the
// value with what it found left; left to it, the key read as absent and then,
// once that flush had written it, as present again. The delete waiting behind
// it keeps the key absent and removes the value from L2 at the next flush.
// The read holds the key's lock, so no newer write of the key can have been
// recorded since it looked.
//
// The delete carries the number of the write it stands for, of, so that a
// flush that drops that write because L2 refused it for good takes the delete
// away with it ([Store.written]), and none is recorded where that flush has
// already dropped the write: the write did not take effect, so neither does
// its expiry, and the key reads as L2 has it.
func (s *Store) expirePending(key string, of uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, dropped := s.dropping[of]; dropped {
		return
	}
	// The write that expired, and what it kept, go if they are waiting: it
	// replaced them, and took effect before it expired. A key with nothing
	// waiting counts once more against the limit, as a key did when the
	// limit counted keys.
	if _, waiting := s.pending[key]; !waiting {
		s.counted++
	}
	s.pending[key] = pendingWrite{deleted: true, expiryOf: of, n: 1}
}

// forgetPending drops a write that L1 no longer has.
//
// Under write-back L1 holds a write until the flush, so a waiting write that
// L1 no longer has is taken to have gone. It must not then be flushed to L2,
// because writing it there would resurrect a value the store has stopped
// having, and it must not be reported as present, because it is not. Only a
// read decides this, in readWaiting, after asking L1 again under the key's
// lock. A waiting write that nothing reads before a flush takes it is flushed
// whether L1 still has it or not.
//
// What can still take a waiting write out of L1, or lose it, is one of these,
// and each is the caller's own doing or is in the descriptor:
//
//   - its expiry, which the caller set, where L1's clock has advanced
//     further than the tier's since the write, by more than the resolution
//     L1 publishes; once the deadline has passed on the tier's clock, or is
//     no further ahead than that resolution, the write is not forgotten and
//     a delete of the key waits in its place (see [Store.expirePending]);
//   - [Store.Invalidate] of the key, a Clear that overlapped the write, or a
//     DeletePrefix of a prefix the key is under that overlapped it over an L1
//     that deletes by prefix, each of which the caller asked for;
//   - L1 evicting it, which the tier's retention allows for wherever L1's
//     does, because under this policy retention is the weaker of the two
//     tiers';
//   - an invalidation feed, L2's watch among them, which makes retention
//     may-evict whatever the tiers promise;
//   - L1 losing what it held, which the tier's durability, the weaker of the
//     two tiers' and no better than this process, states;
//   - L2 refusing it for good at a flush, which drops it, takes it out of L1,
//     or has a later flush do so where L1 fails to ([Store.unserve]), and
//     reports it from that flush ([Store.flush]), and which the notes state;
//     the newest of the writes it replaced while they waited that L2 takes
//     is written to L2 in its place ([Store.flushKey]);
//   - newer writes of its key, more than the limit of them, made while
//     flushes failed to write the key for now, which let it go to keep the
//     key within the limit ([Store.recordPending]), where L2 then refuses
//     for good every write the key kept: the flush drops them all, and this
//     one is lost, which the last drop's report and the notes state.
//
// A fill and an expiry call leave a waiting write alone, and a DeletePrefix
// over an L1 that cannot delete by prefix, which empties L1, holds write-back
// writes out from its second flush to emptying L1.
//
// The writes it kept are forgotten with it: it replaced them, and a read found
// it until L1 lost it.
func (s *Store) forgetPending(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.pending, key)
}

// settle writes out what write-back is holding, for the operations that ask L2
// about the whole store or about a key's expiry; op is the operation that
// asks. [Store.Flush] makes its own flush, because it reports a drop
// differently.
//
// A scan of L2 cannot see a write that is still in L1, and neither can a watch
// registered after it; an expiry L2 reports or changes is not the expiry of a
// write L2 has not had. The alternative to flushing first is an enumeration
// that omits the caller's own writes, which is not an enumeration of this
// store.
//
// An operation whose flush failed has not run and returns the failure; see
// [Store.settled].
func (s *Store) settle(ctx context.Context, op iqkvs.Operation) error {
	if s.opts.Write != WriteBack {
		return nil
	}
	r := s.flush(ctx)
	return s.settled(op, r, s.unserve(ctx, r.refused))
}

// settled is the error of an operation other than Flush that flushed before
// it asked L2, given what the flush reported and what the removals from L1
// that followed it did; nil means the operation may go on.
//
// A flush that failed to write something, or whose removals from L1 failed,
// is returned as it is: what the operation would ask L2 about is not yet
// there, or L1 is serving a value L2 does not have, so the operation does not
// run, and a retry may succeed once the flush does.
//
// A flush that did nothing worse than drop writes L2 refused for good has
// written everything else it took, and in each dropped write's place the
// newest of the writes that one replaced while they waited that L2 takes
// ([Store.flushKey]), so L2 holds what it would have held had each dropped
// write been refused when it was made, as under write-through. So the
// operation could run; it returns
// instead, so that the drop is reported to the caller whose flush made it. It
// returned the drop's report as its own error, which named another write's
// operation and said that a retry cannot help, when the same call made again
// at once ran, because the drop is not repeated. So it says that this
// operation did not run and may be retried at once, with the drop's report
// under it: its own operation, not ambiguous, retry immediate, and a
// conflict, the kind of a failed condition that is not the backend's trouble,
// which is that the flush made first wrote everything it took.
func (s *Store) settled(op iqkvs.Operation, r flushResult, unserved error) error {
	err := r.err(-1, unserved)
	if err == nil || len(r.failed) > 0 || unserved != nil {
		return err
	}
	return driverutil.Wrap(op, s.desc.Driver,
		fmt.Errorf("%w: the flush made first dropped a waiting write L2 refused, and this did not run: %w",
			iqkvs.ErrConflict, err),
		driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate})
}

// Pending is how many keys have an acknowledged write that L2 has not yet
// acknowledged, those a flush or a Clear in progress has taken included.
//
// It counts the writes waiting for a flush, those the flush in progress has
// taken and not yet written, and those a Clear in progress has taken while
// L2 is being cleared. It is zero under every policy but [WriteBack]. Under
// that one it is the size of what this store would lose if the process ended
// now, counting as lost a write the flush has sent to L2 and L2 has not yet
// answered.
func (s *Store) Pending() int {
	if s.opts.Write != WriteBack {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(s.pending)
	for key := range s.inflight {
		if _, again := s.pending[key]; !again {
			n++
		}
	}
	return n
}

// This file is the lock a key's L1 entry is changed under.
//
// A read that misses L1 fills it with what L2 returned, and anything that
// changes the key's L1 entry while L2 is being read makes that value older
// than what L1 should hold: a write through the store, a removal after an
// operation on L2, an invalidation. A fill that landed after the change put
// the older value back, and L1 served it until the entry went. Under
// write-back it was worse, because until the flush L1's copy of a write is
// what a read consults about it: the fill wrote over a waiting write, a
// removal took one out, and the pending map then said the write was waiting
// for a value L1 did not have, so a read took it to be gone.
//
// So a change this store makes to one key's L1 entry is made under a lock for
// the key, and every such change but a fill is counted. A read takes the count
// before it looks at L1, and the fill it starts writes L1 only if, under the
// lock, the count has not moved and write-back is holding no write for the key;
// a read that joins a fill another read began takes what the fill read only if
// its own count is no higher than that read's (see [Store.fillFromL2]);
// GetAndTouch takes the count before it flushes what write-back is holding, and
// so before it asks L2, and refills L1 on the same terms. A write-through write
// takes the count before it writes L2, and copies its value into L1 only if,
// under the lock, the count has not moved; where it has, a change to the key
// may have been made after the write reached L2, and the write takes the key
// out of L1 instead (see [Store.copyToL1]). A write-back write holds the lock
// from its L1 write to its record in the pending map, and a read that finds a
// write waiting asks L1 again under it.
//
// A change to L1 for keys nobody can name, emptying it or deleting a prefix
// from it, takes no key's lock for the change itself. It counts a change in
// every stripe first (changedEach), or, for a write-back DeletePrefix over an
// L1 that cannot delete by prefix, holds every stripe and counts each as it
// lets go (lockAll and unlockChangedAll).
//
// The locks are striped rather than one for the store, so that a change to one
// key waits on another's L1 round trip only when their keys share a stripe.
// The changes to keys nobody can name are the exception: changedEach waits for
// each stripe in turn, and that write-back DeletePrefix holds every stripe
// while it runs, so that every change to L1 waits for it.

// stripeCount is how many locks the keys share. A power of two, so that a hash
// picks one with a mask.
const stripeCount = 256

// stripe is one lock and a count of the L1 changes made under it.
type stripe struct {
	mu sync.Mutex
	// changes counts the changes to L1 made under mu, for any key in the
	// stripe. It is written under mu and read without it: a read of L1
	// takes it before it looks, and the fill that read starts compares it
	// under mu before writing, so a change made in between is seen; a
	// write-through write takes it before it writes L2, and compares it
	// under mu before copying its value into L1.
	changes atomic.Uint64
}

// changed records a change to L1 for a key in the stripe. The caller holds mu
// and calls it once the change is made, just before releasing mu: a read that
// took the count while the change was being made then sees it move.
func (st *stripe) changed() { st.changes.Add(1) }

// keyLocks is the stripes and the seed that spreads keys over them.
type keyLocks struct {
	seed    maphash.Seed
	stripes [stripeCount]stripe
}

func newKeyLocks() *keyLocks {
	return &keyLocks{seed: maphash.MakeSeed()}
}

// of is the stripe key belongs to.
func (k *keyLocks) of(key string) *stripe {
	return &k.stripes[maphash.String(k.seed, key)&(stripeCount-1)]
}

// lockAll takes every stripe's lock, in order, so that two callers of it
// cannot each hold what the other waits for. A caller holds all of them to
// change L1 for keys it cannot name one by one.
func (k *keyLocks) lockAll() {
	for i := range k.stripes {
		k.stripes[i].mu.Lock()
	}
}

// changedEach counts a change in every stripe, taking each stripe's lock in
// turn rather than all of them at once.
//
// It is for a change to L1 for keys nobody can name, made after it: a fill that
// has already checked the count holds its stripe's lock until it has written,
// so it writes before the count moves and before the change, and one that
// checks afterwards sees the count moved.
func (k *keyLocks) changedEach() {
	for i := range k.stripes {
		st := &k.stripes[i]
		st.mu.Lock()
		st.changed()
		st.mu.Unlock()
	}
}

// unlockChangedAll counts a change in every stripe and releases what lockAll
// took.
func (k *keyLocks) unlockChangedAll() {
	for i := range k.stripes {
		k.stripes[i].changed()
		k.stripes[i].mu.Unlock()
	}
}

// This file is the four invalidation mechanisms and the L1 bookkeeping they
// share.
//
// the wrapper contract names four: an L2 watch, a backend that pushes its own
// invalidations such as Redis client tracking, an explicit call, and a bounded
// L1 TTL. Three of them arrive here through one seam, because what this wrapper
// does with an invalidation is the same whichever of them produced it, and the
// fourth needs nothing from anybody: a bounded L1 entry is wrong for at most
// that long.
//
// None of the four is both exact and synchronous, which is why the descriptor
// never claims better than eventual. A watch reports a change after L2 made it;
// a push arrives after the backend sent it; an explicit call happens when the
// caller gets round to it; and a bound expires when it expires.

// Invalidate removes keys from L1, so that the next read of each of them is
// answered by L2.
//
// This is the explicit mechanism, for an application that knows it has changed
// something behind this store's back. It does not touch L2 and it is not a
// delete: a key invalidated here is still in L2 and the next read will find it
// there.
//
// Under [WriteBack] a key whose value is waiting for the flush is the
// exception, because L2 does not have that value. L1 no longer having it is
// taken as the write having gone, as an eviction is, so a read before the
// flush reports the key absent and the flush then leaves the write out. Flush
// first to keep it. The descriptor does not count this against retention, as
// it counts an invalidation feed, because it happens only when the caller
// asks for it.
func (s *Store) Invalidate(ctx context.Context, keys ...string) error {
	if err := s.gate(iqkvs.OpDelete, true); err != nil {
		return err
	}
	var errs []error
	for _, key := range keys {
		if err := s.dropFromL1(ctx, key); err != nil {
			errs = append(errs, err)
		}
	}
	s.invalidations.Add(uint64(len(keys)))
	return errors.Join(errs...)
}

// Invalidations is how many keys have been removed from L1 by any of the
// mechanisms.
//
// It is for a metric and for a test. A tier whose invalidation feed has
// silently stopped shows up here as a number that stops moving while the hit
// rate climbs, which is the shape of a cache serving stale values.
func (s *Store) Invalidations() uint64 { return s.invalidations.Load() }

// startInvalidation runs the feed until Close.
//
// One goroutine, registered before it starts so that Close waits for it rather
// than leaving it to be collected. It runs under this store's own context and
// not any caller's, because a feed belongs to the store.
func (s *Store) startInvalidation() {
	taskGroup := &s.watching
	taskGroup.Add(1)
	go func() {
		defer taskGroup.Done()
		for event, err := range s.opts.Invalidation(s.base) {
			if s.base.Err() != nil {
				return
			}
			if err != nil {
				// A feed that failed has stopped saying what changed, and
				// every L1 entry is now stale for an unknown time. Nothing
				// here can repair that, and a wrapper that silently carried on
				// would be serving a cache nobody is invalidating; what it can
				// do is empty L1, which costs a refill and is correct.
				_ = s.emptyL1()
				continue
			}
			switch event.Type {
			case iqkvs.EventReset, iqkvs.EventLagged, iqkvs.EventResyncRequired:
				// The feed cannot say which keys changed, so every one of them
				// may have.
				_ = s.emptyL1()
			default:
				if event.Key != "" {
					_ = s.dropFromL1(s.base, event.Key)
					s.invalidations.Add(1)
				}
			}
		}
	}()
}

// emptyL1 removes everything from L1, for the events that cannot name a key.
//
// Every key's stripe counts a change first, so that a fill that read L2 before
// whatever made L1 stale does not put what it read back after L1 has been
// emptied; see [keyLocks.changedEach]. An L1 whose feature set offers no Clear
// cannot be emptied and is left as it is: Clear is not offered over such an
// L1, nor DeletePrefix unless it deletes by prefix (droppedByPolicy), and a
// feed's notes say what its events leave there.
func (s *Store) emptyL1() error {
	s.keys.changedEach()
	return s.clearL1()
}

// clearL1 empties L1, for a caller that has already counted the change.
//
// A failure is returned, for the reason [Store.dropFromL1] gives: entries that
// could not be removed go on being served. Clear and DeletePrefix return it;
// a feed has nobody to return it to.
func (s *Store) clearL1() error {
	c, ok := s.l1f.Clearer()
	if !ok {
		return nil
	}
	if err := c.Clear(s.base); err != nil {
		return err
	}
	s.invalidations.Add(1)
	return nil
}

// dropFromL1 removes one key from the cache.
//
// A failure is returned rather than swallowed. Everywhere else in this file an
// L1 failure is survivable, because a cache that did not answer costs a round
// trip; here it is the opposite, because an entry that could not be removed is
// an entry that goes on being served.
//
// It is made under the key's lock and counted as a change, so that a fill that
// read L2 before whatever made the entry stale does not put what it read back
// afterwards; see [Store.fillFromL2]. A caller that already holds the key's
// lock deletes from L1 itself.
func (s *Store) dropFromL1(ctx context.Context, key string) error {
	st := s.keys.of(key)
	st.mu.Lock()
	defer st.mu.Unlock()
	defer st.changed()
	return s.l1.Delete(ctx, key)
}

// copyToL1 is write-through's write to L1, made once L2 has the write, under
// the key's lock and counted as a change, so that a fill that read L2 before
// the write does not put the older value over it.
//
// seen is the count of the key's stripe that the write took before it wrote
// L2. Where the count has moved by the time the lock is held, something changed
// the key's L1 entry after this write reached L2: another write's copy or
// removal, an expiry call's removal, Invalidate, a feed's event, a DeletePrefix
// or a Clear. L2 may then hold a newer value than this write's, or none. The
// copy used to be made whatever had changed, and put this write's value over
// what the change left, where L1 served it for as long as it kept it: for ever
// with no bound. So the key is taken out of L1 instead, which leaves nothing
// there to serve. Reads of the key then go to L2 until one fills L1, where a
// fill can be made ([Store.remainingTTL] and [Store.fillL1] say where), or a
// later write copies it there; over an L2 that can give a value an expiry and
// cannot report one, no read fills L1, so that is until the next write whose
// copy is made. A change to another key in the same stripe moves the count
// too, and costs this key the same.
//
// Neither a failure of the copy nor one of the removal is returned: L2 has the
// write, which is what this store's acknowledgement means. Either failure
// leaves L1 holding what it held, which may be the value this write replaced,
// and L1 serves it until it expires or, with no bound, for as long as L1 keeps
// it. L1 refusing the value, as one beyond the value limit L1 publishes, and
// the caller's context ending before L1 is changed, over an L1 that refuses a
// change under an ended context, both do that.
func (s *Store) copyToL1(ctx context.Context, st *stripe, seen uint64, key string, value []byte, ttl time.Duration) {
	st.mu.Lock()
	defer st.mu.Unlock()
	defer st.changed()
	if st.changes.Load() != seen {
		_ = s.l1.Delete(ctx, key)
		return
	}
	s.fillL1(ctx, key, value, ttl)
}

// fillL1 puts a value into the cache, under the bound if there is one.
//
// A failure is counted and not returned. The caller asked for the value rather
// than for it to be cached, so they get it, and the next read of the key tries
// again; a tier that failed a read because its cache was full would be worse
// than no cache at all.
func (s *Store) fillL1(ctx context.Context, key string, value []byte, ttl time.Duration) {
	bounded := s.boundTTL(ttl)
	if bounded > 0 {
		if w, ok := s.l1f.TTLWriter(); ok {
			_ = w.SetTTL(ctx, key, value, bounded)
			return
		}
		// L1 cannot hold an expiry, so it cannot hold a value that has one:
		// caching it without the bound would keep it past the moment it was
		// supposed to stop being served, which is the one thing a bound is for.
		return
	}
	_ = s.l1.Set(ctx, key, value)
}

// boundTTL is the expiry an L1 entry gets: the caller's, the bound, or the
// shorter of the two.
func (s *Store) boundTTL(ttl time.Duration) time.Duration {
	switch {
	case s.opts.L1TTL <= 0:
		return ttl
	case ttl <= 0:
		return s.opts.L1TTL
	default:
		return min(ttl, s.opts.L1TTL)
	}
}

// l1Failed reports whether an L1 error is worth giving up over.
//
// Almost never. L1 is a cache: a read it could not answer is a miss, and a
// write it refused is a value that will be read from L2 next time. What is
// worth giving up over is a request L1 called invalid, because the same request
// is about to be made of L2 and will be just as invalid there.
func l1Failed(err error) bool {
	if err == nil {
		return false
	}
	switch errkind.Of(err) {
	case iqkvs.KindInvalid, iqkvs.KindUnsupported:
		return true
	default:
		return false
	}
}
