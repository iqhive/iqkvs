package tiered

import (
	"context"
	"errors"
	"io"
	"iter"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errkind"
)

// This file routes every operation to the tier it has to run on.
//
// Four shapes repeat. A plain read is answered by L1 and falls through to L2,
// which fills L1 through the single-flight group, where a fill can be made
// ([Store.fillNotes] says where). A plain write follows the write policy. An operation whose result depends on the value being written
// over runs on L2 alone and removes the L1 entry, because an increment served
// by L1 is a lost update and a version token that is not L2's means nothing.
// And an operation over the whole store is L2's, after whatever write-back is
// holding has been flushed, or, for Clear, discarded.
//
// The gate at the top of a forwarded method asks this wrapper's own feature
// set. The lookup inside asks the tier the call is going to, because a feature
// set belongs to one store and this wrapper's own would recurse.

// Get returns the value stored under key, from L1 or from L2 behind it.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.gate(iqkvs.OpGet, true); err != nil {
		return nil, false, err
	}
	s.gets.Add(1)

	// Taken before L1 is asked, so that the fill this read may start can tell
	// whether anything changed the key's L1 entry after the read looked.
	st := s.keys.of(key)
	seen := st.changes.Load()
	value, found, err := s.l1.Get(ctx, key)
	switch {
	case err == nil && found:
		s.l1Hits.Add(1)
		s.hits.Add(1)
		return value, true, nil
	case l1Failed(err):
		s.misses.Add(1)
		return nil, false, err
	}

	// Under write-back a key this store has deleted is gone from L1 and still
	// in L2, and a key it has written may be waiting for the flush. Both are
	// answered here rather than by L2, which has neither.
	if s.opts.Write == WriteBack {
		value, found, answered, err := s.readWaiting(ctx, st, key)
		switch {
		case !answered:
		case err != nil || !found:
			s.misses.Add(1)
			return nil, false, err
		default:
			s.l1Hits.Add(1)
			s.hits.Add(1)
			return value, true, nil
		}
	}

	r, err := s.fillFromL2(ctx, key, st, seen)
	if err != nil {
		return nil, false, err
	}
	if !r.found {
		s.misses.Add(1)
		return nil, false, nil
	}
	s.hits.Add(1)
	return r.value, true, nil
}

// fillFromL2 reads L2 and puts what it finds into L1, once however many callers
// missed on the key at the same time.
//
// The single flight is a correctness requirement rather than an optimisation.
// N concurrent misses on one key that become N L2 reads are N chances to fill
// L1 from N different moments, and the last of them to land is the one L1
// keeps, which is not necessarily the newest.
//
// seen is the count of the key's stripe that the read took before it asked L1.
// The value L2 returned is written to L1 only if that count has not moved and
// write-back is not holding a write for the key, both judged under the key's
// lock. A write made while L2 was being read is newer than what L2 returned,
// and under write-back L1 is where it waits for the flush, so a fill that wrote
// over it would first serve the older value and then, once that entry expired,
// leave the write looking lost. The caller that began the fill still gets
// what L2 returned: the value L2 had when the fill read it.
//
// A caller that joined a fill already in flight gets what the fill produced,
// the value or the failure, only if its own count is no higher than the one
// the fill was begun with. A higher count means that a change to the key's
// stripe was counted after the read that began the fill looked at L1 and
// before this caller did, and the fill's read of L2 may have been made before
// it. A write through or around L1 writes L2 before it counts, and a
// write-back write counts once it is in L1, so a write that returned before
// this caller began has been counted by then; if it was counted after the
// fill began, what the fill read may be the value it replaced, and a failure
// of that read, or the fill's timeout, is no answer about what L2 holds now.
// Such a caller reads L2 once for itself, under its own context, and does not
// fill L1 with what it reads. Given the fill's failure instead, it failed
// where L2 would have answered it. Other keys in the stripe move the count
// too, which costs such a caller a read of L2 and nothing else.
//
// A caller whose own context has ended returns that context's error: the
// single flight releases a caller whose context ends with that error and no
// result, and one whose count has moved must not take a result that arrived
// as its context ended either. It does not read L2 under a context that has
// ended.
func (s *Store) fillFromL2(ctx context.Context, key string, st *stripe, seen uint64) (fill, error) {
	r, _, err := s.fills.Do(ctx, key, s.fillContext, func(fctx context.Context) (fill, error) {
		s.l2Reads.Add(1)
		value, found, err := s.l2.Get(fctx, key)
		if err != nil || !found {
			return fill{seen: seen}, err
		}
		if left, known := s.remainingTTL(fctx, key); known {
			s.fillUnlessChanged(fctx, st, seen, key, value, left)
		}
		return fill{value: value, found: true, seen: seen}, nil
	})
	if seen <= r.seen {
		return r, err
	}
	if cerr := ctx.Err(); cerr != nil {
		return fill{seen: seen}, cerr
	}
	s.l2Reads.Add(1)
	value, found, err := s.l2.Get(ctx, key)
	return fill{value: value, found: found && err == nil, seen: seen}, err
}

// fillUnlessChanged is the fill's write to L1, made only if nothing has changed
// the key's L1 entry since seen was taken; see [Store.fillFromL2].
func (s *Store) fillUnlessChanged(ctx context.Context, st *stripe, seen uint64, key string, value []byte, ttl time.Duration) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.changes.Load() != seen {
		return
	}
	if _, waiting := s.pendingFor(key); waiting {
		return
	}
	s.fillL1(ctx, key, value, ttl)
}

// remainingTTL is how long L2 says the value has left, so that an L1 entry does
// not outlive the value it is a copy of, and false where that cannot be
// established, in which case the fill does not write L1 at all.
//
// A tier whose L1 held a value past its expiry would serve it after the store
// had stopped having it, which is a stale read that no invalidation mechanism
// would ever correct, because nothing changed.
//
// Zero and true mean that the value has no expiry and only the bound applies:
// L2 says the key is persistent, or L2 can neither report an expiry nor hold
// one. A positive Remaining is the expiry. Everything else is false:
//
//   - L2 says the key is missing. The fill's read found it a moment ago, so it
//     has expired or been deleted since, and the value the fill holds is one
//     L2 no longer has.
//   - L2 says the expiry is due, with nothing left.
//   - The question failed, or timed out on L2's deadline or on the fill's. The
//     value may have an expiry, and nothing says when.
//   - L2 can hold an expiry and has no way to report one, so whether this
//     value has one is never known.
//
// All but the second used to be taken for "no expiry", and the fill cached
// the value under the bound or, with no bound, for as long as L1 kept it: L1
// served it after L2 had expired it.
//
// The fill is skipped rather than cached under a conservative expiry because
// the tier has none to give. The bound is the only duration it holds, and it
// is not set by default; where it is set, a value served for up to the bound
// after L2 expired it is still a value served after the store stopped having
// it. Skipping costs the caller nothing, because the read still returns the
// value L2 had when the fill read it, and costs the next read of the key one
// read of L2, which is what a fill that L1 refused already costs. Over an L2
// that holds expiries and cannot report them, it means that no read fills L1,
// and L1 holds only what this store's writes, and GetAndTouch, put there.
//
// It reads Remaining rather than subtracting ExpiresAt from time.Now, because
// the store's clock is the store's. A backend on a controllable clock, which
// is what the conformance suite runs every expiry test against, reports an
// ExpiresAt in its own time, and a difference taken against this process's
// wall clock is a number about neither.
func (s *Store) remainingTTL(ctx context.Context, key string) (time.Duration, bool) {
	r, ok := s.l2f.ExpirationReader()
	if !ok {
		return 0, !s.l2HoldsExpiries()
	}
	info, err := r.Expiration(ctx, key)
	switch {
	case err != nil:
		return 0, false
	case info.State == iqkvs.ExpirationPersistent:
		return 0, true
	case info.State == iqkvs.ExpirationScheduled && info.Remaining > 0:
		return info.Remaining, true
	default:
		return 0, false
	}
}

// l2HoldsExpiries reports whether L2's values can carry an expiry, which is
// what [iqkvs.CapTTL] says and what its interfaces that give one show: an
// expiry on a write, on a key L2 holds, or on a read. A counter's expiry on
// creation is not counted, because a store without CapTTL refuses it, as the
// nats driver does over a bucket that cannot expire a key.
func (s *Store) l2HoldsExpiries() bool {
	_, writes := s.l2f.TTLWriter()
	_, touches := s.l2f.Toucher()
	_, readsAndTouches := s.l2f.GetToucher()
	return writes || touches || readsAndTouches
}

// fillNotes are what the descriptor's notes say about when a read fills L1,
// which [Store.remainingTTL] and [Store.fillL1] decide between them: the end
// of the note that says a read falls through to L2, and the note about the
// single flight, which says whether that read fills L1 never, always, or where
// the first note says.
//
// Under the bound every copy needs an expiry, the bound's or a shorter one, so
// an L1 that cannot hold an expiry is filled by no read, whatever L2 is.
// Without it, a value L2 reports has no expiry, and every value from an L2
// that holds none, is cached with none, which any L1 holds; a value with an
// expiry needs an L1 that holds one. Over an L2 that can hold an expiry and
// cannot report one, no read fills L1. The notes said that L2 fills L1, and
// that one L2 read fills L1 however many callers missed, over an L1 under the
// bound that no read fills as well.
func (s *Store) fillNotes() (fills, flight string) {
	const (
		never     = "one L2 read answers however many callers missed on the key at once"
		always    = "one L2 read fills L1 however many callers missed on the key at once"
		sometimes = "one L2 read fills L1, where a read fills it, however many callers missed on the key at once"
	)
	_, reports := s.l2f.ExpirationReader()
	_, l1Holds := s.l1f.TTLWriter()
	switch {
	case s.opts.L1TTL > 0 && !l1Holds:
		return ", and no read fills L1, because L1 cannot hold an expiry and every copy would need the bound's", never
	case !s.l2HoldsExpiries():
		return ", which fills L1", always
	case !reports:
		return ", and no read fills L1, because L2 can give a value an expiry and cannot report one, " +
			"so a copy could be served after L2 had expired the value", never
	case !l1Holds:
		return ", which fills L1 only with a value L2 reports has no expiry, because L1 cannot hold one, " +
			"and does not fill it where L2 reports the key missing or fails to answer", sometimes
	default:
		return ", which fills L1 with the value for no longer than L2 reports it has left, and does not fill it " +
			"where L2 reports the key missing or its expiry due, or fails to answer", sometimes
	}
}

// fillContext is the context a fill runs under: this store's rather than any
// caller's, bounded by the fill timeout.
func (s *Store) fillContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(s.base, s.opts.FillTimeout)
}

// Set stores value under key.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	if err := s.gate(iqkvs.OpSet, true); err != nil {
		return err
	}
	err := s.write(ctx, key, pendingWrite{value: value})
	s.count(&s.sets, err)
	return err
}

// Delete removes key.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.gate(iqkvs.OpDelete, true); err != nil {
		return err
	}
	err := s.write(ctx, key, pendingWrite{deleted: true})
	s.count(&s.deletes, err)
	return err
}

// write applies the write policy to one key.
func (s *Store) write(ctx context.Context, key string, w pendingWrite) error {
	switch s.opts.Write {
	case WriteBack:
		return s.writeBack(ctx, key, w)
	case WriteAround:
		// L2 alone, and the L1 entry removed rather than replaced: a
		// write-around tier is one whose caller said this key is not worth
		// caching until somebody reads it.
		if err := s.writeL2(ctx, key, w); err != nil {
			s.dropIfApplied(ctx, err, key)
			return err
		}
		return s.dropFromL1(ctx, key)
	default:
		// Through: L2 first, because its acknowledgement is what this store's
		// acknowledgement means, and L1 afterwards, because an L1 entry
		// written before an L2 failure would be a value this store serves and
		// does not have. The stripe's count is taken before L2 is written, so
		// that the copy can tell whether anything changed the key's L1 entry
		// after this write reached L2; see [Store.copyToL1].
		st := s.keys.of(key)
		seen := st.changes.Load()
		if err := s.writeL2(ctx, key, w); err != nil {
			s.dropIfApplied(ctx, err, key)
			return err
		}
		if w.deleted {
			return s.dropFromL1(ctx, key)
		}
		s.copyToL1(ctx, st, seen, key, w.value, w.ttl)
		return nil
	}
}

// writeTTL is a write that named an expiry, which is not the same as a write
// whose expiry happens to be zero.
//
// The difference is the whole of what SetTTL's refusals are about: a zero or a
// negative expiry is invalid and must be refused, and a write that lost the
// fact that an expiry was named would quietly become a plain Set and store the
// value for ever. So the flag travels with the write rather than being inferred
// from the duration.
func (s *Store) writeTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return s.write(ctx, key, pendingWrite{value: value, ttl: ttl, hasTTL: true})
}

// GetString returns the value under key as a string.
func (s *Store) GetString(ctx context.Context, key string) (string, bool, error) {
	_, has := s.features.ImmutableReader()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return "", false, err
	}
	value, found, err := s.Get(ctx, key)
	if err != nil || !found {
		return "", found, err
	}
	return string(value), true, nil
}

// Append appends the value under key to dst.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	_, has := s.features.AppendReader()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return dst, false, err
	}
	value, found, err := s.Get(ctx, key)
	if err != nil || !found {
		return dst, found, err
	}
	return append(dst, value...), true, nil
}

// View calls fn with the value under key.
func (s *Store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	_, has := s.features.Viewer()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return false, err
	}
	value, found, err := s.Get(ctx, key)
	if err != nil || !found {
		return found, err
	}
	return true, fn(value)
}

// SetString stores a string under key.
func (s *Store) SetString(ctx context.Context, key, value string) error {
	_, has := s.features.StringWriter()
	if err := s.gate(iqkvs.OpSet, has); err != nil {
		return err
	}
	return s.Set(ctx, key, []byte(value))
}

// Exists reports whether key is present.
//
// A hit in L1 answers it; a miss in L1 asks L2 and does not fill, because the
// caller asked whether the key is there rather than for its value.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	_, has := s.features.Exister()
	if err := s.gate(iqkvs.OpExists, has); err != nil {
		return false, err
	}
	if e, ok := s.l1f.Exister(); ok {
		{
			found, err := e.Exists(ctx, key)
			if err == nil && found {
				s.l1Hits.Add(1)
				return true, nil
			}
			{
				if l1Failed(err) {
					return false, err
				}
			}
		}
	}
	if s.opts.Write == WriteBack {
		// A waiting write's answer is in L1, which is asked again with Get,
		// so even an L1 with no Exists of its own is asked.
		_, found, answered, err := s.readWaiting(ctx, s.keys.of(key), key)
		if answered {
			return found, err
		}
	}
	e, ok := s.l2f.Exister()
	if !ok {
		return false, s.unsupported(iqkvs.OpExists)
	}
	s.l2Reads.Add(1)
	return e.Exists(ctx, key)
}

// SetTTL stores value under key with an expiry.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	_, has := s.features.TTLWriter()
	if err := s.gate(iqkvs.OpSet, has); err != nil {
		return err
	}
	err := s.writeTTL(ctx, key, value, ttl)
	s.count(&s.sets, err)
	return err
}

// Touch resets the expiry on key, on L2, and removes the L1 copy whose expiry
// would otherwise be the old one.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	_, has := s.features.Toucher()
	if err := s.gate(iqkvs.OpTouch, has); err != nil {
		return false, err
	}
	if err := s.settle(ctx, iqkvs.OpTouch); err != nil {
		return false, err
	}
	t, ok := s.l2f.Toucher()
	if !ok {
		return false, s.unsupported(iqkvs.OpTouch)
	}
	found, err := t.Touch(ctx, key, ttl)
	if err != nil {
		s.dropIfApplied(ctx, err, key)
		return found, err
	}
	return found, s.dropUnlessWaiting(ctx, key, nil)
}

// Persist removes the expiry from key, on the terms [Store.Touch] states.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	_, has := s.features.Persister()
	if err := s.gate(iqkvs.OpPersist, has); err != nil {
		return false, err
	}
	if err := s.settle(ctx, iqkvs.OpPersist); err != nil {
		return false, err
	}
	p, ok := s.l2f.Persister()
	if !ok {
		return false, s.unsupported(iqkvs.OpPersist)
	}
	found, err := p.Persist(ctx, key)
	if err != nil {
		s.dropIfApplied(ctx, err, key)
		return found, err
	}
	return found, s.dropUnlessWaiting(ctx, key, nil)
}

// GetAndTouch reads key and resets its expiry, on L2.
//
// L1 is filled again with what L2 returned only if nothing has changed the
// key's L1 entry since the stripe's count was taken, judged as a read's fill
// judges it. A write through this store made after that is newer than what L2
// may have returned, and a refill that landed after it put the older value, or
// a deleted one, back in L1 for as long as the new expiry.
//
// The count is taken before the settle, so that a change it covers is in L2
// before L2 is asked: a write through or around L1 wrote L2 before it counted,
// and a write-back write counted once it was waiting, and the settle either
// flushes it or waits for the flush that had taken it. Taken after the settle,
// the count covered a write-back write that recorded itself after the settle
// had taken what was waiting. L2 answered with the value that write replaced,
// another caller's flush then wrote the write to L2, so nothing was waiting for
// the key, and the refill found the count unmoved and put the replaced value,
// or the deleted one, back in L1.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	_, has := s.features.GetToucher()
	if err := s.gate(iqkvs.OpGetAndTouch, has); err != nil {
		return nil, false, err
	}
	st := s.keys.of(key)
	seen := st.changes.Load()
	if err := s.settle(ctx, iqkvs.OpGetAndTouch); err != nil {
		return nil, false, err
	}
	g, ok := s.l2f.GetToucher()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpGetAndTouch)
	}
	s.l2Reads.Add(1)
	value, found, err := g.GetAndTouch(ctx, key, ttl)
	if err != nil {
		s.dropIfApplied(ctx, err, key)
		return value, found, err
	}
	var refill func()
	if found {
		refill = func() {
			if st.changes.Load() == seen {
				s.fillL1(ctx, key, value, ttl)
			}
		}
	}
	return value, found, s.dropUnlessWaiting(ctx, key, refill)
}

// dropUnlessWaiting removes the L1 copy an expiry call has made stale, and runs
// refill afterwards if there is one, unless write-back is holding a write for
// the key. refill runs under the key's lock, before this removal is counted,
// so a refill that compares the stripe's count sees only other changes.
//
// The expiry calls settle first, so a write waiting now recorded itself after
// the settle had taken what was waiting, and so after the call began. L1 is
// where it waits for the flush: removing it there would leave the pending map
// saying it waits for a value L1 does not have, and a read would take it to be
// gone. So it is left alone, and the call is the earlier of the two. The
// removal and the check are made under the key's lock, which the write holds
// from its L1 write to its record in the pending map, and they count as a
// change, so that a fill that read L2 before the call does not put the old
// expiry back.
func (s *Store) dropUnlessWaiting(ctx context.Context, key string, refill func()) error {
	st := s.keys.of(key)
	st.mu.Lock()
	defer st.mu.Unlock()
	if _, waiting := s.pendingFor(key); waiting {
		return nil
	}
	defer st.changed()
	if err := s.l1.Delete(ctx, key); err != nil {
		return err
	}
	if refill != nil {
		refill()
	}
	return nil
}

// Expiration reports when key expires, as L2 sees it.
//
// L2's and not L1's, because L1's expiry is a bound this wrapper put on a copy
// and says nothing about when the store stops having the value.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	_, has := s.features.ExpirationReader()
	if err := s.gate(iqkvs.OpExpiration, has); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	if err := s.settle(ctx, iqkvs.OpExpiration); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	r, ok := s.l2f.ExpirationReader()
	if !ok {
		return iqkvs.ExpirationInfo{}, s.unsupported(iqkvs.OpExpiration)
	}
	return r.Expiration(ctx, key)
}

// Increment adds delta to the counter under key, on L2.
//
// On L2 alone and never on L1, because an increment served by a cache is a lost
// update: two callers reading the same cached value and each adding one leave
// the counter one higher rather than two.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	_, has := s.features.Counter()
	if err := s.gate(iqkvs.OpIncrement, has); err != nil {
		return 0, err
	}
	c, ok := s.l2f.Counter()
	if !ok {
		return 0, s.unsupported(iqkvs.OpIncrement)
	}
	next, err := c.Increment(ctx, key, delta, ttl)
	if err != nil {
		s.dropIfApplied(ctx, err, key)
		return next, err
	}
	return next, s.dropFromL1(ctx, key)
}

// Swap replaces the value under key on L2 and returns the previous one.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	_, has := s.features.Swapper()
	if err := s.gate(iqkvs.OpSwap, has); err != nil {
		return nil, false, err
	}
	sw, ok := s.l2f.Swapper()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpSwap)
	}
	prev, found, err := sw.Swap(ctx, key, value, o)
	if err != nil {
		s.dropIfApplied(ctx, err, key)
		return prev, found, err
	}
	return prev, found, s.dropFromL1(ctx, key)
}

// Create stores value under key on L2 only if it is absent.
//
// On L2, because a key's absence is a fact about the store and not about the
// cache: a create decided by an L1 miss would succeed over a key L2 has.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	_, has := s.features.ConditionalWriter()
	if err := s.gate(iqkvs.OpCreate, has); err != nil {
		return false, err
	}
	w, ok := s.l2f.ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpCreate)
	}
	created, err := w.Create(ctx, key, value, o)
	if err != nil {
		s.dropIfApplied(ctx, err, key)
		return created, err
	}
	return created, s.dropFromL1(ctx, key)
}

// Replace stores value under key on L2 only if it is present.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	_, has := s.features.ConditionalWriter()
	if err := s.gate(iqkvs.OpReplace, has); err != nil {
		return false, err
	}
	w, ok := s.l2f.ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpReplace)
	}
	replaced, err := w.Replace(ctx, key, value, o)
	if err != nil {
		s.dropIfApplied(ctx, err, key)
		return replaced, err
	}
	return replaced, s.dropFromL1(ctx, key)
}

// GetVersioned returns the value under key with its version, from L2.
//
// From L2 and never from L1, because a version token that is not L2's means
// nothing: it would be presented to L2 in a compare-and-swap that L2 has no
// record of issuing.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	_, has := s.features.VersionedReader()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	r, ok := s.l2f.VersionedReader()
	if !ok {
		return iqkvs.VersionedValue{}, false, s.unsupported(iqkvs.OpGet)
	}
	s.l2Reads.Add(1)
	return r.GetVersioned(ctx, key)
}

// Revision returns the numeric version of key, from L2.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	_, has := s.features.NumericVersion()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return 0, false, err
	}
	r, ok := s.l2f.NumericVersion()
	if !ok {
		return 0, false, s.unsupported(iqkvs.OpGet)
	}
	s.l2Reads.Add(1)
	return r.Revision(ctx, key)
}

// CompareAndSwap replaces the value under key on L2 if its version matches.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version,
	replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	_, has := s.features.CompareAndSwapper()
	if err := s.gate(iqkvs.OpCompareAndSwap, has); err != nil {
		return false, iqkvs.Version{}, err
	}
	c, ok := s.l2f.CompareAndSwapper()
	if !ok {
		return false, iqkvs.Version{}, s.unsupported(iqkvs.OpCompareAndSwap)
	}
	swapped, next, err := c.CompareAndSwap(ctx, key, expected, replacement, o)
	if err != nil {
		s.dropIfApplied(ctx, err, key)
		return swapped, next, err
	}
	return swapped, next, s.dropFromL1(ctx, key)
}

// CompareAndDelete removes key on L2 if its version matches.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	_, has := s.features.CompareAndSwapper()
	if err := s.gate(iqkvs.OpCompareAndDelete, has); err != nil {
		return false, err
	}
	c, ok := s.l2f.CompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndDelete)
	}
	deleted, err := c.CompareAndDelete(ctx, key, expected)
	if err != nil {
		s.dropIfApplied(ctx, err, key)
		return deleted, err
	}
	return deleted, s.dropFromL1(ctx, key)
}

// CompareAndSwapValue replaces the value under key on L2 if it still equals old.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	_, has := s.features.ValueCompareAndSwapper()
	if err := s.gate(iqkvs.OpCompareAndSwap, has); err != nil {
		return false, err
	}
	c, ok := s.l2f.ValueCompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndSwap)
	}
	swapped, err := c.CompareAndSwapValue(ctx, key, old, replacement, o)
	if err != nil {
		s.dropIfApplied(ctx, err, key)
		return swapped, err
	}
	return swapped, s.dropFromL1(ctx, key)
}

// GetMany reads several keys, answering from L1 where it can.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	_, has := s.features.BatchReader()
	if err := s.gate(iqkvs.OpGetMany, has); err != nil {
		return dst, err
	}
	s.countBatch(len(keys))

	aligned := make([]iqkvs.GetResult, len(keys))
	for i, key := range keys {
		value, found, err := s.Get(ctx, key)
		aligned[i] = iqkvs.GetResult{Key: key, Value: value, Found: found, Err: err}
	}
	return append(dst, aligned...), nil
}

// SetMany writes several keys, each on the terms the write policy states.
//
// A failure is an [iqkvs.BatchError] naming the items that failed, except
// under [WriteBack], where it joins them; see the package documentation.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	_, has := s.features.BatchWriter()
	if err := s.gate(iqkvs.OpSetMany, has); err != nil {
		return err
	}
	s.countBatch(len(items))
	errs := make([]error, len(items))
	for i, item := range items {
		switch err := s.write(ctx, item.Key, pendingWrite{value: item.Value, ttl: item.TTL, hasTTL: item.TTL != 0}); {
		case err != nil:
			errs[i] = err
		default:
			s.sets.Add(1)
		}
	}
	return s.batchErr(errs)
}

// DeleteMany removes several keys, and reports a failure as [Store.SetMany]
// does.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	_, has := s.features.BatchWriter()
	if err := s.gate(iqkvs.OpDeleteMany, has); err != nil {
		return err
	}
	s.countBatch(len(keys))
	errs := make([]error, len(keys))
	for i, key := range keys {
		switch err := s.write(ctx, key, pendingWrite{deleted: true}); {
		case err != nil:
			errs[i] = err
		default:
			s.deletes.Add(1)
		}
	}
	return s.batchErr(errs)
}

// batchErr is the error of a batch whose item i failed with errs[i].
func (s *Store) batchErr(errs []error) error {
	if s.opts.Write == WriteBack {
		return errors.Join(errs...)
	}
	return errkind.Batch(errs, false)
}

// AtomicSetMany writes several keys as one indivisible operation on L2, and
// removes each of them from L1.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	_, has := s.features.AtomicBatcher()
	if err := s.gate(iqkvs.OpSetMany, has); err != nil {
		return err
	}
	ab, ok := s.l2f.AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	s.countBatch(len(items))
	if err := ab.AtomicSetMany(ctx, items); err != nil {
		for _, item := range items {
			s.dropIfApplied(ctx, err, item.Key)
		}
		return err
	}
	var errs []error
	for _, item := range items {
		if err := s.dropFromL1(ctx, item.Key); err != nil {
			errs = append(errs, err)
		}
	}
	s.sets.Add(uint64(len(items)))
	return errors.Join(errs...)
}

// AtomicDeleteMany removes several keys as one indivisible operation on L2.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	_, has := s.features.AtomicBatcher()
	if err := s.gate(iqkvs.OpDeleteMany, has); err != nil {
		return err
	}
	ab, ok := s.l2f.AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	s.countBatch(len(keys))
	if err := ab.AtomicDeleteMany(ctx, keys); err != nil {
		s.dropIfApplied(ctx, err, keys...)
		return err
	}
	var errs []error
	for _, key := range keys {
		if err := s.dropFromL1(ctx, key); err != nil {
			errs = append(errs, err)
		}
	}
	s.deletes.Add(uint64(len(keys)))
	return errors.Join(errs...)
}

// Txn runs fn as L2's transaction and removes from L1 every key it wrote.
//
// The window between L2's commit and that removal is staleness, which is why
// this wrapper never claims better than eventual whatever else is true of the
// tiers. What it does not do is leave L1 holding a value the transaction
// replaced, which would be a stale read nothing ever corrected.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	_, has := s.features.Transactor()
	if err := s.gate(iqkvs.OpTxn, has); err != nil {
		return err
	}
	t, ok := s.l2f.Transactor()
	if !ok {
		return s.unsupported(iqkvs.OpTxn)
	}

	var touched []string
	var refused bool
	err := t.Txn(ctx, func(tx iqkvs.Tx) error {
		err := fn(&recordingTx{inner: tx, touched: &touched})
		refused = err != nil
		return err
	})
	if err != nil {
		// Where fn refused, nothing was committed, so nothing in L1 is out of
		// date because of this transaction. Where the commit failed, it may
		// have been made all the same.
		if !refused {
			s.dropIfApplied(ctx, err, touched...)
		}
		return err
	}
	var errs []error
	for _, key := range touched {
		if dropErr := s.dropFromL1(ctx, key); dropErr != nil {
			errs = append(errs, dropErr)
		}
	}
	return errors.Join(errs...)
}

// recordingTx is L2's transaction with a note of which keys it wrote.
type recordingTx struct {
	inner   iqkvs.Tx
	touched *[]string
}

// Get reads through the transaction, which is L2's own view rather than L1's:
// a transaction that read a cached value would be deciding on a value the
// transaction cannot see change.
func (t *recordingTx) Get(key string) ([]byte, bool, error) { return t.inner.Get(key) }

// Set records the key and writes it.
func (t *recordingTx) Set(key string, value []byte, o iqkvs.WriteOptions) error {
	*t.touched = append(*t.touched, key)
	return t.inner.Set(key, value, o)
}

// Delete records the key and removes it.
func (t *recordingTx) Delete(key string) error {
	*t.touched = append(*t.touched, key)
	return t.inner.Delete(key)
}

// Scan yields entries from L2.
//
// From L2, because L2 is what this store holds and L1 is a copy of part of it.
// Under write-back what L1 is holding is settled first, because an enumeration
// that omitted the caller's own writes would not be an enumeration of this
// store.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	_, has := iqkvs.ScannerOf(s.features)
	if err := s.gate(iqkvs.OpScan, has); err != nil {
		return iqkvs.ScanError(err)
	}
	if err := s.settle(ctx, iqkvs.OpScan); err != nil {
		return iqkvs.ScanError(err)
	}
	sc, ok := iqkvs.ScannerOf(s.l2f)
	if !ok {
		return iqkvs.ScanError(s.unsupported(iqkvs.OpScan))
	}
	return sc.Scan(ctx, o)
}

// Keys yields the keys of L2, on the terms [Store.Scan] states.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	_, has := iqkvs.ScannerOf(s.features)
	if err := s.gate(iqkvs.OpScan, has); err != nil {
		return iqkvs.KeyScanError(err)
	}
	if err := s.settle(ctx, iqkvs.OpScan); err != nil {
		return iqkvs.KeyScanError(err)
	}
	sc, ok := iqkvs.ScannerOf(s.l2f)
	if !ok {
		return iqkvs.KeyScanError(s.unsupported(iqkvs.OpScan))
	}
	return sc.Keys(ctx, o)
}

// NewIterator returns a pull-style enumeration of L2.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	_, has := s.features.IteratorScanner()
	if err := s.gate(iqkvs.OpScan, has); err != nil {
		return nil, err
	}
	if err := s.settle(ctx, iqkvs.OpScan); err != nil {
		return nil, err
	}
	is, ok := s.l2f.IteratorScanner()
	if !ok {
		return nil, s.unsupported(iqkvs.OpScan)
	}
	return is.NewIterator(ctx, o)
}

// Watch yields L2's events.
func (s *Store) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	_, has := s.features.Watcher()
	if err := s.gate(iqkvs.OpWatch, has); err != nil {
		return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
	}
	if err := s.settle(ctx, iqkvs.OpWatch); err != nil {
		return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
	}
	w, ok := s.l2f.Watcher()
	if !ok {
		err := s.unsupported(iqkvs.OpWatch)
		return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
	}
	return w.Watch(ctx, o)
}

// DeletePrefix removes every key beginning with prefix, from both tiers.
//
// L1 loses the prefix by its own prefix delete where it has one, and is
// emptied where it has not: it is a cache, so emptying it costs refills rather
// than correctness. Over an L1 that can do neither this is not offered
// (droppedByPolicy), because it would leave L1 serving what it removed from
// L2. Every stripe counts a change before L1 is changed, so that a fill that
// read L2 before the delete does not put a deleted value back; see
// [keyLocks.changedEach]. The exception is write-back over an L1 that cannot
// delete by prefix, where every stripe is held while L1 is emptied and
// counted as it is released; see [Store.deletePrefixEmptyingL1].
//
// Under write-back what is waiting is flushed first, so that L2's delete
// covers it. A write made after that flush waits in L1. Over an L1 that
// deletes by prefix nothing more is needed: a write outside the prefix is not
// touched, and one under it overlapped the delete, so that a read before the
// next flush takes it to be gone, as the delete made after it, and a flush
// with no read before it writes it to L2, as a write made after the delete.
// Emptying an L1 that cannot delete by prefix would take a waiting write of
// any key, and a read would then take it to be gone; see
// [Store.deletePrefixEmptyingL1] for what is held out instead.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	_, has := s.features.PrefixDeleter()
	if err := s.gate(iqkvs.OpDelete, has); err != nil {
		return err
	}
	if err := s.settle(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	p, ok := s.l2f.PrefixDeleter()
	if !ok {
		return s.unsupported(iqkvs.OpDelete)
	}
	l1p, l1Deletes := s.l1f.PrefixDeleter()
	if s.opts.Write == WriteBack && !l1Deletes {
		return s.deletePrefixEmptyingL1(ctx, p, prefix)
	}
	dropped := func(ctx context.Context) error {
		s.keys.changedEach()
		if l1Deletes {
			return l1p.DeletePrefix(ctx, prefix)
		}
		return s.clearL1()
	}
	if err := p.DeletePrefix(ctx, prefix); err != nil {
		// Not under write-back, where L1 holds writes L2 does not have.
		if s.opts.Write != WriteBack && mayHaveAppliedPart(err) {
			rctx, cancel := s.removalContext(ctx)
			defer cancel()
			_ = dropped(rctx)
		}
		return err
	}
	return dropped(ctx)
}

// deletePrefixEmptyingL1 is DeletePrefix under write-back over an L1 that
// cannot delete by prefix, after the first flush.
//
// It holds every key's lock from a second flush, of what was written since the
// first, through L2's delete to emptying L1, so that a write is either flushed
// before L2's delete or made after L1 is emptied. While it holds them, every
// change this store makes to a key's L1 entry waits for it, whatever the key:
// a write-back write, a fill, the removal an expiry call, an Invalidate or a
// feed makes. So does a read that misses L1 and finds a write waiting for the
// key, and a read that finds the key in L2 waits for its fill. A caller's
// context does not end those waits, except that a reader waiting for a fill
// is released by its own context, as any reader waiting for a fill is. The
// locks are counted as they are released, after L1 has been emptied, so that
// a fill that was waiting for one does not put a deleted value back.
func (s *Store) deletePrefixEmptyingL1(ctx context.Context, p iqkvs.PrefixDeleter, prefix string) error {
	s.keys.lockAll()
	defer s.keys.unlockChangedAll()
	// The second flush, which is a settle made with every key's lock held,
	// so what it drops, and any removal L1 failed to make before, is taken
	// out of L1 here, without taking a lock, and counted as the locks are
	// released.
	r := s.flush(ctx)
	var unserved []error
	if keys := s.toUnserve(r.refused); len(keys) > 0 {
		rctx, cancel := s.removalContext(ctx)
		for _, key := range keys {
			unserved = append(unserved, s.unserveHeld(rctx, key))
		}
		cancel()
	}
	s.dropsDecided(r.refused)
	if err := s.settled(iqkvs.OpDelete, r, join(unserved...)); err != nil {
		return err
	}
	if err := p.DeletePrefix(ctx, prefix); err != nil {
		return err
	}
	return s.clearL1()
}

// Clear empties both tiers.
//
// It is not offered over an L1 that cannot be emptied (droppedByPolicy),
// because it would leave L1 serving what it removed from L2.
func (s *Store) Clear(ctx context.Context) error {
	_, has := s.features.Clearer()
	if err := s.gate(iqkvs.OpClear, has); err != nil {
		return err
	}
	c, ok := s.l2f.Clearer()
	if !ok {
		return s.unsupported(iqkvs.OpClear)
	}
	if err := s.clearL2(ctx, c); err != nil {
		// Not under write-back, where L1 holds writes L2 does not have.
		if s.opts.Write != WriteBack && mayHaveAppliedPart(err) {
			_ = s.emptyL1()
		}
		return err
	}
	return s.emptyL1()
}

// clearL2 discards what write-back is holding and clears L2, after any flush
// in progress has finished.
//
// Discarded rather than settled: a pending write about to be cleared is a
// write nobody wants in L2 a moment before it is removed. After the flush in
// progress, because that flush has taken writes made before Clear began and
// would otherwise put them in L2 after it had been cleared.
//
// Discarded only once L2 has been cleared. The writes are taken as a flush
// takes them, so that a read while L2 is being cleared still finds them
// waiting: taken and invisible, a waiting delete was nowhere, and the read
// returned L2's value from before the Clear. If L2's Clear fails they are
// waiting again, as a flush's unwritten writes are, because a Clear that
// failed has not removed them: discarded, a waiting delete was undone, and a
// waiting write stayed in L1 without ever reaching L2.
func (s *Store) clearL2(ctx context.Context, c iqkvs.Clearer) error {
	if err := s.lockFlush(ctx, iqkvs.OpClear); err != nil {
		return err
	}
	defer s.unlockFlush()
	taken := s.takeForFlush()
	if err := c.Clear(ctx); err != nil {
		s.flushed(taken)
		return err
	}
	s.flushed(nil)
	return nil
}

// Flush writes out what write-back is holding and pushes L2's own buffers.
//
// Under write-back, a flush that failed to write something, or whose removals
// from L1 failed, is returned as it is, and L2's buffers are not pushed; a
// Flush made again pushes them once its flush does nothing worse than drop
// writes and its removals from L1 succeed, those [Store.unserve] makes again
// because L1 failed them before included. A flush that did nothing worse than
// drop writes L2 refused for good has written everything else it took, so L2's
// buffers are pushed as they are after a flush that dropped nothing, and the
// drops' reports are returned behind L2's failure to push them, if it fails,
// which is given a classification where it carries none ([Store.classified]),
// so that the error is classified by it and not by a drop's report. Returning
// the reports without pushing L2's buffers left what the flush had written to
// an L2 that holds writes until it is flushed unpushed, under an error that
// said a retry cannot help, when the same Flush made again at once pushed them,
// because the drop is not repeated.
func (s *Store) Flush(ctx context.Context) error {
	_, has := s.features.Flusher()
	if err := s.gate(iqkvs.OpFlush, has); err != nil {
		return err
	}
	var dropped error
	if s.opts.Write == WriteBack {
		r := s.flush(ctx)
		unserved := s.unserve(ctx, r.refused)
		if len(r.failed) > 0 || unserved != nil {
			return r.err(-1, unserved)
		}
		dropped = r.err(-1, nil)
	}
	f, ok := s.l2f.Flusher()
	if !ok {
		return dropped
	}
	err := f.Flush(ctx)
	if err != nil && dropped != nil {
		err = s.classified(iqkvs.OpFlush, s.l2Driver, err)
	}
	return join(err, dropped)
}

// Ping reports whether both tiers respond.
func (s *Store) Ping(ctx context.Context) error {
	_, has := s.features.Pinger()
	if s.closedFlag.Load() {
		return s.closedErr(iqkvs.OpPing)
	}
	if !has {
		return nil
	}
	var errs []error
	for _, f := range []iqkvs.FeatureSet{s.l1f, s.l2f} {
		if p, ok := f.Pinger(); ok {
			errs = append(errs, p.Ping(ctx))
		}
	}
	return errors.Join(errs...)
}

// Stats returns this wrapper's own counters.
//
// Its own, counted at its own seam, which for a tier is exactly the number a
// caller wants: [iqkvs.Stats.Hits] is what this store answered and
// [Store.L1Hits] is what it answered without touching L2.
// [iqkvs.Stats.Entries] stays at zero, which the field documents as unknown
// rather than none.
func (s *Store) Stats() iqkvs.Stats {
	st := iqkvs.Stats{
		ReadAccounting: true,
		Gets:           s.gets.Load(),
		Hits:           s.hits.Load(),
		Misses:         s.misses.Load(),
		Sets:           s.sets.Load(),
		Deletes:        s.deletes.Load(),
		Batches:        s.batches.Load(),
		BatchKeys:      s.batchKeys.Load(),
	}
	if writes := st.Sets + st.Deletes; writes > 0 {
		st.ObservedReadWriteRatio = float64(st.Gets) / float64(writes)
	}
	return st
}

// L1Hits is how many reads L1 answered without L2 being asked.
//
// It is the cache's hit rate, which is the number a tiered deployment is
// tuned on and which [iqkvs.Stats] has no field for, because a store with one
// backend has no such distinction to report.
func (s *Store) L1Hits() uint64 { return s.l1Hits.Load() }

// L2Reads is how many reads reached L2.
func (s *Store) L2Reads() uint64 { return s.l2Reads.Load() }

// count records one write at this seam.
func (s *Store) count(counter *atomic.Uint64, err error) {
	if err == nil {
		counter.Add(1)
	}
}

// countBatch records one batch and the keys it carried.
func (s *Store) countBatch(keys int) {
	s.batches.Add(1)
	s.batchKeys.Add(uint64(keys)) //nolint:gosec // a count of keys in a batch, never negative
}

// The operations in [Dropped]. Each refuses, and the package documentation says
// why.

// Len refuses: a key present in both tiers is one key and a sum counts it
// twice, which is the argument the namespace wrapper already makes about a
// prefix over a shared backend.
func (s *Store) Len(context.Context) (int64, error) { return -1, s.unsupported(iqkvs.OpLen) }

// Bytes refuses, for the reason [Store.Len] does.
func (s *Store) Bytes(context.Context) (int64, error) { return -1, s.unsupported(iqkvs.OpBytes) }

// LenPrefix refuses, for the reason [Store.Len] does.
func (s *Store) LenPrefix(context.Context, string) (int64, error) {
	return -1, s.unsupported(iqkvs.OpLen)
}

// SaveImage refuses: an image of a cache in front of a store is an image of
// neither.
func (s *Store) SaveImage(context.Context, io.Writer) error {
	return s.unsupported(iqkvs.OpSaveImage)
}

// LoadImage refuses, for the reason [Store.SaveImage] does.
func (s *Store) LoadImage(context.Context, io.Reader) error {
	return s.unsupported(iqkvs.OpLoadImage)
}
