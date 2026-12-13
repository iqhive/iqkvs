package tiered

import (
	"context"
	"errors"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/backoff"
	"github.com/iqhive/iqkvs/internal/errkind"
)

// This file is the four invalidation mechanisms and the L1 bookkeeping they
// share.
//
// Section 25 names four: an L2 watch, a backend that pushes its own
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

// feedBase and feedSteps are the wait before a feed that ended is subscribed to
// again: a random half of 100ms, doubled for each subscription in a row that
// delivered nothing, up to 6.4 seconds. The ceiling is also about how long L1
// may serve what nothing is invalidating while a backend refuses every
// subscription, because L1 is emptied before each one, which is why it is
// seconds and not minutes.
const (
	feedBase  = 100 * time.Millisecond
	feedSteps = 6
)

// startInvalidation runs the feed until Close, subscribing again whenever it
// ends.
//
// A watch ends at its first failure, so a dropped connection used to end the
// invalidation for good while reads went on filling L1.
//
// One goroutine, registered before it starts so that Close waits for it rather
// than leaving it to be collected. It runs under this store's own context and
// not any caller's, because a feed belongs to the store.
func (s *Store) startInvalidation() {
	s.watching.Go(func() {
		for attempt := 0; ; attempt++ {
			if s.followFeed() {
				attempt = 0
			}
			if backoff.Sleep(s.base, attempt, feedBase, feedSteps) != nil {
				return
			}
			// What changed since the last subscription ended was reported to
			// nobody, and reads have filled L1 in the meantime.
			_ = s.emptyL1()
		}
	})
}

// followFeed applies one subscription's events until it ends, and reports
// whether it delivered any.
func (s *Store) followFeed() (delivered bool) {
	for event, err := range s.opts.Invalidation(s.base) {
		if s.base.Err() != nil {
			return delivered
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
		delivered = true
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
	return delivered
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

// dropIfApplied takes keys out of L1 after L2 failed a change to them with
// err, where L2 may have made the change all the same.
//
// What L1 holds may then be what the change replaced, and a caller who reads
// the key back to settle the failure would be answered with it, as would every
// read after that for as long as L1 kept it. The removal is made under
// [Store.removalContext], because the caller's deadline passing is the
// commonest way such a failure arises, and its own failure is not returned:
// the caller is owed L2's.
//
// It counts as a change, so a read that asked L2 before the removal does not
// put the old value back. One that asks L2 after it, while a request L2 has
// not finished with is still to be applied, does: nothing here can see that
// request land, and only an invalidation or the bound corrects it.
func (s *Store) dropIfApplied(ctx context.Context, err error, keys ...string) {
	if !mayHaveApplied(err) {
		return
	}
	rctx, cancel := s.removalContext(ctx)
	defer cancel()
	for _, key := range keys {
		_ = s.dropUnlessWaiting(rctx, key, nil)
	}
}

// mayHaveApplied reports whether a change that failed with err may have been
// made: the failure says so, or it carries no classification and nothing in it
// says the request was refused.
func mayHaveApplied(err error) bool {
	var classified *iqkvs.OpError
	if errors.As(err, &classified) {
		return iqkvs.IsAmbiguous(err)
	}
	return errkind.Backend(errkind.Of(err))
}

// mayHaveAppliedPart is mayHaveApplied for a change to keys nobody named. A
// backend may make one in several requests, and then a failure that certainly
// did not make the last of them says nothing about those before it.
func mayHaveAppliedPart(err error) bool {
	return mayHaveApplied(err) || errkind.Backend(errkind.Of(err))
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
