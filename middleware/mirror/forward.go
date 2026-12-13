package mirror

import (
	"context"
	"io"
	"iter"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errkind"
)

// This file forwards every operation to one or both members, and refuses the
// ones whose result would depend on the state being written over.
//
// Three shapes repeat. A read asks the primary and falls back to the secondary
// when the primary does not have the key, which is what makes this a migration
// rather than a copy. A write goes to both members through [Store.writeBoth],
// which is where a partial failure is classified. And an operation over the
// whole store is the primary's alone, because the secondary is a destination
// for writes rather than a second source of contents.
//
// The gate at the top of a forwarded method asks this wrapper's own feature
// set, which is the intersection of the two members' less what is dropped. The
// lookup inside asks the member the call is going to.

// Get returns the value stored under key, from the primary or from the
// secondary behind it.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.gate(iqkvs.OpGet, true); err != nil {
		return nil, false, err
	}
	value, found, err := s.primary.Get(ctx, key)
	if err == nil && found {
		s.countRead(true, nil)
		return value, true, nil
	}
	if err != nil && !s.fallbackWorthwhile(ctx, err) {
		s.countRead(false, err)
		return value, found, err
	}
	value, found, err = s.secondary.Get(ctx, key)
	if err == nil && found {
		s.fallbacks.Add(1)
	}
	s.countRead(found, err)
	return value, found, err
}

// fallbackWorthwhile reports whether a failed read on the primary is worth
// asking the secondary about.
//
// A caller's own cancellation is not: a caller who cancels, or who set a
// deadline the backend was never going to meet, has said something about their
// program rather than about the store, and a second call would be a second way
// to miss the same deadline. Nor is a read made with a nil context, which is
// the caller's mistake whatever the primary answered; asking a nil context
// whether it had ended panicked.
func (s *Store) fallbackWorthwhile(ctx context.Context, err error) bool {
	if ctx == nil || ctx.Err() != nil {
		return false
	}
	// The same judgement the breaker counts by and the failover switches on,
	// asked here for a third reason: a request the backend refused because the
	// request was wrong will be refused just as firmly by the other member.
	return errkind.Backend(errkind.Of(err))
}

// Set stores value under key in both members.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	if err := s.gate(iqkvs.OpSet, true); err != nil {
		return err
	}
	err := s.writeBoth(iqkvs.OpSet, func(store iqkvs.Store, _ iqkvs.FeatureSet) error {
		return store.Set(ctx, key, value)
	})
	s.countWrite(&s.sets, err)
	return err
}

// Delete removes key from both members.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.gate(iqkvs.OpDelete, true); err != nil {
		return err
	}
	err := s.writeBoth(iqkvs.OpDelete, func(store iqkvs.Store, _ iqkvs.FeatureSet) error {
		return store.Delete(ctx, key)
	})
	s.countWrite(&s.deletes, err)
	return err
}

// GetString returns the value under key as a string.
func (s *Store) GetString(ctx context.Context, key string) (string, bool, error) {
	_, has := s.features.ImmutableReader()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return "", false, err
	}
	p, ok := s.primaryFeatures.ImmutableReader()
	if !ok {
		return "", false, s.unsupported(iqkvs.OpGet)
	}
	value, found, err := p.GetString(ctx, key)
	if (err == nil && found) || (err != nil && !s.fallbackWorthwhile(ctx, err)) {
		s.countRead(found, err)
		return value, found, err
	}
	sec, ok := s.secondaryFeatures.ImmutableReader()
	if !ok {
		s.countRead(found, err)
		return value, found, err
	}
	value, found, err = sec.GetString(ctx, key)
	if err == nil && found {
		s.fallbacks.Add(1)
	}
	s.countRead(found, err)
	return value, found, err
}

// Append appends the value under key to dst.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	_, has := s.features.AppendReader()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return dst, false, err
	}
	p, ok := s.primaryFeatures.AppendReader()
	if !ok {
		return dst, false, s.unsupported(iqkvs.OpGet)
	}
	// Each attempt starts from the slice the caller passed, so a member that
	// appended part of a value before failing does not leave that part in
	// front of the other member's answer.
	given := len(dst)
	out, found, err := p.Append(ctx, key, dst)
	if (err == nil && found) || (err != nil && !s.fallbackWorthwhile(ctx, err)) {
		s.countRead(found, err)
		return out, found, err
	}
	sec, ok := s.secondaryFeatures.AppendReader()
	if !ok {
		s.countRead(found, err)
		return out, found, err
	}
	out, found, err = sec.Append(ctx, key, dst[:given])
	if err == nil && found {
		s.fallbacks.Add(1)
	}
	s.countRead(found, err)
	return out, found, err
}

// View calls fn with the value under key.
//
// A miss on the primary falls back; a failure after fn has run does not, since
// fn has seen a value and this wrapper cannot know what it did with it.
func (s *Store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	_, has := s.features.Viewer()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return false, err
	}
	p, ok := s.primaryFeatures.Viewer()
	if !ok {
		return false, s.unsupported(iqkvs.OpGet)
	}
	found, err := p.View(ctx, key, fn)
	if found || err != nil {
		s.countRead(found, err)
		return found, err
	}
	sec, ok := s.secondaryFeatures.Viewer()
	if !ok {
		s.countRead(found, err)
		return found, err
	}
	found, err = sec.View(ctx, key, fn)
	if err == nil && found {
		s.fallbacks.Add(1)
	}
	s.countRead(found, err)
	return found, err
}

// SetString stores a string in both members.
func (s *Store) SetString(ctx context.Context, key, value string) error {
	_, has := s.features.StringWriter()
	if err := s.gate(iqkvs.OpSet, has); err != nil {
		return err
	}
	err := s.writeBoth(iqkvs.OpSet, func(_ iqkvs.Store, f iqkvs.FeatureSet) error {
		w, ok := f.StringWriter()
		if !ok {
			return s.unsupported(iqkvs.OpSet)
		}
		return w.SetString(ctx, key, value)
	})
	s.countWrite(&s.sets, err)
	return err
}

// Exists reports whether either member has key.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	_, has := s.features.Exister()
	if err := s.gate(iqkvs.OpExists, has); err != nil {
		return false, err
	}
	p, ok := s.primaryFeatures.Exister()
	if !ok {
		return false, s.unsupported(iqkvs.OpExists)
	}
	found, err := p.Exists(ctx, key)
	if found || (err != nil && !s.fallbackWorthwhile(ctx, err)) {
		return found, err
	}
	sec, ok := s.secondaryFeatures.Exister()
	if !ok {
		return found, err
	}
	found, err = sec.Exists(ctx, key)
	if err == nil && found {
		s.fallbacks.Add(1)
	}
	return found, err
}

// SetTTL stores value under key with an expiry, in both members.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	_, has := s.features.TTLWriter()
	if err := s.gate(iqkvs.OpSet, has); err != nil {
		return err
	}
	err := s.writeBoth(iqkvs.OpSet, func(_ iqkvs.Store, f iqkvs.FeatureSet) error {
		w, ok := f.TTLWriter()
		if !ok {
			return s.unsupported(iqkvs.OpSet)
		}
		return w.SetTTL(ctx, key, value, ttl)
	})
	s.countWrite(&s.sets, err)
	return err
}

// Touch resets the expiry on key in both members.
//
// The answer is the primary's, because a key may be in one member and not the
// other and the caller asked one store whether it had the key.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	_, has := s.features.Toucher()
	if err := s.gate(iqkvs.OpTouch, has); err != nil {
		return false, err
	}
	var found bool
	err := s.writeBoth(iqkvs.OpTouch, func(store iqkvs.Store, f iqkvs.FeatureSet) error {
		t, ok := f.Toucher()
		if !ok {
			return s.unsupported(iqkvs.OpTouch)
		}
		ok2, err := t.Touch(ctx, key, ttl)
		if store == s.primary {
			found = ok2
		}
		return err
	})
	return found, err
}

// Persist removes the expiry from key in both members.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	_, has := s.features.Persister()
	if err := s.gate(iqkvs.OpPersist, has); err != nil {
		return false, err
	}
	var found bool
	err := s.writeBoth(iqkvs.OpPersist, func(store iqkvs.Store, f iqkvs.FeatureSet) error {
		p, ok := f.Persister()
		if !ok {
			return s.unsupported(iqkvs.OpPersist)
		}
		ok2, err := p.Persist(ctx, key)
		if store == s.primary {
			found = ok2
		}
		return err
	})
	return found, err
}

// GetAndTouch reads key and resets its expiry in both members.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	_, has := s.features.GetToucher()
	if err := s.gate(iqkvs.OpGetAndTouch, has); err != nil {
		return nil, false, err
	}
	var value []byte
	var found bool
	err := s.writeBoth(iqkvs.OpGetAndTouch, func(store iqkvs.Store, f iqkvs.FeatureSet) error {
		g, ok := f.GetToucher()
		if !ok {
			return s.unsupported(iqkvs.OpGetAndTouch)
		}
		v, ok2, err := g.GetAndTouch(ctx, key, ttl)
		if store == s.primary {
			value, found = v, ok2
		}
		return err
	})
	s.countRead(found, err)
	return value, found, err
}

// Expiration reports when key expires, as the primary sees it.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	_, has := s.features.ExpirationReader()
	if err := s.gate(iqkvs.OpExpiration, has); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	e, ok := s.primaryFeatures.ExpirationReader()
	if !ok {
		return iqkvs.ExpirationInfo{}, s.unsupported(iqkvs.OpExpiration)
	}
	return e.Expiration(ctx, key)
}

// GetMany reads several keys, from the primary and then the secondary for the
// ones the primary did not have.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	_, has := s.features.BatchReader()
	if err := s.gate(iqkvs.OpGetMany, has); err != nil {
		return dst, err
	}
	p, ok := s.primaryFeatures.BatchReader()
	if !ok {
		return dst, s.unsupported(iqkvs.OpGetMany)
	}
	s.countBatch(len(keys))

	out, err := p.GetMany(ctx, keys, nil)
	if err != nil {
		return dst, err
	}
	var missing []string
	for _, r := range out {
		if r.Err == nil && !r.Found {
			missing = append(missing, r.Key)
		}
	}
	if len(missing) == 0 {
		for _, r := range out {
			s.countResult(r)
			dst = append(dst, r)
		}
		return dst, nil
	}

	sec, ok := s.secondaryFeatures.BatchReader()
	if !ok {
		for _, r := range out {
			s.countResult(r)
			dst = append(dst, r)
		}
		return dst, nil
	}
	behind, err := sec.GetMany(ctx, missing, nil)
	if err != nil {
		for _, r := range out {
			s.countResult(r)
			dst = append(dst, r)
		}
		return dst, err
	}
	found := make(map[string]iqkvs.GetResult, len(behind))
	for _, r := range behind {
		if r.Err == nil && r.Found {
			found[r.Key] = r
			s.fallbacks.Add(1)
		}
	}
	for _, r := range out {
		if behindResult, ok := found[r.Key]; ok && r.Err == nil && !r.Found {
			r = behindResult
		}
		s.countResult(r)
		dst = append(dst, r)
	}
	return dst, nil
}

// SetMany writes several keys to both members.
//
// It is not indivisible, here for the reason it is not indivisible anywhere
// and for one more: the two members commit separately, so a batch can be
// applied to one of them and not the other.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	_, has := s.features.BatchWriter()
	if err := s.gate(iqkvs.OpSetMany, has); err != nil {
		return err
	}
	s.countBatch(len(items))
	err := s.writeBoth(iqkvs.OpSetMany, func(_ iqkvs.Store, f iqkvs.FeatureSet) error {
		bw, ok := f.BatchWriter()
		if !ok {
			return s.unsupported(iqkvs.OpSetMany)
		}
		return bw.SetMany(ctx, items)
	})
	if err == nil {
		s.sets.Add(uint64(len(items)))
	}
	return err
}

// DeleteMany removes several keys from both members.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	_, has := s.features.BatchWriter()
	if err := s.gate(iqkvs.OpDeleteMany, has); err != nil {
		return err
	}
	s.countBatch(len(keys))
	err := s.writeBoth(iqkvs.OpDeleteMany, func(_ iqkvs.Store, f iqkvs.FeatureSet) error {
		bw, ok := f.BatchWriter()
		if !ok {
			return s.unsupported(iqkvs.OpDeleteMany)
		}
		return bw.DeleteMany(ctx, keys)
	})
	if err == nil {
		s.deletes.Add(uint64(len(keys)))
	}
	return err
}

// Scan yields entries from the primary.
//
// Four things it may be asked for are judged by the pair's descriptor, not the
// primary's, before the primary sees them: a range and a reverse walk are
// refused as unsupported unless the pair has ordered scans, a consistent scan
// unless it has consistent scans, and a cursor unless it has a resumable
// enumeration. A closed pair, a nil context and a cancelled context are
// reported ahead of such a refusal. The package documentation says why, and in
// which order.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	_, has := iqkvs.ScannerOf(s.features)
	if err := s.gate(iqkvs.OpScan, has); err != nil {
		return iqkvs.ScanError(err)
	}
	if err := s.refuseScan(ctx, o); err != nil {
		return iqkvs.ScanError(err)
	}
	sc, ok := iqkvs.ScannerOf(s.primaryFeatures)
	if !ok {
		return iqkvs.ScanError(s.unsupported(iqkvs.OpScan))
	}
	return sc.Scan(ctx, o)
}

// Keys yields the keys of the primary.
//
// It refuses what [Store.Scan] refuses, for the same reason.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	_, has := iqkvs.ScannerOf(s.features)
	if err := s.gate(iqkvs.OpScan, has); err != nil {
		return iqkvs.KeyScanError(err)
	}
	if err := s.refuseScan(ctx, o); err != nil {
		return iqkvs.KeyScanError(err)
	}
	sc, ok := iqkvs.ScannerOf(s.primaryFeatures)
	if !ok {
		return iqkvs.KeyScanError(s.unsupported(iqkvs.OpScan))
	}
	return sc.Keys(ctx, o)
}

// NewIterator returns a pull-style enumeration of the primary.
//
// It refuses what [Store.Scan] refuses, for the same reason.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	_, has := s.features.IteratorScanner()
	if err := s.gate(iqkvs.OpScan, has); err != nil {
		return nil, err
	}
	if err := s.refuseScan(ctx, o); err != nil {
		return nil, err
	}
	is, ok := s.primaryFeatures.IteratorScanner()
	if !ok {
		return nil, s.unsupported(iqkvs.OpScan)
	}
	return is.NewIterator(ctx, o)
}

// refuseScan refuses the four walks the pair's descriptor can withhold, where
// it withholds them, before the enumeration reaches the primary: a range or a
// reverse walk where the pair has no order, a consistent scan where it has no
// consistent scans, and a cursor where it has no resumable enumeration.
//
// The descriptor is the two members' intersection, so over an ordered primary
// and an unordered secondary it publishes no order, and over two members
// ordered differently it publishes none either, because
// [iqkvs.IntersectDescriptors] keeps no ordered scan from members it cannot
// take to share an order. Over a primary that resumes enumerations and a
// secondary that does not, it publishes no resumable enumeration. These used to
// be passed to the primary, and a primary that offers them answered them, so
// the pair answered in an order, or resumed a walk, that its own descriptor
// says it does not have.
//
// What is refused here reaches no member, so the pair answers in the
// primary's place. A closed pair has been reported already, by gate, as it is
// for every operation the pair offers, one with a nil context included. After
// that, this reports a nil context and then a cancelled one ahead of the
// refusal, which is the order the memory engines at their default report them
// in, before they validate options or judge a walk: a nil context is invalid
// whatever it asks, and a caller who has given up, told unsupported or
// invalid, would be told to change the request when what has to change is
// when it is made. A primary that checks them in another order, or, as a
// memory engine built with CheckContext off does, never checks a cancelled
// context, would have answered differently. The options are validated after
// the two contexts and before the descriptor is read, so that a malformed
// request is the invalid argument [iqkvs.ScanOptions.Validate] reports, and
// not an unsupported one.
//
// An enumeration the pair offers is passed on without its context being
// looked at here, and the primary says for itself whether it is nil or done.
func (s *Store) refuseScan(ctx context.Context, o iqkvs.ScanOptions) error {
	invalid := o.Validate()
	if invalid == nil && s.offers(o) {
		return nil
	}
	if ctx == nil {
		return s.nilContext(iqkvs.OpScan)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if invalid != nil {
		return invalid
	}
	return s.unsupported(iqkvs.OpScan)
}

// offers reports whether the pair's descriptor offers the walk o asks for: an
// ordered scan for a range or a reverse walk, a consistent scan for a
// consistent one, and a resumable enumeration for a cursor.
func (s *Store) offers(o iqkvs.ScanOptions) bool {
	ordered := s.desc.Capabilities.Has(iqkvs.CapOrderedScan) && s.desc.Scan.Ordered
	switch {
	case !ordered && (o.Start != "" || o.End != "" || o.Direction == iqkvs.Reverse):
		return false
	case o.Consistent && !s.desc.Capabilities.Has(iqkvs.CapConsistentScan):
		return false
	case o.Cursor != "" && !s.desc.Scan.Resumable:
		return false
	}
	return true
}

// Watch yields the primary's events.
//
// The primary's and not both members' merged: every write reaches both, so a
// merged feed would report each change twice. A change made to the secondary
// by something other than this store is not reported, which is the whole point
// of a migration's secondary.
func (s *Store) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	_, has := s.features.Watcher()
	if err := s.gate(iqkvs.OpWatch, has); err != nil {
		return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
	}
	w, ok := s.primaryFeatures.Watcher()
	if !ok {
		return func(yield func(iqkvs.Event, error) bool) {
			yield(iqkvs.Event{}, s.unsupported(iqkvs.OpWatch))
		}
	}
	return w.Watch(ctx, o)
}

// DeletePrefix removes every key beginning with prefix, from both members.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	_, has := s.features.PrefixDeleter()
	if err := s.gate(iqkvs.OpDelete, has); err != nil {
		return err
	}
	return s.writeBoth(iqkvs.OpDelete, func(_ iqkvs.Store, f iqkvs.FeatureSet) error {
		p, ok := f.PrefixDeleter()
		if !ok {
			return s.unsupported(iqkvs.OpDelete)
		}
		return p.DeletePrefix(ctx, prefix)
	})
}

// Len returns the primary's count.
//
// The primary's and not a sum: the members hold the same keys once the
// migration is done and holding them twice is the point of the shape, so a sum
// would report a store twice the size of the one the caller can see.
// [iqkvs.CapExactLen] is dropped because the two can differ by exactly the
// writes that failed on one of them.
func (s *Store) Len(ctx context.Context) (int64, error) {
	_, has := s.features.Sizer()
	if err := s.gate(iqkvs.OpLen, has); err != nil {
		return -1, err
	}
	z, ok := s.primaryFeatures.Sizer()
	if !ok {
		return -1, s.unsupported(iqkvs.OpLen)
	}
	return z.Len(ctx)
}

// Bytes returns the primary's size, for the reason [Store.Len] gives.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	_, has := s.features.Sizer()
	if err := s.gate(iqkvs.OpBytes, has); err != nil {
		return -1, err
	}
	z, ok := s.primaryFeatures.Sizer()
	if !ok {
		return -1, s.unsupported(iqkvs.OpBytes)
	}
	return z.Bytes(ctx)
}

// LenPrefix returns the primary's count under prefix.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	_, has := s.features.PrefixCounter()
	if err := s.gate(iqkvs.OpLen, has); err != nil {
		return -1, err
	}
	p, ok := s.primaryFeatures.PrefixCounter()
	if !ok {
		return -1, s.unsupported(iqkvs.OpLen)
	}
	return p.LenPrefix(ctx, prefix)
}

// Clear empties both members.
func (s *Store) Clear(ctx context.Context) error {
	_, has := s.features.Clearer()
	if err := s.gate(iqkvs.OpClear, has); err != nil {
		return err
	}
	return s.writeBoth(iqkvs.OpClear, func(_ iqkvs.Store, f iqkvs.FeatureSet) error {
		c, ok := f.Clearer()
		if !ok {
			return s.unsupported(iqkvs.OpClear)
		}
		return c.Clear(ctx)
	})
}

// Flush pushes both members' buffered writes to their backends.
func (s *Store) Flush(ctx context.Context) error {
	_, has := s.features.Flusher()
	if err := s.gate(iqkvs.OpFlush, has); err != nil {
		return err
	}
	return s.writeBoth(iqkvs.OpFlush, func(_ iqkvs.Store, f iqkvs.FeatureSet) error {
		fl, ok := f.Flusher()
		if !ok {
			return s.unsupported(iqkvs.OpFlush)
		}
		return fl.Flush(ctx)
	})
}

// Ping reports whether both members respond.
//
// Both, because a write goes to both and a mirror with one member down cannot
// perform one under [AckBoth] and is silently diverging under [AckPrimary].
// A failure of either is returned under both policies.
func (s *Store) Ping(ctx context.Context) error {
	_, has := s.features.Pinger()
	if s.closed.Load() {
		return s.closedErr(iqkvs.OpPing)
	}
	if !has {
		return nil
	}
	// Not through writeBoth, which under [AckPrimary] counts the secondary's
	// failure as a write that failed there and does not return it.
	return bothOutcome(iqkvs.OpPing, ping(ctx, s.primaryFeatures), ping(ctx, s.secondaryFeatures))
}

func ping(ctx context.Context, f iqkvs.FeatureSet) error {
	p, ok := f.Pinger()
	if !ok {
		return nil
	}
	return p.Ping(ctx)
}

// Stats returns this wrapper's own counters.
//
// Its own, not the members' summed: the members are separate backends and
// adding their counters reports a store that does not exist.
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

// countRead records one read at this seam.
func (s *Store) countRead(found bool, err error) {
	if err != nil {
		return
	}
	s.gets.Add(1)
	switch {
	case found:
		s.hits.Add(1)
	default:
		s.misses.Add(1)
	}
}

// countResult records one key of a batch read.
func (s *Store) countResult(r iqkvs.GetResult) {
	if r.Err != nil {
		return
	}
	s.gets.Add(1)
	switch {
	case r.Found:
		s.hits.Add(1)
	default:
		s.misses.Add(1)
	}
}

// countWrite records one write at this seam.
func (s *Store) countWrite(counter *atomic.Uint64, err error) {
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
// why: a mirror can offer no operation whose result depends on the state it is
// writing over. They are implemented rather than absent because a Go method set
// is fixed, and a capability this pair does not advertise with a method that
// refuses is what every other wrapper in this repository does.

// Create refuses: a key's absence is a different fact in each member, so a
// create that succeeds on one and fails on the other leaves a pair no retry
// repairs.
func (s *Store) Create(context.Context, string, []byte, iqkvs.WriteOptions) (bool, error) {
	return false, s.unsupported(iqkvs.OpCreate)
}

// Replace refuses, for the reason [Store.Create] does.
func (s *Store) Replace(context.Context, string, []byte, iqkvs.WriteOptions) (bool, error) {
	return false, s.unsupported(iqkvs.OpReplace)
}

// GetVersioned refuses: a version minted by one member is not one the other
// will accept, and a mirror cannot mint one of its own.
func (s *Store) GetVersioned(context.Context, string) (iqkvs.VersionedValue, bool, error) {
	return iqkvs.VersionedValue{}, false, s.unsupported(iqkvs.OpGet)
}

// Revision refuses, for the reason [Store.GetVersioned] does.
func (s *Store) Revision(context.Context, string) (uint64, bool, error) {
	return 0, false, s.unsupported(iqkvs.OpGet)
}

// CompareAndSwap refuses, for the reason [Store.GetVersioned] does.
func (s *Store) CompareAndSwap(context.Context, string, iqkvs.Version, []byte, iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	return false, iqkvs.Version{}, s.unsupported(iqkvs.OpCompareAndSwap)
}

// CompareAndDelete refuses, for the reason [Store.GetVersioned] does.
func (s *Store) CompareAndDelete(context.Context, string, iqkvs.Version) (bool, error) {
	return false, s.unsupported(iqkvs.OpCompareAndDelete)
}

// CompareAndSwapValue refuses: the value it compares against is one member's,
// and the two members are exactly what this shape cannot assume agree.
func (s *Store) CompareAndSwapValue(context.Context, string, []byte, []byte, iqkvs.WriteOptions) (bool, error) {
	return false, s.unsupported(iqkvs.OpCompareAndSwap)
}

// Increment refuses: an increment applied twice is not an increment applied
// once, and a mirror applies every write twice.
func (s *Store) Increment(context.Context, string, int64, time.Duration) (int64, error) {
	return 0, s.unsupported(iqkvs.OpIncrement)
}

// Swap refuses: the previous value it returns would be one member's, and the
// other member's previous value may differ.
func (s *Store) Swap(context.Context, string, []byte, iqkvs.WriteOptions) ([]byte, bool, error) {
	return nil, false, s.unsupported(iqkvs.OpSwap)
}

// AtomicSetMany refuses: two indivisible batches are not one indivisible batch.
func (s *Store) AtomicSetMany(context.Context, []iqkvs.SetItem) error {
	return s.unsupported(iqkvs.OpSetMany)
}

// AtomicDeleteMany refuses, for the reason [Store.AtomicSetMany] does.
func (s *Store) AtomicDeleteMany(context.Context, []string) error {
	return s.unsupported(iqkvs.OpDeleteMany)
}

// Txn refuses: a transaction run against two stores is two transactions, and
// one of them can commit while the other does not.
func (s *Store) Txn(context.Context, func(iqkvs.Tx) error) error {
	return s.unsupported(iqkvs.OpTxn)
}

// SaveImage refuses: an image of one member is an image of neither pair.
func (s *Store) SaveImage(context.Context, io.Writer) error {
	return s.unsupported(iqkvs.OpSaveImage)
}

// LoadImage refuses, for the reason [Store.SaveImage] does.
func (s *Store) LoadImage(context.Context, io.Reader) error {
	return s.unsupported(iqkvs.OpLoadImage)
}
