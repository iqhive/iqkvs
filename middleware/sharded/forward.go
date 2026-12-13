package sharded

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errkind"
)

// This file forwards every operation to the member or members it belongs to.
//
// Three shapes repeat. A single-key operation runs entirely on the one member
// the ring placed its key on, at that member's own strength, which is why this
// shape keeps conditional writes, versions, counters and swap where the
// failover wrapper drops them. A multi-key operation is grouped by member and
// issued once per member, and an indivisible one is refused unless the grouping
// came to one. And an operation over the whole key space fans out to every
// member, which makes it several answers from several moments.
//
// The gate at the top of a forwarded method asks this wrapper's own feature
// set, which is the intersection of the members' less what is dropped, so a
// method a caller can reach is a method every member has. The lookup inside
// asks the member the call is going to, because a feature set belongs to one
// store and this wrapper's own would recurse: a composite that forwarded
// through its exposed set would call itself, and would reach the right member
// on the first call and itself on the second.

// Get returns the value stored under key.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.gate(iqkvs.OpGet, true); err != nil {
		return nil, false, err
	}
	member, _ := s.member(key)
	value, found, err := member.Get(ctx, key)
	s.countRead(found, err)
	return value, found, err
}

// Set stores value under key.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	if err := s.gate(iqkvs.OpSet, true); err != nil {
		return err
	}
	member, _ := s.member(key)
	err := member.Set(ctx, key, value)
	s.countWrite(&s.sets, err)
	return err
}

// Delete removes key.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.gate(iqkvs.OpDelete, true); err != nil {
		return err
	}
	member, _ := s.member(key)
	err := member.Delete(ctx, key)
	s.countWrite(&s.deletes, err)
	return err
}

// GetString returns the value under key as a string.
func (s *Store) GetString(ctx context.Context, key string) (string, bool, error) {
	_, has := s.features.ImmutableReader()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return "", false, err
	}
	_, f := s.member(key)
	r, ok := f.ImmutableReader()
	if !ok {
		return "", false, s.unsupported(iqkvs.OpGet)
	}
	value, found, err := r.GetString(ctx, key)
	s.countRead(found, err)
	return value, found, err
}

// Append appends the value under key to dst.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	_, has := s.features.AppendReader()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return dst, false, err
	}
	_, f := s.member(key)
	r, ok := f.AppendReader()
	if !ok {
		return dst, false, s.unsupported(iqkvs.OpGet)
	}
	out, found, err := r.Append(ctx, key, dst)
	s.countRead(found, err)
	return out, found, err
}

// View calls fn with the value under key.
func (s *Store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	_, has := s.features.Viewer()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return false, err
	}
	_, f := s.member(key)
	v, ok := f.Viewer()
	if !ok {
		return false, s.unsupported(iqkvs.OpGet)
	}
	found, err := v.View(ctx, key, fn)
	s.countRead(found, err)
	return found, err
}

// SetString stores a string under key.
func (s *Store) SetString(ctx context.Context, key, value string) error {
	_, has := s.features.StringWriter()
	if err := s.gate(iqkvs.OpSet, has); err != nil {
		return err
	}
	_, f := s.member(key)
	w, ok := f.StringWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSet)
	}
	err := w.SetString(ctx, key, value)
	s.countWrite(&s.sets, err)
	return err
}

// Exists reports whether key is present.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	_, has := s.features.Exister()
	if err := s.gate(iqkvs.OpExists, has); err != nil {
		return false, err
	}
	_, f := s.member(key)
	e, ok := f.Exister()
	if !ok {
		return false, s.unsupported(iqkvs.OpExists)
	}
	return e.Exists(ctx, key)
}

// SetTTL stores value under key with an expiry.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	_, has := s.features.TTLWriter()
	if err := s.gate(iqkvs.OpSet, has); err != nil {
		return err
	}
	_, f := s.member(key)
	w, ok := f.TTLWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSet)
	}
	err := w.SetTTL(ctx, key, value, ttl)
	s.countWrite(&s.sets, err)
	return err
}

// Touch resets the expiry on key.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	_, has := s.features.Toucher()
	if err := s.gate(iqkvs.OpTouch, has); err != nil {
		return false, err
	}
	_, f := s.member(key)
	t, ok := f.Toucher()
	if !ok {
		return false, s.unsupported(iqkvs.OpTouch)
	}
	return t.Touch(ctx, key, ttl)
}

// Persist removes the expiry from key.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	_, has := s.features.Persister()
	if err := s.gate(iqkvs.OpPersist, has); err != nil {
		return false, err
	}
	_, f := s.member(key)
	p, ok := f.Persister()
	if !ok {
		return false, s.unsupported(iqkvs.OpPersist)
	}
	return p.Persist(ctx, key)
}

// GetAndTouch reads key and resets its expiry.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	_, has := s.features.GetToucher()
	if err := s.gate(iqkvs.OpGetAndTouch, has); err != nil {
		return nil, false, err
	}
	_, f := s.member(key)
	g, ok := f.GetToucher()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpGetAndTouch)
	}
	value, found, err := g.GetAndTouch(ctx, key, ttl)
	s.countRead(found, err)
	return value, found, err
}

// Expiration reports when key expires.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	_, has := s.features.ExpirationReader()
	if err := s.gate(iqkvs.OpExpiration, has); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	_, f := s.member(key)
	e, ok := f.ExpirationReader()
	if !ok {
		return iqkvs.ExpirationInfo{}, s.unsupported(iqkvs.OpExpiration)
	}
	return e.Expiration(ctx, key)
}

// Increment adds delta to the counter under key.
//
// It survives the fan-out where the mirror drops it, because a counter lives
// entirely on the one member its key was placed on and is incremented there
// once.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	_, has := s.features.Counter()
	if err := s.gate(iqkvs.OpIncrement, has); err != nil {
		return 0, err
	}
	_, f := s.member(key)
	c, ok := f.Counter()
	if !ok {
		return 0, s.unsupported(iqkvs.OpIncrement)
	}
	return c.Increment(ctx, key, delta, ttl)
}

// Swap replaces the value under key and returns the previous one.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	_, has := s.features.Swapper()
	if err := s.gate(iqkvs.OpSwap, has); err != nil {
		return nil, false, err
	}
	_, f := s.member(key)
	sw, ok := f.Swapper()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpSwap)
	}
	prev, found, err := sw.Swap(ctx, key, value, o)
	s.countWrite(&s.sets, err)
	return prev, found, err
}

// Create stores value under key only if it is absent.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	_, has := s.features.ConditionalWriter()
	if err := s.gate(iqkvs.OpCreate, has); err != nil {
		return false, err
	}
	_, f := s.member(key)
	w, ok := f.ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpCreate)
	}
	created, err := w.Create(ctx, key, value, o)
	s.countWrite(&s.sets, err)
	return created, err
}

// Replace stores value under key only if it is present.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	_, has := s.features.ConditionalWriter()
	if err := s.gate(iqkvs.OpReplace, has); err != nil {
		return false, err
	}
	_, f := s.member(key)
	w, ok := f.ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpReplace)
	}
	replaced, err := w.Replace(ctx, key, value, o)
	s.countWrite(&s.sets, err)
	return replaced, err
}

// GetVersioned returns the value under key with its version.
//
// The version is the member's, and it stays valid because the key stays on
// that member: the ring is fixed at construction, so a token minted here is
// presented to the store that minted it.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	_, has := s.features.VersionedReader()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	_, f := s.member(key)
	r, ok := f.VersionedReader()
	if !ok {
		return iqkvs.VersionedValue{}, false, s.unsupported(iqkvs.OpGet)
	}
	value, found, err := r.GetVersioned(ctx, key)
	s.countRead(found, err)
	return value, found, err
}

// Revision returns the numeric version of key.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	_, has := s.features.NumericVersion()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return 0, false, err
	}
	_, f := s.member(key)
	r, ok := f.NumericVersion()
	if !ok {
		return 0, false, s.unsupported(iqkvs.OpGet)
	}
	return r.Revision(ctx, key)
}

// CompareAndSwap replaces the value under key if its version still matches.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version,
	replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	_, has := s.features.CompareAndSwapper()
	if err := s.gate(iqkvs.OpCompareAndSwap, has); err != nil {
		return false, iqkvs.Version{}, err
	}
	_, f := s.member(key)
	c, ok := f.CompareAndSwapper()
	if !ok {
		return false, iqkvs.Version{}, s.unsupported(iqkvs.OpCompareAndSwap)
	}
	swapped, next, err := c.CompareAndSwap(ctx, key, expected, replacement, o)
	s.countWrite(&s.sets, err)
	return swapped, next, err
}

// CompareAndDelete removes key if its version still matches.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	_, has := s.features.CompareAndSwapper()
	if err := s.gate(iqkvs.OpCompareAndDelete, has); err != nil {
		return false, err
	}
	_, f := s.member(key)
	c, ok := f.CompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndDelete)
	}
	deleted, err := c.CompareAndDelete(ctx, key, expected)
	s.countWrite(&s.deletes, err)
	return deleted, err
}

// CompareAndSwapValue replaces the value under key if it still equals old.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	_, has := s.features.ValueCompareAndSwapper()
	if err := s.gate(iqkvs.OpCompareAndSwap, has); err != nil {
		return false, err
	}
	_, f := s.member(key)
	c, ok := f.ValueCompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndSwap)
	}
	swapped, err := c.CompareAndSwapValue(ctx, key, old, replacement, o)
	s.countWrite(&s.sets, err)
	return swapped, err
}

// GetMany reads several keys, one request per member they fall on.
//
// The results are put back where their keys came from, so the slice a caller
// gets aligns with the slice they passed, duplicates included. Grouping is how
// the calls are made and it is not allowed to be visible in the answer: a
// caller matching results to inputs by position would otherwise read one key's
// value as another's, which is the worst failure available here because
// nothing about it looks like an error.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	_, has := s.features.BatchReader()
	if err := s.gate(iqkvs.OpGetMany, has); err != nil {
		return dst, err
	}
	s.countBatch(len(keys))

	aligned := make([]iqkvs.GetResult, len(keys))
	var errs []error
	for member, positions := range s.group(keys) {
		br, ok := s.memberFeatures[member].BatchReader()
		if !ok {
			errs = append(errs, s.unsupported(iqkvs.OpGetMany))
			continue
		}
		part := make([]string, len(positions))
		for i, at := range positions {
			part[i] = keys[at]
		}
		out, err := br.GetMany(ctx, part, nil)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if len(out) != len(part) {
			// The portable contract says a member's results align with its own
			// input, and a member that broke it would otherwise have this
			// wrapper silently attribute one key's value to another.
			errs = append(errs, fmt.Errorf(
				"iqkvs/sharded: member %d returned %d results for %d keys",
				member, len(out), len(part)))
			continue
		}
		for i, at := range positions {
			aligned[at] = out[i]
			s.countResult(out[i])
		}
	}
	if len(errs) > 0 {
		return dst, errors.Join(errs...)
	}
	return append(dst, aligned...), nil
}

// SetMany writes several keys, one request per member they fall on.
//
// It is not indivisible and never was: the portable contract says so, and here
// the reason is visible rather than implied, because the members commit
// separately. A failure is an [iqkvs.BatchError] naming positions in items, and
// not in the part of it a member was sent.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	_, has := s.features.BatchWriter()
	if err := s.gate(iqkvs.OpSetMany, has); err != nil {
		return err
	}
	keys := make([]string, len(items))
	for i, item := range items {
		keys[i] = item.Key
	}
	s.countBatch(len(items))
	s.sets.Add(uint64(len(items)))

	errs := make([]error, len(items))
	var applied bool
	for member, positions := range s.group(keys) {
		bw, ok := s.memberFeatures[member].BatchWriter()
		if !ok {
			errkind.Spread(errs, positions, s.unsupported(iqkvs.OpSetMany))
			continue
		}
		part := make([]iqkvs.SetItem, len(positions))
		for i, at := range positions {
			part[i] = items[at]
		}
		if err := bw.SetMany(ctx, part); err != nil {
			applied = errkind.Spread(errs, positions, err) || applied
		}
	}
	return errkind.Batch(errs, applied)
}

// DeleteMany removes several keys, one request per member they fall on, and
// reports a failure as [Store.SetMany] does.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	_, has := s.features.BatchWriter()
	if err := s.gate(iqkvs.OpDeleteMany, has); err != nil {
		return err
	}
	s.countBatch(len(keys))
	s.deletes.Add(uint64(len(keys)))

	errs := make([]error, len(keys))
	var applied bool
	for member, positions := range s.group(keys) {
		bw, ok := s.memberFeatures[member].BatchWriter()
		if !ok {
			errkind.Spread(errs, positions, s.unsupported(iqkvs.OpDeleteMany))
			continue
		}
		part := make([]string, len(positions))
		for i, at := range positions {
			part[i] = keys[at]
		}
		if err := bw.DeleteMany(ctx, part); err != nil {
			applied = errkind.Spread(errs, positions, err) || applied
		}
	}
	return errkind.Batch(errs, applied)
}

// AtomicSetMany writes several keys as one indivisible operation, and refuses
// when they are not all on one member.
//
// Two batches that are each indivisible are not one batch that is. The
// grouping code for the batch that has no such rule is a few lines above this
// one, which is exactly why the refusal is written out rather than left to a
// reader's restraint.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	_, has := s.features.AtomicBatcher()
	if err := s.gate(iqkvs.OpSetMany, has); err != nil {
		return err
	}
	keys := make([]string, len(items))
	for i, item := range items {
		keys[i] = item.Key
	}
	member, err := s.oneShard(iqkvs.OpSetMany, keys)
	if err != nil {
		return err
	}
	ab, ok := s.memberFeatures[member].AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	s.countBatch(len(items))
	err = ab.AtomicSetMany(ctx, items)
	if err == nil {
		s.sets.Add(uint64(len(items)))
	}
	return err
}

// AtomicDeleteMany removes several keys as one indivisible operation, and
// refuses when they are not all on one member.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	_, has := s.features.AtomicBatcher()
	if err := s.gate(iqkvs.OpDeleteMany, has); err != nil {
		return err
	}
	member, err := s.oneShard(iqkvs.OpDeleteMany, keys)
	if err != nil {
		return err
	}
	ab, ok := s.memberFeatures[member].AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	s.countBatch(len(keys))
	err = ab.AtomicDeleteMany(ctx, keys)
	if err == nil {
		s.deletes.Add(uint64(len(keys)))
	}
	return err
}

// Scan yields entries matching o from every member in turn.
//
// One member at a time rather than all at once, because the limit is the
// caller's and a concurrent fan-out would fetch what the limit says not to.
// The order is the members' order and then each member's own, which is no
// order at all: the descriptor says [iqkvs.Unordered] whatever the members say.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	_, has := iqkvs.ScannerOf(s.features)
	if err := s.gate(iqkvs.OpScan, has); err != nil {
		return iqkvs.ScanError(err)
	}
	if err := s.refuseScan(ctx, o); err != nil {
		return iqkvs.ScanError(err)
	}
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		left := o.Limit
		for i := range s.members {
			sc, ok := iqkvs.ScannerOf(s.memberFeatures[i])
			if !ok {
				yield(iqkvs.ScanEntry{}, s.unsupported(iqkvs.OpScan))
				return
			}
			part := o
			if !o.Unbounded {
				part.Limit = left
			}
			for entry, err := range sc.Scan(ctx, part) {
				if !yield(entry, err) {
					return
				}
				if err == nil && !o.Unbounded {
					if left--; left <= 0 {
						return
					}
				}
			}
		}
	}
}

// refuseScan returns the error owed a caller whose enumeration the router
// answers itself, and nil for one it passes to the members: invalid options,
// and a walk [unservable] says the members in turn cannot give.
//
// What is refused here reaches no member, so the router answers in the
// members' place. A closed router has been reported already, by gate, as it is
// for every operation the router offers, one with a nil context included. After
// that, this reports a nil context and then a cancelled one ahead of the
// refusal, which is the order the memory engines at their default report them
// in, before they validate options or judge a walk: a nil context is invalid
// whatever it asks, and a caller who has given up, told unsupported or
// invalid, would be told to change the request when what has to change is
// when it is made. A member that checks them in another order, or, as a memory
// engine built with CheckContext off does, never checks a cancelled context,
// would have answered differently. The options are validated after the two
// contexts and before the walk is judged, so that a malformed request is the
// invalid argument [iqkvs.ScanOptions.Validate] reports, and not an
// unsupported one.
//
// An enumeration the router serves is passed to the members without its
// context being looked at here, and each member says for itself whether it is
// nil or done.
func (s *Store) refuseScan(ctx context.Context, o iqkvs.ScanOptions) error {
	invalid := o.Validate()
	if invalid == nil && !unservable(o) {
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

// unservable reports whether o asks for what an enumeration of every member in
// turn cannot give: a single moment, an order, and so a range or a reverse
// walk, and a place to resume from. Each member's part is in that member's
// order, and the parts follow one another, so a range has no first key across
// them, a limited range is an arbitrary part of it, and a reverse walk
// reverses each member and not the whole. Ranges and reverse walks used to be
// passed to every member and the parts concatenated.
//
// A cursor is refused because the descriptor says the enumeration cannot be
// resumed, and it cannot: a cursor belongs to the store that produced it, this
// one hands none out, and one cursor is not a position in N members. It used
// to be passed to each member in turn, and a member that can resume, as etcd
// can, read it as a position in its own keys, so the answer was the members'
// readings of a token at most one of them had issued, concatenated, or ended
// at the first member that refused it.
func unservable(o iqkvs.ScanOptions) bool {
	return o.Consistent || o.Direction == iqkvs.Reverse || o.Start != "" || o.End != "" || o.Cursor != ""
}

// Keys yields the keys matching o, on the terms [Store.Scan] states.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	_, has := iqkvs.ScannerOf(s.features)
	if err := s.gate(iqkvs.OpScan, has); err != nil {
		return iqkvs.KeyScanError(err)
	}
	if err := s.refuseScan(ctx, o); err != nil {
		return iqkvs.KeyScanError(err)
	}
	return func(yield func(string, error) bool) {
		left := o.Limit
		for i := range s.members {
			sc, ok := iqkvs.ScannerOf(s.memberFeatures[i])
			if !ok {
				yield("", s.unsupported(iqkvs.OpScan))
				return
			}
			part := o
			if !o.Unbounded {
				part.Limit = left
			}
			for key, err := range sc.Keys(ctx, part) {
				if !yield(key, err) {
					return
				}
				if err == nil && !o.Unbounded {
					if left--; left <= 0 {
						return
					}
				}
			}
		}
	}
}

// NewIterator returns a pull-style enumeration over every member in turn.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	_, has := s.features.IteratorScanner()
	if err := s.gate(iqkvs.OpScan, has); err != nil {
		return nil, err
	}
	if err := s.refuseScan(ctx, o); err != nil {
		return nil, err
	}
	return &chained{store: s, ctx: ctx, opts: o, left: o.Limit}, nil
}

// DeletePrefix removes every key beginning with prefix, on every member.
//
// The prefix is not a placement, so the keys under it are spread over every
// member and each of them must be asked. A partial failure names the members
// that refused.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	_, has := s.features.PrefixDeleter()
	if err := s.gate(iqkvs.OpDelete, has); err != nil {
		return err
	}
	return s.fanOut(func(i int) error {
		p, ok := s.memberFeatures[i].PrefixDeleter()
		if !ok {
			return s.unsupported(iqkvs.OpDelete)
		}
		return p.DeletePrefix(ctx, prefix)
	})
}

// Len returns the number of entries, summed over the members.
//
// It is a sum over N moments rather than a count at one, which is why
// [iqkvs.CapExactLen] is dropped and the level is weakened.
func (s *Store) Len(ctx context.Context) (int64, error) {
	_, has := s.features.Sizer()
	if err := s.gate(iqkvs.OpLen, has); err != nil {
		return -1, err
	}
	return s.sum(iqkvs.OpLen, func(i int) (int64, error) {
		z, ok := s.memberFeatures[i].Sizer()
		if !ok {
			return 0, s.unsupported(iqkvs.OpLen)
		}
		return z.Len(ctx)
	})
}

// Bytes returns the size in bytes, summed over the members.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	_, has := s.features.Sizer()
	if err := s.gate(iqkvs.OpBytes, has); err != nil {
		return -1, err
	}
	return s.sum(iqkvs.OpBytes, func(i int) (int64, error) {
		z, ok := s.memberFeatures[i].Sizer()
		if !ok {
			return 0, s.unsupported(iqkvs.OpBytes)
		}
		return z.Bytes(ctx)
	})
}

// LenPrefix returns the number of entries under prefix, summed over the members.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	_, has := s.features.PrefixCounter()
	if err := s.gate(iqkvs.OpLen, has); err != nil {
		return -1, err
	}
	return s.sum(iqkvs.OpLen, func(i int) (int64, error) {
		p, ok := s.memberFeatures[i].PrefixCounter()
		if !ok {
			return 0, s.unsupported(iqkvs.OpLen)
		}
		return p.LenPrefix(ctx, prefix)
	})
}

// sum adds one number from each member, and reports no number at all when any
// of them could not answer.
//
// A sum missing a member is not a smaller store, it is a store one of whose
// parts did not reply, and returning it would let a caller act on a total that
// is wrong by an unknown amount.
func (s *Store) sum(op iqkvs.Operation, of func(int) (int64, error)) (int64, error) {
	var total int64
	for i := range s.members {
		n, err := of(i)
		if err != nil {
			return -1, err
		}
		if n < 0 {
			return -1, s.unsupported(op)
		}
		total += n
	}
	return total, nil
}

// Clear empties every member.
//
// N clears are not one clear: a failure partway leaves some members empty and
// others as they were, and the error names which.
func (s *Store) Clear(ctx context.Context) error {
	_, has := s.features.Clearer()
	if err := s.gate(iqkvs.OpClear, has); err != nil {
		return err
	}
	return s.fanOut(func(i int) error {
		c, ok := s.memberFeatures[i].Clearer()
		if !ok {
			return s.unsupported(iqkvs.OpClear)
		}
		return c.Clear(ctx)
	})
}

// Flush pushes every member's buffered writes to its backend.
func (s *Store) Flush(ctx context.Context) error {
	_, has := s.features.Flusher()
	if err := s.gate(iqkvs.OpFlush, has); err != nil {
		return err
	}
	return s.fanOut(func(i int) error {
		fl, ok := s.memberFeatures[i].Flusher()
		if !ok {
			return s.unsupported(iqkvs.OpFlush)
		}
		return fl.Flush(ctx)
	})
}

// Ping reports whether every member responds.
//
// Every one of them, not one: a member that is down takes its share of the key
// space with it, so a router with a member down is not a healthy store and
// saying otherwise would be the most misleading answer available.
func (s *Store) Ping(ctx context.Context) error {
	_, has := s.features.Pinger()
	if s.closed.Load() {
		return s.closedErr(iqkvs.OpPing)
	}
	if !has {
		return nil
	}
	return s.fanOut(func(i int) error {
		p, ok := s.memberFeatures[i].Pinger()
		if !ok {
			return nil
		}
		return p.Ping(ctx)
	})
}

// Watch merges the members' feeds into one.
//
// Each member's events arrive on their own goroutine and are funnelled into one
// sequence, which ends when the caller stops ranging or the context ends. A
// [iqkvs.WatchOptions.FromVersion] is refused: a version belongs to the member
// that minted it, and there is no one position in a merged feed to resume from.
//
// A nil context is reported as [iqkvs.ErrInvalidArgument] after a closed store
// and ahead of that refusal, because it is invalid whatever it asks. It has to
// be reported here rather than by the members: the merged feed derives its
// own context from the caller's, and deriving one from a nil context panicked.
// A context that has already ended is reported next, with its own error, ahead
// of that refusal and of the merge, as the router's walks report it ahead of
// refusing one: a caller who has given up, told unsupported, would be told to
// change the request when what has to change is when it is made. It is
// reported ahead of the merge because the merged feed, ranged over with a
// context that has ended, can end with no error: each member's goroutine
// chooses at random between passing on what its member reported and seeing
// the context end, and the feed ends silently whenever every one of them
// chooses the second.
func (s *Store) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	_, has := s.features.Watcher()
	if err := s.gate(iqkvs.OpWatch, has); err != nil {
		return watchError(err)
	}
	if ctx == nil {
		return watchError(s.nilContext(iqkvs.OpWatch))
	}
	if err := ctx.Err(); err != nil {
		return watchError(err)
	}
	if len(o.FromVersion.Token) != 0 {
		return watchError(s.unsupported(iqkvs.OpWatch))
	}
	return func(yield func(iqkvs.Event, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		type message struct {
			event iqkvs.Event
			err   error
		}
		// Unbuffered, so that a member producing events faster than the caller
		// consumes them blocks on its own goroutine rather than growing a
		// buffer this wrapper would then have to bound. Each member's own
		// watch already bounds itself and reports what it dropped.
		ch := make(chan message)
		var wg sync.WaitGroup
		for i := range s.members {
			w, ok := s.memberFeatures[i].Watcher()
			if !ok {
				yield(iqkvs.Event{}, s.unsupported(iqkvs.OpWatch))
				return
			}
			wg.Go(func() {
				for event, err := range w.Watch(ctx, o) {
					select {
					case ch <- message{event: event, err: err}:
					case <-ctx.Done():
						return
					}
				}
			})
		}
		go func() {
			wg.Wait()
			close(ch)
		}()

		for m := range ch {
			if !yield(m.event, m.err) {
				cancel()
				// Drained rather than abandoned: a member's goroutine blocked
				// on the send would otherwise outlive this call, and the count
				// kvtest takes would find it.
				for range ch {
				}
				return
			}
		}
	}
}

// watchError is a feed that yields one failure, for the refusals above.
func watchError(err error) iter.Seq2[iqkvs.Event, error] {
	return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
}

// Stats returns this wrapper's own counters.
//
// Its own, not the members' summed: the members are independent backends whose
// counters are the whole of each backend's traffic, and adding them reports a
// store that does not exist. What is counted here is what passed through this
// seam, which is what a caller of this store asked for.
//
// [iqkvs.Stats.Entries] stays at zero, which the field documents as unknown
// rather than none. The number of entries is [Store.Len]'s question and it
// costs a call to every member.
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

// Txn refuses because a callback can discover keys after the transaction
// begins, preventing the router from rejecting cross-shard work up front.
// Forwarding would advertise atomicity across independently committed shards.
func (s *Store) Txn(context.Context, func(iqkvs.Tx) error) error {
	return s.unsupported(iqkvs.OpTxn)
}

// SaveImage refuses: N images taken at N moments are not one image, and one
// restored into a different member count would place every key elsewhere.
func (s *Store) SaveImage(context.Context, io.Writer) error {
	return s.unsupported(iqkvs.OpSaveImage)
}

// LoadImage refuses, for the reason [Store.SaveImage] does.
func (s *Store) LoadImage(context.Context, io.Reader) error {
	return s.unsupported(iqkvs.OpLoadImage)
}

// chained is the pull-style enumeration over every member in turn.
type chained struct {
	store *Store
	ctx   context.Context //nolint:containedctx // an Iterator's Next takes one too, and this is the one it was opened with
	opts  iqkvs.ScanOptions

	at   int
	left int
	it   iqkvs.Iterator
	err  error
	done bool
}

// Next advances to the next entry, moving to the next member when one is
// exhausted.
func (c *chained) Next(ctx context.Context) bool {
	for !c.done && c.err == nil {
		if c.it == nil {
			if c.at >= len(c.store.members) {
				c.done = true
				return false
			}
			is, ok := c.store.memberFeatures[c.at].IteratorScanner()
			if !ok {
				c.err = c.store.unsupported(iqkvs.OpScan)
				return false
			}
			part := c.opts
			if !c.opts.Unbounded {
				part.Limit = c.left
			}
			it, err := is.NewIterator(c.ctx, part)
			if err != nil {
				c.err = err
				return false
			}
			c.it = it
			c.at++
		}
		if c.it.Next(ctx) {
			if !c.opts.Unbounded {
				if c.left--; c.left <= 0 {
					c.done = true
				}
			}
			return true
		}
		if err := c.it.Err(); err != nil {
			c.err = err
			return false
		}
		c.err = c.it.Close()
		c.it = nil
		if c.err != nil {
			return false
		}
	}
	return false
}

// Key returns the current entry's key.
func (c *chained) Key() string {
	if c.it == nil {
		return ""
	}
	return c.it.Key()
}

// Value returns the current entry's value.
func (c *chained) Value() []byte {
	if c.it == nil {
		return nil
	}
	return c.it.Value()
}

// Version returns the current entry's version, which is the member's.
func (c *chained) Version() iqkvs.Version {
	if c.it == nil {
		return iqkvs.Version{}
	}
	return c.it.Version()
}

// Err reports what stopped the enumeration.
func (c *chained) Err() error { return c.err }

// Close releases the member iterator that is open, if any.
func (c *chained) Close() error {
	c.done = true
	if c.it == nil {
		return nil
	}
	it := c.it
	c.it = nil
	return it.Close()
}
