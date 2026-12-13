package redis

import (
	"context"
	"errors"
	"iter"
	"maps"
	"slices"
	"time"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// casBase is everything a compare-and-swap store does that is not the swap.
//
// It is written once above the seam so that the five candidates are compared on
// the swap rather than on five people's ideas of what a store should do. A
// method here either forwards to the store [Open] returns, because the strategy
// changes nothing about it, or goes through the strategy, because the strategy
// decides what is stored. Which of the two it is is the interesting part of
// each method and is what its comment says.
type casBase struct {
	base     *Store
	strategy casStrategy
	counters *casCounters
	desc     iqkvs.Descriptor
}

// Descriptor returns the store's honest description of itself.
//
// It is constant for the store's lifetime and performs no input or output: the
// capabilities a strategy adds and the ones it takes away are settled when the
// store is built, from what the strategy is rather than from what the server
// says.
func (c *casBase) Descriptor() iqkvs.Descriptor { return c.desc }

// Mode names which of criterion 34's five strategies this store uses.
func (c *casBase) Mode() CASMode { return c.strategy.mode() }

// Metrics reports what the strategy has cost since the store was opened.
func (c *casBase) Metrics() CASMetrics { return c.counters.snapshot() }

// Client returns the rueidis client, which is the escape hatch section 6
// requires.
//
// A write made through it does not go through the strategy. In a mode that
// keeps a version that means the version is not moved on, and a value written
// that way is one this store reports as having no version of its own.
func (c *casBase) Client() rueidis.Client { return c.base.Client() }

// Unwrap returns the same client, under the other name a caller reaches for.
func (c *casBase) Unwrap() rueidis.Client { return c.base.Unwrap() }

// NativeClient returns the client with its type erased, so that a check can
// find the escape hatch by asserting an interface.
func (c *casBase) NativeClient() any { return c.base.NativeClient() }

// ProbeReport says what the probe at Open learnt and what it could not.
func (c *casBase) ProbeReport() driverutil.ProbeReport { return c.base.ProbeReport() }

// OpenConnections reports how many connections this store's client holds.
func (c *casBase) OpenConnections() int { return c.base.OpenConnections() }

// Close releases the store, and is idempotent and safe to call concurrently.
func (c *casBase) Close() error { return c.base.Close() }

// Ping verifies that the server responds.
func (c *casBase) Ping(ctx context.Context) error { return c.base.Ping(ctx) }

// Get returns the value stored under key, as the caller stored it.
//
// The strategy decodes it, which is nothing at all except in the envelope mode,
// where the version travels in front of the value and a caller must never see
// it.
func (c *casBase) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := c.validateKey(ctx, iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}
	c.counters.trip()
	stored, found, err := c.base.Get(ctx, key)
	if err != nil || !found {
		return nil, found, err
	}
	value, err := c.strategy.decode(stored)
	if err != nil {
		return nil, false, err
	}
	return value, true, nil
}

// Append appends the value stored under key to dst.
func (c *casBase) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	value, found, err := c.Get(ctx, key)
	if err != nil || !found {
		return dst, found, err
	}
	return append(dst, value...), true, nil
}

// Set stores value under key, removing any expiry the key had.
//
// In a mode that keeps a version this is a write through the strategy rather
// than a SET, because the version has to move with the value: a version that
// stayed behind would describe a value that is no longer there, which is worse
// than having no version at all.
func (c *casBase) Set(ctx context.Context, key string, value []byte) error {
	return c.write(ctx, casWrite{op: iqkvs.OpSet, key: key, value: value})
}

// SetTTL stores value under key and sets its expiry.
func (c *casBase) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	millis, err := expiryFor(iqkvs.OpSet, ttl, true)
	if err != nil {
		return err
	}
	return c.write(ctx, casWrite{op: iqkvs.OpSet, key: key, value: value, expiry: millis})
}

// write is the shared half of the unconditional writes.
func (c *casBase) write(ctx context.Context, w casWrite) error {
	if err := c.validateWrite(ctx, w.op, w.key, w.value); err != nil {
		return err
	}
	_, err := c.strategy.store(ctx, w)
	return err
}

// Create stores value under key only if the key does not exist.
func (c *casBase) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return c.conditional(ctx, iqkvs.OpCreate, key, value, o, casAbsent)
}

// Replace stores value under key only if the key already exists.
func (c *casBase) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return c.conditional(ctx, iqkvs.OpReplace, key, value, o, casPresent)
}

// conditional is the shared half of Create and Replace.
func (c *casBase) conditional(
	ctx context.Context, op iqkvs.Operation, key string, value []byte,
	o iqkvs.WriteOptions, cond casCondition,
) (bool, error) {
	if err := c.validateWrite(ctx, op, key, value); err != nil {
		return false, err
	}
	millis, err := expiryFor(op, o.TTL, false)
	if err != nil {
		return false, err
	}
	written, err := c.strategy.store(ctx, casWrite{
		op:     op,
		key:    key,
		value:  value,
		cond:   cond,
		expiry: millis,
		// Keeping an expiry means nothing on a write that creates the key, and
		// asking for it beside an expiry is a contradiction the caller should
		// not have to reason about.
		keepExpiry: o.PreserveTTL && millis == 0 && cond == casPresent,
	})
	if err != nil {
		return false, err
	}
	return written.applied, nil
}

// Swap stores value under key and returns what was there before.
func (c *casBase) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if err := c.validateWrite(ctx, iqkvs.OpSwap, key, value); err != nil {
		return nil, false, err
	}
	millis, err := expiryFor(iqkvs.OpSwap, o.TTL, false)
	if err != nil {
		return nil, false, err
	}
	written, err := c.strategy.store(ctx, casWrite{
		op:           iqkvs.OpSwap,
		key:          key,
		value:        value,
		expiry:       millis,
		keepExpiry:   o.PreserveTTL && millis == 0,
		wantPrevious: true,
	})
	if err != nil || !written.hadPrevious {
		return nil, false, err
	}
	// What comes back is already the caller's bytes: a strategy that wraps a
	// value unwraps the previous one before returning it, because it is the
	// only thing that knows it wrapped it. Decoding here as well would strip a
	// second envelope from a value that merely looked like one, which is
	// exactly the value a caller of the other Redis driver could have written.
	return written.previous, true, nil
}

// Delete removes key, and with it whatever the strategy keeps beside it.
//
// A delete that left a version key behind would leave a version for a key that
// is not there, which the next write would then have to notice. Removing both
// in one command is what keeps the pair from drifting apart.
func (c *casBase) Delete(ctx context.Context, key string) error {
	if err := c.validateKey(ctx, iqkvs.OpDelete, key); err != nil {
		return err
	}
	c.counters.trip()
	companions := c.strategy.companions([]string{key})
	if len(companions) == 0 {
		return c.base.Delete(ctx, key)
	}
	err := c.base.client.Do(ctx, c.base.deleteCommand(append([]string{key}, companions...)...)).Error()
	return c.base.wrap(iqkvs.OpDelete, err, true, true)
}

// Exists reports whether key is present.
func (c *casBase) Exists(ctx context.Context, key string) (bool, error) {
	if err := c.validateKey(ctx, iqkvs.OpExists, key); err != nil {
		return false, err
	}
	c.counters.trip()
	return c.base.Exists(ctx, key)
}

// Touch sets a new expiry on an existing key, and on what the strategy keeps
// beside it.
//
// The two expiries travel together for the same reason the writes do: a version
// key that outlived its value would answer for a key that is not there.
func (c *casBase) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if err := c.validateKey(ctx, iqkvs.OpTouch, key); err != nil {
		return false, err
	}
	c.counters.trip()
	companions := c.strategy.companions([]string{key})
	if len(companions) == 0 {
		return c.base.Touch(ctx, key, ttl)
	}
	millis, err := expiryFor(iqkvs.OpTouch, ttl, true)
	if err != nil {
		return false, err
	}
	replies := c.base.client.DoMulti(ctx,
		c.base.client.B().Pexpire().Key(key).Milliseconds(millis).Build(),
		c.base.client.B().Pexpire().Key(companions[0]).Milliseconds(millis).Build())
	if len(replies) != 2 {
		return false, c.base.misaligned(iqkvs.OpTouch)
	}
	applied, err := replies[0].AsInt64()
	if err != nil {
		return false, c.base.wrap(iqkvs.OpTouch, err, true, true)
	}
	if err := replies[1].Error(); err != nil {
		return false, c.base.wrap(iqkvs.OpTouch, err, true, true)
	}
	return applied > 0, nil
}

// Persist removes the expiry from key and from what the strategy keeps beside
// it.
func (c *casBase) Persist(ctx context.Context, key string) (bool, error) {
	if err := c.validateKey(ctx, iqkvs.OpPersist, key); err != nil {
		return false, err
	}
	c.counters.trip()
	companions := c.strategy.companions([]string{key})
	if len(companions) == 0 {
		return c.base.Persist(ctx, key)
	}
	replies := c.base.client.DoMulti(ctx,
		c.base.client.B().Persist().Key(key).Build(),
		c.base.client.B().Exists().Key(key).Build(),
		c.base.client.B().Persist().Key(companions[0]).Build())
	if len(replies) != 3 {
		return false, c.base.misaligned(iqkvs.OpPersist)
	}
	removed, err := replies[0].AsInt64()
	if err != nil {
		return false, c.base.wrap(iqkvs.OpPersist, err, true, true)
	}
	if err := replies[2].Error(); err != nil {
		return false, c.base.wrap(iqkvs.OpPersist, err, true, true)
	}
	if removed > 0 {
		return true, nil
	}
	// PERSIST answers zero both for a key that is not there and for one that
	// never expired, and the portable contract tells them apart, so the
	// existence check travelled with the command rather than after it.
	present, err := replies[1].AsInt64()
	if err != nil {
		return false, c.base.wrap(iqkvs.OpPersist, err, false, true)
	}
	return present > 0, nil
}

// GetAndTouch returns the value stored under key and sets a new expiry on it.
func (c *casBase) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	if err := c.validateKey(ctx, iqkvs.OpGetAndTouch, key); err != nil {
		return nil, false, err
	}
	c.counters.trip()
	companions := c.strategy.companions([]string{key})
	if len(companions) == 0 {
		stored, found, err := c.base.GetAndTouch(ctx, key, ttl)
		if err != nil || !found {
			return nil, found, err
		}
		value, err := c.strategy.decode(stored)
		return value, err == nil, err
	}

	millis, err := expiryFor(iqkvs.OpGetAndTouch, ttl, true)
	if err != nil {
		return nil, false, err
	}
	replies := c.base.client.DoMulti(ctx,
		c.base.client.B().Getex().Key(key).PxMilliseconds(millis).Build(),
		c.base.client.B().Pexpire().Key(companions[0]).Milliseconds(millis).Build())
	if len(replies) != 2 {
		return nil, false, c.base.misaligned(iqkvs.OpGetAndTouch)
	}
	stored, err := replies[0].ToString()
	switch {
	case isMiss(err):
		return nil, false, nil
	case err != nil:
		return nil, false, c.base.wrap(iqkvs.OpGetAndTouch, err, true, true)
	}
	if err := replies[1].Error(); err != nil {
		return nil, false, c.base.wrap(iqkvs.OpGetAndTouch, err, true, true)
	}
	value, err := c.strategy.decode([]byte(stored))
	return value, err == nil, err
}

// Expiration returns the expiry state of key, which is the value's rather than
// the strategy's.
func (c *casBase) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if err := c.validateKey(ctx, iqkvs.OpExpiration, key); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	c.counters.trip()
	return c.base.Expiration(ctx, key)
}

// GetMany reads several keys in one operation.
func (c *casBase) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	for _, key := range keys {
		if err := c.validateKey(ctx, iqkvs.OpGetMany, key); err != nil {
			return dst, err
		}
	}
	at := len(dst)
	c.counters.trip()
	dst, err := c.base.GetMany(ctx, keys, dst)
	if err != nil {
		return dst, err
	}
	for i := at; i < len(dst); i++ {
		if !dst[i].Found {
			continue
		}
		value, decodeErr := c.strategy.decode(dst[i].Value)
		if decodeErr != nil {
			dst[i].Err = decodeErr
			continue
		}
		dst[i].Value = value
	}
	return dst, nil
}

// SetMany writes several keys, which is not indivisible.
func (c *casBase) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := c.validateItems(ctx, iqkvs.OpSetMany, items); err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	return c.strategy.storeMany(ctx, iqkvs.OpSetMany, items, false)
}

// AtomicSetMany stores every item or none, within one hash slot.
func (c *casBase) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := c.validateItems(ctx, iqkvs.OpSetMany, items); err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	keys := make([]string, len(items))
	for i, item := range items {
		keys[i] = item.Key
	}
	if err := c.base.requireOneScope(iqkvs.OpSetMany, keys); err != nil {
		return err
	}
	return c.strategy.storeMany(ctx, iqkvs.OpSetMany, items, true)
}

// DeleteMany removes several keys, and what the strategy keeps beside each.
func (c *casBase) DeleteMany(ctx context.Context, keys []string) error {
	for _, key := range keys {
		if err := c.validateKey(ctx, iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
	}
	c.counters.trip()
	err := c.base.DeleteMany(ctx, c.withCompanions(keys))
	var batch *iqkvs.BatchError
	if !errors.As(err, &batch) {
		return err
	}
	return &iqkvs.BatchError{
		Indexes: callerPositions(batch.Indexes, len(keys)),
		Partial: batch.Partial,
		Err:     batch.Err,
	}
}

// callerPositions turns positions in [casBase.withCompanions]'s list into
// positions in the caller's.
//
// An item is the pair, so a key whose version key was not removed is one that
// failed: a caller who was not told would leave the version key behind.
func callerPositions(failed []int, keys int) []int {
	out := make([]int, len(failed))
	for i, at := range failed {
		out[i] = at % keys
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// AtomicDeleteMany removes every key or none, within one hash slot.
//
// The version keys join the batch without widening its scope: each one carries
// its value's hash tag, so a batch that was in one slot still is.
func (c *casBase) AtomicDeleteMany(ctx context.Context, keys []string) error {
	for _, key := range keys {
		if err := c.validateKey(ctx, iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
	}
	if err := c.base.requireOneScope(iqkvs.OpDeleteMany, keys); err != nil {
		return err
	}
	c.counters.trip()
	return c.base.AtomicDeleteMany(ctx, c.withCompanions(keys))
}

// withCompanions returns the caller's keys followed by the strategy's.
func (c *casBase) withCompanions(keys []string) []string {
	companions := c.strategy.companions(keys)
	if len(companions) == 0 {
		return keys
	}
	return append(slices.Clone(keys), companions...)
}

// DeletePrefix removes every key under a prefix, and what the strategy keeps
// beside each.
//
// It enumerates and removes in batches rather than collecting the whole prefix
// first, which is what the store it wraps does and for the same reason: holding
// a large prefix in memory to delete it is a way of failing on exactly the
// prefixes that most need removing.
func (c *casBase) DeletePrefix(ctx context.Context, prefix string) error {
	if err := c.base.guard(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	if !c.strategy.reserves() {
		return c.base.DeletePrefix(ctx, prefix)
	}
	if prefix == "" {
		return driverutil.Invalid(iqkvs.OpDelete, driverName, errUnscopedDelete)
	}

	batch := make([]string, 0, c.base.cfg.MaxKeysPerRequest)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := c.DeleteMany(ctx, batch)
		batch = batch[:0]
		return err
	}
	for key, err := range c.Keys(ctx, iqkvs.ScanOptions{Prefix: prefix, Unbounded: true}) {
		if err != nil {
			return err
		}
		batch = append(batch, key)
		if len(batch) < cap(batch) {
			continue
		}
		if err := flush(); err != nil {
			return err
		}
	}
	return flush()
}

// Scan yields the entries matching o, with the caller's own values in them.
//
// Two things happen here that do not happen in the store this wraps. A value is
// decoded, because in the envelope mode what is stored is not what was written;
// and a key the strategy keeps for itself is skipped, because a caller asking
// for the keys in their scope means their keys. Skipping is not filtering after
// the fact for the caller's sake alone: a version key yielded as an entry would
// be enumerated, read and possibly deleted by anything walking the store.
func (c *casBase) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		walk, limit := c.enumeration(o)
		yielded := 0
		for entry, err := range c.base.Scan(ctx, walk) {
			if err != nil {
				yield(iqkvs.ScanEntry{}, err)
				return
			}
			if c.strategy.reserved(entry.Key) {
				continue
			}
			if o.Values && len(entry.Value) > 0 {
				value, decodeErr := c.strategy.decode(entry.Value)
				if decodeErr != nil {
					yield(iqkvs.ScanEntry{}, decodeErr)
					return
				}
				entry.Value = value
			}
			if !yield(entry, nil) {
				return
			}
			yielded++
			if limit > 0 && yielded >= limit {
				return
			}
		}
	}
}

// Keys yields only the keys matching o, without the ones the strategy keeps for
// itself.
func (c *casBase) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		walk, limit := c.enumeration(o)
		yielded := 0
		for key, err := range c.base.Keys(ctx, walk) {
			if err != nil {
				yield("", err)
				return
			}
			if c.strategy.reserved(key) {
				continue
			}
			if !yield(key, nil) {
				return
			}
			yielded++
			if limit > 0 && yielded >= limit {
				return
			}
		}
	}
}

// enumeration is the options the store underneath is walked with, and the bound
// this store applies to what comes back.
//
// A strategy that keeps keys of its own makes the caller's bound this store's
// job. The walk underneath yields the caller's keys and this driver's together
// and stops when it has yielded the caller's number of them, so a bound spent
// down there is spent partly on keys that are then thrown away, so a bounded
// enumeration returns fewer keys than it was asked for, and on a keyspace whose
// version keys are reached first it returns none. The keys are all
// present throughout, so the scan descriptor's MayMiss does not cover it; the
// walk simply stopped early. So the walk runs unbounded and the count is kept
// here, over the entries the caller is actually given.
//
// What it costs is that an enumeration finding fewer keys than the bound now
// walks the whole scope rather than stopping at the bound's worth of anything.
// That is what a bound means, and the walk it replaces was cheaper only because
// it was spending the bound on the wrong keys.
//
// A bound of nought is left exactly as the caller gave it, because an
// enumeration that is neither bounded nor explicitly unbounded is one the store
// underneath refuses, and refusing it is right.
func (c *casBase) enumeration(o iqkvs.ScanOptions) (iqkvs.ScanOptions, int) {
	if !c.strategy.reserves() || o.Unbounded || o.Limit <= 0 {
		return o, 0
	}
	walk := o
	walk.Unbounded, walk.Limit = true, 0
	return walk, o.Limit
}

// NewIterator returns the same enumeration as [casBase.Scan], as an iterator
// that can refuse an option before the walk begins.
func (c *casBase) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := c.base.scanOptions(ctx, o); err != nil {
		return nil, err
	}
	return iqkvs.IterSeq(c.Scan(ctx, o)), nil
}

// CompareAndSwapValue replaces the value under key if the current value is the
// one the caller last saw.
//
// An absent key matches no old value, including the empty one: otherwise
// "replace the empty value" would create keys, which is what Create is for.
func (c *casBase) CompareAndSwapValue(
	ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions,
) (bool, error) {
	if err := c.validateWrite(ctx, iqkvs.OpCompareAndSwap, key, replacement); err != nil {
		return false, err
	}
	millis, err := expiryFor(iqkvs.OpCompareAndSwap, o.TTL, false)
	if err != nil {
		return false, err
	}
	applied, _, err := c.strategy.swap(ctx, casSwap{
		op:            iqkvs.OpCompareAndSwap,
		key:           key,
		byValue:       true,
		expectedValue: old,
		value:         replacement,
		expiry:        millis,
		keepExpiry:    o.PreserveTTL && millis == 0,
	})
	return applied, err
}

// getVersioned is the versioned read the shapes that expose a version publish.
func (c *casBase) getVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	if err := c.validateKey(ctx, iqkvs.OpGet, key); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	value, version, found, err := c.strategy.load(ctx, key)
	if err != nil || !found {
		return iqkvs.VersionedValue{}, found, err
	}
	return iqkvs.VersionedValue{Value: value, Version: casVersion(version)}, true, nil
}

// revision is the numeric form of the version, for a caller who would rather
// compare two integers than two opaque tokens.
//
// The versions this driver issues really are increasing integers per key, which
// is what [iqkvs.NumericVersion] is for: they move on by one with every write
// this store makes. Where a key starts is not a number to read anything into,
// and one that is removed and created again starts somewhere else, so that no
// version it had before is handed out twice. A value another client wrote has no revision of
// its own and reports zero, which is a number no version this driver issues
// ever takes.
func (c *casBase) revision(ctx context.Context, key string) (uint64, bool, error) {
	if err := c.validateKey(ctx, iqkvs.OpGet, key); err != nil {
		return 0, false, err
	}
	_, version, found, err := c.strategy.load(ctx, key)
	if err != nil || !found {
		return 0, found, err
	}
	if version < 1 {
		return 0, true, nil
	}
	return uint64(version), true, nil
}

// compareAndSwap is the version-conditioned write the shapes that expose a
// version publish.
func (c *casBase) compareAndSwap(
	ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	if err := c.validateWrite(ctx, iqkvs.OpCompareAndSwap, key, replacement); err != nil {
		return false, iqkvs.Version{}, err
	}
	version, err := casVersionNumber(iqkvs.OpCompareAndSwap, expected)
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	millis, err := expiryFor(iqkvs.OpCompareAndSwap, o.TTL, false)
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	applied, next, err := c.strategy.swap(ctx, casSwap{
		op:              iqkvs.OpCompareAndSwap,
		key:             key,
		expectedVersion: version,
		value:           replacement,
		expiry:          millis,
		keepExpiry:      o.PreserveTTL && millis == 0,
	})
	if err != nil || !applied {
		return false, iqkvs.Version{}, err
	}
	return true, casVersion(next), nil
}

// compareAndDelete is the version-conditioned delete.
func (c *casBase) compareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	if err := c.validateKey(ctx, iqkvs.OpCompareAndDelete, key); err != nil {
		return false, err
	}
	version, err := casVersionNumber(iqkvs.OpCompareAndDelete, expected)
	if err != nil {
		return false, err
	}
	return c.strategy.drop(ctx, key, version)
}

// validateKey refuses a key the published limits refuse, before anything is
// sent.
//
// The limits are this store's rather than the store it wraps, and they are not
// always the same: a mode that keeps a key beside each of the caller's has to
// hold both within what the server accepts, so the key limit here is the
// smaller one.
func (c *casBase) validateKey(ctx context.Context, op iqkvs.Operation, key string) error {
	if err := c.base.guard(ctx, op); err != nil {
		return err
	}
	if err := driverutil.ValidateKey(op, driverName, key, c.desc.Limits, c.base.cfg.AllowEmptyKey); err != nil {
		return err
	}
	if c.strategy.reserved(key) {
		// The strategy would overwrite this key with its own bookkeeping, and no
		// enumeration would yield it back. Refusing it by name is the same
		// answer this store gives a key whose version key would land on another
		// node, and for the same reason: a write this driver cannot keep is
		// refused before it is made rather than after it is lost.
		return driverutil.Invalid(op, driverName, errKeyInReservedSpace)
	}
	if c.strategy.reserves() && c.base.cfg.Cluster && !companionInSlot(key) {
		// A cluster sends a command to the node that owns its keys, and the
		// programs here read a value and its version together. A key whose
		// version key would be on another node is refused before anything is
		// sent, rather than becoming a cross-slot error from the server or, in
		// a client that routed by the first key, a version written on one node
		// for a value on another.
		return driverutil.Invalid(op, driverName, errKeyHasNoSlotForItsVersion)
	}
	return nil
}

// validateWrite refuses a key or a value the published limits refuse.
func (c *casBase) validateWrite(ctx context.Context, op iqkvs.Operation, key string, value []byte) error {
	if err := c.validateKey(ctx, op, key); err != nil {
		return err
	}
	return driverutil.ValidateValue(op, driverName, value, c.desc.Limits)
}

// validateItems applies the published limits to a whole batch before anything
// is sent.
func (c *casBase) validateItems(ctx context.Context, op iqkvs.Operation, items []iqkvs.SetItem) error {
	for _, item := range items {
		if err := c.validateWrite(ctx, op, item.Key, item.Value); err != nil {
			return err
		}
		if _, err := expiryFor(op, item.TTL, false); err != nil {
			return err
		}
	}
	return nil
}

// describe builds this store's description of itself from the one it wraps and
// the strategy it carries.
//
// Everything here is a consequence of the strategy rather than of the server,
// which is why it is settled at construction and never read again: what the
// server decides was decided by the probe before this store existed.
func (c *casBase) describe() iqkvs.Descriptor {
	d := c.base.Descriptor()
	d.Support = maps.Clone(d.Support)
	d.Notes = slices.Clone(d.Notes)
	if d.Support == nil {
		d.Support = map[iqkvs.Capability]iqkvs.SupportLevel{}
	}

	d.Capabilities |= iqkvs.CapValueCAS
	d.Support[iqkvs.CapValueCAS] = c.strategy.support()
	if c.strategy.versioned() {
		d.Capabilities |= iqkvs.CapVersion
		d.Support[iqkvs.CapVersion] = c.strategy.support()
		// A counter is a value, and a version has to move with every value.
		// INCRBY cannot carry the version, and a counter added up inside a
		// program would be Lua's arithmetic rather than the server's, which
		// loses exactness above the range a double represents. So the
		// capability goes rather than becoming a quieter version of itself.
		d.Capabilities &^= iqkvs.CapCounter
		delete(d.Support, iqkvs.CapCounter)
		// And the field that said how they were stored, which outlived the
		// capability and told a caller reading the descriptor's fields that
		// this store keeps counters as the server's decimal text while a
		// caller reading its bits was told there are none.
		d.CounterEncoding = iqkvs.CounterEncodingNone
	}
	if c.strategy.reserves() {
		// DBSIZE counts every key in the database, and this strategy writes one
		// of its own beside each of the caller's. A count taken here would be
		// the caller's keys plus this driver's bookkeeping, which is wrong
		// rather than approximate.
		d.Capabilities &^= iqkvs.CapLen | iqkvs.CapBytes
		delete(d.Support, iqkvs.CapLen)
		delete(d.Support, iqkvs.CapBytes)
	}

	if overhead := c.strategy.valueOverhead(0); overhead > 0 {
		// A value that fits the server exactly does not fit it inside an
		// envelope, and the caller is owed the refusal here rather than from
		// the server after the whole value has been sent.
		d.Limits.MaxValueBytes -= overhead
	}
	if c.strategy.reserves() {
		// The key this strategy keeps is the caller's key twice at worst, so a
		// key it could not name is a key it cannot keep a version for.
		d.Limits.MaxKeyBytes = maxKeyWithCompanion(d.Limits.MaxKeyBytes)
	}

	d.Implementation += ", compare-and-swap " + c.strategy.mode().String()
	d.Notes = c.notesFor(d.Notes)
	return d
}

// strategyNotes are the facts about a strategy that no descriptor field
// carries, including the ones that replace a note the store underneath
// publishes and this store has made false.
func (c *casBase) strategyNotes() []string {
	notes := []string{
		"Compare-and-swap is " + c.strategy.mode().String() + ", which is " + c.strategy.native() +
			". criterion 34 compares the five strategies, and no default is promoted, so a caller chooses one with redis.WithCAS and lives with what it costs.",
		"There is no Clear. This store's scope is a logical database it shares with whatever else the operator put there, so a clear would remove keys this store never wrote. DeletePrefix removes a scope that exists, which is what a namespaced store clears itself by, and the command that empties the whole database is not on this store at all: it is on the store redis.Open returns, behind Config.AllowFlush, and is reached from here only through Client().",
	}
	if c.base.cfg.AllowFlush {
		// The store underneath publishes a note saying the command that empties
		// the database is permitted, and it names two methods this store does
		// not have. Dropping that note and saying nothing would leave a caller
		// who deliberately set the flag believing they had what they asked for,
		// so it is replaced rather than removed.
		notes = append(notes,
			"Config.AllowFlush is set and gives this store nothing. It permits the command that empties the whole database on the store redis.Open returns, which is a different store from this one, and there is no method here that issues it: a caller holding this store reaches the command only through Client(), where it is their own call rather than one this driver made for them.")
	}
	if c.strategy.versioned() {
		notes = append(notes,
			"There is no counter. A version has to move with every change to a value, so an increment would have to move it too. Under the envelope that cannot be done at all: INCRBY against an enveloped value is a type error, and a number added up inside a program is Lua's arithmetic rather than the server's, which stops being exact beyond the range a double represents. Under the other versioned modes it could be done, by a program or a transaction that increments and then writes the version beside it, and it is not: the capability is dropped for every versioned mode rather than kept in some of them, so that a caller comparing the strategies reads one answer rather than four. A caller who needs a counter opens a store with no versioning, where the increment is the server's own.")
	}
	switch {
	case c.strategy.mode() == CASEnvelope && c.strategy.versioned():
		notes = append(notes,
			"Values are stored inside an envelope, so a value this store wrote is not one a plain GET reads and INCRBY cannot be applied to it. Anything else reading this keyspace sees the envelope, and a value written by anything else is reported here as having no version of its own, which no compare-and-swap will match.")
	case c.strategy.reserves():
		notes = append(notes,
			"A second key is kept beside every value, holding its version and carrying the value's own hash tag so that both are on one node. It doubles the number of keys, it is counted by DBSIZE, which is why this store reports no count and no size, and it is skipped by every enumeration this store performs. A key of that shape is refused by name when it is given to this store, because a value written under one would be overwritten by this driver's own bookkeeping and yielded by no enumeration; a caller who writes one through Client() has written into this driver's own space.")
	}
	if c.strategy.mode() == CASTransaction {
		notes = append(notes,
			"A swap holds one connection for the length of an attempt and is retried a bounded number of times when another client changes the key in between. A key that is contended beyond that bound is reported as a conflict rather than retried until the deadline.")
	}
	if c.strategy.mode() == CASFunction {
		notes = append(notes,
			"The function library is a deployment step. This store opened because the probe found it loaded; a server whose library is removed afterwards answers that the function is missing, and this driver reports that rather than loading it, because loading it would be provisioning.")
	}
	return notes
}
