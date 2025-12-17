package redis

import (
	"context"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/rediswire"
	"github.com/redis/rueidis"
	"iter"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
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
	return c.base.DeleteMany(ctx, c.withCompanions(keys))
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
// is what [iqkvs.NumericVersion] is for: they start at one and move on with
// every write this store makes. A value another client wrote has no revision of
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

// casRepresentation is what a strategy stores for one key.
//
// It is separate from the mechanism that runs the comparison because the two
// are independent: the same sidecar representation is reached by a script and
// by a function, and the same plain representation is reached by a script, by a
// watched transaction and by the server's own modifier. Writing them as one
// axis would be five implementations of one algorithm.
//
// It is an alias for the shared package's type rather than a type of its own,
// because the representation decides the bytes on the server and both Redis
// drivers have to name the same three.
type casRepresentation = rediswire.Representation

const (
	// repPlain stores the caller's bytes and keeps no version. It is what
	// every mode uses when the caller did not ask for versioning.
	repPlain = rediswire.RepPlain
	// repEnvelope stores the version in front of the caller's bytes.
	repEnvelope = rediswire.RepEnvelope
	// repSidecar stores the caller's bytes unchanged and the version in a key
	// beside them.
	repSidecar = rediswire.RepSidecar
)

// luaScript is one program, the number of keys it takes and the identity the
// server caches it under.
//
// The key count is part of the script rather than of the call site because it
// is what separates keys from arguments on the wire: a script invoked with the
// wrong count reads a key as an argument, which in a cluster also means the
// command reaches the wrong node. A test holds every call to the count declared
// here.
//
// The program itself and its digest come from [rediswire]; this type is how
// they are carried inside this driver.
type luaScript struct {
	// name is what the function is registered as in the library, and what an
	// error names.
	name string
	// keys is how many keys the script takes, or [variableKeys] for a script
	// whose key count is the batch's size.
	keys int
	// source is the program. Everything it reads comes from KEYS and ARGV, and
	// nothing in it is built by concatenating a command name, which the telemetry contract
	// makes a control rather than a style.
	source string
	// sha is the identity EVALSHA asks for, computed once beside the source so
	// that the steady state of a call is one round trip.
	sha string
}

// variableKeys marks a script whose key count is the size of the batch it is
// given rather than a constant.
const variableKeys = rediswire.VariableKeys

// casScripts are the four programs one representation needs.
type casScripts struct {
	// set writes a value and maintains the version.
	set luaScript
	// swap writes a value only if the version or the value is the expected
	// one.
	swap luaScript
	// drop removes a key only if the version is the expected one.
	drop luaScript
	// many writes several values in one command, which is what an indivisible
	// batch becomes.
	many luaScript
}

// all returns the programs this representation has, so that a test can walk
// them without naming each.
//
// A representation that keeps no version has one program and three zero values
// beside it, and those are skipped rather than checked: there is no program to
// hold to anything.
func (c casScripts) all() []luaScript {
	out := make([]luaScript, 0, 4)
	for _, script := range []luaScript{c.set, c.swap, c.drop, c.many} {
		if script.name != "" {
			out = append(out, script)
		}
	}
	return out
}

// scriptCAS is the strategy behind candidates (a), (b) and (c).
//
// The three differ in two fields and nothing else: which representation they
// keep, and whether the program is reached by its hash or by its name. That is
// what makes the comparison between them a comparison rather than an anecdote.
type scriptCAS struct {
	base    *Store
	selects CASMode
	rep     casRepresentation
	// asFunction sends FCALL rather than EVALSHA, which is candidate (c). The
	// program is the same text either way, because the library is built from
	// these sources.
	asFunction bool
	scripts    casScripts
	stats      *casCounters
}

// newScriptCAS builds candidate (a), (b) or (c).
func newScriptCAS(s *Store, mode CASMode, versioning bool) *scriptCAS {
	rep := repPlain
	switch {
	case !versioning:
		rep = repPlain
	case mode == CASEnvelope:
		rep = repEnvelope
	default:
		rep = repSidecar
	}
	return &scriptCAS{
		base:       s,
		selects:    mode,
		rep:        rep,
		asFunction: mode == CASFunction,
		scripts:    scriptsFor(rep),
		stats:      &casCounters{},
	}
}

func (s *scriptCAS) mode() CASMode          { return s.selects }
func (s *scriptCAS) versioned() bool        { return s.rep != repPlain }
func (s *scriptCAS) reserves() bool         { return s.rep == repSidecar }
func (s *scriptCAS) counters() *casCounters { return s.stats }
func (s *scriptCAS) support() iqkvs.SupportLevel {
	// A server-side program is what the support level calls emulated-strong: it
	// is composed from several commands and keeps the indivisibility of one,
	// because the server runs the whole of it before anything else.
	return iqkvs.EmulatedStrong
}

// native names the commands a swap becomes, which is the mapping document's
// column no toolkit can check.
func (s *scriptCAS) native() string {
	switch {
	case s.asFunction && s.rep == repSidecar:
		return "FCALL over the value and the version key beside it"
	case s.asFunction:
		return "FCALL comparing the value already stored"
	case s.rep == repEnvelope:
		return "EVALSHA over the value envelope, and EVAL when the server's script cache has lost it"
	case s.rep == repSidecar:
		return "EVALSHA over the value and the version key beside it, and EVAL when the server's script cache has lost it"
	default:
		return "EVALSHA comparing the value already stored, and EVAL when the server's script cache has lost it"
	}
}

// valueOverhead is what the envelope adds to the published value limit.
//
// A value that fits the server exactly does not fit it with a version in front
// of it, so the limit this store publishes is the server's own limit less the
// widest envelope, and a caller is refused here rather than by the server.
func (s *scriptCAS) valueOverhead(int) int {
	if s.rep == repEnvelope {
		return envelopeOverheadBound
	}
	return 0
}

// decode turns what the server holds into what the caller stored.
func (s *scriptCAS) decode(stored []byte) ([]byte, error) {
	if s.rep != repEnvelope {
		return stored, nil
	}
	payload, _ := decodeEnvelope(stored)
	// A value another client wrote is handed back as it is rather than
	// refused: this store shares its keyspace, and a read that failed on
	// somebody else's value would turn their write into this store's outage.
	return payload, nil
}

// reserved reports a key this strategy keeps for itself.
func (s *scriptCAS) reserved(key string) bool {
	return s.rep == repSidecar && isCompanionKey(key)
}

// companions returns the version keys kept beside these keys.
func (s *scriptCAS) companions(keys []string) []string {
	if s.rep != repSidecar {
		return nil
	}
	out := make([]string, len(keys))
	for i, key := range keys {
		out[i] = companionKey(key)
	}
	return out
}

// keysFor is the key list one call passes through KEYS.
func (s *scriptCAS) keysFor(key string) []string {
	if s.rep == repSidecar {
		return []string{key, companionKey(key)}
	}
	return []string{key}
}

// load reads a key and the version it is at.
func (s *scriptCAS) load(ctx context.Context, key string) ([]byte, int64, bool, error) {
	return casLoad(ctx, s.base, s.rep, s.stats, key)
}

// casLoad reads a key and its version for whichever representation a strategy
// keeps.
//
// It is one function rather than one per strategy because reading is where the
// representation is the whole of the difference: the envelope is in the value,
// the sidecar is in a second key, and a mode with no version reads the key and
// reports none. Two strategies that read the same representation differently
// would be a difference the benchmark attributed to the mechanism.
func casLoad(
	ctx context.Context, store *Store, rep casRepresentation, stats *casCounters, key string,
) ([]byte, int64, bool, error) {
	switch rep {
	case repSidecar:
		// One MGET rather than two GETs: the version key carries the caller's
		// key's hash tag, so both are on one node and one command answers
		// both. Reading them separately would also let a write land between
		// them and report a version that does not describe the value.
		stats.trip()
		values, found, errs, err := store.mget(ctx, iqkvs.OpGet, []string{key, companionKey(key)})
		if err != nil {
			return nil, 0, false, err
		}
		if joined := driverutil.CollectBatchErrors(errs); joined != nil {
			return nil, 0, false, joined
		}
		if !found[0] {
			return nil, 0, false, nil
		}
		version := int64(versionForeign)
		if found[1] {
			if parsed, parseErr := strconv.ParseInt(values[1], 10, 64); parseErr == nil && parsed > 0 {
				version = parsed
			}
		}
		return []byte(values[0]), version, true, nil
	case repEnvelope:
		stats.trip()
		stored, found, err := store.Get(ctx, key)
		if err != nil || !found {
			return nil, 0, found, err
		}
		payload, version := decodeEnvelope(stored)
		return payload, version, true, nil
	default:
		stats.trip()
		value, found, err := store.Get(ctx, key)
		return value, 0, found, err
	}
}

// store writes one key, maintaining the version where there is one.
func (s *scriptCAS) store(ctx context.Context, w casWrite) (casWritten, error) {
	if s.rep == repPlain {
		return plainStore(ctx, s.base, s.stats, w)
	}
	keys := s.keysFor(w.key)
	args := []string{
		rueidis.BinaryString(w.value),
		expiryArgument(w.expiry, w.keepExpiry),
		w.cond.argument(),
		boolArgument(w.wantPrevious),
	}
	result, err := s.call(ctx, w.op, s.scripts.set, keys, args)
	if err != nil {
		return casWritten{}, err
	}
	written, err := s.readWritten(w.op, result)
	if err != nil {
		return casWritten{}, err
	}
	if written.applied {
		s.stats.stored(len(w.value), s.overheadFor(w.key, written.version))
	}
	return written, nil
}

// storeMany writes several keys in one command per group of keys one node owns.
func (s *scriptCAS) storeMany(ctx context.Context, op iqkvs.Operation, items []iqkvs.SetItem, atomic bool) error {
	if s.rep == repPlain {
		return plainStoreMany(ctx, s.base, s.stats, items, atomic)
	}
	groups := [][]int{}
	switch {
	case atomic:
		// An indivisible batch is one command however large it is, because two
		// commands that are each indivisible are not one batch that is. The
		// caller has already been held to one hash slot.
		positions := make([]int, len(items))
		for i := range items {
			positions[i] = i
		}
		groups = append(groups, positions)
	default:
		keys := make([]string, len(items))
		for i, item := range items {
			keys[i] = item.Key
		}
		groups = s.base.groupBySlot(keys)
	}

	built := make([]scriptArguments, 0, len(groups))
	commands := make([]rueidis.Completed, 0, len(groups))
	for _, group := range groups {
		keys := make([]string, 0, len(group)*2)
		args := make([]string, 0, len(group)*2)
		for _, at := range group {
			keys = append(keys, s.keysFor(items[at].Key)...)
			millis, _ := expiryFor(op, items[at].TTL, false)
			args = append(args, rueidis.BinaryString(items[at].Value), expiryArgument(millis, false))
		}
		// The keys and the arguments are kept beside the command because a
		// built command cannot be read back, and the recovery from a server
		// that has forgotten the program has to send exactly the same ones.
		built = append(built, scriptArguments{keys: keys, args: args})
		commands = append(commands, s.build(s.scripts.many, keys, args))
	}

	s.stats.trip()
	replies := s.base.client.DoMulti(ctx, commands...)
	if len(replies) != len(commands) {
		return s.base.misaligned(op)
	}
	errs := make([]error, len(items))
	for i, reply := range replies {
		err := reply.Error()
		if err != nil && isNoScript(err) {
			// The server's script cache has lost the program, which happens
			// after SCRIPT FLUSH and after a restart. The source goes again
			// with the same keys and arguments, which is the recovery the
			// hash-cached form exists to make rare rather than impossible.
			s.stats.scriptReloads.Add(1)
			reply = s.base.client.Do(ctx, s.buildSourceWith(s.scripts.many, built[i].keys, built[i].args))
			err = reply.Error()
		}
		if err != nil {
			wrapped := s.base.wrap(op, err, true, true)
			for _, at := range groups[i] {
				errs[at] = wrapped
			}
			continue
		}
		for _, at := range groups[i] {
			s.stats.stored(len(items[at].Value), s.overheadFor(items[at].Key, 1))
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// swap replaces a value when the condition on its current state holds.
func (s *scriptCAS) swap(ctx context.Context, r casSwap) (bool, int64, error) {
	if s.rep == repPlain {
		return s.swapPlain(ctx, r)
	}
	expected := strconv.FormatInt(r.expectedVersion, 10)
	comparison := "ver"
	if r.byValue {
		comparison, expected = "val", rueidis.BinaryString(r.expectedValue)
	}
	args := []string{
		comparison,
		expected,
		rueidis.BinaryString(r.value),
		expiryArgument(r.expiry, r.keepExpiry),
	}
	result, err := s.call(ctx, r.op, s.scripts.swap, s.keysFor(r.key), args)
	if err != nil {
		return false, 0, err
	}
	written, err := s.readWritten(r.op, result)
	if err != nil {
		return false, 0, err
	}
	if written.applied {
		s.stats.stored(len(r.value), s.overheadFor(r.key, written.version))
	}
	return written.applied, written.version, nil
}

// swapPlain is the value comparison when no version is kept, which is one
// program comparing what is stored with what the caller last saw.
func (s *scriptCAS) swapPlain(ctx context.Context, r casSwap) (bool, int64, error) {
	args := []string{
		rueidis.BinaryString(r.expectedValue),
		rueidis.BinaryString(r.value),
		expiryArgument(r.expiry, r.keepExpiry),
	}
	result, err := s.call(ctx, r.op, s.scripts.swap, []string{r.key}, args)
	if err != nil {
		return false, 0, err
	}
	applied, err := result.AsInt64()
	if err != nil {
		return false, 0, s.base.wrap(r.op, err, true, true)
	}
	if applied == 1 {
		s.stats.stored(len(r.value), 0)
	}
	return applied == 1, 0, nil
}

// drop removes a key when its version is still the expected one.
func (s *scriptCAS) drop(ctx context.Context, key string, expected int64) (bool, error) {
	result, err := s.call(ctx, iqkvs.OpCompareAndDelete, s.scripts.drop, s.keysFor(key),
		[]string{strconv.FormatInt(expected, 10)})
	if err != nil {
		return false, err
	}
	dropped, err := result.AsInt64()
	if err != nil {
		return false, s.base.wrap(iqkvs.OpCompareAndDelete, err, true, true)
	}
	return dropped == 1, nil
}

// call issues one program and recovers from a server that has forgotten it.
//
// The steady state is one round trip: the program is asked for by its hash, and
// the server has it because something ran it. A server that answers NOSCRIPT
// has had its cache flushed or has restarted, and the source goes with the same
// keys and arguments rather than being loaded separately, because SCRIPT LOAD
// would be a second round trip whose only purpose is to make the third one
// work.
//
// A function is asked for by name and has no such recovery: a library that is
// not there is a deployment step nobody performed, and reloading it here would
// be the provisioning the read-only diagnostics rule forbids. The error says so.
func (s *scriptCAS) call(
	ctx context.Context, op iqkvs.Operation, script luaScript, keys, args []string,
) (rueidis.RedisResult, error) {
	s.stats.trip()
	result := s.base.client.Do(ctx, s.build(script, keys, args))
	err := result.Error()
	if err == nil {
		return result, nil
	}
	if s.asFunction || !isNoScript(err) {
		return result, s.base.wrap(op, err, true, true)
	}
	s.stats.scriptReloads.Add(1)
	s.stats.trip()
	result = s.base.client.Do(ctx, s.buildSourceWith(script, keys, args))
	if err := result.Error(); err != nil {
		return result, s.base.wrap(op, err, true, true)
	}
	return result, nil
}

// build assembles one invocation.
//
// Every key goes through KEYS and every argument through ARGV, and the key
// count is the script's own rather than the call site's. Nothing here builds a
// command by joining strings: the builder writes each argument as its own
// protocol element, so a value that looks like a command is a value.
func (s *scriptCAS) build(script luaScript, keys, args []string) rueidis.Completed {
	count := script.keys
	if count == variableKeys {
		count = len(keys)
	}
	if s.asFunction {
		return s.base.client.B().Fcall().Function(script.name).
			Numkeys(int64(count)).Key(keys...).Arg(args...).Build()
	}
	return s.base.client.B().Evalsha().Sha1(script.sha).
		Numkeys(int64(count)).Key(keys...).Arg(args...).Build()
}

// buildSourceWith is the same invocation with the program's text instead of its
// hash, which is what a server that has forgotten it is sent.
func (s *scriptCAS) buildSourceWith(script luaScript, keys, args []string) rueidis.Completed {
	count := script.keys
	if count == variableKeys {
		count = len(keys)
	}
	return s.base.client.B().Eval().Script(script.source).
		Numkeys(int64(count)).Key(keys...).Arg(args...).Build()
}

// readWritten reads the reply the set and swap programs share.
//
// The shape is deliberately one shape: the first element says whether the write
// happened, the second is the version it is at, and the third is the value that
// was there when the caller asked for it. A program that answered differently
// per operation would be three reply formats to keep in step with three call
// sites.
func (s *scriptCAS) readWritten(op iqkvs.Operation, result rueidis.RedisResult) (casWritten, error) {
	items, err := result.ToArray()
	if err != nil {
		return casWritten{}, s.base.wrap(op, err, true, true)
	}
	if len(items) == 0 {
		return casWritten{}, driverutil.Wrap(op, driverName, errForeignFunctionReply,
			driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever})
	}
	applied, err := items[0].ToString()
	if err != nil {
		return casWritten{}, s.base.wrap(op, err, true, true)
	}
	if applied != "1" {
		return casWritten{}, nil
	}
	written := casWritten{applied: true}
	if len(items) > 1 {
		version, err := items[1].ToString()
		if err != nil {
			return casWritten{}, s.base.wrap(op, err, true, true)
		}
		parsed, parseErr := strconv.ParseInt(version, 10, 64)
		if parseErr != nil {
			return casWritten{}, driverutil.Wrap(op, driverName, errForeignFunctionReply,
				driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever})
		}
		written.version = parsed
	}
	if len(items) > 2 {
		previous, err := items[2].ToString()
		if err != nil {
			return casWritten{}, s.base.wrap(op, err, true, true)
		}
		written.previous, written.hadPrevious = []byte(previous), true
	}
	return written, nil
}

// overheadFor is what one write costs beyond the caller's bytes.
//
// The envelope pays it in the value and the sidecar pays it in a second key,
// whose name and whose contents are both storage the caller did not ask for.
// Reporting both under one number is what lets Redis compare-and-swap put the two strategies
// in one column.
func (s *scriptCAS) overheadFor(key string, version int64) int {
	switch s.rep {
	case repEnvelope:
		return len(envelopeTag) + len(envelopeSeparator) + len(strconv.FormatInt(version, 10))
	case repSidecar:
		return len(companionKey(key)) + len(strconv.FormatInt(version, 10))
	default:
		return 0
	}
}

// scriptArguments are the keys and the arguments one built command carried,
// kept beside it so that a batch the server has forgotten the program for can
// be sent again unchanged.
type scriptArguments struct {
	keys []string
	args []string
}

// isNoScript reports the server answering that it does not have the program.
//
// It is a text prefix because that is what the protocol carries: the reply is
// an error whose first word is the condition, and no client library turns it
// into a type. A prefix rather than a substring, so that a value quoted inside
// somebody else's error cannot be mistaken for one.
func isNoScript(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "NOSCRIPT")
}

// expiryArgument renders a write's expiry for a program.
//
// Zero clears whatever expiry the key had, which is what an ordinary write
// does; a negative number keeps it, which is KEEPTTL; and a positive number is
// the milliseconds to live. One argument rather than two, because two would
// have a combination that means nothing and a program that has to refuse it.
func expiryArgument(millis int64, keep bool) string {
	switch {
	case millis > 0:
		return strconv.FormatInt(millis, 10)
	case keep:
		return "-1"
	default:
		return "0"
	}
}

// boolArgument renders a flag for a program, which reads it as a character
// rather than parsing a word.
func boolArgument(v bool) string {
	if v {
		return "1"
	}
	return "0"
}

// plainStore is the write path of a mode that keeps no version.
//
// It is the store's own methods rather than a program, and that is the point:
// when there is no version to maintain, a compare-and-swap mode changes nothing
// about what is stored or what is sent, so the only difference between the
// store from Open and this one is the swap itself. Any other difference would
// make the benchmark's unversioned rows a comparison between adapters.
func plainStore(ctx context.Context, s *Store, stats *casCounters, w casWrite) (casWritten, error) {
	o := iqkvs.WriteOptions{
		TTL:         time.Duration(w.expiry) * time.Millisecond,
		PreserveTTL: w.keepExpiry,
	}
	stats.trip()
	// The bytes are counted after the write rather than before it, so that a
	// conditional write that did not happen does not appear in the storage the
	// strategy asked for.
	written, err := plainWrite(ctx, s, w, o)
	if err == nil && written.applied {
		stats.stored(len(w.value), 0)
	}
	return written, err
}

// plainWrite is the store's own command for one write.
func plainWrite(ctx context.Context, s *Store, w casWrite, o iqkvs.WriteOptions) (casWritten, error) {
	switch {
	case w.cond == casAbsent:
		applied, err := s.Create(ctx, w.key, w.value, o)
		return casWritten{applied: applied}, err
	case w.cond == casPresent:
		applied, err := s.Replace(ctx, w.key, w.value, o)
		return casWritten{applied: applied}, err
	case w.wantPrevious:
		previous, had, err := s.Swap(ctx, w.key, w.value, o)
		return casWritten{applied: err == nil, previous: previous, hadPrevious: had}, err
	case w.expiry > 0:
		return casWritten{applied: true}, s.SetTTL(ctx, w.key, w.value, o.TTL)
	default:
		return casWritten{applied: true}, s.Set(ctx, w.key, w.value)
	}
}

// plainStoreMany is the batch write of a mode that keeps no version.
func plainStoreMany(ctx context.Context, s *Store, stats *casCounters, items []iqkvs.SetItem, atomic bool) error {
	stats.trip()
	for _, item := range items {
		stats.stored(len(item.Value), 0)
	}
	if atomic {
		return s.AtomicSetMany(ctx, items)
	}
	return s.SetMany(ctx, items)
}

// casAttempts is how many times a watched transaction is retried before the
// caller is told that the key is too busy.
//
// It is bounded rather than a loop until the context dies, for the reason
// section 7 gives about an emulated counter: a caller who asked for one
// compare-and-swap is owed an answer, and a strategy that spins until a
// deadline turns somebody else's write rate into this call's latency. Running
// out is a conflict, which is a class a caller can act on.
const casAttempts = 5

// watchCAS is candidate (d): WATCH, MULTI and EXEC.
//
// It needs no scripting and runs on every server, which is the whole of its
// case. What it costs is in every method here: a connection nobody else may use
// for the length of an attempt, a read and a write as separate round trips, and
// a retry when somebody changed the key in between.
type watchCAS struct {
	base  *Store
	rep   casRepresentation
	stats *casCounters
}

// newWatchCAS builds candidate (d).
func newWatchCAS(s *Store, versioning bool) *watchCAS {
	rep := repPlain
	if versioning {
		// The version has nowhere else to live: this candidate has no program
		// to put it inside the value with, so it is the key beside it.
		rep = repSidecar
	}
	return &watchCAS{base: s, rep: rep, stats: &casCounters{}}
}

func (w *watchCAS) mode() CASMode          { return CASTransaction }
func (w *watchCAS) versioned() bool        { return w.rep != repPlain }
func (w *watchCAS) reserves() bool         { return w.rep == repSidecar }
func (w *watchCAS) counters() *casCounters { return w.stats }

// support is emulated-strong: the comparison and the write are several commands
// with a watch holding them together, which keeps the indivisibility and is not
// one command.
func (w *watchCAS) support() iqkvs.SupportLevel { return iqkvs.EmulatedStrong }

// native names the commands a swap becomes.
func (w *watchCAS) native() string {
	return "WATCH, the read, MULTI, SET and EXEC on one connection, retried a bounded number of times"
}

// valueOverhead is nothing: this candidate stores the caller's bytes as they
// are.
func (w *watchCAS) valueOverhead(int) int { return 0 }

// decode is the identity: nothing is wrapped around a value here.
func (w *watchCAS) decode(stored []byte) ([]byte, error) { return stored, nil }

// reserved reports a key this candidate keeps for itself.
func (w *watchCAS) reserved(key string) bool { return w.rep == repSidecar && isCompanionKey(key) }

// companions returns the version keys kept beside these keys.
func (w *watchCAS) companions(keys []string) []string {
	if w.rep != repSidecar {
		return nil
	}
	out := make([]string, len(keys))
	for i, key := range keys {
		out[i] = companionKey(key)
	}
	return out
}

// keysFor is the key and, where there is one, its version key.
func (w *watchCAS) keysFor(key string) []string {
	if w.rep == repSidecar {
		return []string{key, companionKey(key)}
	}
	return []string{key}
}

// load reads a key and the version it is at.
func (w *watchCAS) load(ctx context.Context, key string) ([]byte, int64, bool, error) {
	return casLoad(ctx, w.base, w.rep, w.stats, key)
}

// store writes one key, moving the version on with it.
//
// An unconditional write needs no watch: MULTI holds the value and the version
// together, and INCR inside it is the server's own arithmetic, so nobody can
// interleave. A conditional one does, because the condition is read before the
// write and the key can change in between, which is the window WATCH closes.
func (w *watchCAS) store(ctx context.Context, req casWrite) (casWritten, error) {
	if w.rep == repPlain {
		return plainStore(ctx, w.base, w.stats, req)
	}
	for attempt := range casAttempts {
		if attempt > 0 {
			w.stats.retries.Add(1)
		}
		written, again, err := w.attemptStore(ctx, req)
		if err != nil || !again {
			return written, err
		}
	}
	return casWritten{}, w.exhausted(req.op)
}

// attemptStore is one pass at a write, reporting whether it was discarded and
// should be attempted again.
func (w *watchCAS) attemptStore(ctx context.Context, req casWrite) (casWritten, bool, error) {
	var (
		written casWritten
		again   bool
		failure error
	)
	err := w.base.client.Dedicated(func(d rueidis.DedicatedClient) error {
		keys := w.keysFor(req.key)
		watched := req.cond != casAny || req.wantPrevious
		if watched {
			// The condition and the previous value are both read before the
			// write, so the key is watched across the pair: EXEC then does
			// nothing at all if anybody changed it, which is the difference
			// between a conditional write and a read followed by a write.
			w.stats.trip()
			replies := d.DoMulti(ctx,
				d.B().Watch().Key(keys...).Build(),
				d.B().Get().Key(req.key).Build())
			if len(replies) != 2 {
				failure = w.base.misaligned(req.op)
				return nil
			}
			if err := replies[0].Error(); err != nil {
				failure = w.base.wrap(req.op, err, false, true)
				return nil
			}
			previous, err := replies[1].ToString()
			switch {
			case isMiss(err):
				if req.cond == casPresent {
					failure = w.unwatch(ctx, d, req.op)
					return nil
				}
			case err != nil:
				failure = w.base.wrap(req.op, err, false, true)
				return nil
			default:
				if req.cond == casAbsent {
					failure = w.unwatch(ctx, d, req.op)
					return nil
				}
				if req.wantPrevious {
					written.previous, written.hadPrevious = []byte(previous), true
				}
			}
		}

		w.stats.trip()
		queued := w.writeCommands(d, req)
		commands := make([]rueidis.Completed, 0, len(queued)+2)
		commands = append(commands, d.B().Multi().Build().SetSlot(req.key))
		commands = append(commands, queued...)
		commands = append(commands, d.B().Exec().Build().SetSlot(req.key))
		replies := d.DoMulti(ctx, commands...)
		if len(replies) != len(commands) {
			failure = w.base.misaligned(req.op)
			return nil
		}
		version, discarded, err := w.executed(req.op, replies)
		switch {
		case err != nil:
			failure = err
		case discarded:
			// Somebody changed a watched key between the read and EXEC, so
			// nothing was applied and the whole attempt is made again.
			again = true
			written = casWritten{}
		default:
			written.applied = true
			written.version = version
			w.stats.stored(len(req.value), w.overheadFor(req.key, version))
		}
		return nil
	})
	if err != nil {
		return casWritten{}, false, w.base.wrap(req.op, err, true, true)
	}
	return written, again, failure
}

// writeCommands are the commands one write queues inside MULTI.
//
// The value and its version are written with the same expiry in the same
// transaction, which is what keeps a version key from outliving the value it
// describes or dying before it.
func (w *watchCAS) writeCommands(d rueidis.DedicatedClient, req casWrite) []rueidis.Completed {
	version := companionKey(req.key)
	value := rueidis.BinaryString(req.value)
	switch {
	case req.expiry > 0:
		px := strconv.FormatInt(req.expiry, 10)
		return []rueidis.Completed{
			d.B().Arbitrary("SET").Keys(req.key).Args(value, "PX", px).Build(),
			d.B().Incr().Key(version).Build(),
			d.B().Pexpire().Key(version).Milliseconds(req.expiry).Build(),
		}
	case req.keepExpiry:
		return []rueidis.Completed{
			d.B().Arbitrary("SET").Keys(req.key).Args(value, "KEEPTTL").Build(),
			d.B().Incr().Key(version).Build(),
		}
	default:
		return []rueidis.Completed{
			d.B().Arbitrary("SET").Keys(req.key).Args(value).Build(),
			d.B().Incr().Key(version).Build(),
			d.B().Persist().Key(version).Build(),
		}
	}
}

// executed reads what EXEC answered.
//
// A null reply is the transaction the server discarded because a watched key
// changed, which is the ordinary outcome of losing a race rather than a
// failure. The version is the reply to the INCR inside it, which is the second
// queued command in every shape above.
func (w *watchCAS) executed(op iqkvs.Operation, replies []rueidis.RedisResult) (int64, bool, error) {
	for _, reply := range replies[:len(replies)-1] {
		if err := reply.Error(); err != nil {
			return 0, false, w.base.wrap(op, err, true, false)
		}
	}
	items, err := replies[len(replies)-1].ToArray()
	switch {
	case isMiss(err):
		return 0, true, nil
	case err != nil:
		return 0, false, w.base.wrap(op, err, true, true)
	case len(items) < 2:
		return 0, false, driverutil.Wrap(op, driverName, errMisalignedReply,
			driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever, Ambiguous: true})
	}
	for _, item := range items {
		if err := item.Error(); err != nil && !isMiss(err) {
			// A command that failed when it ran leaves the ones before it
			// applied, because Redis has no rollback. The batch promised the
			// value and its version together, so this is reported as a write
			// that took effect and did not keep its promise.
			class := classify(err, true, true)
			class.Ambiguous = true
			return 0, false, driverutil.Wrap(op, driverName, errTransactionPartlyApplied, class)
		}
	}
	version, err := items[1].AsInt64()
	if err != nil {
		return 0, false, w.base.wrap(op, err, true, true)
	}
	return version, false, nil
}

// storeMany writes a batch, one transaction per group of keys one node owns.
//
// This candidate cannot span hash slots, so a batch that does becomes one
// transaction per slot: several round trips where a program would be one. That
// is the cost the plan names, made visible rather than hidden behind a batch
// interface that looks the same as the others.
func (w *watchCAS) storeMany(ctx context.Context, op iqkvs.Operation, items []iqkvs.SetItem, atomic bool) error {
	if w.rep == repPlain {
		return plainStoreMany(ctx, w.base, w.stats, items, atomic)
	}
	keys := make([]string, len(items))
	for i, item := range items {
		keys[i] = item.Key
	}
	groups := w.base.groupBySlot(keys)
	if atomic {
		positions := make([]int, len(items))
		for i := range items {
			positions[i] = i
		}
		groups = [][]int{positions}
	}

	errs := make([]error, len(items))
	for _, group := range groups {
		if err := w.storeGroup(ctx, op, items, group); err != nil {
			for _, at := range group {
				errs[at] = err
			}
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// storeGroup writes one group of items in one transaction.
func (w *watchCAS) storeGroup(ctx context.Context, op iqkvs.Operation, items []iqkvs.SetItem, group []int) error {
	var failure error
	err := w.base.client.Dedicated(func(d rueidis.DedicatedClient) error {
		slotKey := items[group[0]].Key
		commands := make([]rueidis.Completed, 0, len(group)*3+2)
		commands = append(commands, d.B().Multi().Build().SetSlot(slotKey))
		for _, at := range group {
			millis, _ := expiryFor(op, items[at].TTL, false)
			commands = append(commands, w.writeCommands(d, casWrite{
				op:     op,
				key:    items[at].Key,
				value:  items[at].Value,
				expiry: millis,
			})...)
		}
		commands = append(commands, d.B().Exec().Build().SetSlot(slotKey))

		w.stats.trip()
		replies := d.DoMulti(ctx, commands...)
		if len(replies) != len(commands) {
			failure = w.base.misaligned(op)
			return nil
		}
		switch _, discarded, execErr := w.executed(op, replies); {
		case execErr != nil:
			failure = execErr
		default:
			switch {
			case discarded:
				// Nothing here watches, so a discarded transaction is the server
				// doing something this driver did not ask for.
				failure = driverutil.Wrap(op, driverName, errTransactionDiscarded,
					driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate})
			default:
				for _, at := range group {
					w.stats.stored(len(items[at].Value), w.overheadFor(items[at].Key, 1))
				}
			}
		}
		return nil
	})
	if err != nil {
		return w.base.wrap(op, err, true, true)
	}
	return failure
}

// swap replaces a value when the condition on its current state holds.
func (w *watchCAS) swap(ctx context.Context, r casSwap) (bool, int64, error) {
	for attempt := range casAttempts {
		if attempt > 0 {
			w.stats.retries.Add(1)
		}
		applied, version, again, err := w.attemptSwap(ctx, r)
		if err != nil || !again {
			return applied, version, err
		}
	}
	return false, 0, w.exhausted(r.op)
}

// attemptSwap is one pass at a compare-and-swap.
func (w *watchCAS) attemptSwap(ctx context.Context, r casSwap) (bool, int64, bool, error) {
	var (
		applied bool
		version int64
		again   bool
		failure error
	)
	err := w.base.client.Dedicated(func(d rueidis.DedicatedClient) error {
		keys := w.keysFor(r.key)
		w.stats.trip()
		reads := []rueidis.Completed{
			d.B().Watch().Key(keys...).Build(),
			d.B().Get().Key(r.key).Build(),
		}
		if w.rep == repSidecar {
			reads = append(reads, d.B().Get().Key(companionKey(r.key)).Build())
		}
		replies := d.DoMulti(ctx, reads...)
		if len(replies) != len(reads) {
			failure = w.base.misaligned(r.op)
			return nil
		}
		if err := replies[0].Error(); err != nil {
			failure = w.base.wrap(r.op, err, false, true)
			return nil
		}

		current, err := replies[1].ToString()
		present := true
		switch {
		case isMiss(err):
			present = false
		case err != nil:
			failure = w.base.wrap(r.op, err, false, true)
			return nil
		}
		held := int64(0)
		if present && w.rep == repSidecar {
			held = versionForeign
			switch raw, err := replies[2].ToString(); {
			case err != nil:
				if !isMiss(err) {
					failure = w.base.wrap(r.op, err, false, true)
					return nil
				}
			default:
				if parsed, parseErr := strconv.ParseInt(raw, 10, 64); parseErr == nil && parsed > 0 {
					held = parsed
				}
			}
		}
		if !w.matches(r, present, current, held) {
			failure = w.unwatch(ctx, d, r.op)
			return nil
		}
		next := held + 1
		if held < 0 {
			next = 1
		}

		w.stats.trip()
		queued := w.swapCommands(d, r, next)
		commands := make([]rueidis.Completed, 0, len(queued)+2)
		commands = append(commands, d.B().Multi().Build().SetSlot(r.key))
		commands = append(commands, queued...)
		commands = append(commands, d.B().Exec().Build().SetSlot(r.key))
		replies = d.DoMulti(ctx, commands...)
		if len(replies) != len(commands) {
			failure = w.base.misaligned(r.op)
			return nil
		}
		if err := w.executedSwap(r.op, replies); err != nil {
			failure = err
			return nil
		}
		if w.discarded(replies[len(replies)-1]) {
			again = true
			return nil
		}
		applied, version = true, next
		w.stats.stored(len(r.value), w.overheadFor(r.key, next))
		return nil
	})
	if err != nil {
		return false, 0, false, w.base.wrap(r.op, err, true, true)
	}
	return applied, version, again, failure
}

// matches reports whether the key is in the state the caller expects.
//
// A foreign version, which is a value with no version key beside it, matches
// nothing: this driver did not write it and cannot say what state it is in.
func (w *watchCAS) matches(r casSwap, present bool, current string, held int64) bool {
	if r.byValue {
		return present && current == string(r.expectedValue)
	}
	if !present {
		return r.expectedVersion == 0
	}
	return held > 0 && held == r.expectedVersion
}

// swapCommands are the commands one swap queues inside MULTI.
func (w *watchCAS) swapCommands(d rueidis.DedicatedClient, r casSwap, next int64) []rueidis.Completed {
	value := rueidis.BinaryString(r.value)
	var commands []rueidis.Completed
	switch {
	case r.expiry > 0:
		px := strconv.FormatInt(r.expiry, 10)
		commands = append(commands, d.B().Arbitrary("SET").Keys(r.key).Args(value, "PX", px).Build())
	case r.keepExpiry:
		commands = append(commands, d.B().Arbitrary("SET").Keys(r.key).Args(value, "KEEPTTL").Build())
	default:
		commands = append(commands, d.B().Arbitrary("SET").Keys(r.key).Args(value).Build())
	}
	if w.rep != repSidecar {
		return commands
	}
	version := companionKey(r.key)
	commands = append(commands, d.B().Arbitrary("SET").Keys(version).Args(strconv.FormatInt(next, 10)).Build())
	switch {
	case r.expiry > 0:
		commands = append(commands, d.B().Pexpire().Key(version).Milliseconds(r.expiry).Build())
	case !r.keepExpiry:
		commands = append(commands, d.B().Persist().Key(version).Build())
	}
	return commands
}

// drop removes a key when its version is still the expected one.
func (w *watchCAS) drop(ctx context.Context, key string, expected int64) (bool, error) {
	for attempt := range casAttempts {
		if attempt > 0 {
			w.stats.retries.Add(1)
		}
		dropped, again, err := w.attemptDrop(ctx, key, expected)
		if err != nil || !again {
			return dropped, err
		}
	}
	return false, w.exhausted(iqkvs.OpCompareAndDelete)
}

// attemptDrop is one pass at a conditional delete.
func (w *watchCAS) attemptDrop(ctx context.Context, key string, expected int64) (bool, bool, error) {
	op := iqkvs.OpCompareAndDelete
	var (
		dropped bool
		again   bool
		failure error
	)
	err := w.base.client.Dedicated(func(d rueidis.DedicatedClient) error {
		keys := w.keysFor(key)
		w.stats.trip()
		replies := d.DoMulti(ctx,
			d.B().Watch().Key(keys...).Build(),
			d.B().Exists().Key(key).Build(),
			d.B().Get().Key(companionKey(key)).Build())
		if len(replies) != 3 {
			failure = w.base.misaligned(op)
			return nil
		}
		if err := replies[0].Error(); err != nil {
			failure = w.base.wrap(op, err, false, true)
			return nil
		}
		present, err := replies[1].AsInt64()
		if err != nil {
			failure = w.base.wrap(op, err, false, true)
			return nil
		}
		held := int64(versionForeign)
		if raw, err := replies[2].ToString(); err == nil {
			if parsed, parseErr := strconv.ParseInt(raw, 10, 64); parseErr == nil && parsed > 0 {
				held = parsed
			}
		}
		if present == 0 || held != expected || expected < 1 {
			failure = w.unwatch(ctx, d, op)
			return nil
		}

		w.stats.trip()
		commands := []rueidis.Completed{
			d.B().Multi().Build().SetSlot(key),
			d.B().Unlink().Key(keys...).Build(),
			d.B().Exec().Build().SetSlot(key),
		}
		replies = d.DoMulti(ctx, commands...)
		if len(replies) != len(commands) {
			failure = w.base.misaligned(op)
			return nil
		}
		if err := w.executedSwap(op, replies); err != nil {
			failure = err
			return nil
		}
		if w.discarded(replies[len(replies)-1]) {
			again = true
			return nil
		}
		dropped = true
		return nil
	})
	if err != nil {
		return false, false, w.base.wrap(op, err, true, true)
	}
	return dropped, again, failure
}

// executedSwap reports a transaction that failed rather than one that was
// discarded, which the caller tells apart with [watchCAS.discarded].
func (w *watchCAS) executedSwap(op iqkvs.Operation, replies []rueidis.RedisResult) error {
	for _, reply := range replies[:len(replies)-1] {
		if err := reply.Error(); err != nil {
			return w.base.wrap(op, err, true, false)
		}
	}
	items, err := replies[len(replies)-1].ToArray()
	switch {
	case isMiss(err):
		return nil
	case err != nil:
		return w.base.wrap(op, err, true, true)
	}
	for _, item := range items {
		if err := item.Error(); err != nil && !isMiss(err) {
			class := classify(err, true, true)
			class.Ambiguous = true
			return driverutil.Wrap(op, driverName, errTransactionPartlyApplied, class)
		}
	}
	return nil
}

// discarded reports the null EXEC that says a watched key changed.
func (w *watchCAS) discarded(exec rueidis.RedisResult) bool {
	_, err := exec.ToArray()
	return isMiss(err)
}

// unwatch releases the watch on a connection this attempt is not going to write
// on.
//
// Leaving it would hold the watch until the connection is given back, and the
// library gives it back to a pool where the next borrower would inherit it.
func (w *watchCAS) unwatch(ctx context.Context, d rueidis.DedicatedClient, op iqkvs.Operation) error {
	w.stats.trip()
	if err := d.Do(ctx, d.B().Unwatch().Build()).Error(); err != nil {
		return w.base.wrap(op, err, false, true)
	}
	return nil
}

// exhausted is the refusal when every attempt was discarded.
func (w *watchCAS) exhausted(op iqkvs.Operation) error {
	return driverutil.Wrap(op, driverName, errAttemptsExhausted,
		driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate})
}

// overheadFor is what one write costs beyond the caller's bytes, which here is
// the version key and its contents.
func (w *watchCAS) overheadFor(key string, version int64) int {
	if w.rep != repSidecar {
		return 0
	}
	return len(companionKey(key)) + len(strconv.FormatInt(version, 10))
}
