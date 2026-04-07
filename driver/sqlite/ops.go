package sqlite

import (
	"context"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"iter"
	"slices"
	"time"
)

// The operations below forward to internal/sqlkv, whose comments give their
// semantics in full. A capability the descriptor does not advertise is
// withdrawn from Features, so a caller who asks through it never reaches the
// method.

// SetTTL stores value under key with an expiry, which must be positive.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return s.core.SetTTL(ctx, key, value, ttl)
}

// Exists reports whether key holds a live value, without reading it.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) { return s.core.Exists(ctx, key) }

// Expiration reports key's deadline, judged on the clock that judges
// liveness.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	return s.core.Expiration(ctx, key)
}

// Touch gives a live key a new expiry and reports whether there was one. It
// moves the key's version.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	return s.core.Touch(ctx, key, ttl)
}

// Persist clears a live key's expiry and reports whether there was a key. It
// moves the key's version.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	return s.core.Persist(ctx, key)
}

// GetVersioned returns a live value with the token a later write can be
// conditioned on.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	return s.core.GetVersioned(ctx, key)
}

// Create writes key only if it holds no live value; a lapsed key counts as
// absent.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return s.core.Create(ctx, key, value, o)
}

// Replace writes key only if it holds a live value.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return s.core.Replace(ctx, key, value, o)
}

// CompareAndSwap writes key only if its live value carries expected; the
// zero version expects no live value.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version,
	replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	return s.core.CompareAndSwap(ctx, key, expected, replacement, o)
}

// CompareAndDelete deletes key only if its live value carries expected.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	return s.core.CompareAndDelete(ctx, key, expected)
}

// Increment adds delta to a decimal counter, creating it at delta with an
// expiry of ttl (none when zero) if key holds no live value.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	return s.core.Increment(ctx, key, delta, ttl)
}

// Scan enumerates live entries in bytewise key order, a keyset page at a
// time.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return s.core.Scan(ctx, o)
}

// Keys enumerates live keys in bytewise order.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return s.core.Keys(ctx, o)
}

// Len counts the live entries; it reads every one.
func (s *Store) Len(ctx context.Context) (int64, error) { return s.core.Len(ctx) }

// Bytes sums the live entries' key and value lengths; it reads every one.
func (s *Store) Bytes(ctx context.Context) (int64, error) { return s.core.Bytes(ctx) }

// Clear deletes every entry in the store's table.
func (s *Store) Clear(ctx context.Context) error { return s.core.Clear(ctx) }

// DeletePrefix deletes every key beginning with prefix in one statement.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	return s.core.DeletePrefix(ctx, prefix)
}

// GetMany reads several keys; the results are in the order of keys.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	return s.core.GetMany(ctx, keys, dst)
}

// SetMany writes several keys in one transaction, in ascending key order.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return s.core.SetMany(ctx, items)
}

// DeleteMany deletes several keys in one transaction, in ascending key order.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	return s.core.DeleteMany(ctx, keys)
}

// Sweep removes rows whose deadline passed more than SweepGrace ago, at most
// limit of them or every one when limit is zero, in batches of SweepBatch,
// and reports how many it removed. A lapsed row is never served whether or
// not it is swept; sweeping reclaims its space. A key written again while a
// sweep runs keeps its new value.
func (s *Store) Sweep(ctx context.Context, limit int) (int, error) { return s.core.Sweep(ctx, limit) }

// Revision returns key's write counter: one when the key is created, and
// again when it is written after a delete or a lapse; every write to a live
// key moves it by one, Touch and Persist included.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	return s.core.Revision(ctx, key)
}

// CompareAndSwapValue writes key only if its live value is old, byte for
// byte, in one conditional UPDATE. An absent or lapsed key matches nothing.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	return s.core.CompareAndSwapValue(ctx, key, old, replacement, o)
}

// LenPrefix counts the live entries under prefix in one statement over the
// key range; it reads every row in the range.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	return s.core.LenPrefix(ctx, prefix)
}

// GetAndTouch returns key's live value and gives it a new expiry, ttl from
// now, which must be positive. It is a write: it moves the key's version.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	return s.core.GetAndTouch(ctx, key, ttl)
}

// Swap stores value under key and returns the live value it replaced; a
// lapsed key counts as absent.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	return s.core.Swap(ctx, key, value, o)
}

// View calls fn with key's live value without copying it, where the client
// lends its buffer; the slice is valid only while fn runs and must not be
// kept or modified. fn's error is returned unchanged.
func (s *Store) View(ctx context.Context, key string, fn func(value []byte) error) (bool, error) {
	return s.core.View(ctx, key, fn)
}

// Get returns the value stored under key, if it is present and has not
// lapsed. A found empty value is an empty slice, never nil.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return s.core.Get(ctx, key)
}

// Set stores value under key with no expiry, clearing any earlier one. A
// key that had lapsed is written as a new key: a fresh version and a
// revision that starts again at one.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	return s.core.Set(ctx, key, value)
}

// Delete removes key. Deleting an absent key is not an error.
func (s *Store) Delete(ctx context.Context, key string) error {
	return s.core.Delete(ctx, key)
}

// Txn runs fn in a transaction: BEGIN IMMEDIATE on the one writer, fn's reads
// on that connection and its writes buffered, then applied in key order and
// committed. Every transaction runs alone, so the descriptor publishes
// Serializable. fn runs again only when the attempt conflicted, bounded by
// Config.TxnAttempts; it must reach the store only through its Tx, because a
// write through the store itself waits for the writer the transaction holds.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error { return s.core.Txn(ctx, fn) }

// TxnWithOptions runs fn in a transaction as Txn does, bounded by
// o.MaxAttempts.
func (s *Store) TxnWithOptions(ctx context.Context, o iqkvs.TxnOptions, fn func(iqkvs.Tx) error) error {
	return s.core.TxnWithOptions(ctx, o, fn)
}

// AtomicSetMany writes every item or none, in one BEGIN IMMEDIATE
// transaction. An invalid item, or a batch beyond Config.MaxBatchOps or
// MaxBatchBytes, refuses the whole batch before anything is written.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return s.core.AtomicSetMany(ctx, items)
}

// AtomicDeleteMany removes every key or none, as AtomicSetMany writes.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	return s.core.AtomicDeleteMany(ctx, keys)
}

// statements is this engine's text for the catalogue, one file per group.
func statements() []sqlkv.Statement {
	return slices.Concat(
		pointStatements(),
		ttlStatements(),
		versionsStatements(),
		scanStatements(),
		batchStatements(),
		durabilityStatements(),
	)
}

// strategies sets each group's strategies on the spec, from the group's own
// file.
func strategies(sp *sqlkv.Spec) {
	ttlStrategies(sp)
	versionsStrategies(sp)
	scanStrategies(sp)
	batchStrategies(sp)
	durabilityStrategies(sp)
}
