package file

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"
)

// Get returns a key's value.
//
// The returned slice belongs to the caller: it was read from a file and is not
// shared with anything. Retaining it is safe.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return nil, false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}

	rec, found, err := s.readFile(iqkvs.OpGet, key)
	if err != nil || !found {
		return nil, false, err
	}
	// The value aliases the buffer the whole file was read into, which is
	// larger than the value. Clipping releases the header and the key.
	return slices.Clip(rec.value), true, nil
}

// GetString returns a key's value as a string.
func (s *Store) GetString(ctx context.Context, key string) (string, bool, error) {
	value, found, err := s.Get(ctx, key)
	if err != nil || !found {
		return "", false, err
	}
	return string(value), true, nil
}

// Append appends a key's value to dst.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	value, found, err := s.Get(ctx, key)
	if err != nil || !found {
		return dst, false, err
	}
	return append(dst, value...), true, nil
}

// View calls fn with the value, which is valid only for the call.
//
// Here the restriction costs nothing to honour and buys nothing either: the
// bytes came from a file and belong to nobody else. It is implemented so that
// a caller written against View works against this store, and the contract is
// stated as the interface states it so that code moved to a store where it
// matters still behaves.
func (s *Store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return false, err
	}

	rec, found, err := s.readFile(iqkvs.OpGet, key)
	if err != nil || !found {
		return false, err
	}
	return true, fn(rec.value)
}

// Exists reports whether a key is present, without returning its value.
//
// It still reads the file, because the expiry and the key are in it. What it
// saves is the copy and the value's transfer to the caller.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	if err := s.check(ctx, iqkvs.OpExists); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpExists, key); err != nil {
		return false, err
	}
	_, found, err := s.readFile(iqkvs.OpExists, key)
	return found, err
}

// Set writes a key.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	return s.write(ctx, iqkvs.OpSet, key, value, iqkvs.WriteOptions{})
}

// SetString writes a key from a string.
func (s *Store) SetString(ctx context.Context, key, value string) error {
	return s.Set(ctx, key, []byte(value))
}

// SetTTL writes a key with an expiry.
//
// The expiry must be positive: this call exists to set one, so a zero is a
// mistake rather than a request for a persistent value.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if ttl <= 0 {
		return driverutil.Invalid(iqkvs.OpSet, driverName,
			fmt.Errorf("%w: file: SetTTL needs a positive expiry, got %v", iqkvs.ErrInvalidTTL, ttl))
	}
	return s.write(ctx, iqkvs.OpSet, key, value, iqkvs.WriteOptions{TTL: ttl})
}

// write is the one path every unconditional write takes.
func (s *Store) write(ctx context.Context, op iqkvs.Operation, key string, value []byte, o iqkvs.WriteOptions) error {
	if err := s.checkWrite(ctx, op); err != nil {
		return err
	}
	if err := s.validateKey(op, key); err != nil {
		return err
	}
	if err := driverutil.ValidateValue(op, driverName, value, s.limits()); err != nil {
		return err
	}
	if o.TTL < 0 {
		return driverutil.Invalid(op, driverName,
			fmt.Errorf("%w: file: the expiry is %v", iqkvs.ErrInvalidTTL, o.TTL))
	}

	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()

	prev, found, err := s.readFile(op, key)
	if err != nil && !errors.Is(err, iqkvs.ErrCorrupt) {
		return err
	}
	// A corrupt file is overwritten rather than defended: the caller is
	// replacing the value, and refusing would leave a key nothing can repair.

	return s.writeFile(op, s.nextRecord(key, value, prev, found, o))
}

// nextRecord builds the record to write, carrying the version forward.
func (s *Store) nextRecord(key string, value []byte, prev record, found bool, o iqkvs.WriteOptions) record {
	rec := record{key: key, value: value}
	if found {
		rec.version = prev.version + 1
		rec.birth = prev.birth
	} else {
		rec.version = 1
		rec.birth = s.nextBirth()
	}

	switch {
	case o.TTL > 0:
		rec.expiresAt = s.expiryFor(o.TTL)
	case o.PreserveTTL && found:
		rec.expiresAt = prev.expiresAt
	default:
		rec.expiresAt = 0
	}
	return rec
}

// expiryFor converts a duration to the stored unix second.
//
// It rounds up, so an expiry is honoured for at least as long as asked. A value
// that disappears early is data loss; one that lingers for under a second is
// untidiness, and the descriptor says the resolution is a second.
func (s *Store) expiryFor(ttl time.Duration) int64 {
	return s.now().Add(driverutil.RoundUpTTL(ttl, time.Second)).Unix()
}

// Delete removes a key. Deleting a key that is not there is not an error.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.checkWrite(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	if err := s.validateKey(iqkvs.OpDelete, key); err != nil {
		return err
	}

	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()

	_, err := s.removeFile(iqkvs.OpDelete, key)
	return err
}

// Touch resets a key's expiry.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		return false, driverutil.Invalid(iqkvs.OpTouch, driverName,
			fmt.Errorf("%w: file: Touch needs a positive expiry, got %v", iqkvs.ErrInvalidTTL, ttl))
	}
	return s.retime(ctx, iqkvs.OpTouch, key, s.expiryFor(ttl))
}

// Persist removes a key's expiry.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	return s.retime(ctx, iqkvs.OpPersist, key, 0)
}

// retime rewrites a key with a different expiry and nothing else changed.
func (s *Store) retime(ctx context.Context, op iqkvs.Operation, key string, expiresAt int64) (bool, error) {
	if err := s.checkWrite(ctx, op); err != nil {
		return false, err
	}
	if err := s.validateKey(op, key); err != nil {
		return false, err
	}

	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()

	rec, found, err := s.readFile(op, key)
	if err != nil || !found {
		return false, err
	}
	rec.expiresAt = expiresAt
	rec.version++
	return true, s.writeFile(op, rec)
}

// GetAndTouch returns a value and resets its expiry in one operation.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	if ttl <= 0 {
		return nil, false, driverutil.Invalid(iqkvs.OpGetAndTouch, driverName,
			fmt.Errorf("%w: file: GetAndTouch needs a positive expiry, got %v", iqkvs.ErrInvalidTTL, ttl))
	}
	if err := s.checkWrite(ctx, iqkvs.OpGetAndTouch); err != nil {
		return nil, false, err
	}
	if err := s.validateKey(iqkvs.OpGetAndTouch, key); err != nil {
		return nil, false, err
	}

	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()

	rec, found, err := s.readFile(iqkvs.OpGetAndTouch, key)
	if err != nil || !found {
		return nil, false, err
	}
	value := bytes.Clone(rec.value)

	rec.expiresAt = s.expiryFor(ttl)
	rec.version++
	if err := s.writeFile(iqkvs.OpGetAndTouch, rec); err != nil {
		return nil, false, err
	}
	return value, true, nil
}

// Expiration reports what the store knows about a key's expiry.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if err := s.check(ctx, iqkvs.OpExpiration); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	if err := s.validateKey(iqkvs.OpExpiration, key); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}

	rec, found, err := s.readFile(iqkvs.OpExpiration, key)
	if err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	if !found {
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationMissing}, nil
	}
	if rec.expiresAt == 0 {
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationPersistent}, nil
	}
	at := time.Unix(rec.expiresAt, 0)
	return iqkvs.ExpirationInfo{
		State:     iqkvs.ExpirationScheduled,
		Remaining: at.Sub(s.now()),
		ExpiresAt: at,
		Precision: time.Second,
	}, nil
}

// Create writes a key only if it is absent.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return s.conditional(ctx, iqkvs.OpCreate, key, value, o, func(found bool) bool { return !found })
}

// Replace writes a key only if it is present.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return s.conditional(ctx, iqkvs.OpReplace, key, value, o, func(found bool) bool { return found })
}

func (s *Store) conditional(ctx context.Context, op iqkvs.Operation, key string, value []byte,
	o iqkvs.WriteOptions, ok func(found bool) bool,
) (bool, error) {
	if err := s.checkWrite(ctx, op); err != nil {
		return false, err
	}
	if err := s.validateKey(op, key); err != nil {
		return false, err
	}
	if err := driverutil.ValidateValue(op, driverName, value, s.limits()); err != nil {
		return false, err
	}
	if o.TTL < 0 {
		return false, driverutil.Invalid(op, driverName,
			fmt.Errorf("%w: file: the expiry is %v", iqkvs.ErrInvalidTTL, o.TTL))
	}

	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()

	prev, found, err := s.readFile(op, key)
	if err != nil {
		return false, err
	}
	if !ok(found) {
		return false, nil
	}
	return true, s.writeFile(op, s.nextRecord(key, value, prev, found, o))
}

// GetVersioned returns a value with the token a later write can be conditioned
// on.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}

	rec, found, err := s.readFile(iqkvs.OpGet, key)
	if err != nil || !found {
		return iqkvs.VersionedValue{}, false, err
	}
	v := iqkvs.VersionedValue{Value: slices.Clip(rec.value), Version: versionOf(rec)}
	if rec.expiresAt != 0 {
		v.ExpiresAt = time.Unix(rec.expiresAt, 0)
	}
	return v, true, nil
}

// Revision returns the key's write counter.
//
// It is the counter alone, not the token: two keys with the same counter are
// unrelated, and a key deleted and rewritten starts again at one. It is
// monotonic for a key that exists continuously, which is what a caller
// comparing two reads of one key needs.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return 0, false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return 0, false, err
	}
	rec, found, err := s.readFile(iqkvs.OpGet, key)
	if err != nil || !found {
		return 0, false, err
	}
	return rec.version, true, nil
}

// versionOf builds the opaque token for a record.
func versionOf(rec record) iqkvs.Version {
	token := make([]byte, 16)
	binary.BigEndian.PutUint64(token[0:8], rec.birth)
	binary.BigEndian.PutUint64(token[8:16], rec.version)
	return iqkvs.Version{Driver: driverName, Token: token}
}

// matches reports whether a token identifies this record.
func matches(rec record, v iqkvs.Version) bool { return versionOf(rec).Equal(v) }

// CompareAndSwap replaces a value only if its version is unchanged.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version,
	replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	if err := s.checkWrite(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, iqkvs.Version{}, err
	}
	if err := s.validateKey(iqkvs.OpCompareAndSwap, key); err != nil {
		return false, iqkvs.Version{}, err
	}
	if err := driverutil.ValidateValue(iqkvs.OpCompareAndSwap, driverName, replacement, s.limits()); err != nil {
		return false, iqkvs.Version{}, err
	}
	if err := s.checkVersion(iqkvs.OpCompareAndSwap, expected); err != nil {
		return false, iqkvs.Version{}, err
	}

	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()

	prev, found, err := s.readFile(iqkvs.OpCompareAndSwap, key)
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	// The zero version means "I expect this key not to exist", which is how a
	// caller writes a create as a compare-and-swap.
	if expected.IsZero() != !found || (found && !matches(prev, expected)) {
		return false, iqkvs.Version{}, nil
	}

	next := s.nextRecord(key, replacement, prev, found, o)
	if err := s.writeFile(iqkvs.OpCompareAndSwap, next); err != nil {
		return false, iqkvs.Version{}, err
	}
	return true, versionOf(next), nil
}

// CompareAndDelete removes a key only if its version is unchanged.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	if err := s.checkWrite(ctx, iqkvs.OpCompareAndDelete); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpCompareAndDelete, key); err != nil {
		return false, err
	}
	if err := s.checkVersion(iqkvs.OpCompareAndDelete, expected); err != nil {
		return false, err
	}
	if expected.IsZero() {
		// Deleting a key on condition that it does not exist is a request that
		// cannot be satisfied by doing anything.
		return false, nil
	}

	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()

	prev, found, err := s.readFile(iqkvs.OpCompareAndDelete, key)
	if err != nil || !found || !matches(prev, expected) {
		return false, err
	}
	return s.removeFile(iqkvs.OpCompareAndDelete, key)
}

// checkVersion rejects a token from another driver or another store.
func (s *Store) checkVersion(op iqkvs.Operation, v iqkvs.Version) error {
	if v.IsZero() {
		return nil
	}
	if v.Driver != driverName || len(v.Token) != 16 {
		return driverutil.Wrap(op, driverName,
			fmt.Errorf("%w: file: the version was produced by %q", iqkvs.ErrInvalidVersion, v.Driver),
			driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
	}
	return nil
}

// CompareAndSwapValue replaces a value only if it currently equals old.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	if err := s.checkWrite(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpCompareAndSwap, key); err != nil {
		return false, err
	}
	if err := driverutil.ValidateValue(iqkvs.OpCompareAndSwap, driverName, replacement, s.limits()); err != nil {
		return false, err
	}

	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()

	prev, found, err := s.readFile(iqkvs.OpCompareAndSwap, key)
	if err != nil {
		return false, err
	}
	// A nil old means "only if absent", matching the zero version's meaning in
	// CompareAndSwap.
	if old == nil {
		if found {
			return false, nil
		}
	} else if !found || !bytes.Equal(prev.value, old) {
		return false, nil
	}
	return true, s.writeFile(iqkvs.OpCompareAndSwap, s.nextRecord(key, replacement, prev, found, o))
}

// Swap writes a value and returns the previous one.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if err := s.checkWrite(ctx, iqkvs.OpSwap); err != nil {
		return nil, false, err
	}
	if err := s.validateKey(iqkvs.OpSwap, key); err != nil {
		return nil, false, err
	}
	if err := driverutil.ValidateValue(iqkvs.OpSwap, driverName, value, s.limits()); err != nil {
		return nil, false, err
	}

	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()

	prev, found, err := s.readFile(iqkvs.OpSwap, key)
	if err != nil {
		return nil, false, err
	}
	var previous []byte
	if found {
		previous = bytes.Clone(prev.value)
	}
	if err := s.writeFile(iqkvs.OpSwap, s.nextRecord(key, value, prev, found, o)); err != nil {
		return nil, false, err
	}
	return previous, found, nil
}

// Increment adds to a counter, creating it at the delta if it is absent.
//
// The value is decimal text, which is the portable encoding: it round-trips
// through Get and Set, and a counter written here reads as the same number
// through any other driver in this repository.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := s.checkWrite(ctx, iqkvs.OpIncrement); err != nil {
		return 0, err
	}
	if err := s.validateKey(iqkvs.OpIncrement, key); err != nil {
		return 0, err
	}
	if ttl < 0 {
		return 0, driverutil.Invalid(iqkvs.OpIncrement, driverName,
			fmt.Errorf("%w: file: the expiry is %v", iqkvs.ErrInvalidTTL, ttl))
	}

	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()

	prev, found, err := s.readFile(iqkvs.OpIncrement, key)
	if err != nil {
		return 0, err
	}

	current := int64(0)
	if found {
		current, err = driverutil.ParseCounter(prev.value)
		if err != nil {
			return 0, driverutil.Invalid(iqkvs.OpIncrement, driverName, err)
		}
	}
	next, err := driverutil.AddChecked(current, delta)
	if err != nil {
		return 0, driverutil.Invalid(iqkvs.OpIncrement, driverName, err)
	}

	// The expiry applies only when the counter is created. Refreshing it on
	// every increment is what Touch is for, and conflating the two makes a
	// busy counter immortal.
	o := iqkvs.WriteOptions{PreserveTTL: true}
	if !found {
		o = iqkvs.WriteOptions{TTL: ttl}
	}
	rec := s.nextRecord(key, driverutil.FormatCounter(next), prev, found, o)
	if err := s.writeFile(iqkvs.OpIncrement, rec); err != nil {
		return 0, err
	}
	return next, nil
}

// GetMany reads several keys.
//
// Each key is read separately: there is no batch read of a filesystem, and
// pretending otherwise would only hide the cost. What the batch buys is one
// call instead of many, and per-key errors that do not discard the results
// that succeeded.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.check(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}

	out := dst[:0]
	errs := make([]error, len(keys))
	for i, key := range keys {
		value, found, err := s.Get(ctx, key)
		errs[i] = err
		out = append(out, iqkvs.GetResult{Key: key, Value: value, Found: found, Err: err})
		// A cancelled context stops the batch: continuing would spend the
		// caller's time on work they have said they no longer want.
		if ctx.Err() != nil {
			for j := i + 1; j < len(keys); j++ {
				cancelErr := driverutil.Wrap(iqkvs.OpGetMany, driverName, ctx.Err(),
					driverutil.Classify(ctx.Err(), false, false))
				errs[j] = cancelErr
				out = append(out, iqkvs.GetResult{Key: keys[j], Err: cancelErr})
			}
			break
		}
	}
	return out, driverutil.CollectBatchErrors(errs)
}

// SetMany writes several keys.
//
// It is not atomic. A failure part way through leaves the keys written before
// it written, and the returned error names the positions that failed, so the
// caller can decide rather than guess.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.checkWrite(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}

	errs := make([]error, len(items))
	for i, item := range items {
		errs[i] = s.write(ctx, iqkvs.OpSetMany, item.Key, item.Value, iqkvs.WriteOptions{TTL: item.TTL})
		if ctx.Err() != nil {
			for j := i + 1; j < len(items); j++ {
				errs[j] = driverutil.Wrap(iqkvs.OpSetMany, driverName, ctx.Err(),
					driverutil.Classify(ctx.Err(), true, false))
			}
			break
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// DeleteMany removes several keys.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if err := s.checkWrite(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}

	errs := make([]error, len(keys))
	for i, key := range keys {
		errs[i] = s.Delete(ctx, key)
		if ctx.Err() != nil {
			for j := i + 1; j < len(keys); j++ {
				errs[j] = driverutil.Wrap(iqkvs.OpDeleteMany, driverName, ctx.Err(),
					driverutil.Classify(ctx.Err(), true, false))
			}
			break
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// Scan enumerates entries.
//
// The walk is over directory listings, so the order is the order of the
// digests. Config.Ordered makes it deterministic between runs by sorting each
// listing; it is still not key order, and the descriptor says so.
//
// An expired entry is skipped, and a file that fails to decode stops the
// enumeration with [iqkvs.ErrCorrupt] rather than being passed over: silently
// skipping a corrupt file is how a backup ends up missing a key nobody noticed.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		s.walk(ctx, o, func(rec record) bool {
			entry := iqkvs.ScanEntry{Key: rec.key, Version: versionOf(rec)}
			if o.Values {
				entry.Value = slices.Clip(rec.value)
			}
			return yield(entry, nil)
		}, func(_ string, err error) bool { return yield(iqkvs.ScanEntry{}, err) })
	}
}

// Keys enumerates keys without their values.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[string, error] {
	return func(yield func(string, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield("", err)
			return
		}
		o.Values = false
		s.walk(ctx, o, func(rec record) bool { return yield(rec.key, nil) },
			func(_ string, err error) bool { return yield("", err) })
	}
}

// checkScan rejects an enumeration this store cannot perform.
//
// A limit is required unless the caller sets Unbounded, and an option the store
// cannot honour is refused rather than ignored, because a reverse scan silently
// run forwards returns results that look right and are not.
func (s *Store) checkScan(ctx context.Context, o iqkvs.ScanOptions) error {
	if err := s.check(ctx, iqkvs.OpScan); err != nil {
		return err
	}
	if o.Limit <= 0 && !o.Unbounded {
		return driverutil.Invalid(iqkvs.OpScan, driverName,
			fmt.Errorf("%w: file: Scan needs a positive Limit, or Unbounded set deliberately",
				iqkvs.ErrInvalidArgument))
	}
	if o.Direction == iqkvs.Reverse {
		return unsupportedScan("a reverse enumeration", "the order is over digests, not keys")
	}
	if o.Start != "" || o.End != "" {
		return unsupportedScan("range bounds", "the order is over digests, not keys")
	}
	if o.Consistent {
		return unsupportedScan("a consistent enumeration",
			"the walk reads the filesystem as it goes and observes no single point in time")
	}
	if o.Cursor != "" {
		return unsupportedScan("resuming from a cursor", "the walk has no stable position")
	}
	return nil
}

func unsupportedScan(what, why string) error {
	return fmt.Errorf("%w: file: %s is not available because %s",
		driverutil.Unsupported(iqkvs.OpScan, driverName), what, why)
}

// walk visits every stored record, applying the prefix filter and the limit.
//
// It is shared by Scan, Keys, Len, Bytes, DeletePrefix and Sweep, so that there
// is one implementation of what counts as a data file and one of how expiry is
// applied during a walk.
func (s *Store) walk(ctx context.Context, o iqkvs.ScanOptions,
	visit func(record) bool, fail func(string, error) bool,
) {
	yielded := 0
	// A slice used as a stack, so the walk is iterative: three levels of
	// fan-out is shallow, but the same code sweeps a directory a person has
	// nested by hand.
	dirs := []string{s.dir}

	for len(dirs) > 0 {
		dir := dirs[len(dirs)-1]
		dirs = dirs[:len(dirs)-1]

		if err := ctx.Err(); err != nil {
			fail("", driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, false)))
			return
		}

		entries, err := os.ReadDir(dir)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				// A directory removed while the walk was running holds nothing
				// this enumeration promised to return.
				continue
			}
			fail("", driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, true)))
			return
		}
		if s.cfg.Ordered {
			sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
		}

		for _, e := range entries {
			name := e.Name()
			if e.IsDir() {
				dirs = append(dirs, filepath.Join(dir, name))
				continue
			}
			if isReservedName(name) || !isDataFile(name) {
				continue
			}

			raw, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					// Deleted between the listing and the read. The descriptor
					// declares that a walk may miss a key.
					continue
				}
				fail("", driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, true)))
				return
			}

			rec, err := decode(raw)
			if err != nil {
				fail("", driverutil.Wrap(iqkvs.OpScan, driverName,
					fmt.Errorf("%w (%s)", err, filepath.Join(dir, name)),
					driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever}))
				return
			}
			if s.expired(rec) {
				continue
			}
			if o.Prefix != "" && !strings.HasPrefix(rec.key, o.Prefix) {
				continue
			}

			if !visit(rec) {
				return
			}
			yielded++
			if !o.Unbounded && yielded >= o.Limit {
				return
			}
		}
	}
}

// Len returns the number of live entries.
//
// It walks the whole directory tree. The count is exact at the moment each file
// was read and, on a store being written to concurrently, describes no single
// moment. That is what CapExactLen means here: exact rather than sampled, not
// atomic.
func (s *Store) Len(ctx context.Context) (int64, error) {
	n, _, err := s.measure(ctx, iqkvs.OpLen, "")
	return n, err
}

// Bytes returns the total size of the stored values.
//
// It is the length of the values, not the space the files occupy: a filesystem
// rounds every file up to a block, and reporting that would make Bytes a
// property of the filesystem rather than of the data.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	_, b, err := s.measure(ctx, iqkvs.OpBytes, "")
	return b, err
}

// LenPrefix counts the entries under a prefix.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	n, _, err := s.measure(ctx, iqkvs.OpLen, prefix)
	return n, err
}

func (s *Store) measure(ctx context.Context, op iqkvs.Operation, prefix string) (entries, bytes int64, err error) {
	if err := s.check(ctx, op); err != nil {
		return 0, 0, err
	}
	var failure error
	s.walk(ctx, iqkvs.ScanOptions{Prefix: prefix, Unbounded: true},
		func(rec record) bool {
			entries++
			bytes += int64(len(rec.value))
			return true
		},
		func(_ string, e error) bool { failure = e; return false })
	if failure != nil {
		return 0, 0, failure
	}
	return entries, bytes, nil
}

// DeletePrefix removes every key beginning with prefix.
//
// It is not atomic: it walks and deletes, and a failure part way through leaves
// what it has already removed removed. The descriptor's SingleKey atomicity
// says so.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	if err := s.checkWrite(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	return s.deleteMatching(ctx, func(rec record) bool {
		return prefix == "" || strings.HasPrefix(rec.key, prefix)
	})
}

// Clear removes everything this store holds.
//
// It removes only files it recognises as its own, under its own directory, and
// leaves the manifest and the lock. A directory that also holds something a
// person put there keeps it.
func (s *Store) Clear(ctx context.Context) error {
	if err := s.checkWrite(ctx, iqkvs.OpClear); err != nil {
		return err
	}
	return s.deleteMatching(ctx, func(record) bool { return true })
}

// deleteMatching collects the keys to remove and then removes them.
//
// Collecting first means the walk is not deleting entries out from under
// itself, which on some filesystems causes a listing to skip entries it has
// not yet returned.
func (s *Store) deleteMatching(ctx context.Context, match func(record) bool) error {
	var keys []string
	var failure error
	s.walk(ctx, iqkvs.ScanOptions{Unbounded: true},
		func(rec record) bool {
			if match(rec) {
				keys = append(keys, rec.key)
			}
			return true
		},
		func(_ string, e error) bool { failure = e; return false })
	if failure != nil {
		return failure
	}

	for _, key := range keys {
		if err := s.Delete(ctx, key); err != nil {
			return err
		}
	}
	return nil
}

// Sweep removes the files of keys whose expiry has passed.
//
// Expiry is enforced on read, so a swept store and an unswept one behave
// identically; what a sweep reclaims is disk space. Nothing calls it on a
// timer, because a storage library that starts a goroutine nobody asked for is
// a storage library that shows up in a leak check.
func (s *Store) Sweep(ctx context.Context) (int, error) {
	if err := s.checkWrite(ctx, iqkvs.OpDelete); err != nil {
		return 0, err
	}

	var expired []string
	var failure error
	// The walk itself skips expired entries, so the sweep looks for them
	// directly rather than through it.
	s.walkRaw(ctx, func(path string, rec record) bool {
		if rec.expiresAt != 0 && s.now().Unix() >= rec.expiresAt {
			expired = append(expired, rec.key)
		}
		return true
	}, func(err error) { failure = err })
	if failure != nil {
		return 0, failure
	}

	removed := 0
	for _, key := range expired {
		mu := s.stripeFor(key)
		mu.Lock()
		rec, _, err := s.readFileRaw(key)
		// Only remove it if it is still expired: another goroutine may have
		// rewritten the key since the walk saw it.
		if err == nil && rec.expiresAt != 0 && s.now().Unix() >= rec.expiresAt {
			if ok, err := s.removeFile(iqkvs.OpDelete, key); err == nil && ok {
				removed++
			}
		}
		mu.Unlock()
	}
	return removed, nil
}

// walkRaw visits every decodable file including expired ones, reporting the
// path so that a caller can act on the file rather than on the key.
func (s *Store) walkRaw(ctx context.Context, visit func(string, record) bool, fail func(error)) {
	dirs := []string{s.dir}
	for len(dirs) > 0 {
		dir := dirs[len(dirs)-1]
		dirs = dirs[:len(dirs)-1]

		if err := ctx.Err(); err != nil {
			fail(driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, false)))
			return
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			fail(driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, true)))
			return
		}
		for _, e := range entries {
			name := e.Name()
			if e.IsDir() {
				dirs = append(dirs, filepath.Join(dir, name))
				continue
			}
			if isReservedName(name) || !isDataFile(name) {
				continue
			}
			path := filepath.Join(dir, name)
			raw, err := os.ReadFile(path)
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					continue
				}
				fail(driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, true)))
				return
			}
			rec, err := decode(raw)
			if err != nil {
				// A sweep is maintenance, and maintenance that stops at the
				// first damaged file leaves the rest of the space unreclaimed.
				continue
			}
			if !visit(path, rec) {
				return
			}
		}
	}
}

// readFileRaw reads a key's record without applying expiry, for the sweep.
func (s *Store) readFileRaw(key string) (record, bool, error) {
	path, _ := s.pathFor(key)
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return record{}, false, nil
		}
		return record{}, false, err
	}
	rec, err := decode(raw)
	if err != nil {
		return record{}, false, err
	}
	return rec, true, nil
}

// Flush makes sure earlier writes have reached the declared durability.
//
// With Sync on, every write already fsynced before it returned, so this has
// nothing left to do and says so by returning at once. With Sync off, it walks
// the directories and flushes them, which is the most a store can do for
// writes the operating system is still holding.
func (s *Store) Flush(ctx context.Context) error {
	if err := s.checkWrite(ctx, iqkvs.OpFlush); err != nil {
		return err
	}
	if s.cfg.syncing() {
		return nil
	}

	dirs := []string{s.dir}
	for len(dirs) > 0 {
		dir := dirs[len(dirs)-1]
		dirs = dirs[:len(dirs)-1]

		entries, err := os.ReadDir(dir)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return driverutil.Wrap(iqkvs.OpFlush, driverName, err, driverutil.Classify(err, true, true))
		}
		for _, e := range entries {
			if e.IsDir() {
				dirs = append(dirs, filepath.Join(dir, e.Name()))
			}
		}
		if err := syncDir(dir); err != nil {
			return driverutil.Wrap(iqkvs.OpFlush, driverName, err, driverutil.Classify(err, true, true))
		}
	}
	return nil
}

// NewIterator returns a pull-style enumeration.
//
// It is the same walk as Scan, driven by the caller rather than driving them.
// The difference that matters is that an invalid option is reported here, when
// the iterator is created, rather than as the first element of a sequence.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := s.checkScan(ctx, o); err != nil {
		return nil, err
	}

	next, stop := sequtil.Pull2(s.Scan(ctx, o))
	return &iterator{next: next, stop: stop}, nil
}

// iterator adapts the sequence to the pull interface.
//
// It holds the goroutine sequtil.Pull2 starts, which is why Close is not optional:
// an iterator abandoned without closing leaks it until the sequence is
// exhausted, and a bounded scan the caller stopped early never is.
type iterator struct {
	next func() (iqkvs.ScanEntry, error, bool)
	stop func()

	entry  iqkvs.ScanEntry
	err    error
	closed bool
}

// Next advances to the next entry.
func (it *iterator) Next(context.Context) bool {
	if it.closed || it.err != nil {
		return false
	}
	entry, err, ok := it.next()
	if !ok {
		return false
	}
	if err != nil {
		it.err = err
		return false
	}
	it.entry = entry
	return true
}

// Key returns the current key.
func (it *iterator) Key() string { return it.entry.Key }

// Value returns the current value, which belongs to the caller.
func (it *iterator) Value() []byte { return it.entry.Value }

// Version returns the current entry's version.
func (it *iterator) Version() iqkvs.Version { return it.entry.Version }

// Err returns the error that stopped the enumeration, if any.
func (it *iterator) Err() error { return it.err }

// Close releases the enumeration. It is safe to call more than once.
func (it *iterator) Close() error {
	if !it.closed {
		it.closed = true
		it.stop()
	}
	return nil
}
