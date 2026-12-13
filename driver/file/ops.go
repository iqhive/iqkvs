package file

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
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
	switch {
	case found:
		rec.version = prev.version + 1
		rec.birth = prev.birth
	default:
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
// The deadline is what is rounded up, and not the duration: a write seldom
// lands on a whole second, and dropping the fraction of the second it landed in
// would take that much off the expiry. A value that disappears early is data
// loss; one that lingers for under a second is untidiness, and the descriptor
// says the resolution is a second.
func (s *Store) expiryFor(ttl time.Duration) int64 {
	at := s.now().Add(ttl)
	sec := at.Unix()
	if at.Nanosecond() > 0 {
		sec++
	}
	return sec
}

// Delete removes a key. Deleting a key that is not there is not an error.
func (s *Store) Delete(ctx context.Context, key string) error {
	_, err := s.deleteWith(ctx, key, s.removeFile)
	return err
}

// deleteWith is Delete with the removal given, so that a batch can leave the
// flush until it has removed everything.
func (s *Store) deleteWith(ctx context.Context, key string,
	remove func(iqkvs.Operation, string) (bool, error),
) (bool, error) {
	if err := s.checkWrite(ctx, iqkvs.OpDelete); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpDelete, key); err != nil {
		return false, err
	}

	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()

	return remove(iqkvs.OpDelete, key)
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
	if o.TTL < 0 {
		return false, iqkvs.Version{}, driverutil.Invalid(iqkvs.OpCompareAndSwap, driverName,
			fmt.Errorf("%w: file: the expiry is %v", iqkvs.ErrInvalidTTL, o.TTL))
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
	if o.TTL < 0 {
		return false, driverutil.Invalid(iqkvs.OpCompareAndSwap, driverName,
			fmt.Errorf("%w: file: the expiry is %v", iqkvs.ErrInvalidTTL, o.TTL))
	}

	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()

	prev, found, err := s.readFile(iqkvs.OpCompareAndSwap, key)
	if err != nil {
		return false, err
	}
	// A nil old is a value of no bytes and not a way of asking for the key to
	// be absent. The portable contract says an absent key matches no old value,
	// including an empty one, and the zero version's meaning in CompareAndSwap
	// does not carry over: a version is a token this store issued, and an empty
	// value is a value a caller stored. Reading nil as "only if absent" made
	// the common sequence of reading a value and swapping against it create the
	// key when the read found nothing, and refuse when the key held no bytes.
	if !found || !bytes.Equal(prev.value, old) {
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
	if o.TTL < 0 {
		return nil, false, driverutil.Invalid(iqkvs.OpSwap, driverName,
			fmt.Errorf("%w: file: the expiry is %v", iqkvs.ErrInvalidTTL, o.TTL))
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
