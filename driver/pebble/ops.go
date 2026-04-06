package pebble

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	pdb "github.com/cockroachdb/pebble/v2"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/envelope"
	"iter"
	"slices"
	"sync"
	"time"
)

// Get returns a key's value, copied out of Pebble's buffer.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.enter(ctx, iqkvs.OpGet); err != nil {
		return nil, false, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}
	rec, found, err := s.load(iqkvs.OpGet, key, s.now())
	if err != nil || !found {
		return nil, false, err
	}
	return rec.Value, true, nil
}

// GetString returns a key's value as a string.
func (s *Store) GetString(ctx context.Context, key string) (string, bool, error) {
	var out string
	found, err := s.View(ctx, key, func(v []byte) error { out = string(v); return nil })
	return out, found, err
}

// Append appends a key's value to dst.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	found, err := s.View(ctx, key, func(v []byte) error { dst = append(dst, v...); return nil })
	return dst, found, err
}

// View calls fn with the value in Pebble's own buffer, which is released when
// fn returns. Retaining the slice is a use-after-free.
func (s *Store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	if err := s.enter(ctx, iqkvs.OpGet); err != nil {
		return false, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return false, err
	}
	var fnErr error
	found, err := s.withRaw(iqkvs.OpGet, key, s.now(), func(rec envelope.Record) error {
		fnErr = fn(rec.Value)
		return nil
	})
	if err != nil {
		return false, err
	}
	return found, fnErr
}

// Exists reports whether a key is present.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	if err := s.enter(ctx, iqkvs.OpExists); err != nil {
		return false, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpExists, key); err != nil {
		return false, err
	}
	return s.withRaw(iqkvs.OpExists, key, s.now(), func(envelope.Record) error { return nil })
}

// Set writes a key.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	return s.write(ctx, iqkvs.OpSet, key, value, iqkvs.WriteOptions{})
}

// SetString writes a key from a string.
func (s *Store) SetString(ctx context.Context, key, value string) error {
	return s.Set(ctx, key, []byte(value))
}

// SetTTL writes a key with an expiry, which must be positive.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if ttl <= 0 {
		return driverutil.Invalid(iqkvs.OpSet, driverName,
			fmt.Errorf("%w: pebble: SetTTL needs a positive expiry, got %v", iqkvs.ErrInvalidTTL, ttl))
	}
	return s.write(ctx, iqkvs.OpSet, key, value, iqkvs.WriteOptions{TTL: ttl})
}

// write is the one path every unconditional write takes. It reads the previous
// record under the key's lock, because the version and the key's life carry
// forward, and a read and a write that interleaved with another writer's would
// lose that writer's version.
func (s *Store) write(ctx context.Context, op iqkvs.Operation, key string, value []byte, o iqkvs.WriteOptions) error {
	if err := s.enterWrite(ctx, op); err != nil {
		return err
	}
	defer s.leave()
	if err := s.validateWrite(op, key, value, o.TTL); err != nil {
		return err
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	rec, err := s.nextFor(op, key, value, o, s.now())
	if err != nil {
		return err
	}
	return s.put(op, key, rec)
}

// nextFor reads a key's current record and builds the one a write replaces it
// with. A record that fails to decode is overwritten rather than defended.
func (s *Store) nextFor(op iqkvs.Operation, key string, value []byte, o iqkvs.WriteOptions, now time.Time) (envelope.Record, error) {
	prev, found, err := s.load(op, key, now)
	if err != nil {
		prev, found = envelope.Record{}, false
	}
	return s.next(prev, found, value, o, now)
}

// Delete removes a key. Deleting a key that is not there is not an error.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.enterWrite(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpDelete, key); err != nil {
		return err
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	return s.remove(iqkvs.OpDelete, key)
}

// Touch resets a key's expiry.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		return false, driverutil.Invalid(iqkvs.OpTouch, driverName,
			fmt.Errorf("%w: pebble: Touch needs a positive expiry, got %v", iqkvs.ErrInvalidTTL, ttl))
	}
	return s.retime(ctx, iqkvs.OpTouch, key, func(rec envelope.Record, now time.Time) envelope.Record {
		return rec.WithExpiry(envelope.ExpiryFor(now, ttl))
	})
}

// Persist removes a key's expiry.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	return s.retime(ctx, iqkvs.OpPersist, key, func(rec envelope.Record, _ time.Time) envelope.Record {
		return rec.WithoutExpiry()
	})
}

func (s *Store) retime(ctx context.Context, op iqkvs.Operation, key string,
	change func(envelope.Record, time.Time) envelope.Record,
) (bool, error) {
	if err := s.enterWrite(ctx, op); err != nil {
		return false, err
	}
	defer s.leave()
	if err := s.validateKey(op, key); err != nil {
		return false, err
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	now := s.now()
	rec, found, err := s.load(op, key, now)
	if err != nil || !found {
		return false, err
	}
	rec = change(rec, now)
	rec.Version++
	return true, s.put(op, key, rec)
}

// GetAndTouch returns a value and resets its expiry under the key's lock.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	if ttl <= 0 {
		return nil, false, driverutil.Invalid(iqkvs.OpGetAndTouch, driverName,
			fmt.Errorf("%w: pebble: GetAndTouch needs a positive expiry, got %v", iqkvs.ErrInvalidTTL, ttl))
	}
	if err := s.enterWrite(ctx, iqkvs.OpGetAndTouch); err != nil {
		return nil, false, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpGetAndTouch, key); err != nil {
		return nil, false, err
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	now := s.now()
	rec, found, err := s.load(iqkvs.OpGetAndTouch, key, now)
	if err != nil || !found {
		return nil, false, err
	}
	value := rec.Value
	rec = rec.WithExpiry(envelope.ExpiryFor(now, ttl))
	rec.Version++
	if err := s.put(iqkvs.OpGetAndTouch, key, rec); err != nil {
		return nil, false, err
	}
	return bytes.Clone(value), true, nil
}

// Expiration reports what the store knows about a key's expiry.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if err := s.enter(ctx, iqkvs.OpExpiration); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpExpiration, key); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	now := s.now()
	rec, found, err := s.load(iqkvs.OpExpiration, key, now)
	switch {
	case err != nil:
		return iqkvs.ExpirationInfo{}, err
	case !found:
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationMissing}, nil
	case !rec.Expires:
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationPersistent}, nil
	}
	at := time.UnixMilli(rec.ExpiresAt)
	return iqkvs.ExpirationInfo{
		State:     iqkvs.ExpirationScheduled,
		Remaining: at.Sub(now),
		ExpiresAt: at,
		Precision: envelope.Resolution,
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
	if err := s.enterWrite(ctx, op); err != nil {
		return false, err
	}
	defer s.leave()
	if err := s.validateWrite(op, key, value, o.TTL); err != nil {
		return false, err
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	now := s.now()
	prev, found, err := s.load(op, key, now)
	if err != nil {
		return false, err
	}
	if !ok(found) {
		return false, nil
	}
	rec, err := s.next(prev, found, value, o, now)
	if err != nil {
		return false, err
	}
	return true, s.put(op, key, rec)
}

// GetVersioned returns a value with the token a later write can be conditioned
// on.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	if err := s.enter(ctx, iqkvs.OpGet); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	rec, found, err := s.load(iqkvs.OpGet, key, s.now())
	if err != nil || !found {
		return iqkvs.VersionedValue{}, false, err
	}
	out := iqkvs.VersionedValue{Value: rec.Value, Version: versionOf(rec)}
	if rec.Expires {
		out.ExpiresAt = time.UnixMilli(rec.ExpiresAt)
	}
	return out, true, nil
}

// Revision returns the key's write counter.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	if err := s.enter(ctx, iqkvs.OpGet); err != nil {
		return 0, false, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return 0, false, err
	}
	rec, found, err := s.load(iqkvs.OpGet, key, s.now())
	return rec.Version, found, err
}

// CompareAndSwap replaces a value only if its version is unchanged.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version,
	replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	if err := s.enterWrite(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, iqkvs.Version{}, err
	}
	defer s.leave()
	if err := s.validateWrite(iqkvs.OpCompareAndSwap, key, replacement, o.TTL); err != nil {
		return false, iqkvs.Version{}, err
	}
	if err := s.checkVersion(iqkvs.OpCompareAndSwap, expected); err != nil {
		return false, iqkvs.Version{}, err
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	now := s.now()
	prev, found, err := s.load(iqkvs.OpCompareAndSwap, key, now)
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	if expected.IsZero() == found || (found && !prev.Matches(expected.Token)) {
		return false, iqkvs.Version{}, nil
	}
	rec, err := s.next(prev, found, replacement, o, now)
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	if err := s.put(iqkvs.OpCompareAndSwap, key, rec); err != nil {
		return false, iqkvs.Version{}, err
	}
	return true, versionOf(rec), nil
}

// CompareAndDelete removes a key only if its version is unchanged.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	if err := s.enterWrite(ctx, iqkvs.OpCompareAndDelete); err != nil {
		return false, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpCompareAndDelete, key); err != nil {
		return false, err
	}
	if err := s.checkVersion(iqkvs.OpCompareAndDelete, expected); err != nil {
		return false, err
	}
	if expected.IsZero() {
		return false, nil
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	prev, found, err := s.load(iqkvs.OpCompareAndDelete, key, s.now())
	if err != nil || !found || !prev.Matches(expected.Token) {
		return false, err
	}
	return true, s.remove(iqkvs.OpCompareAndDelete, key)
}

// CompareAndSwapValue replaces a value only if it currently equals old.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	if err := s.enterWrite(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, err
	}
	defer s.leave()
	if err := s.validateWrite(iqkvs.OpCompareAndSwap, key, replacement, o.TTL); err != nil {
		return false, err
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	now := s.now()
	prev, found, err := s.load(iqkvs.OpCompareAndSwap, key, now)
	if err != nil || !found || !bytes.Equal(prev.Value, old) {
		return false, err
	}
	rec, err := s.next(prev, found, replacement, o, now)
	if err != nil {
		return false, err
	}
	return true, s.put(iqkvs.OpCompareAndSwap, key, rec)
}

// Swap writes a value and returns the previous one.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if err := s.enterWrite(ctx, iqkvs.OpSwap); err != nil {
		return nil, false, err
	}
	defer s.leave()
	if err := s.validateWrite(iqkvs.OpSwap, key, value, o.TTL); err != nil {
		return nil, false, err
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	now := s.now()
	prev, found, err := s.load(iqkvs.OpSwap, key, now)
	if err != nil {
		return nil, false, err
	}
	rec, err := s.next(prev, found, value, o, now)
	if err != nil {
		return nil, false, err
	}
	if err := s.put(iqkvs.OpSwap, key, rec); err != nil {
		return nil, false, err
	}
	if !found {
		return nil, false, nil
	}
	return prev.Value, true, nil
}

// Increment adds to a decimal counter, creating it at the delta if it is
// absent. The expiry applies only when the counter is created.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := s.enterWrite(ctx, iqkvs.OpIncrement); err != nil {
		return 0, err
	}
	defer s.leave()
	if err := s.validateKey(iqkvs.OpIncrement, key); err != nil {
		return 0, err
	}
	if ttl < 0 {
		return 0, driverutil.Invalid(iqkvs.OpIncrement, driverName,
			fmt.Errorf("%w: pebble: the expiry is %v", iqkvs.ErrInvalidTTL, ttl))
	}
	mu := s.stripeFor(key)
	mu.Lock()
	defer mu.Unlock()
	now := s.now()
	prev, found, err := s.load(iqkvs.OpIncrement, key, now)
	if err != nil {
		return 0, err
	}
	current := int64(0)
	if found {
		if current, err = driverutil.ParseCounter(prev.Value); err != nil {
			return 0, driverutil.Invalid(iqkvs.OpIncrement, driverName, err)
		}
	}
	next, err := driverutil.AddChecked(current, delta)
	if err != nil {
		return 0, driverutil.Invalid(iqkvs.OpIncrement, driverName, err)
	}
	o := iqkvs.WriteOptions{PreserveTTL: true}
	if !found {
		o = iqkvs.WriteOptions{TTL: ttl}
	}
	rec, err := s.next(prev, found, driverutil.FormatCounter(next), o, now)
	if err != nil {
		return 0, err
	}
	if err := s.put(iqkvs.OpIncrement, key, rec); err != nil {
		return 0, err
	}
	return next, nil
}

// Snapshot is a point-in-time view of a store, from a Pebble snapshot. Every
// read through it sees the store as it was when [Store.Snapshot] returned,
// whatever is written after, and judges expiry at that instant too, so a key
// that was live then is live in the view for as long as the view is open.
//
// It holds Pebble's snapshot open, which keeps every record written over since
// from being compacted away: close it when done. The store's Close releases it
// if it has not been, after which every call returns ErrClosed.
type Snapshot struct {
	store *Store
	snap  *pdb.Snapshot
	at    time.Time

	// mu orders reads against Close, as the store's own lock orders its
	// operations against the store's Close: Pebble's snapshot must not close
	// under an iterator reading from it.
	mu     sync.RWMutex
	closed bool
}

// Snapshot takes a point-in-time view of the store.
func (s *Store) Snapshot(ctx context.Context) (*Snapshot, error) {
	if err := s.precheck(ctx, iqkvs.OpScan); err != nil {
		return nil, err
	}
	snap, err := s.snapshot(iqkvs.OpScan)
	if err != nil {
		return nil, err
	}
	return &Snapshot{store: s, snap: snap, at: s.now()}, nil
}

// Get returns the value stored under key as of the snapshot, copied.
func (v *Snapshot) Get(ctx context.Context, key string) ([]byte, bool, error) {
	s := v.store
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}
	if err := v.enter(ctx, iqkvs.OpGet); err != nil {
		return nil, false, err
	}
	defer v.leave()
	raw, closer, err := v.snap.Get(dataKey(key))
	if errors.Is(err, pdb.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, s.classify(iqkvs.OpGet, err)
	}
	defer closer.Close()
	rec, err := envelope.Decode(raw)
	if err != nil {
		return nil, false, s.classify(iqkvs.OpGet, err)
	}
	if !rec.Live(v.at) {
		return nil, false, nil
	}
	return clone(rec.Value), true, nil
}

// Scan enumerates the snapshot's entries as [Store.Scan] does the store's.
// Consistent is implied: a snapshot has nothing else to offer.
func (v *Snapshot) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		if err := v.store.checkScan(ctx, o); err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		admit := func() (pdb.Reader, func(), error) {
			if err := v.enter(context.Background(), iqkvs.OpScan); err != nil {
				return nil, nil, err
			}
			return v.snap, v.leave, nil
		}
		v.store.walk(ctx, admit, v.at, o, o.Values, func(key []byte, rec envelope.Record, _ int) bool {
			return yield(iqkvs.ScanEntry{Key: string(key), Value: rec.Value, Version: versionOf(rec)}, nil)
		}, func(err error) { yield(iqkvs.ScanEntry{}, err) })
	}
}

// Close releases the snapshot. It is safe to call more than once, from any
// goroutine, and after the store has closed; a read in progress finishes
// first.
func (v *Snapshot) Close() error {
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return nil
	}
	v.closed = true
	v.mu.Unlock()
	v.store.release(v.snap)
	return nil
}

// enter admits a read: the store's read lock, then the snapshot's, refusing a
// closed store or a closed snapshot.
func (v *Snapshot) enter(ctx context.Context, op iqkvs.Operation) error {
	if err := v.store.enter(ctx, op); err != nil {
		return err
	}
	v.mu.RLock()
	if v.closed {
		v.mu.RUnlock()
		v.store.leave()
		return driverutil.Closed(op, driverName)
	}
	return nil
}

// leave ends what enter began.
func (v *Snapshot) leave() {
	v.mu.RUnlock()
	v.store.leave()
}

// Scan enumerates entries in key order, forwards or backwards, bounded by
// Prefix, Start and End.
//
// A consistent scan reads every page from one Pebble snapshot taken before the
// first, so it sees the store as it was when it began however long the
// caller's loop takes; any other scan reads each page from the store as it is
// then, which misses nothing present throughout. Either way a write made from
// inside the loop is not blocked by it.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		src, release, err := s.source(o.Consistent)
		if err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		defer release()
		s.walk(ctx, s.admit(src), s.now(), o, o.Values, func(key []byte, rec envelope.Record, _ int) bool {
			return yield(iqkvs.ScanEntry{Key: string(key), Value: rec.Value, Version: versionOf(rec)}, nil)
		}, func(err error) { yield(iqkvs.ScanEntry{}, err) })
	}
}

// Keys enumerates keys without their values.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield("", err)
			return
		}
		src, release, err := s.source(o.Consistent)
		if err != nil {
			yield("", err)
			return
		}
		defer release()
		s.walk(ctx, s.admit(src), s.now(), o, false, func(key []byte, _ envelope.Record, _ int) bool { return yield(string(key), nil) },
			func(err error) { yield("", err) })
	}
}

func (s *Store) checkScan(ctx context.Context, o iqkvs.ScanOptions) error {
	if err := s.precheck(ctx, iqkvs.OpScan); err != nil {
		return err
	}
	if err := o.Validate(); err != nil {
		return err
	}
	if o.Cursor != "" {
		return fmt.Errorf("%w: pebble: a scan is not resumable from a cursor; resume with Start instead",
			driverutil.Unsupported(iqkvs.OpScan, driverName))
	}
	return nil
}

// source returns what a scan reads from: a snapshot for a consistent scan, the
// database for any other, and what to call when the scan is over.
func (s *Store) source(consistent bool) (pdb.Reader, func(), error) {
	if !consistent {
		return s.db, func() {}, nil
	}
	snap, err := s.snapshot(iqkvs.OpScan)
	if err != nil {
		return nil, nil, err
	}
	return snap, func() { s.release(snap) }, nil
}

// bounds returns the Pebble key range a scan covers, [lo, hi), in the data
// keyspace.
func bounds(o iqkvs.ScanOptions) (lo, hi []byte) {
	loKey := max(o.Start, o.Prefix)
	lo = dataKey(loKey)
	hi = prefixEnd(dataKey(o.Prefix))
	if o.End != "" {
		if end := dataKey(o.End); bytes.Compare(end, hi) < 0 {
			hi = end
		}
	}
	return lo, hi
}

// prefixEnd returns the smallest key greater than every key with the prefix.
// Every data key starts with the data prefix byte, which is less than 0xff, so
// there is always one.
func prefixEnd(prefix []byte) []byte {
	end := bytes.Clone(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

// admission admits one page read, returning what to read it from and what
// to call when the read is over, or why it cannot happen. A page is read
// between the two and nothing else is.
type admission func() (pdb.Reader, func(), error)

// admit is the admission of a scan of the store: the store's read lock, so
// that Close waits for the page and a page after Close is refused.
func (s *Store) admit(src pdb.Reader) admission {
	return func() (pdb.Reader, func(), error) {
		if err := s.enter(context.Background(), iqkvs.OpScan); err != nil {
			return nil, nil, err
		}
		return src, s.leave, nil
	}
}

// page is how many live records one iterator reads before it is closed and
// they are handed to the caller.
const page = 256

// entry is one record of a page: its Pebble key, prefix and all, its record
// with the value copied out of Pebble's buffer or dropped, and the value's
// length, which Bytes needs when the value is dropped.
type entry struct {
	key  []byte
	rec  envelope.Record
	size int
}

// walk visits the live records o selects, in order, a page at a time.
//
// No iterator is open while visit runs. Pebble requires every iterator to be
// closed before the database is, and visit is the caller's loop body: it may
// take as long as it likes, and it may close the store. So each page is read
// under the store's read lock by an iterator that is closed before the page is
// handed over, and the next page is bounded past the last key of this one.
// Liveness is judged at now, for every page, so a record does not expire
// halfway through the scan that is reporting it.
func (s *Store) walk(ctx context.Context, admit admission, now time.Time, o iqkvs.ScanOptions, values bool,
	visit func(key []byte, rec envelope.Record, size int) bool, fail func(error),
) {
	lo, hi := bounds(o)
	reverse := o.Direction == iqkvs.Reverse
	yielded := 0
	var buf []entry
	for bytes.Compare(lo, hi) < 0 {
		want := page
		if !o.Unbounded {
			if left := o.Limit - yielded; left < want {
				want = left
			}
			if want <= 0 {
				return
			}
		}
		var more bool
		var err error
		buf, more, err = s.readPage(admit, lo, hi, reverse, now, want, values, buf[:0])
		if err != nil {
			fail(err)
			return
		}
		for _, e := range buf {
			if err := ctx.Err(); err != nil {
				fail(driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, false)))
				return
			}
			yielded++
			if !visit(e.key[1:], e.rec, e.size) {
				return
			}
		}
		if !more {
			return
		}
		last := buf[len(buf)-1].key
		switch {
		case reverse:
			hi = last
		default:
			// The smallest key after last, built in a slice of its own rather
			// than in whatever capacity last's clone happens to have.
			lo = append(bytes.Clone(last), 0)
		}
	}
}

// readPage reads up to want live records from [lo, hi) in one iterator,
// appending them to buf, and reports whether there are more to read.
func (s *Store) readPage(admit admission, lo, hi []byte, reverse bool, now time.Time, want int, values bool,
	buf []entry,
) (_ []entry, more bool, err error) {
	src, leave, err := admit()
	if err != nil {
		return buf, false, err
	}
	defer leave()
	it, err := src.NewIter(&pdb.IterOptions{LowerBound: lo, UpperBound: hi})
	if err != nil {
		return buf, false, s.classify(iqkvs.OpScan, err)
	}
	defer func() {
		if cerr := it.Close(); cerr != nil && err == nil {
			err = s.classify(iqkvs.OpScan, cerr)
		}
	}()
	var ok bool
	switch {
	case reverse:
		ok = it.Last()
	default:
		ok = it.First()
	}
	for ; ok && len(buf) < want; ok = step(it, reverse) {
		raw, err := it.ValueAndErr()
		if err != nil {
			return buf, false, s.classify(iqkvs.OpScan, err)
		}
		rec, err := envelope.Decode(raw)
		if err != nil {
			return buf, false, s.classify(iqkvs.OpScan, err)
		}
		if !rec.Live(now) {
			continue
		}
		// The key and the value are Pebble's until the iterator moves, so
		// both are copied before the iterator does.
		size := len(rec.Value)
		switch {
		case values:
			rec.Value = bytes.Clone(rec.Value)
		default:
			rec.Value = nil
		}
		buf = append(buf, entry{key: bytes.Clone(it.Key()), rec: rec, size: size})
	}
	if err := it.Error(); err != nil {
		return buf, false, s.classify(iqkvs.OpScan, err)
	}
	return buf, ok, nil
}

func step(it *pdb.Iterator, reverse bool) bool {
	if reverse {
		return it.Prev()
	}
	return it.Next()
}

// NewIterator returns a cursor-shaped enumeration over the same walk.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := s.checkScan(ctx, o); err != nil {
		return nil, err
	}
	next, stop := iter.Pull2(s.Scan(ctx, o))
	return &iterator{next: next, stop: stop}, nil
}

type iterator struct {
	next  func() (iqkvs.ScanEntry, error, bool)
	stop  func()
	entry iqkvs.ScanEntry
	err   error
	done  bool
}

// Next advances to the next entry and reports whether there is one.
func (it *iterator) Next(context.Context) bool {
	if it.done {
		return false
	}
	entry, err, ok := it.next()
	if !ok || err != nil {
		it.err, it.done = err, true
		it.stop()
		return false
	}
	it.entry = entry
	return true
}

// Key returns the current entry's key.
func (it *iterator) Key() string { return it.entry.Key }

// Value returns the current entry's value.
func (it *iterator) Value() []byte { return it.entry.Value }

// Version returns the current entry's version.
func (it *iterator) Version() iqkvs.Version { return it.entry.Version }

// Err returns the error that ended the iteration, if one did.
func (it *iterator) Err() error { return it.err }

// Close releases the iterator.
func (it *iterator) Close() error {
	if !it.done {
		it.done = true
		it.stop()
	}
	return nil
}

// Len counts the live keys.
func (s *Store) Len(ctx context.Context) (int64, error) {
	n, _, err := s.measure(ctx, iqkvs.OpLen, "")
	return n, err
}

// Bytes sums the live values' lengths.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	_, n, err := s.measure(ctx, iqkvs.OpBytes, "")
	return n, err
}

// LenPrefix counts the live keys beginning with prefix.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	n, _, err := s.measure(ctx, iqkvs.OpLen, prefix)
	return n, err
}

func (s *Store) measure(ctx context.Context, op iqkvs.Operation, prefix string) (entries, size int64, err error) {
	if err := s.precheck(ctx, op); err != nil {
		return 0, 0, err
	}
	s.walk(ctx, s.admit(s.db), s.now(), iqkvs.ScanOptions{Prefix: prefix, Unbounded: true}, false,
		func(_ []byte, _ envelope.Record, n int) bool {
			entries++
			size += int64(n)
			return true
		},
		func(e error) { err = e })
	return entries, size, err
}

// DeletePrefix removes every key beginning with prefix, with one range
// deletion, which Pebble applies atomically. It takes every key's lock first,
// because a compare-and-swap that read a key before the deletion and wrote it
// after would bring the key back.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	if err := s.enterWrite(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	defer s.leave()
	unlock := s.lockAll()
	defer unlock()
	start := dataKey(prefix)
	if err := s.db.DeleteRange(start, prefixEnd(start), s.wo); err != nil {
		return s.classify(iqkvs.OpDelete, err)
	}
	return nil
}

// Clear removes every key the caller wrote and nothing of the driver's own.
func (s *Store) Clear(ctx context.Context) error {
	if err := s.enterWrite(ctx, iqkvs.OpClear); err != nil {
		return err
	}
	defer s.leave()
	unlock := s.lockAll()
	defer unlock()
	if err := s.db.DeleteRange([]byte{dataPrefix}, []byte{dataPrefix + 1}, s.wo); err != nil {
		return s.classify(iqkvs.OpClear, err)
	}
	return nil
}

// Sweep removes expired records and returns how many it removed. Reads treat
// them as absent already; this is what reclaims their space, and nothing runs
// it on a schedule.
func (s *Store) Sweep(ctx context.Context) (int, error) {
	if err := s.enterWrite(ctx, iqkvs.OpDelete); err != nil {
		return 0, err
	}
	defer s.leave()
	unlock := s.lockAll()
	defer unlock()
	it, err := s.db.NewIter(&pdb.IterOptions{LowerBound: []byte{dataPrefix}, UpperBound: []byte{dataPrefix + 1}})
	if err != nil {
		return 0, s.classify(iqkvs.OpDelete, err)
	}
	now := s.now()
	b := s.db.NewBatch()
	removed := 0
	for ok := it.First(); ok; ok = it.Next() {
		raw, verr := it.ValueAndErr()
		if verr != nil {
			continue
		}
		if rec, derr := envelope.Decode(raw); derr == nil && !rec.Live(now) {
			if err := b.Delete(bytes.Clone(it.Key()), nil); err != nil {
				_ = it.Close()
				_ = b.Close()
				return 0, s.classify(iqkvs.OpDelete, err)
			}
			removed++
		}
	}
	if err := it.Close(); err != nil {
		_ = b.Close()
		return 0, s.classify(iqkvs.OpDelete, err)
	}
	if err := s.commit(iqkvs.OpDelete, b); err != nil {
		return 0, err
	}
	return removed, nil
}

// Flush forces the write-ahead log to disk. With NoSync off every write has
// already done so; with it on, this is how a caller asks for the durability the
// setting gave up.
func (s *Store) Flush(ctx context.Context) error {
	if err := s.enterWrite(ctx, iqkvs.OpFlush); err != nil {
		return err
	}
	defer s.leave()
	if err := s.db.LogData(nil, pdb.Sync); err != nil {
		return driverutil.Wrap(iqkvs.OpFlush, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
	}
	return nil
}

// lockKeys takes the locks of every key's stripe, in stripe order so that two
// batches over overlapping keys cannot each hold one lock the other wants, and
// returns the function that releases them.
func (s *Store) lockKeys(keys []string) func() {
	idx := make([]uint64, 0, len(keys))
	for _, k := range keys {
		idx = append(idx, s.stripeOf(k))
	}
	slices.Sort(idx)
	idx = slices.Compact(idx)
	for _, i := range idx {
		s.mu[i].Lock()
	}
	return func() {
		for _, i := range idx {
			s.mu[i].Unlock()
		}
	}
}

// lockAll takes every stripe, for the operations that touch keys they cannot
// name in advance: DeletePrefix, Clear and Sweep.
func (s *Store) lockAll() func() {
	for i := range s.mu {
		s.mu[i].Lock()
	}
	return func() {
		for i := range s.mu {
			s.mu[i].Unlock()
		}
	}
}

// GetMany reads several keys from one snapshot, so the results describe one
// moment rather than as many as there are keys.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.enter(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}
	defer s.leave()
	snap := s.db.NewSnapshot()
	defer snap.Close()
	now := s.now()
	out := dst[:0]
	errs := make([]error, len(keys))
	for i, key := range keys {
		result := iqkvs.GetResult{Key: key}
		switch err := s.validateKey(iqkvs.OpGetMany, key); {
		case err != nil:
			result.Err = err
		default:
			raw, closer, err := snap.Get(dataKey(key))
			switch {
			case errors.Is(err, pdb.ErrNotFound):
			case err != nil:
				result.Err = s.classify(iqkvs.OpGetMany, err)
			default:
				rec, derr := envelope.Decode(raw)
				switch {
				case derr != nil:
					result.Err = s.classify(iqkvs.OpGetMany, derr)
				case rec.Live(now):
					result.Value, result.Found = clone(rec.Value), true
				}
				_ = closer.Close()
			}
		}
		errs[i] = result.Err
		out = append(out, result)
	}
	return out, driverutil.CollectBatchErrors(errs)
}

// SetMany writes several keys in one Pebble batch, which Pebble commits
// atomically. An item that fails validation is reported by position and the
// rest are written.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.enterWrite(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	defer s.leave()
	errs := make([]error, len(items))
	var valid []iqkvs.SetItem
	var indexes []int
	for i, item := range items {
		if errs[i] = s.validateWrite(iqkvs.OpSetMany, item.Key, item.Value, item.TTL); errs[i] == nil {
			valid = append(valid, item)
			indexes = append(indexes, i)
		}
	}
	if err := s.writeBatch(iqkvs.OpSetMany, valid); err != nil {
		for _, i := range indexes {
			errs[i] = err
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// writeBatch writes items in one atomic batch, carrying each key's life
// forward under its lock.
func (s *Store) writeBatch(op iqkvs.Operation, items []iqkvs.SetItem) error {
	if len(items) == 0 {
		return nil
	}
	keys := make([]string, len(items))
	for i, item := range items {
		keys[i] = item.Key
	}
	unlock := s.lockKeys(keys)
	defer unlock()

	now := s.now()
	b := s.db.NewBatch()
	// A key named twice in one batch takes the later value, and its version
	// has to count both writes, so the records built so far are what a later
	// item reads rather than what Pebble holds.
	pending := map[string]envelope.Record{}
	for _, item := range items {
		prev, found := pending[item.Key]
		if !found {
			var err error
			if prev, found, err = s.load(op, item.Key, now); err != nil {
				prev, found = envelope.Record{}, false
			}
		}
		rec, err := s.next(prev, found, item.Value, iqkvs.WriteOptions{TTL: item.TTL}, now)
		if err != nil {
			_ = b.Close()
			return err
		}
		pending[item.Key] = rec
		if err := b.Set(dataKey(item.Key), envelope.Encode(rec), nil); err != nil {
			_ = b.Close()
			return s.classify(op, err)
		}
	}
	return s.commit(op, b)
}

// DeleteMany removes several keys in one atomic batch.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if err := s.enterWrite(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	defer s.leave()
	errs := make([]error, len(keys))
	var valid []string
	var indexes []int
	for i, key := range keys {
		if errs[i] = s.validateKey(iqkvs.OpDeleteMany, key); errs[i] == nil {
			valid = append(valid, key)
			indexes = append(indexes, i)
		}
	}
	if err := s.deleteBatch(iqkvs.OpDeleteMany, valid); err != nil {
		for _, i := range indexes {
			errs[i] = err
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

func (s *Store) deleteBatch(op iqkvs.Operation, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	unlock := s.lockKeys(keys)
	defer unlock()
	b := s.db.NewBatch()
	for _, key := range keys {
		if err := b.Delete(dataKey(key), nil); err != nil {
			_ = b.Close()
			return s.classify(op, err)
		}
	}
	return s.commit(op, b)
}

// AtomicSetMany writes every item or none. An invalid item refuses the whole
// batch before anything is written.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.enterWrite(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	defer s.leave()
	for _, item := range items {
		if err := s.validateWrite(iqkvs.OpSetMany, item.Key, item.Value, item.TTL); err != nil {
			return err
		}
	}
	return s.writeBatch(iqkvs.OpSetMany, items)
}

// AtomicDeleteMany removes every key or none.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	if err := s.enterWrite(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	defer s.leave()
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
	}
	return s.deleteBatch(iqkvs.OpDeleteMany, keys)
}
