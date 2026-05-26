package nats

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"iter"
	"slices"
	"strings"
	"time"
)

// Get returns the key's last value.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return nil, false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}
	r, err := s.read(ctx, iqkvs.OpGet, key)
	if err != nil || !r.found {
		return nil, false, err
	}
	return r.value, true, nil
}

// Set stores value with no expiry, replacing any the key had.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	return s.write(ctx, iqkvs.OpSet, key, value, 0)
}

// SetTTL stores value to expire after ttl, rounded up to a whole second. The
// server removes it; nothing here checks expiry on read.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := s.validateExpiry(iqkvs.OpSet, ttl); err != nil {
		return err
	}
	return s.write(ctx, iqkvs.OpSet, key, value, ttl)
}

func (s *Store) write(ctx context.Context, op iqkvs.Operation, key string, value []byte, ttl time.Duration) error {
	if err := s.check(ctx, op); err != nil {
		return err
	}
	if err := s.validateWrite(op, key, value, ttl); err != nil {
		return err
	}
	_, err := s.publish(ctx, op, key, value, nil, ttl)
	return err
}

// Delete removes the key by writing a tombstone, which is how a bucket
// records a deletion in the key's history.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.check(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	if err := s.validateKey(iqkvs.OpDelete, key); err != nil {
		return err
	}
	if err := s.kv.Delete(ctx, s.token(key)); err != nil {
		return s.wrap(iqkvs.OpDelete, err, true, true)
	}
	return nil
}

// ttlFor is the expiry a conditional write gives the value it writes: the one
// asked for, or, with PreserveTTL, what is left of the one the key had.
func ttlFor(o iqkvs.WriteOptions, r record) time.Duration {
	if o.PreserveTTL && r.found {
		return remaining(r)
	}
	return o.TTL
}

// remaining is what is left of a record's expiry, never less than the
// smallest the server keeps, so that carrying it forward cannot turn into no
// expiry at all.
func remaining(r record) time.Duration {
	if r.ttl == 0 {
		return 0
	}
	return max(time.Until(r.at.Add(r.ttl)), time.Second)
}

// cas runs a read and a conditional publish until the publish is accepted or
// decide says to stop. decide sees the key as read and returns what to
// write, its expiry, and whether to write at all. The publish names the
// revision the read saw, so a write made in between is refused by the server
// and the loop reads again.
func (s *Store) cas(ctx context.Context, op iqkvs.Operation, key string,
	decide func(r record) (value []byte, ttl time.Duration, write bool, err error),
) (record, bool, error) {
	for range s.cfg.CASAttempts {
		r, err := s.read(ctx, op, key)
		if err != nil {
			return record{}, false, err
		}
		value, ttl, write, err := decide(r)
		if err != nil || !write {
			return r, false, err
		}
		_, err = s.publish(ctx, op, key, value, &r.rev, ttl)
		if errors.Is(err, errMismatch) {
			continue
		}
		if err != nil {
			return r, false, err
		}
		return r, true, nil
	}
	return record{}, false, s.conflict(op)
}

// Create stores value only if the key holds none. A deleted key's tombstone is
// its last message, and the publish names it, so a key deleted and created
// again is created rather than refused.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCreate, key, value, o.TTL); err != nil {
		return false, err
	}
	_, wrote, err := s.cas(ctx, iqkvs.OpCreate, key, func(r record) ([]byte, time.Duration, bool, error) {
		return value, o.TTL, !r.found, nil
	})
	return wrote, err
}

// Replace stores value only if the key holds one.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpReplace, key, value, o.TTL); err != nil {
		return false, err
	}
	_, wrote, err := s.cas(ctx, iqkvs.OpReplace, key, func(r record) ([]byte, time.Duration, bool, error) {
		return value, ttlFor(o, r), r.found, nil
	})
	return wrote, err
}

func (s *Store) guardWrite(ctx context.Context, op iqkvs.Operation, key string, value []byte, ttl time.Duration) error {
	if err := s.check(ctx, op); err != nil {
		return err
	}
	return s.validateWrite(op, key, value, ttl)
}

// GetVersioned returns the value and its revision as a version.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	r, err := s.read(ctx, iqkvs.OpGet, key)
	if err != nil || !r.found {
		return iqkvs.VersionedValue{}, false, err
	}
	return iqkvs.VersionedValue{Value: r.value, Version: versionOf(r.rev)}, true, nil
}

// Revision returns the key's revision, the stream sequence of its last
// message, which increases with every write to the bucket.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return 0, false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return 0, false, err
	}
	r, err := s.read(ctx, iqkvs.OpGet, key)
	if err != nil || !r.found {
		return 0, false, err
	}
	return r.rev, true, nil
}

// CompareAndSwap writes replacement only if the key is at expected, or, for
// the zero version, holds nothing. The server makes the comparison: the
// publish names the revision and is refused if the key has moved.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCompareAndSwap, key, replacement, o.TTL); err != nil {
		return false, iqkvs.Version{}, err
	}
	var want uint64
	if !expected.IsZero() {
		rev, err := revisionOf(iqkvs.OpCompareAndSwap, expected)
		if err != nil {
			return false, iqkvs.Version{}, err
		}
		want = rev
	}
	r, err := s.read(ctx, iqkvs.OpCompareAndSwap, key)
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	if expected.IsZero() == r.found || (r.found && r.rev != want) {
		return false, iqkvs.Version{}, nil
	}
	rev, err := s.publish(ctx, iqkvs.OpCompareAndSwap, key, replacement, &r.rev, ttlFor(o, r))
	if errors.Is(err, errMismatch) {
		return false, iqkvs.Version{}, nil
	}
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	return true, versionOf(rev), nil
}

// CompareAndDelete deletes the key only if it is at expected.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	if err := s.check(ctx, iqkvs.OpCompareAndDelete); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpCompareAndDelete, key); err != nil {
		return false, err
	}
	if expected.IsZero() {
		return false, nil
	}
	rev, err := revisionOf(iqkvs.OpCompareAndDelete, expected)
	if err != nil {
		return false, err
	}
	r, err := s.read(ctx, iqkvs.OpCompareAndDelete, key)
	if err != nil || !r.found || r.rev != rev {
		return false, err
	}
	if err := s.kv.Delete(ctx, s.token(key), jetstream.LastRevision(rev)); err != nil {
		if wrongLastSequence(err) {
			return false, nil
		}
		return false, s.wrap(iqkvs.OpCompareAndDelete, err, true, true)
	}
	return true, nil
}

// CompareAndSwapValue writes replacement only if the key holds exactly old.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCompareAndSwap, key, replacement, o.TTL); err != nil {
		return false, err
	}
	_, wrote, err := s.cas(ctx, iqkvs.OpCompareAndSwap, key, func(r record) ([]byte, time.Duration, bool, error) {
		return replacement, ttlFor(o, r), r.found && bytes.Equal(r.value, old), nil
	})
	return wrote, err
}

// Increment adds delta to a decimal counter. An expiry applies only when the
// increment creates the key; a later one keeps what is left of it.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := s.check(ctx, iqkvs.OpIncrement); err != nil {
		return 0, err
	}
	if err := s.validateKey(iqkvs.OpIncrement, key); err != nil {
		return 0, err
	}
	if err := s.validateTTL(iqkvs.OpIncrement, ttl); err != nil {
		return 0, err
	}
	var next int64
	_, _, err := s.cas(ctx, iqkvs.OpIncrement, key, func(r record) ([]byte, time.Duration, bool, error) {
		var current int64
		expiry := ttl
		if r.found {
			n, err := driverutil.ParseCounter(r.value)
			if err != nil {
				return nil, 0, false, driverutil.Wrap(iqkvs.OpIncrement, driverName, err,
					driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
			}
			current, expiry = n, remaining(r)
		}
		n, err := driverutil.AddChecked(current, delta)
		if err != nil {
			return nil, 0, false, driverutil.Wrap(iqkvs.OpIncrement, driverName, err,
				driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
		}
		next = n
		return driverutil.FormatCounter(n), expiry, true, nil
	})
	return next, err
}

// Swap writes value and returns the one it replaced.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpSwap, key, value, o.TTL); err != nil {
		return nil, false, err
	}
	r, _, err := s.cas(ctx, iqkvs.OpSwap, key, func(r record) ([]byte, time.Duration, bool, error) {
		return value, ttlFor(o, r), true, nil
	})
	if err != nil || !r.found {
		return nil, false, err
	}
	return r.value, true, nil
}

// Touch gives the key a new expiry by writing its value again with it, which
// gives the key a new revision too: a bucket's message cannot be changed in
// place.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	_, found, err := s.touch(ctx, iqkvs.OpTouch, key, ttl)
	return found, err
}

// GetAndTouch is Touch returning the value.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	return s.touch(ctx, iqkvs.OpGetAndTouch, key, ttl)
}

func (s *Store) touch(ctx context.Context, op iqkvs.Operation, key string, ttl time.Duration) ([]byte, bool, error) {
	if err := s.check(ctx, op); err != nil {
		return nil, false, err
	}
	if err := s.validateKey(op, key); err != nil {
		return nil, false, err
	}
	if err := s.validateExpiry(op, ttl); err != nil {
		return nil, false, err
	}
	r, _, err := s.cas(ctx, op, key, func(r record) ([]byte, time.Duration, bool, error) {
		return r.value, ttl, r.found, nil
	})
	if err != nil || !r.found {
		return nil, false, err
	}
	return r.value, true, nil
}

// Persist removes the key's expiry, writing its value again without one.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	if err := s.check(ctx, iqkvs.OpPersist); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpPersist, key); err != nil {
		return false, err
	}
	if !s.ttl {
		return false, unsupported(iqkvs.OpPersist, "this bucket cannot expire a key")
	}
	r, _, err := s.cas(ctx, iqkvs.OpPersist, key, func(r record) ([]byte, time.Duration, bool, error) {
		return r.value, 0, r.found && r.ttl != 0, nil
	})
	return r.found, err
}

// Expiration reports the key's expiry, from the TTL header of its last
// message and the time the server stored it.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if err := s.check(ctx, iqkvs.OpExpiration); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	if err := s.validateKey(iqkvs.OpExpiration, key); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	if !s.ttl {
		return iqkvs.ExpirationInfo{}, unsupported(iqkvs.OpExpiration, "this bucket cannot expire a key")
	}
	r, err := s.read(ctx, iqkvs.OpExpiration, key)
	switch {
	case err != nil:
		return iqkvs.ExpirationInfo{}, err
	case !r.found:
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationMissing}, nil
	case r.ttl == 0:
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationPersistent}, nil
	}
	at := r.at.Add(r.ttl)
	return iqkvs.ExpirationInfo{
		State:     iqkvs.ExpirationScheduled,
		Remaining: max(time.Until(at), 0),
		ExpiresAt: at,
		Precision: time.Second,
	}, nil
}

// Scan enumerates the bucket's keys, filtered by Prefix, in no defined order.
//
// The key list is the bucket's own, which the server builds from the last
// message on each subject when the listing starts, and it is read whole before
// the first entry is yielded, so no subscription is open while the caller's
// loop runs. A value is read when its entry is yielded, so a key deleted in
// between is skipped rather than yielded without one.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		keys, err := s.listKeys(ctx, o)
		if err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		for _, key := range keys {
			r, err := s.read(ctx, iqkvs.OpScan, key)
			if err != nil {
				yield(iqkvs.ScanEntry{}, err)
				return
			}
			if !r.found {
				continue
			}
			entry := iqkvs.ScanEntry{Key: key, Version: versionOf(r.rev)}
			if o.Values {
				entry.Value = r.value
			}
			if !yield(entry, nil) {
				return
			}
		}
	}
}

// Keys enumerates the keys alone.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		keys, err := s.listKeys(ctx, o)
		if err != nil {
			yield("", err)
			return
		}
		for _, key := range keys {
			if !yield(key, nil) {
				return
			}
		}
	}
}

// listKeys reads the bucket's key list and applies the prefix and the limit.
func (s *Store) listKeys(ctx context.Context, o iqkvs.ScanOptions) ([]string, error) {
	if err := s.checkScan(ctx, o); err != nil {
		return nil, err
	}
	lister, err := s.kv.ListKeys(ctx)
	if err != nil {
		return nil, s.wrap(iqkvs.OpScan, err, false, true)
	}
	defer func() { _ = lister.Stop() }()
	var out []string
	for token := range lister.Keys() {
		key, ok := s.keyOf(token)
		if !ok || !strings.HasPrefix(key, o.Prefix) {
			continue
		}
		out = append(out, key)
		if !o.Unbounded && len(out) >= o.Limit {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, false))
	}
	return out, nil
}

func (s *Store) checkScan(ctx context.Context, o iqkvs.ScanOptions) error {
	if err := s.check(ctx, iqkvs.OpScan); err != nil {
		return err
	}
	if err := o.Validate(); err != nil {
		return err
	}
	switch {
	case o.Direction == iqkvs.Reverse:
		return fmt.Errorf("%w: nats: a bucket's keys have no order", driverutil.Unsupported(iqkvs.OpScan, driverName))
	case o.Start != "" || o.End != "":
		return fmt.Errorf("%w: nats: a bucket's keys have no order, so a range has no meaning",
			driverutil.Unsupported(iqkvs.OpScan, driverName))
	case o.Consistent:
		return fmt.Errorf("%w: nats: the key list and the values are read separately, so a scan is not a snapshot",
			driverutil.Unsupported(iqkvs.OpScan, driverName))
	case o.Cursor != "":
		return fmt.Errorf("%w: nats: a scan is not resumable from a cursor", driverutil.Unsupported(iqkvs.OpScan, driverName))
	}
	return nil
}

// NewIterator returns a cursor-shaped enumeration over the same scan.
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

// Watch subscribes to the bucket's changes.
//
// It is revisioned: a key's revision is a stream sequence, and a subscription
// given FromVersion resumes with the first message after it, so a consumer
// that stopped and started again is given what happened while it was away.
// It is complete while it runs, because the client library's ordered consumer
// is flow-controlled: a consumer that falls behind holds the stream back
// rather than losing events, so there is no lagged event and
// WatchOptions.Buffer is unread.
//
// A bucket keeps a bounded history per key, one message unless configured
// otherwise, and a purge or an age limit removes messages outright, so the
// history a resumption asks for may be gone. When any message from the one
// asked for onwards is no longer in the stream, the subscription opens with
// EventResyncRequired and Compacted set rather than delivering what is left as
// though nothing were missing. A superseded value is a change the consumer
// did not see, so a bucket that keeps one message per key resynchronises a
// resumption across any update, which is what that configuration can offer.
//
// A deletion, a purge and an expiry all arrive as EventDelete. The server
// marks an expiry with a reason the client library's entries do not expose.
func (s *Store) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	if err := s.check(ctx, iqkvs.OpWatch); err != nil {
		return watchError(err)
	}
	for _, key := range o.Keys {
		if err := s.validateKey(iqkvs.OpWatch, key); err != nil {
			return watchError(err)
		}
	}
	var from uint64
	if !o.FromVersion.IsZero() {
		rev, err := revisionOf(iqkvs.OpWatch, o.FromVersion)
		if err != nil {
			return watchError(err)
		}
		from = rev + 1
	}

	return func(yield func(iqkvs.Event, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		opts := []jetstream.WatchOpt{jetstream.UpdatesOnly()}
		if from > 0 {
			gap, err := s.gapFrom(ctx, from)
			if err != nil {
				yield(iqkvs.Event{}, err)
				return
			}
			if gap > 0 {
				yield(iqkvs.Event{Type: iqkvs.EventResyncRequired, Compacted: true, Version: versionOf(gap)}, nil)
				return
			}
			opts = []jetstream.WatchOpt{jetstream.ResumeFromRevision(from)}
		}
		if !o.WithValues {
			opts = append(opts, jetstream.MetaOnly())
		}
		w, err := s.kv.WatchAll(ctx, opts...)
		if err != nil {
			yield(iqkvs.Event{}, s.wrap(iqkvs.OpWatch, err, false, true))
			return
		}
		defer func() { _ = w.Stop() }()

		for {
			select {
			case <-ctx.Done():
				return
			case entry, ok := <-w.Updates():
				if !ok {
					return
				}
				if entry == nil {
					continue // the end of the values a resumption replays
				}
				key, decoded := s.keyOf(entry.Key())
				if !decoded || !strings.HasPrefix(key, o.Prefix) || (len(o.Keys) > 0 && !slices.Contains(o.Keys, key)) {
					continue
				}
				event := iqkvs.Event{Key: key, Version: versionOf(entry.Revision()), Time: entry.Created()}
				switch entry.Operation() {
				case jetstream.KeyValuePut:
					event.Type = iqkvs.EventPut
					if o.WithValues {
						event.Value = entry.Value()
						if event.Value == nil {
							event.Value = []byte{}
						}
					}
				default:
					event.Type = iqkvs.EventDelete
				}
				if !yield(event, nil) {
					return
				}
			}
		}
	}
}

func watchError(err error) iter.Seq2[iqkvs.Event, error] {
	return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
}

// gapFrom returns the first sequence from seq onwards that the stream no
// longer holds, or zero when it holds every one.
func (s *Store) gapFrom(ctx context.Context, seq uint64) (uint64, error) {
	info, err := s.stream.Info(ctx, jetstream.WithDeletedDetails(true))
	if err != nil {
		return 0, s.wrap(iqkvs.OpWatch, err, false, true)
	}
	if info.State.FirstSeq > seq {
		return seq, nil
	}
	gap := uint64(0)
	for _, d := range info.State.Deleted {
		if d >= seq && (gap == 0 || d < gap) {
			gap = d
		}
	}
	return gap, nil
}

// classify turns what the client library returned into a portable
// classification.
//
// A publish that timed out waiting for its acknowledgement, or whose
// connection went while it waited, may have been stored: the server can
// persist a message and lose the reply. It is ambiguous, and nothing here
// retries it. A publish no stream answered is not: the client library
// reports ErrNoStreamResponse only when every attempt it made found no
// stream listening, so nothing stored it.
//
// A JetStream API refusal comes as the jetstream package's APIError or, from
// the parts of that package built on the older API, such as a key listing
// and a watch, as the nats package's; both are read the same way.
func classify(err error, isWrite, sent bool) driverutil.Classification {
	ambiguous := isWrite && sent
	retry := iqkvs.RetryBackoff
	if ambiguous {
		retry = iqkvs.RetryUnsafe
	}
	var api *jetstream.APIError
	var legacy *natsgo.APIError
	switch {
	case errors.Is(err, natsgo.ErrTimeout):
		return driverutil.Classification{Kind: iqkvs.KindTimeout, Retry: retry, Ambiguous: ambiguous}
	case errors.Is(err, natsgo.ErrNoServers), errors.Is(err, natsgo.ErrNoResponders), errors.Is(err, jetstream.ErrNoStreamResponse):
		// Nothing received the request, so nothing was applied.
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff}
	case errors.Is(err, natsgo.ErrConnectionClosed), errors.Is(err, natsgo.ErrConnectionDraining),
		errors.Is(err, natsgo.ErrDisconnected), errors.Is(err, natsgo.ErrConnectionReconnecting):
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: retry, Ambiguous: ambiguous}
	case errors.Is(err, natsgo.ErrAuthorization), errors.Is(err, natsgo.ErrAuthExpired),
		errors.Is(err, natsgo.ErrPermissionViolation):
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	case errors.Is(err, natsgo.ErrMaxPayload), errors.Is(err, jetstream.ErrInvalidKey):
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	case errors.As(err, &api):
		return classifyStatus(api.Code, retry, ambiguous)
	case errors.As(err, &legacy):
		return classifyStatus(legacy.Code, retry, ambiguous)
	}
	return driverutil.Classify(err, isWrite, sent)
}

// classifyStatus reads a JetStream API refusal's status code.
func classifyStatus(code int, retry iqkvs.RetryClass, ambiguous bool) driverutil.Classification {
	switch {
	case code == 503:
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: retry, Ambiguous: ambiguous}
	case code == 408:
		return driverutil.Classification{Kind: iqkvs.KindTimeout, Retry: retry, Ambiguous: ambiguous}
	case code == 429:
		return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff}
	case code >= 400 && code < 500:
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	default:
		return driverutil.Classification{Kind: iqkvs.KindUnknown, Retry: iqkvs.RetryNever, Ambiguous: ambiguous}
	}
}

// wrap turns a client library error into the portable one.
//
// JetStream's API errors can quote the subject they refused, and a subject
// carries the key, so an API error is reduced to its code before it is
// wrapped. the telemetry contract says keys never appear in error text.
func (s *Store) wrap(op iqkvs.Operation, err error, isWrite, sent bool) error {
	if err == nil {
		return nil
	}
	class := classify(err, isWrite, sent)
	var api *jetstream.APIError
	switch {
	case errors.As(err, &api):
		err = fmt.Errorf("nats: the server answered %d, error code %d", api.Code, api.ErrorCode)
	default:
		var api *natsgo.APIError
		if errors.As(err, &api) {
			err = fmt.Errorf("nats: the server answered %d, error code %d", api.Code, api.ErrorCode)
		}
	}
	return driverutil.Wrap(op, driverName, err, class)
}

// unsupported reports an operation this store's bucket does not offer.
func unsupported(op iqkvs.Operation, reason string) error {
	return driverutil.Wrap(op, driverName,
		fmt.Errorf("%w: nats: %s", iqkvs.ErrUnsupported, reason),
		driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
}
