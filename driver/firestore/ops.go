package firestore

import (
	"bytes"
	"context"
	"math/rand/v2"
	"time"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// The field masks a read asks for: the whole layout, or only the expiry, which
// says whether the key is live without transferring its value. Both carry the
// nonce, whose encoding byte says whether the document is this store's, so
// that every read, whatever it transfers, decides that the same way.
//
//nolint:gochecknoglobals // read and never written; every read's mask is one of these two
var (
	maskAll    = []string{fieldValue, fieldExpiry, fieldNonce}
	maskExpiry = []string{fieldExpiry, fieldNonce}
)

// read reads one key's document. A missing document is a stored value with
// exists false, never an error.
func (s *Store) read(ctx context.Context, op iqkvs.Operation, key string, mask []string) (stored, error) {
	return s.readAt(ctx, op, key, mask, readAt{})
}

func (s *Store) readAt(ctx context.Context, op iqkvs.Operation, key string, mask []string, at readAt) (stored, error) {
	name := s.docName(key)
	found, err := s.lookup(ctx, []string{name}, mask, at)
	if err != nil {
		return stored{}, s.wrap(op, err, false)
	}
	d, ok := found[name]
	if !ok {
		return stored{}, nil
	}
	st, ok := parse(d, len(mask) == len(maskAll), s.keys.tag())
	if !ok {
		return stored{}, corrupt(op)
	}
	return st, nil
}

// guard is the start of every keyed operation: the store open, the context
// live, the key one the encoding holds.
func (s *Store) guard(ctx context.Context, op iqkvs.Operation, key string) error {
	if err := s.check(ctx, op); err != nil {
		return err
	}
	return s.validateKey(op, key)
}

func (s *Store) guardWrite(ctx context.Context, op iqkvs.Operation, key string, value []byte, ttl time.Duration) error {
	if err := s.check(ctx, op); err != nil {
		return err
	}
	return s.validateWrite(op, key, value, ttl)
}

// commitOne commits one write and returns the update time it left the
// document at.
func (s *Store) commitOne(ctx context.Context, w *pb.Write) (*timestamppb.Timestamp, error) {
	resp, err := s.commit(ctx, []*pb.Write{w}, nil)
	if err != nil {
		return nil, err
	}
	if r := resp.GetWriteResults(); len(r) == 1 && r[0].GetUpdateTime() != nil {
		return r[0].GetUpdateTime(), nil
	}
	return resp.GetCommitTime(), nil
}

// loop runs body until it reports done or fails, up to CASAttempts times,
// with a jittered pause before each repeat. body repeats only when a
// precondition it sent was refused, which means nothing was written, so no
// repeat is a hidden retry.
func (s *Store) loop(ctx context.Context, op iqkvs.Operation, body func() (done bool, err error)) error {
	for attempt := range s.cfg.CASAttempts {
		if attempt > 0 {
			if err := backoff(ctx, attempt-1, casBackoff); err != nil {
				return driverutil.Wrap(op, driverName, err, driverutil.Classify(err, false, false))
			}
		}
		done, err := body()
		if err != nil || done {
			return err
		}
	}
	return s.conflict(op)
}

// The first pause of the two retry loops. A refused precondition costs a
// round trip and holds nothing, so its loop starts at a millisecond. An
// aborted transaction is one Firestore gave up on while other transactions
// held its documents, and a rerun that reads them again at once takes their
// locks back before the transaction that won can commit, so its loop starts
// at fifty milliseconds and doubles to a few seconds.
const (
	casBackoff = time.Millisecond
	txnBackoff = 50 * time.Millisecond
)

// backoff waits a jittered interval that doubles with each attempt from
// first, up to 64 times it, so that writers contending on one document do not
// retry in step.
func backoff(ctx context.Context, attempt int, first time.Duration) error {
	base := first << min(attempt, 6)
	wait := base/2 + rand.N(base/2+1)
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Get returns the key's value, or a miss for a key that is absent or has
// lapsed.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}
	d, err := s.read(ctx, iqkvs.OpGet, key, maskAll)
	if err != nil || !d.live(s.now()) {
		return nil, false, err
	}
	return d.value, true, nil
}

// Append appends the key's value to dst.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet, key); err != nil {
		return dst, false, err
	}
	d, err := s.read(ctx, iqkvs.OpGet, key, maskAll)
	if err != nil || !d.live(s.now()) {
		return dst, false, err
	}
	return append(dst, d.value...), true, nil
}

// Exists reads the key's expiry and not its value.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	if err := s.guard(ctx, iqkvs.OpExists, key); err != nil {
		return false, err
	}
	d, err := s.read(ctx, iqkvs.OpExists, key, maskExpiry)
	return err == nil && d.live(s.now()), err
}

// Set stores value with no expiry: a whole-document replace, which clears an
// expiry by leaving the field out.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	if err := s.guardWrite(ctx, iqkvs.OpSet, key, value, 0); err != nil {
		return err
	}
	if _, err := s.commitOne(ctx, s.replaceWrite(key, value, time.Time{}, preNone, nil)); err != nil {
		return s.wrap(iqkvs.OpSet, err, true)
	}
	return nil
}

// SetTTL stores value to lapse after ttl.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := s.guardWrite(ctx, iqkvs.OpSet, key, value, ttl); err != nil {
		return err
	}
	if err := requirePositiveTTL(iqkvs.OpSet, ttl); err != nil {
		return err
	}
	if _, err := s.commitOne(ctx, s.replaceWrite(key, value, expiryAfter(s.now(), ttl), preNone, nil)); err != nil {
		return s.wrap(iqkvs.OpSet, err, true)
	}
	return nil
}

// Delete removes the key. Deleting a missing key is not an error.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.guard(ctx, iqkvs.OpDelete, key); err != nil {
		return err
	}
	if _, err := s.commitOne(ctx, s.deleteWrite(key, preNone, nil)); err != nil {
		return s.wrap(iqkvs.OpDelete, err, true)
	}
	return nil
}

// writeOver is the write that replaces a live document's value under a
// precondition: with a new expiry when the options give one, keeping the
// current one when they ask to, and persistent otherwise. It returns the
// expiry the document is left with.
func (s *Store) writeOver(key string, value []byte, o iqkvs.WriteOptions, current stored, pre precondition, at *timestamppb.Timestamp) (*pb.Write, time.Time) {
	switch {
	case o.TTL > 0:
		e := expiryAfter(s.now(), o.TTL)
		return s.replaceWrite(key, value, e, pre, at), e
	case o.PreserveTTL && current.live(s.now()):
		// Only the value: the expiry stays as it is, and it is live, so a
		// value is never carried into a document that is already dead.
		return s.maskedWrite(key, map[string]*pb.Value{fieldValue: bytesValue(value)}, []string{fieldValue}, pre, at), current.expiry
	default:
		return s.replaceWrite(key, value, time.Time{}, pre, at), time.Time{}
	}
}

// create writes value where the key is absent or has lapsed, beginning a new
// life with the options' expiry. It returns whether it wrote, and the update
// time and expiry it left.
func (s *Store) create(ctx context.Context, op iqkvs.Operation, key string, value []byte, o iqkvs.WriteOptions) (bool, *timestamppb.Timestamp, time.Time, error) {
	var created bool
	var update *timestamppb.Timestamp
	var expiry time.Time
	err := s.loop(ctx, op, func() (bool, error) {
		expiry = expiryAfter(s.now(), o.TTL)
		at, err := s.commitOne(ctx, s.replaceWrite(key, value, expiry, preAbsent, nil))
		switch {
		case err == nil:
			created, update = true, at
			return true, nil
		case !refused(err, preAbsent):
			return false, s.wrap(op, err, true)
		}
		// The document is there. Live is an outcome; lapsed is absent, and
		// is overwritten on the condition that it has not changed since.
		d, err := s.read(ctx, op, key, maskExpiry)
		if err != nil {
			return false, err
		}
		if !d.exists {
			return false, nil
		}
		if d.live(s.now()) {
			return true, nil
		}
		expiry = expiryAfter(s.now(), o.TTL)
		at, err = s.commitOne(ctx, s.replaceWrite(key, value, expiry, preAt, d.update))
		switch {
		case err == nil:
			created, update = true, at
			return true, nil
		case refused(err, preAt):
			return false, nil
		default:
			return false, s.wrap(op, err, true)
		}
	})
	return created, update, expiry, err
}

// Create stores value only if the key is absent or has lapsed.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCreate, key, value, o.TTL); err != nil {
		return false, err
	}
	created, _, _, err := s.create(ctx, iqkvs.OpCreate, key, value, o)
	return created, err
}

// Replace stores value only if the key is live: a read, which decides
// liveness because the server cannot, and a commit on the update time it saw.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpReplace, key, value, o.TTL); err != nil {
		return false, err
	}
	var replaced bool
	err := s.loop(ctx, iqkvs.OpReplace, func() (bool, error) {
		d, err := s.read(ctx, iqkvs.OpReplace, key, maskExpiry)
		if err != nil {
			return false, err
		}
		if !d.live(s.now()) {
			return true, nil
		}
		w, _ := s.writeOver(key, value, o, d, preAt, d.update)
		if _, err := s.commitOne(ctx, w); err != nil {
			if refused(err, preAt) {
				return false, nil
			}
			return false, s.wrap(iqkvs.OpReplace, err, true)
		}
		replaced = true
		return true, nil
	})
	return replaced, err
}

// GetVersioned returns the value and its version.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet, key); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	d, err := s.read(ctx, iqkvs.OpGet, key, maskAll)
	if err != nil || !d.live(s.now()) {
		return iqkvs.VersionedValue{}, false, err
	}
	return iqkvs.VersionedValue{Value: d.value, Version: s.versionOf(key, d.update, d.expiry)}, true, nil
}

// Revision returns the key's update time in Unix microseconds, which increases
// with every write to the key, across its lives; the values are not
// contiguous.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet, key); err != nil {
		return 0, false, err
	}
	d, err := s.read(ctx, iqkvs.OpGet, key, maskExpiry)
	if err != nil || !d.live(s.now()) {
		return 0, false, err
	}
	return uint64(micros(d.update)), true, nil //nolint:gosec // an update time is after the epoch, so its microseconds are positive
}

// CompareAndSwap writes replacement only if the key is at expected, or, for
// the zero version, absent.
//
// Every write moves the version, one that rewrites identical content
// included, because every write carries a fresh nonce: a token read before
// any other write, identical or not, matches nothing after it. The token names its key, so a token of another key
// matches nothing, even one written in the same commit, which shares its
// update time. A token whose expiry has passed matches nothing either, decided
// without a request, because an unchanged update time means an unchanged
// expiry.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCompareAndSwap, key, replacement, o.TTL); err != nil {
		return false, iqkvs.Version{}, err
	}
	want, update, expiry, err := s.readVersion(iqkvs.OpCompareAndSwap, key, expected)
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	switch want {
	case expectNothing:
		return false, iqkvs.Version{}, nil
	case expectAbsent:
		created, at, e, err := s.create(ctx, iqkvs.OpCompareAndSwap, key, replacement, iqkvs.WriteOptions{TTL: o.TTL})
		if err != nil || !created {
			return false, iqkvs.Version{}, err
		}
		return true, s.versionOf(key, at, e), nil
	default:
	}
	if !expiry.IsZero() && !expiry.After(s.now()) {
		return false, iqkvs.Version{}, nil
	}
	w, e := s.writeOver(key, replacement, o, stored{exists: true, expiry: expiry, update: update}, preAt, update)
	at, err := s.commitOne(ctx, w)
	switch {
	case err == nil:
		return true, s.versionOf(key, at, e), nil
	case refused(err, preAt):
		return false, iqkvs.Version{}, nil
	default:
		return false, iqkvs.Version{}, s.wrap(iqkvs.OpCompareAndSwap, err, true)
	}
}

// CompareAndDelete deletes the key only if it is at expected. The zero version
// deletes nothing, because an absent key has nothing to delete.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	if err := s.guard(ctx, iqkvs.OpCompareAndDelete, key); err != nil {
		return false, err
	}
	want, update, expiry, err := s.readVersion(iqkvs.OpCompareAndDelete, key, expected)
	if err != nil || want != expectAt {
		return false, err
	}
	if !expiry.IsZero() && !expiry.After(s.now()) {
		return false, nil
	}
	_, err = s.commitOne(ctx, s.deleteWrite(key, preAt, update))
	switch {
	case err == nil:
		return true, nil
	case refused(err, preAt):
		return false, nil
	default:
		return false, s.wrap(iqkvs.OpCompareAndDelete, err, true)
	}
}

// CompareAndSwapValue writes replacement only if the key is live and holds
// exactly old: a read, a comparison here, and a commit on the update time the
// read saw, repeated when the document changed between them.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCompareAndSwap, key, replacement, o.TTL); err != nil {
		return false, err
	}
	var swapped bool
	err := s.loop(ctx, iqkvs.OpCompareAndSwap, func() (bool, error) {
		d, err := s.read(ctx, iqkvs.OpCompareAndSwap, key, maskAll)
		if err != nil {
			return false, err
		}
		if !d.live(s.now()) || !bytes.Equal(d.value, old) {
			return true, nil
		}
		w, _ := s.writeOver(key, replacement, o, d, preAt, d.update)
		if _, err := s.commitOne(ctx, w); err != nil {
			if refused(err, preAt) {
				return false, nil
			}
			return false, s.wrap(iqkvs.OpCompareAndSwap, err, true)
		}
		swapped = true
		return true, nil
	})
	return swapped, err
}

// Swap writes value and returns the one it replaced, by a read and a commit
// on what the read saw.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpSwap, key, value, o.TTL); err != nil {
		return nil, false, err
	}
	var prev []byte
	var found bool
	err := s.loop(ctx, iqkvs.OpSwap, func() (bool, error) {
		d, err := s.read(ctx, iqkvs.OpSwap, key, maskAll)
		if err != nil {
			return false, err
		}
		pre, at := preAbsent, (*timestamppb.Timestamp)(nil)
		if d.exists {
			pre, at = preAt, d.update
		}
		w, _ := s.writeOver(key, value, o, d, pre, at)
		if _, err := s.commitOne(ctx, w); err != nil {
			if refused(err, pre) {
				return false, nil
			}
			return false, s.wrap(iqkvs.OpSwap, err, true)
		}
		if d.live(s.now()) {
			prev, found = d.value, true
		}
		return true, nil
	})
	if err != nil {
		return nil, false, err
	}
	return prev, found, nil
}

// Increment adds delta to a decimal counter in the value field: a read, an
// addition checked for overflow here, and a commit on what the read saw. A
// live counter keeps its expiry; ttl applies only when this call creates the
// key, which a lapsed one counts as.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := s.guard(ctx, iqkvs.OpIncrement, key); err != nil {
		return 0, err
	}
	if err := refuseTTL(iqkvs.OpIncrement, ttl); err != nil {
		return 0, err
	}
	var result int64
	err := s.loop(ctx, iqkvs.OpIncrement, func() (bool, error) {
		d, err := s.read(ctx, iqkvs.OpIncrement, key, maskAll)
		if err != nil {
			return false, err
		}
		live := d.live(s.now())
		var current int64
		if live {
			if current, err = driverutil.ParseCounter(d.value); err != nil {
				return false, errNotAnInteger(iqkvs.OpIncrement, err)
			}
		}
		next, err := driverutil.AddChecked(current, delta)
		if err != nil {
			return false, errNotAnInteger(iqkvs.OpIncrement, err)
		}
		value := driverutil.FormatCounter(next)
		var w *pb.Write
		var pre precondition
		switch {
		case live:
			pre = preAt
			w = s.maskedWrite(key, map[string]*pb.Value{fieldValue: bytesValue(value)}, []string{fieldValue}, pre, d.update)
		case d.exists:
			pre = preAt
			w = s.replaceWrite(key, value, expiryAfter(s.now(), ttl), pre, d.update)
		default:
			pre = preAbsent
			w = s.replaceWrite(key, value, expiryAfter(s.now(), ttl), pre, nil)
		}
		if _, err := s.commitOne(ctx, w); err != nil {
			if refused(err, pre) {
				return false, nil
			}
			return false, s.wrap(iqkvs.OpIncrement, err, true)
		}
		result = next
		return true, nil
	})
	return result, err
}
