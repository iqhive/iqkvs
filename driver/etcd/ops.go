package etcd

import (
	"bytes"
	"context"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"math/rand/v2"
	"sync"
	"time"
)

// Get returns the value stored under key.
//
// The read is linearizable unless Config.Serializable asked otherwise, which is
// etcd's own default and the reason this driver's descriptor claims a stronger
// consistency than any other in this tree. A miss is reported through found
// rather than as an error.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	kv, _, err := s.lookup(ctx, iqkvs.OpGet, key)
	if err != nil || kv == nil {
		return nil, false, err
	}
	return kv.Value, true, nil
}

// Append appends the value stored under key to dst and returns the result.
//
// It is the allocation-aware read of the portable model: with a buffer pool a
// read costs nothing per operation. It is a read and not a read-modify-write,
// which the interface's own documentation settles and which the phase plan's
// one-line summary of this mapping states the other way about.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	kv, _, err := s.lookup(ctx, iqkvs.OpGet, key)
	if err != nil || kv == nil {
		return dst, false, err
	}
	return append(dst, kv.Value...), true, nil
}

// GetString returns the value stored under key as a string.
//
// The bytes came off the wire into a buffer nothing else holds, so the
// conversion copies once and the result carries no retention hazard: there is
// no arena behind it to pin.
func (s *Store) GetString(ctx context.Context, key string) (string, bool, error) {
	kv, _, err := s.lookup(ctx, iqkvs.OpGet, key)
	if err != nil || kv == nil {
		return "", false, err
	}
	return string(kv.Value), true, nil
}

// GetVersioned returns the value stored under key with the version it was read
// at.
//
// The version is the key's modification revision, which is store-wide,
// monotonic and never reused, so a token needs no birth stamp: no revision this
// cluster issues can name two different states of a key.
//
// ExpiresAt is left zero. Reading it would cost a second round trip to ask the
// lease how much life it has, which a caller who wanted it can spend through
// [Store.Expiration] and a caller who did not should not be charged for.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	kv, _, err := s.lookup(ctx, iqkvs.OpGet, key)
	if err != nil || kv == nil {
		return iqkvs.VersionedValue{}, false, err
	}
	return iqkvs.VersionedValue{Value: kv.Value, Version: versionOf(kv.ModRevision)}, true, nil
}

// Revision returns the key's modification revision as a number.
//
// It is the numeric version that criterion 40 expected a store to
// exist for. etcd is that store: its revisions are integers, they increase with
// every change anywhere in the keyspace, and they are never reused.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	kv, _, err := s.lookup(ctx, iqkvs.OpGet, key)
	if err != nil || kv == nil {
		return 0, false, err
	}
	//nolint:gosec // a modification revision is etcd's own counter and is never negative
	return uint64(kv.ModRevision), true, nil
}

// Exists reports whether key is present.
//
// It is a count-only range request and never a read whose value is thrown away,
// so the value never crosses the network.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	if err := s.guard(ctx, iqkvs.OpExists); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpExists, key); err != nil {
		return false, err
	}
	resp, err := s.client.Get(ctx, s.native(key), s.readOptions(clientv3.WithCountOnly())...)
	if err != nil {
		return false, s.wrap(iqkvs.OpExists, err, false, true)
	}
	return resp.Count > 0, nil
}

// Set stores value under key, without an expiry.
//
// A write with no lease detaches whatever lease the key had, so a persistent
// write clears an expiry by construction rather than by a second call. That is
// the portable contract's own rule and etcd's own behaviour, which is the one
// place in this mapping where the two agree without any work.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	return s.write(ctx, key, value, iqkvs.WriteOptions{})
}

// SetWithOptions stores value under key with the write options.
//
// It is this driver's own surface rather than the portable model's, which has
// no plain write that takes options: [iqkvs.Writer] takes none, and the options
// reach a store only through a conditional write, a swap or a
// compare-and-swap. A caller who wants an unconditional write that keeps the
// key's existing expiry has nowhere else to say so, and the alternative, a
// Replace whose result they ignore, is a different operation.
func (s *Store) SetWithOptions(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) error {
	return s.write(ctx, key, value, o)
}

// SetString stores value under key, without an expiry.
func (s *Store) SetString(ctx context.Context, key, value string) error {
	return s.write(ctx, key, []byte(value), iqkvs.WriteOptions{})
}

// SetTTL stores value under key and sets its expiry.
//
// The expiry becomes a lease, chosen by the strategy Config.Leases names and
// never shorter than what was asked for; see [ChooseLease]. A zero expiry is
// refused rather than read as "no expiry", which is what the interface requires
// and what stops a backend's silent disagreement from reaching a caller.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if ttl <= 0 {
		return invalid(iqkvs.OpSet, iqkvs.ErrInvalidTTL,
			"SetTTL exists to set an expiry, so a zero or negative one is a mistake rather than a request for none")
	}
	return s.write(ctx, key, value, iqkvs.WriteOptions{TTL: ttl})
}

// Delete removes key.
//
// Deleting a key that is not present is not an error: the caller's intent, that
// the key should not exist, is satisfied either way. It revokes no lease, for
// the reason [Store.Close] gives: a lease can carry keys this call was not
// asked about.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.guard(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	if err := s.validateKey(iqkvs.OpDelete, key); err != nil {
		return err
	}
	if _, err := s.client.Delete(ctx, s.native(key)); err != nil {
		return s.wrap(iqkvs.OpDelete, err, true, true)
	}
	return nil
}

// Create stores value under key only if the key is absent.
//
// It is one transaction on the key's version, which etcd reports as zero for a
// key that does not exist, so the test and the write are indivisible without a
// lock and without a retry.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	op := iqkvs.OpCreate
	if err := s.before(ctx, op, key, value, o); err != nil {
		return false, err
	}

	attached, err := s.leases.attach(ctx, op, o.TTL)
	if err != nil {
		return false, err
	}
	// PreserveTTL has nothing to preserve here: the branch that runs is the one
	// where the key did not exist.
	resp, err := s.client.Txn(ctx).
		If(clientv3.Compare(clientv3.Version(s.native(key)), "=", 0)).
		Then(clientv3.OpPut(s.native(key), string(value), putOptions(attached.lease, false)...)).
		Commit()
	if err != nil {
		return false, s.wrap(op, err, true, true)
	}
	if !resp.Succeeded {
		return false, nil
	}
	if err := s.leases.settle(ctx, op, attached); err != nil {
		return false, err
	}
	return true, nil
}

// Replace stores value under key only if the key is present.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	op := iqkvs.OpReplace
	if err := s.before(ctx, op, key, value, o); err != nil {
		return false, err
	}

	attached, err := s.leases.attach(ctx, op, o.TTL)
	if err != nil {
		return false, err
	}
	resp, err := s.client.Txn(ctx).
		If(clientv3.Compare(clientv3.Version(s.native(key)), ">", 0)).
		Then(clientv3.OpPut(s.native(key), string(value), putOptions(attached.lease, s.keepsLease(o))...)).
		Commit()
	if err != nil {
		return false, s.wrap(op, err, true, true)
	}
	if !resp.Succeeded {
		return false, nil
	}
	if err := s.leases.settle(ctx, op, attached); err != nil {
		return false, err
	}
	return true, nil
}

// CompareAndSwap replaces the value under key if its version is what the caller
// last read.
//
// The comparison is on the key's modification revision, which is the number the
// version token carries. A zero version is the caller saying they expect the key
// not to exist, and the comparison is then on the key's version rather than on
// its modification revision, because a key that has never existed has no
// modification revision to compare.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	op := iqkvs.OpCompareAndSwap
	if err := s.before(ctx, op, key, replacement, o); err != nil {
		return false, iqkvs.Version{}, err
	}
	cmp, err := s.expectation(op, key, expected)
	if err != nil {
		return false, iqkvs.Version{}, err
	}

	attached, err := s.leases.attach(ctx, op, o.TTL)
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	// A zero expected version makes this a create, and a create has no expiry
	// to preserve: the branch that runs is the one where the key was absent,
	// and asking the cluster to keep an absent key's lease is a request it
	// refuses outright rather than a write with no expiry. Create makes the
	// same distinction for the same reason.
	resp, err := s.client.Txn(ctx).
		If(cmp).
		Then(clientv3.OpPut(s.native(key), string(replacement), putOptions(attached.lease, s.keepsLease(o) && !expected.IsZero())...)).
		Commit()
	if err != nil {
		return false, iqkvs.Version{}, s.wrap(op, err, true, true)
	}
	if !resp.Succeeded {
		return false, iqkvs.Version{}, nil
	}
	if err := s.leases.settle(ctx, op, attached); err != nil {
		return false, iqkvs.Version{}, err
	}
	// A transaction's header revision is the revision it created, and the key
	// it wrote has exactly that modification revision.
	return true, versionOf(resp.Header.Revision), nil
}

// CompareAndDelete removes key if its version is what the caller last read.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	op := iqkvs.OpCompareAndDelete
	if err := s.guard(ctx, op); err != nil {
		return false, err
	}
	if err := s.validateKey(op, key); err != nil {
		return false, err
	}
	cmp, err := s.expectation(op, key, expected)
	if err != nil {
		return false, err
	}

	resp, err := s.client.Txn(ctx).
		If(cmp).
		Then(clientv3.OpDelete(s.native(key))).
		Commit()
	if err != nil {
		return false, s.wrap(op, err, true, true)
	}
	if !resp.Succeeded {
		return false, nil
	}
	// A comparison that held against a key which was already absent deletes
	// nothing, and reporting a deletion would tell the caller their key was
	// removed by this call when it was removed by somebody else's.
	return resp.Responses[0].GetResponseDeleteRange().GetDeleted() > 0, nil
}

// Swap stores value under key and returns what was there before.
//
// It is one write with the previous value asked for, which etcd returns from
// the same request, so there is no read and no window between the two.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	op := iqkvs.OpSwap
	if err := s.before(ctx, op, key, value, o); err != nil {
		return nil, false, err
	}

	attached, err := s.leases.attach(ctx, op, o.TTL)
	if err != nil {
		return nil, false, err
	}
	options := append(putOptions(attached.lease, s.keepsLease(o)), clientv3.WithPrevKV())

	if !s.keepsLease(o) {
		resp, putErr := s.client.Put(ctx, s.native(key), string(value), options...)
		if putErr != nil {
			return nil, false, s.wrap(op, putErr, true, true)
		}
		if err := s.leases.settle(ctx, op, attached); err != nil {
			return nil, false, err
		}
		if resp.PrevKv == nil {
			return nil, false, nil
		}
		return resp.PrevKv.Value, true, nil
	}

	// Keeping an existing expiry is a request etcd refuses against an absent
	// key, so the two cases become the two branches of one transaction rather
	// than a read followed by a write.
	txn, err := s.client.Txn(ctx).
		If(clientv3.Compare(clientv3.Version(s.native(key)), ">", 0)).
		Then(clientv3.OpPut(s.native(key), string(value), options...)).
		Else(clientv3.OpPut(s.native(key), string(value), clientv3.WithPrevKV())).
		Commit()
	if err != nil {
		return nil, false, s.wrap(op, err, true, true)
	}
	prev := txn.Responses[0].GetResponsePut().GetPrevKv()
	if prev == nil {
		return nil, false, nil
	}
	return prev.Value, true, nil
}

// Increment adds delta to the value under key and returns the result.
//
// It is a bounded compare-and-swap loop over the decimal encoding
// internal/driverutil owns, which is why the capability is reported as
// emulated-strong rather than native: etcd has no counter, and a loop that read
// and wrote without comparing would lose an increment under contention. When
// the attempts run out the call returns [iqkvs.ErrConflict] rather than looping
// until the context dies, because a caller who wanted to wait has a context
// that says for how long.
//
// ttl applies only where this call creates the key. An existing key keeps
// whatever lease it had, which is the interface's own rule and is why the write
// carries the cluster's ignore-lease flag rather than no lease at all: a write
// with no lease would detach the expiry the key already had.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	op := iqkvs.OpIncrement
	if err := s.guard(ctx, op); err != nil {
		return 0, err
	}
	if err := s.validateKey(op, key); err != nil {
		return 0, err
	}
	if ttl < 0 {
		return 0, invalid(op, iqkvs.ErrInvalidTTL, "a negative expiry is not a request for anything")
	}

	for range s.cfg.CASAttempts {
		next, done, err := s.incrementOnce(ctx, key, delta, ttl)
		if err != nil || done {
			return next, err
		}
	}
	return 0, conflict(op, "the counter was changed by somebody else on every attempt this store is configured to make")
}

// incrementOnce is one pass of the counter loop: read, add, and write under a
// comparison on what was read.
func (s *Store) incrementOnce(ctx context.Context, key string, delta int64, ttl time.Duration) (next int64, done bool, err error) {
	op := iqkvs.OpIncrement
	kv, _, err := s.lookup(ctx, op, key)
	if err != nil {
		return 0, false, err
	}

	var (
		cmp      clientv3.Cmp
		options  []clientv3.OpOption
		attached attachment
	)
	switch {
	case kv != nil:
		current, parseErr := driverutil.ParseCounter(kv.Value)
		if parseErr != nil {
			return 0, false, driverutil.Invalid(op, driverName, parseErr)
		}
		next, err = driverutil.AddChecked(current, delta)
		if err != nil {
			return 0, false, driverutil.Invalid(op, driverName, err)
		}
		cmp = clientv3.Compare(clientv3.ModRevision(s.native(key)), "=", kv.ModRevision)
		// The key exists, so its expiry is not this call's business whatever
		// ttl says, and the ignore-lease flag is how a write says so.
		options = putOptions(clientv3.NoLease, true)
	default:
		next = delta
		cmp = clientv3.Compare(clientv3.Version(s.native(key)), "=", 0)
		attached, err = s.leases.attach(ctx, op, ttl)
		if err != nil {
			return 0, false, err
		}
		options = putOptions(attached.lease, false)
	}

	resp, err := s.client.Txn(ctx).
		If(cmp).
		Then(clientv3.OpPut(s.native(key), string(driverutil.FormatCounter(next)), options...)).
		Commit()
	if err != nil {
		return 0, false, s.wrap(op, err, true, true)
	}
	if !resp.Succeeded {
		return next, false, nil
	}
	if err := s.leases.settle(ctx, op, attached); err != nil {
		return 0, false, err
	}
	return next, true, nil
}

// Touch sets a new expiry on an existing key.
//
// etcd has no way to attach a lease to a key without writing the key, so this
// is a read and a conditional rewrite of the same value: the comparison on the
// modification revision is what keeps it from overwriting somebody else's
// write with the value this call happened to read.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		return false, invalid(iqkvs.OpTouch, iqkvs.ErrInvalidTTL,
			"Touch exists to set an expiry, so a zero or negative one is a mistake rather than a request for none")
	}
	_, found, err := s.release(ctx, iqkvs.OpTouch, key, ttl)
	return found, err
}

// GetAndTouch returns the value stored under key and sets a new expiry on it.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	if ttl <= 0 {
		return nil, false, invalid(iqkvs.OpGetAndTouch, iqkvs.ErrInvalidTTL,
			"GetAndTouch exists to set an expiry, so a zero or negative one is a mistake rather than a request for none")
	}
	return s.release(ctx, iqkvs.OpGetAndTouch, key, ttl)
}

// Persist removes the expiry from key, making it permanent.
//
// A write with no lease detaches the lease the key had, so this is the same
// conditional rewrite [Store.Touch] is with no lease to attach. It revokes
// nothing: the lease it detaches from may carry other keys, and revoking it
// would delete them.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	_, found, err := s.release(ctx, iqkvs.OpPersist, key, 0)
	return found, err
}

// release rewrites a key's own value under a new expiry, or under none.
//
// It is the shape Touch, GetAndTouch and Persist share, and it is a loop for
// the same reason the counter is: the comparison can fail because somebody else
// wrote the key between the read and the write, and the right answer then is to
// read again rather than to overwrite them.
func (s *Store) release(ctx context.Context, op iqkvs.Operation, key string, ttl time.Duration) ([]byte, bool, error) {
	if err := s.guard(ctx, op); err != nil {
		return nil, false, err
	}
	if err := s.validateKey(op, key); err != nil {
		return nil, false, err
	}

	for range s.cfg.CASAttempts {
		kv, _, err := s.lookup(ctx, op, key)
		if err != nil {
			return nil, false, err
		}
		if kv == nil {
			return nil, false, nil
		}

		attached, err := s.leases.attach(ctx, op, ttl)
		if err != nil {
			return nil, false, err
		}
		resp, err := s.client.Txn(ctx).
			If(clientv3.Compare(clientv3.ModRevision(s.native(key)), "=", kv.ModRevision)).
			Then(clientv3.OpPut(s.native(key), string(kv.Value), putOptions(attached.lease, false)...)).
			Commit()
		if err != nil {
			return nil, false, s.wrap(op, err, true, true)
		}
		if resp.Succeeded {
			if err := s.leases.settle(ctx, op, attached); err != nil {
				return nil, false, err
			}
			return kv.Value, true, nil
		}
	}
	return nil, false, conflict(op, "the key was changed by somebody else on every attempt this store is configured to make")
}

// Expiration returns the expiry state of key.
//
// It is two calls: the key, to learn which lease it is on, and the lease, to
// learn how much life that lease has left. There is no single request that
// answers both, and asking the lease is what makes the answer the cluster's
// rather than this process's arithmetic about when the write happened.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	op := iqkvs.OpExpiration
	kv, _, err := s.lookup(ctx, op, key)
	if err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	if kv == nil {
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationMissing}, nil
	}
	if kv.Lease == 0 {
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationPersistent}, nil
	}

	resp, err := s.client.TimeToLive(ctx, clientv3.LeaseID(kv.Lease))
	if err != nil {
		return iqkvs.ExpirationInfo{}, s.wrap(op, err, false, true)
	}
	if resp.TTL <= 0 {
		// The lease has gone and the key is on its way out, or already out and
		// this read raced the cluster's own reaping. Reporting it as missing is
		// the answer a caller can act on.
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationMissing}, nil
	}
	return driverutil.ExpirationFrom(
		time.Duration(resp.TTL)*time.Second, LeaseResolution, time.Now()), nil
}

// lookup reads one key and returns the cluster's own entry for it, or nil for a
// miss.
//
// It returns the revision the read was taken at as well, because several
// operations here need to know what the keyspace looked like when they read
// rather than only what the key was.
func (s *Store) lookup(ctx context.Context, op iqkvs.Operation, key string) (*mvccpb.KeyValue, int64, error) {
	if err := s.guard(ctx, op); err != nil {
		return nil, 0, err
	}
	if err := s.validateKey(op, key); err != nil {
		return nil, 0, err
	}
	resp, err := s.client.Get(ctx, s.native(key), s.readOptions()...)
	if err != nil {
		return nil, 0, s.wrap(op, err, false, true)
	}
	if len(resp.Kvs) == 0 {
		return nil, resp.Header.Revision, nil
	}
	return resp.Kvs[0], resp.Header.Revision, nil
}

// write is the plain write Set, SetTTL and SetWithOptions all are.
//
// The operation it reports is always [iqkvs.OpSet], because all three are one
// operation from a caller's point of view: what differs between them is the
// options, and an error naming a different operation for the same write would
// be telling a caller about this driver's internal shape.
func (s *Store) write(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) error {
	const op = iqkvs.OpSet
	if err := s.before(ctx, op, key, value, o); err != nil {
		return err
	}

	attached, err := s.leases.attach(ctx, op, o.TTL)
	if err != nil {
		return err
	}
	if !s.keepsLease(o) {
		if _, putErr := s.client.Put(ctx, s.native(key), string(value), putOptions(attached.lease, false)...); putErr != nil {
			return s.wrap(op, putErr, true, true)
		}
		return s.leases.settle(ctx, op, attached)
	}

	// Keeping an existing expiry is a request etcd refuses against an absent
	// key, so the absent case becomes the other branch of one transaction.
	// Which of the two the cluster took is not reported to the caller, because
	// the portable contract says a write with PreserveTTL against an absent key
	// is an ordinary write with no expiry and that is what happened.
	_, err = s.client.Txn(ctx).
		If(clientv3.Compare(clientv3.Version(s.native(key)), ">", 0)).
		Then(clientv3.OpPut(s.native(key), string(value), clientv3.WithIgnoreLease())).
		Else(clientv3.OpPut(s.native(key), string(value))).
		Commit()
	if err != nil {
		return s.wrap(op, err, true, true)
	}
	return nil
}

// before is the guard, the validation and the expiry check every write does
// before anything reaches the transport.
//
// Doing it here rather than in each method is what makes "nothing was sent" a
// property of the driver rather than of whoever wrote the latest operation.
func (s *Store) before(ctx context.Context, op iqkvs.Operation, key string, value []byte, o iqkvs.WriteOptions) error {
	if err := s.guard(ctx, op); err != nil {
		return err
	}
	if err := s.validate(op, key, value); err != nil {
		return err
	}
	if o.TTL < 0 {
		return invalid(op, iqkvs.ErrInvalidTTL, "a negative expiry is not a request for anything")
	}
	return nil
}

// keepsLease reports whether a write must leave the key's existing expiry
// alone, which is PreserveTTL with no expiry of its own.
func (s *Store) keepsLease(o iqkvs.WriteOptions) bool { return o.PreserveTTL && o.TTL <= 0 }

// putOptions turns a lease and a preserve-expiry decision into the options one
// write carries.
//
// The two are exclusive by construction: attaching a lease replaces whatever
// the key had, and ignoring the lease keeps it, so a write that did both would
// be asking the cluster for two different things.
func putOptions(lease clientv3.LeaseID, keepExisting bool) []clientv3.OpOption {
	switch {
	case keepExisting:
		return []clientv3.OpOption{clientv3.WithIgnoreLease()}
	case lease != clientv3.NoLease:
		return []clientv3.OpOption{clientv3.WithLease(lease)}
	default:
		return nil
	}
}

// expectation turns a caller's version into the comparison one transaction
// makes.
//
// The zero version is the caller saying they expect the key not to exist, and
// it becomes a comparison on the key's version rather than on its modification
// revision, because a key that has never existed has no modification revision.
func (s *Store) expectation(op iqkvs.Operation, key string, expected iqkvs.Version) (clientv3.Cmp, error) {
	if expected.IsZero() {
		return clientv3.Compare(clientv3.Version(s.native(key)), "=", 0), nil
	}
	revision, err := revisionOf(op, expected)
	if err != nil {
		return clientv3.Cmp{}, err
	}
	return clientv3.Compare(clientv3.ModRevision(s.native(key)), "=", revision), nil
}

// GetMany reads several keys, returning one result per key in the order asked.
//
// It is criterion 42 and the two forms differ by more than speed.
// [BatchReadTransaction], the default, reads every key at one revision: the
// first chunk fixes the revision and every chunk after it names the same one,
// so a batch of any size is a single observation of the keyspace.
// [BatchReadConcurrent] issues one request per key with a bounded number in
// flight, and a batch can then contain two keys read at two different moments.
// The descriptor says which form is in force through the support level it gives
// the batch capability, and the package documentation says which is the
// default.
//
// Results are aligned with the input including repeated keys, and a key that
// appears twice gets its own copy of the value rather than a slice shared with
// its twin, because the returned bytes belong to the caller.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.guard(ctx, iqkvs.OpGetMany); err != nil {
		return nil, err
	}
	results := resultsFor(keys, dst)
	if len(keys) == 0 {
		return results, nil
	}

	switch s.cfg.BatchReads {
	case BatchReadConcurrent:
		s.getManyConcurrent(ctx, keys, results)
	default:
		if err := s.getManyTransaction(ctx, keys, results); err != nil {
			return results, err
		}
	}
	return results, driverutil.CollectBatchErrors(errorsOf(results))
}

// getManyTransaction reads the batch as transactions of ranges, every chunk
// after the first pinned to the revision the first returned.
//
// The chunking is the transaction limit's, because a transaction is what each
// chunk is, and the pinning is what makes the several chunks one answer. A
// cluster that compacted past the pinned revision between two chunks ends the
// call with [ErrCompacted] rather than answering the rest at a different
// moment.
func (s *Store) getManyTransaction(ctx context.Context, keys []string, results []iqkvs.GetResult) error {
	unique, positions := uniqueKeys(keys)
	revision := int64(0)

	for _, span := range driverutil.Chunk(len(unique), s.cfg.maxTxnOps()) {
		chunk := unique[span[0]:span[1]]
		ops := make([]clientv3.Op, 0, len(chunk))
		for _, key := range chunk {
			if err := s.validateKey(iqkvs.OpGetMany, key); err != nil {
				markPositions(results, positions[key], err)
				continue
			}
			options := s.readOptions()
			if revision > 0 {
				options = append(options, clientv3.WithRev(revision))
			}
			ops = append(ops, clientv3.OpGet(s.native(key), options...))
		}
		if len(ops) == 0 {
			continue
		}

		resp, err := s.client.Txn(ctx).Then(ops...).Commit()
		if err != nil {
			return s.wrap(iqkvs.OpGetMany, err, false, true)
		}
		if revision == 0 {
			revision = resp.Header.Revision
		}
		for _, op := range resp.Responses {
			fillFromRange(s, op.GetResponseRange().GetKvs(), results, positions)
		}
	}
	return nil
}

// getManyConcurrent reads the batch as one request per key, with a bounded
// number in flight.
//
// Bounded because an unbounded fan-out turns a caller's batch of a hundred
// thousand keys into a hundred thousand goroutines and requests, which is a
// different failure from a slow batch.
func (s *Store) getManyConcurrent(ctx context.Context, keys []string, results []iqkvs.GetResult) {
	unique, positions := uniqueKeys(keys)

	var (
		mu      sync.Mutex
		wg      sync.WaitGroup
		tickets = newSemaphore(s.cfg.BatchConcurrency)
	)
	for _, key := range unique {
		if err := s.validateKey(iqkvs.OpGetMany, key); err != nil {
			markPositions(results, positions[key], err)
			continue
		}
		wg.Add(1)
		tickets.acquire()
		go func() {
			defer wg.Done()
			defer tickets.release()

			resp, err := s.client.Get(ctx, s.native(key), s.readOptions()...)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				markPositions(results, positions[key], s.wrap(iqkvs.OpGetMany, err, false, true))
				return
			}
			fillFromRange(s, resp.Kvs, results, positions)
		}()
	}
	wg.Wait()
}

// SetMany writes several items.
//
// It is divisible: a batch larger than Config.MaxKeysPerRequest, or larger than
// the published Limits.MaxBatchBytes, is split into several transactions and
// the split is documented rather than hidden, so a caller who needs the whole
// batch to be indivisible uses [Store.AtomicSetMany]. A key that appears twice
// starts a new chunk, because etcd refuses a transaction that writes one key
// twice, and the effect is then that the last write of a repeated key is the
// one that stands.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.guard(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	for i := range items {
		if err := s.validate(iqkvs.OpSetMany, items[i].Key, items[i].Value); err != nil {
			return err
		}
		if items[i].TTL < 0 {
			return invalid(iqkvs.OpSetMany, iqkvs.ErrInvalidTTL, "a negative expiry is not a request for anything")
		}
	}

	for _, span := range s.writeChunks(len(items),
		func(i int) string { return items[i].Key },
		func(i int) int64 { return int64(len(items[i].Key) + len(items[i].Value)) }) {
		ops, attached, err := s.putOps(ctx, iqkvs.OpSetMany, items[span[0]:span[1]])
		if err != nil {
			return err
		}
		if _, err := s.client.Txn(ctx).Then(ops...).Commit(); err != nil {
			return s.wrap(iqkvs.OpSetMany, err, true, true)
		}
		if err := s.leases.settle(ctx, iqkvs.OpSetMany, attached...); err != nil {
			return err
		}
	}
	return nil
}

// DeleteMany removes several keys, splitting the batch the same way
// [Store.SetMany] does, by count, by bytes and at a repeated key.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if err := s.guard(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
	}

	for _, span := range s.writeChunks(len(keys),
		func(i int) string { return keys[i] },
		func(i int) int64 { return int64(len(keys[i])) }) {
		chunk := keys[span[0]:span[1]]
		ops := make([]clientv3.Op, len(chunk))
		for i, key := range chunk {
			ops[i] = clientv3.OpDelete(s.native(key))
		}
		if _, err := s.client.Txn(ctx).Then(ops...).Commit(); err != nil {
			return s.wrap(iqkvs.OpDeleteMany, err, true, true)
		}
	}
	return nil
}

// AtomicSetMany writes several items indivisibly.
//
// It is one transaction whatever the batch's size, and a batch beyond the
// cluster's operation limit is refused rather than split: two transactions that
// are each indivisible are not one transaction that is, so splitting would
// destroy the property the caller asked for. The limit is Config.MaxTxnOps,
// which the client API cannot read, so a store that did not have it stated
// publishes the default and marks its limits as depending on a configuration
// nobody read.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.guard(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	// The items are validated before the batch is, so that an oversized value
	// is reported as an oversized value rather than as a batch that is too
	// large, which is the same fact stated less usefully.
	for i := range items {
		if err := s.validate(iqkvs.OpSetMany, items[i].Key, items[i].Value); err != nil {
			return err
		}
		if items[i].TTL < 0 {
			return invalid(iqkvs.OpSetMany, iqkvs.ErrInvalidTTL, "a negative expiry is not a request for anything")
		}
	}
	if err := s.checkAtomicBatch(iqkvs.OpSetMany, len(items), atomicBytes(items),
		func(i int) string { return items[i].Key }); err != nil {
		return err
	}

	ops, attached, err := s.putOps(ctx, iqkvs.OpSetMany, items)
	if err != nil {
		return err
	}
	if _, err := s.client.Txn(ctx).Then(ops...).Commit(); err != nil {
		return s.wrap(iqkvs.OpSetMany, err, true, true)
	}
	return s.leases.settle(ctx, iqkvs.OpSetMany, attached...)
}

// AtomicDeleteMany removes several keys indivisibly, under the same limit as
// [Store.AtomicSetMany] and for the same reason.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	if err := s.guard(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
	}
	if err := s.checkAtomicBatch(iqkvs.OpDeleteMany, len(keys), keyBytes(keys),
		func(i int) string { return keys[i] }); err != nil {
		return err
	}

	ops := make([]clientv3.Op, len(keys))
	for i, key := range keys {
		ops[i] = clientv3.OpDelete(s.native(key))
	}
	if _, err := s.client.Txn(ctx).Then(ops...).Commit(); err != nil {
		return s.wrap(iqkvs.OpDeleteMany, err, true, true)
	}
	return nil
}

// checkAtomicBatch refuses an indivisible batch the cluster would refuse, and
// one it would accept wrongly.
//
// The size checks are the published limits applied before anything is sent. The
// duplicate check is the one that cannot be worked around: etcd refuses a
// transaction that writes the same key twice, and an indivisible batch cannot
// be split to avoid it, so the caller is told which position is the repeat.
func (s *Store) checkAtomicBatch(op iqkvs.Operation, count int, size int64, keyAt func(int) string) error {
	if count > s.cfg.maxTxnOps() {
		return invalid(op, iqkvs.ErrBatchTooLarge,
			"an indivisible batch is one transaction and this one has more operations than the cluster's limit allows; the divisible call splits, this one cannot")
	}
	if size > s.cfg.maxRequestBytes()-requestOverheadBytes {
		return invalid(op, iqkvs.ErrBatchTooLarge,
			"an indivisible batch is one request and this one is larger than the cluster's request limit")
	}

	seen := make(map[string]struct{}, count)
	for i := range count {
		key := keyAt(i)
		if _, repeated := seen[key]; repeated {
			return invalid(op, iqkvs.ErrInvalidArgument,
				"the batch names one key more than once, which etcd refuses in a single transaction; an indivisible batch cannot be split to avoid it")
		}
		seen[key] = struct{}{}
	}
	return nil
}

// writeChunks splits a divisible batch so that no chunk carries more operations
// than the cluster's limit, more bytes than its request limit, or one key
// twice.
//
// The third rule is etcd's: a transaction that writes a key twice is refused.
// Starting a new chunk at the repeat keeps the caller's order, so the last
// write of a repeated key is the one that stands, which is what a caller
// writing the same key twice in one batch means.
//
// The second rule is the published Limits.MaxBatchBytes, and splitting on it is
// what makes the number mean the same thing on both halves of the batch
// interface. The indivisible forms refuse a batch beyond it by name, because
// one transaction is one request; a divisible form can honour the same batch by
// sending it as several, and one that chunked by count alone handed the client
// library a request it refuses as a transport failure, so a caller got a
// capacity error with a backoff on it for a batch that would never have fitted
// however long they waited.
//
// An item too large to share a chunk with anything goes in a chunk of its own
// and is sent. It is the same request a single Set of that item would make, so
// the caller gets whatever answer that would have got rather than a refusal
// this driver invented for a batch.
func (s *Store) writeChunks(total int, keyAt func(int) string, sizeAt func(int) int64) [][2]int {
	limit := s.cfg.MaxKeysPerRequest
	if limit <= 0 || limit > s.cfg.maxTxnOps() {
		limit = s.cfg.maxTxnOps()
	}
	budget := s.cfg.maxRequestBytes() - requestOverheadBytes

	var (
		chunks [][2]int
		start  int
		bytes  int64
		seen   = map[string]struct{}{}
	)
	for i := range total {
		key := keyAt(i)
		_, repeated := seen[key]
		size := sizeAt(i)
		if i > start && (repeated || i-start >= limit || bytes+size > budget) {
			chunks = append(chunks, [2]int{start, i})
			start = i
			bytes = 0
			seen = map[string]struct{}{}
		}
		seen[key] = struct{}{}
		bytes += size
	}
	if start < total {
		chunks = append(chunks, [2]int{start, total})
	}
	return chunks
}

// putOps turns items into the write operations one transaction carries,
// attaching whatever lease each item's expiry calls for, and returns the
// attachments for the caller to settle once the transaction is accepted.
//
// The leases are granted before the transaction is built, because a grant is
// itself a request and a transaction cannot contain one. Under a pooled
// strategy a batch whose items share an expiry shares one lease, which is the
// case criterion 41's speed half is about. Under the dedicated one each item is a
// grant of its own, one after another, so the first item's lease has been
// running for every grant after it by the time the batch is accepted. That is
// the interval [leaseSeam.settle] is there for, and a long batch reaches it on
// a cluster of ordinary speed: a hundred and twenty eight items granted at ten
// milliseconds each put more than a second, the default margin, between the
// first grant and the commit.
func (s *Store) putOps(ctx context.Context, op iqkvs.Operation, items []iqkvs.SetItem) ([]clientv3.Op, []attachment, error) {
	ops := make([]clientv3.Op, len(items))
	attached := make([]attachment, len(items))
	for i := range items {
		var err error
		attached[i], err = s.leases.attach(ctx, op, items[i].TTL)
		if err != nil {
			return nil, nil, err
		}
		ops[i] = clientv3.OpPut(s.native(items[i].Key), string(items[i].Value), putOptions(attached[i].lease, false)...)
	}
	return ops, attached, nil
}

// resultsFor prepares the result slice, reusing the caller's when it is large
// enough.
func resultsFor(keys []string, dst []iqkvs.GetResult) []iqkvs.GetResult {
	switch {
	case cap(dst) >= len(keys):
		dst = dst[:len(keys)]
	default:
		dst = make([]iqkvs.GetResult, len(keys))
	}
	for i := range dst {
		dst[i] = iqkvs.GetResult{Key: keys[i]}
	}
	return dst
}

// uniqueKeys returns each distinct key once and where each of them belongs in
// the results.
//
// Distinct because a transaction that read one key twice would carry it twice
// on the wire for no gain, and because the concurrent form would issue two
// requests for it. The positions are what keeps the answer aligned with a
// caller's input that repeated a key.
func uniqueKeys(keys []string) ([]string, map[string][]int) {
	positions := make(map[string][]int, len(keys))
	unique := make([]string, 0, len(keys))
	for i, key := range keys {
		if _, seen := positions[key]; !seen {
			unique = append(unique, key)
		}
		positions[key] = append(positions[key], i)
	}
	return unique, positions
}

// fillFromRange writes one range response's entries into every result position
// that asked for them.
func fillFromRange(s *Store, kvs []*mvccpb.KeyValue, results []iqkvs.GetResult, positions map[string][]int) {
	for _, kv := range kvs {
		key, inScope := s.portable(string(kv.Key))
		if !inScope {
			continue
		}
		for n, index := range positions[key] {
			value := kv.Value
			if n > 0 {
				// The second and later positions get their own copy, because
				// the returned bytes belong to the caller and a caller who
				// modified one would otherwise modify the other.
				value = bytes.Clone(kv.Value)
			}
			results[index].Value = value
			results[index].Found = true
		}
	}
}

// markPositions records one error against every position a key occupies.
func markPositions(results []iqkvs.GetResult, positions []int, err error) {
	for _, index := range positions {
		results[index].Err = err
		results[index].Found = false
		results[index].Value = nil
	}
}

// errorsOf collects the per-item errors, which is what turns them into one
// BatchError naming the positions that failed.
func errorsOf(results []iqkvs.GetResult) []error {
	errs := make([]error, len(results))
	for i := range results {
		errs[i] = results[i].Err
	}
	return errs
}

// atomicBytes is roughly how large a batch of writes will be on the wire, for
// the limit check that happens before anything is sent.
func atomicBytes(items []iqkvs.SetItem) int64 {
	var total int64
	for i := range items {
		total += int64(len(items[i].Key) + len(items[i].Value))
	}
	return total
}

// keyBytes is the same for a batch of deletions.
func keyBytes(keys []string) int64 {
	var total int64
	for _, key := range keys {
		total += int64(len(key))
	}
	return total
}

// Txn runs fn within a transaction.
//
// It is the largest thing this mapping's two words hide. etcd's own transaction
// is a single request carrying comparisons and operations, decided by the
// cluster in one step, and its operations cannot read what its own operations
// wrote; the portable [iqkvs.Tx] must let fn read its own writes, so the two
// are not the same shape and one cannot be the other.
//
// What this is instead is an optimistic commit. fn runs against a handle that
// records what it read and what it means to write: a read is answered from the
// transaction's own writes when there is one and from the cluster otherwise,
// and the cluster's answer is remembered with the modification revision it came
// at. The commit is then one etcd transaction whose comparisons are exactly
// those revisions and whose operations are the writes, so it applies only if
// every key the closure read is still as the closure saw it. That is
// serialisability rather than snapshot isolation, and the descriptor declares
// it.
//
// fn may run more than once, so it must have no effect outside the handle it is
// given. A conflict is retried a bounded and jittered number of times, because
// an unbounded optimistic retry under contention is an infinite loop that looks
// like a hang; [Store.TxnWithOptions] is how a caller says how many.
//
// Cancelling ctx before the commit aborts and returns the context's error;
// after the commit it returns success, because the work is done.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	return s.TxnWithOptions(ctx, iqkvs.TxnOptions{MaxAttempts: s.cfg.CASAttempts}, fn)
}

// TxnWithOptions runs a transaction with the retry bound the caller names.
//
// It exists because [iqkvs.Transactor] has no place to put [iqkvs.TxnOptions]
// and the options type exists: the portable signature takes a function and
// nothing else, so a caller who wants to say how many attempts their contention
// deserves has to say it here or in the store's configuration.
func (s *Store) TxnWithOptions(ctx context.Context, o iqkvs.TxnOptions, fn func(iqkvs.Tx) error) error {
	if err := s.guard(ctx, iqkvs.OpTxn); err != nil {
		return err
	}
	if fn == nil {
		return invalid(iqkvs.OpTxn, iqkvs.ErrInvalidArgument, "a transaction needs a function to run")
	}
	if insideTxn(ctx) {
		return invalid(iqkvs.OpTxn, iqkvs.ErrInvalidArgument,
			"a transaction cannot be started inside another; this one is an optimistic commit and a nested one would have no commit of its own")
	}

	attempts := o.MaxAttempts
	if attempts <= 0 {
		attempts = iqkvs.DefaultTxnMaxAttempts
	}
	inner := context.WithValue(ctx, txnMarker{}, true)

	for attempt := range attempts {
		tx := &transaction{store: s, ctx: inner}
		if err := fn(tx); err != nil {
			return err
		}
		if tx.err != nil {
			return tx.err
		}
		if err := ctx.Err(); err != nil {
			// Cancelled before the commit, so nothing was applied and the
			// caller's own error is the answer.
			return s.wrap(iqkvs.OpTxn, err, false, false)
		}

		committed, err := tx.commit(ctx)
		if err != nil {
			return err
		}
		if committed {
			return nil
		}
		if err := backoff(ctx, attempt); err != nil {
			return s.wrap(iqkvs.OpTxn, err, false, false)
		}
	}
	return conflict(iqkvs.OpTxn, "a key the transaction read was changed by somebody else on every attempt it was allowed")
}

// txnMarker is the context key that marks a context as belonging to a running
// transaction.
//
// It is an empty struct type of this package's own, which is the rule for a
// context key: a string or an integer could collide with another package's.
//
// It is a named exception to the house rule that a context carries only trace
// identifiers and telemetry, kept by the maintainer's decision: nothing but the
// context can tell a nested call to Txn from a concurrent one, and without the
// marker a nested transaction would no longer be refused.
type txnMarker struct{}

// insideTxn reports whether a context came from a running transaction.
//
// It is how nesting is refused, and its limit is worth stating plainly: the
// portable [iqkvs.Tx] carries no context, so a closure that calls Txn again
// with the context it captured from outside is a nested transaction this cannot
// see. What it does catch is the nesting that goes through the transaction's
// own context, which is what [transaction.Context] hands out and what a caller
// of this driver who wants the check uses.
func insideTxn(ctx context.Context) bool {
	marked, _ := ctx.Value(txnMarker{}).(bool)
	return marked
}

// backoff waits a short jittered interval between attempts.
//
// Jittered because a set of processes contending on one key would otherwise
// retry in step and contend again at the same moment, which turns a transient
// conflict into a stable one.
func backoff(ctx context.Context, attempt int) error {
	base := time.Millisecond << min(attempt, 6)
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

// transaction is the handle fn is given.
//
// It is confined to the goroutine that received it, which the portable
// interface requires and which nothing here defends against: its maps have no
// lock, so a handle shared between goroutines is a data race the race detector
// reports rather than a silently wrong commit.
type transaction struct {
	store *Store
	ctx   context.Context //nolint:containedctx // the transaction's context governs it and Tx takes none

	// reads is what the closure has read, by cluster key, with the revision it
	// was read at. It is the compare list the commit is built from.
	reads map[string]txRead
	// writes is what the closure means to write, by cluster key.
	writes map[string]txWrite
	// order is the order the writes were asked for, so that a commit applies
	// them in the order the closure wrote them rather than in a map's order.
	order []string
	// err is the first failure a handle method could not return, kept so that
	// the commit does not run after one.
	err error
}

// txRead is one key as the closure saw it.
type txRead struct {
	revision int64
	value    []byte
	found    bool
}

// txWrite is one change the closure means to make.
type txWrite struct {
	value    []byte
	ttl      time.Duration
	preserve bool
	deleted  bool
}

// Context returns the transaction's context.
//
// It is this driver's own surface rather than the portable model's. A caller
// who needs a context inside the closure, to pass to something else or to make
// a nested transaction refuse rather than deadlock, uses this one, and every
// call made under it is bounded by the transaction's own deadline.
func (t *transaction) Context() context.Context { return t.ctx }

// Get returns the value under key, including anything this transaction has
// already written to it.
func (t *transaction) Get(key string) ([]byte, bool, error) {
	if t.err != nil {
		return nil, false, t.err
	}
	native := t.store.native(key)
	if write, written := t.writes[native]; written {
		if write.deleted {
			return nil, false, nil
		}
		return bytes.Clone(write.value), true, nil
	}
	if err := t.observe(key); err != nil {
		return nil, false, err
	}
	read := t.reads[native]
	return bytes.Clone(read.value), read.found, nil
}

// observe reads a key from the cluster into the transaction's read set, without
// consulting what the closure has already written.
//
// A key that was absent is remembered as absent, and the commit then compares
// on its version being zero. Without that a transaction which acted on a key's
// absence would commit after somebody else had created it.
//
// It is separate from [transaction.Get] because a write that keeps an existing
// expiry needs the cluster's own answer rather than the transaction's: what it
// has to know is whether the key is there to have an expiry kept.
func (t *transaction) observe(key string) error {
	native := t.store.native(key)
	if _, seen := t.reads[native]; seen {
		return nil
	}
	kv, revision, err := t.store.lookup(t.ctx, iqkvs.OpTxn, key)
	if err != nil {
		t.err = err
		return err
	}
	if t.reads == nil {
		t.reads = map[string]txRead{}
	}
	if kv == nil {
		t.reads[native] = txRead{revision: revision}
		return nil
	}
	t.reads[native] = txRead{revision: kv.ModRevision, value: kv.Value, found: true}
	return nil
}

// Set stores value under key within the transaction.
func (t *transaction) Set(key string, value []byte, o iqkvs.WriteOptions) error {
	if t.err != nil {
		return t.err
	}
	if err := t.store.validate(iqkvs.OpTxn, key, value); err != nil {
		t.err = err
		return err
	}
	if o.TTL < 0 {
		err := invalid(iqkvs.OpTxn, iqkvs.ErrInvalidTTL, "a negative expiry is not a request for anything")
		t.err = err
		return err
	}
	preserve := o.PreserveTTL && o.TTL <= 0
	if preserve {
		// Keeping an existing expiry is a request the cluster refuses against a
		// key that does not exist, and one etcd transaction has no branch per
		// operation, so which of the two cases this is has to be settled before
		// the commit is built. Reading the key settles it and puts the answer
		// in the compare list, so the commit applies only while the answer
		// still holds. The non-transactional write pays for the same
		// distinction with the two branches of its own transaction; here the
		// read the optimistic commit already depends on does it.
		if err := t.observe(key); err != nil {
			return err
		}
	}
	t.record(t.store.native(key), txWrite{value: bytes.Clone(value), ttl: o.TTL, preserve: preserve})
	return nil
}

// Delete removes key within the transaction.
func (t *transaction) Delete(key string) error {
	if t.err != nil {
		return t.err
	}
	if err := t.store.validateKey(iqkvs.OpTxn, key); err != nil {
		t.err = err
		return err
	}
	t.record(t.store.native(key), txWrite{deleted: true})
	return nil
}

// record keeps one write, replacing an earlier one for the same key so that the
// commit carries each key once.
//
// etcd refuses a transaction that writes one key twice, so a closure that wrote
// the same key twice must arrive at the cluster as one operation, and the one
// that stands is the last, which is what the closure's own second write means.
func (t *transaction) record(native string, write txWrite) {
	if t.writes == nil {
		t.writes = map[string]txWrite{}
	}
	if _, seen := t.writes[native]; !seen {
		t.order = append(t.order, native)
	}
	t.writes[native] = write
}

// commit applies the transaction, and reports whether the comparisons held.
//
// A commit that did not hold is not a failure: some key the closure read has
// changed, and the answer is to run the closure again against what is there
// now.
func (t *transaction) commit(ctx context.Context) (bool, error) {
	if len(t.writes) == 0 && len(t.reads) == 0 {
		return true, nil
	}

	cmps := make([]clientv3.Cmp, 0, len(t.reads))
	for native, read := range t.reads {
		if read.found {
			cmps = append(cmps, clientv3.Compare(clientv3.ModRevision(native), "=", read.revision))
			continue
		}
		cmps = append(cmps, clientv3.Compare(clientv3.Version(native), "=", 0))
	}

	ops := make([]clientv3.Op, 0, len(t.order))
	var attached []attachment
	for _, native := range t.order {
		write := t.writes[native]
		if write.deleted {
			ops = append(ops, clientv3.OpDelete(native))
			continue
		}
		held, err := t.store.leases.attach(ctx, iqkvs.OpTxn, write.ttl)
		if err != nil {
			return false, err
		}
		if held.lease != clientv3.NoLease {
			attached = append(attached, held)
		}
		// A key the read set says was absent is written with no expiry, which
		// is what the portable contract says a preserving write against an
		// absent key is, and what the cluster would refuse if it were asked to
		// keep a lease the key has not got.
		keepExisting := write.preserve && t.reads[native].found
		ops = append(ops, clientv3.OpPut(native, string(write.value), putOptions(held.lease, keepExisting)...))
	}

	if len(cmps)+len(ops) > t.store.cfg.maxTxnOps() {
		return false, invalid(iqkvs.OpTxn, iqkvs.ErrBatchTooLarge,
			"the transaction's comparisons and operations together exceed the cluster's transaction limit, which this driver cannot read and Config.MaxTxnOps states")
	}

	resp, err := t.store.client.Txn(ctx).If(cmps...).Then(ops...).Commit()
	if err != nil {
		// The commit reached the cluster, so a failure here may have been
		// applied anyway, which the classification says through Ambiguous. The
		// context's own cancellation before anything was sent is caught by the
		// check in TxnWithOptions, where nothing is ambiguous.
		return false, t.store.wrap(iqkvs.OpTxn, err, true, true)
	}
	if !resp.Succeeded {
		return false, nil
	}
	return true, t.store.leases.settle(ctx, iqkvs.OpTxn, attached...)
}
