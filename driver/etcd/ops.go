package etcd

import (
	"context"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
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
