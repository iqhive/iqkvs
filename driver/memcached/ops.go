package memcached

import (
	"context"
	"math"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Get returns the value stored under key.
//
// A missing key is reported through found rather than through err, which is the
// portable contract's most consequential rule. The bytes belong to the caller:
// every protocol here reads the value into a buffer of its own, so there is
// nothing of the connection's left in what is handed back.
func (s *store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	value, _, found, err := s.read(ctx, iqkvs.OpGet, key, false)
	return value, found, err
}

// GetString returns the value stored under key as a string.
//
// It is the conformance criteria's requirement of this backend and it saves nothing here: the
// value arrives over a socket as bytes and becomes a string once. What it saves
// is the caller's own conversion, and a caller who keeps values as strings
// would otherwise make a second copy of every one.
func (s *store) GetString(ctx context.Context, key string) (string, bool, error) {
	value, found, err := s.Get(ctx, key)
	if err != nil || !found {
		return "", found, err
	}
	return string(value), true, nil
}

// Append appends the value stored under key to dst.
//
// It is the allocation-aware read: with a buffer pool a read costs nothing per
// operation, because the reply is copied into the caller's buffer rather than
// into a new one. The copy the protocol made is still made, because a value
// arrives over a socket and has to land somewhere; what this avoids is the
// second one.
func (s *store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	value, found, err := s.Get(ctx, key)
	if err != nil || !found {
		return dst, found, err
	}
	return append(dst, value...), true, nil
}

// read is the single-key read every read shape is built on.
func (s *store) read(ctx context.Context, op iqkvs.Operation, key string, withCAS bool) ([]byte, uint64, bool, error) {
	if err := s.guard(ctx, op); err != nil {
		return nil, 0, false, err
	}
	if err := s.validateKey(op, key); err != nil {
		return nil, 0, false, err
	}
	it, found, err := s.tr.get(ctx, s.encodeKey(key), withCAS)
	if err != nil {
		return nil, 0, false, s.wrap(op, err, false)
	}
	if !found {
		return nil, 0, false, nil
	}
	return it.value, it.cas, true, nil
}

// Set stores value under key without an expiry, removing any the key had.
func (s *store) Set(ctx context.Context, key string, value []byte) error {
	return s.storeUnconditionally(ctx, iqkvs.OpSet, key, value, expiryNever)
}

// SetString stores a string value under key.
func (s *store) SetString(ctx context.Context, key, value string) error {
	// The conversion is the copy the protocol would have to make anyway: a
	// value goes on the wire as bytes, and there is no way to write a string to
	// a socket without one.
	return s.Set(ctx, key, []byte(value))
}

// SetTTL stores value under key and sets its expiry.
//
// A zero expiry is refused rather than treated as "no expiry", because the call
// exists to set one: [iqkvs.Writer.Set] is the write with no expiry and is
// spelled differently for that reason.
func (s *store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	expiry, err := s.requireTTL(iqkvs.OpSet, ttl)
	if err != nil {
		return err
	}
	return s.storeUnconditionally(ctx, iqkvs.OpSet, key, value, expiry)
}

// storeUnconditionally performs a write with no condition on it and reads the
// reply rather than assuming it.
//
// A set carries no condition, so a server that answers anything but "stored"
// has done something this driver did not ask for, and the one thing that must
// not happen then is for the call to return success: the caller would go on
// believing the value is there. It is not a case the in-process server produces
// by itself, which is exactly why it has a switch that makes it, and why the
// same reading is done here and in [store.SetMany] rather than in one of them.
func (s *store) storeUnconditionally(ctx context.Context, op iqkvs.Operation, key string, value []byte, expiry int64) error {
	result, err := s.store1(ctx, op, key, value, expiry, modeSet)
	if err != nil {
		return err
	}
	if result != writeStored {
		return s.wrap(op, protocolErr(s.tr.protocol(), "a plain write to be stored"), true)
	}
	return nil
}

// Create stores value under key only if the key is absent.
//
// It is the add command on every variant, which is one round trip and is
// atomic at the server. [iqkvs.WriteOptions.PreserveTTL] is meaningless here
// and ignored: there is no key and therefore no expiry to preserve.
func (s *store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	expiry, err := s.expiry(iqkvs.OpCreate, o.TTL)
	if err != nil {
		return false, err
	}
	result, err := s.store1(ctx, iqkvs.OpCreate, key, value, expiry, modeAdd)
	if err != nil {
		return false, err
	}
	return result == writeStored, nil
}

// Replace stores value under key only if the key is present.
//
// Without [iqkvs.WriteOptions.PreserveTTL] it is the replace command, one round
// trip and atomic at the server. With it, it is the one operation in this
// driver that costs two: every memcached storage command carries an expiry that
// replaces whatever the item had, so the only way to keep one is to read it
// first, and the write is then conditioned on the compare-and-swap token that
// came back with it so that a concurrent writer loses rather than has its
// expiry silently restored to the older one. [helper] says why the variants
// that cannot read an expiry themselves borrow a connection that can.
func (s *store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	if o.PreserveTTL && o.TTL == 0 {
		return s.replacePreservingExpiry(ctx, key, value)
	}
	expiry, err := s.expiry(iqkvs.OpReplace, o.TTL)
	if err != nil {
		return false, err
	}
	result, err := s.store1(ctx, iqkvs.OpReplace, key, value, expiry, modeReplace)
	if err != nil {
		return false, err
	}
	return result == writeStored, nil
}

// preserveAttempts bounds the retry loop of a replace that keeps the expiry.
//
// It is bounded because the loop gives way to another writer every time it goes
// round, so an unbounded one would be a call that never returns under a hot
// key. A caller whose every attempt lost is told so through a conflict, which
// is a thing they can act on, rather than waited on.
const preserveAttempts = 3

// replacePreservingExpiry replaces a value and leaves the item's expiry where
// it was.
func (s *store) replacePreservingExpiry(ctx context.Context, key string, value []byte) (bool, error) {
	if err := s.guard(ctx, iqkvs.OpReplace); err != nil {
		return false, err
	}
	if err := s.validateWrite(iqkvs.OpReplace, key, value); err != nil {
		return false, err
	}
	encoded := s.encodeKey(key)

	for range preserveAttempts {
		ttl, persistent, cas, found, err := s.remaining(ctx, encoded)
		if err != nil {
			return false, s.wrap(iqkvs.OpReplace, err, false)
		}
		if !found {
			return false, nil
		}

		expiry := expiryNever
		if !persistent {
			// A remaining time that has already run down to nothing must not
			// become an expiry of zero, which memcached reads as "never": the
			// item is about to go, and making it permanent instead is the
			// failure this whole path exists to prevent.
			expiry = driverutil.MemcachedExpiry(max(ttl, time.Second), s.now())
		}

		out, err := s.tr.write(ctx, writeRequest{
			key:    encoded,
			value:  value,
			expiry: expiry,
			mode:   modeSet,
			cas:    cas,
			useCAS: true,
		})
		if err != nil {
			return false, s.wrap(iqkvs.OpReplace, err, true)
		}
		switch out.result {
		case writeStored:
			return true, nil
		case writeMissing, writeNotStored:
			// The key went away between the read and the write, which is a
			// replace that found nothing rather than a failure.
			return false, nil
		case writeConflict:
			// Somebody else wrote between the two commands, so the expiry just
			// read is no longer the item's. Round again.
		}
	}
	return false, driverutil.Wrap(iqkvs.OpReplace, driverName, iqkvs.ErrConflict,
		driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryBackoff})
}

// store1 performs one storage command with the validation every write shares.
func (s *store) store1(ctx context.Context, op iqkvs.Operation, key string, value []byte, expiry int64, mode writeMode) (writeResult, error) {
	if err := s.guard(ctx, op); err != nil {
		return writeNotStored, err
	}
	if err := s.validateWrite(op, key, value); err != nil {
		return writeNotStored, err
	}
	out, err := s.tr.write(ctx, writeRequest{
		key:    s.encodeKey(key),
		value:  value,
		expiry: expiry,
		mode:   mode,
	})
	if err != nil {
		return writeNotStored, s.wrap(op, err, true)
	}
	return out.result, nil
}

// validateWrite applies the key and value rules before anything is sent.
func (s *store) validateWrite(op iqkvs.Operation, key string, value []byte) error {
	if err := s.validateKey(op, key); err != nil {
		return err
	}
	return s.validateValue(op, value)
}

// Delete removes key.
//
// Deleting a key that is not there is not an error: the caller's intent is
// satisfied either way, and a cache is precisely where a key may already have
// gone on its own.
func (s *store) Delete(ctx context.Context, key string) error {
	if err := s.guard(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	if err := s.validateKey(iqkvs.OpDelete, key); err != nil {
		return err
	}
	_, err := s.tr.remove(ctx, s.encodeKey(key), 0, false)
	return s.wrap(iqkvs.OpDelete, err, true)
}

// Touch sets a new expiry on an existing key.
func (s *store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	expiry, err := s.requireTTL(iqkvs.OpTouch, ttl)
	if err != nil {
		return false, err
	}
	return s.touch(ctx, iqkvs.OpTouch, key, expiry)
}

// Persist removes the expiry from key, making it permanent.
//
// memcached spells "never expires" as an expiry of zero, so this is the same
// command with a different number, and it answers whether the key was there
// because the command does.
func (s *store) Persist(ctx context.Context, key string) (bool, error) {
	return s.touch(ctx, iqkvs.OpPersist, key, expiryNever)
}

// touch is the one place an expiry is set without transferring the value.
func (s *store) touch(ctx context.Context, op iqkvs.Operation, key string, expiry int64) (bool, error) {
	if err := s.guard(ctx, op); err != nil {
		return false, err
	}
	if err := s.validateKey(op, key); err != nil {
		return false, err
	}
	found, err := s.tr.touch(ctx, s.encodeKey(key), expiry)
	if err != nil {
		return false, s.wrap(op, err, true)
	}
	return found, nil
}

// GetAndTouch returns the value stored under key and sets a new expiry on it.
func (s *store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGetAndTouch); err != nil {
		return nil, false, err
	}
	if err := s.validateKey(iqkvs.OpGetAndTouch, key); err != nil {
		return nil, false, err
	}
	expiry, err := s.requireTTL(iqkvs.OpGetAndTouch, ttl)
	if err != nil {
		return nil, false, err
	}
	it, found, err := s.tr.getAndTouch(ctx, s.encodeKey(key), expiry)
	if err != nil {
		return nil, false, s.wrap(iqkvs.OpGetAndTouch, err, true)
	}
	if !found {
		return nil, false, nil
	}
	return it.value, true, nil
}

// Len reports how many items every server this store is connected to holds.
//
// It is a count of the servers rather than of this store: memcached has no
// scope smaller than a server, so the number includes every key every other
// program sharing the servers has written, and it counts keys whose expiry has
// passed and which the server has not yet reclaimed. It is published as an
// estimate for both reasons, and a namespaced store does not offer it at all,
// because this driver claims no prefix count and the namespace wrapper drops
// the capability when it wraps a store that cannot count a prefix.
func (s *store) Len(ctx context.Context) (int64, error) {
	return s.statTotal(ctx, iqkvs.OpLen, "", statCurrentItems)
}

// Bytes reports how many bytes of items every server holds.
//
// The same scope and the same estimate as [store.Len], for the same reason: the
// number is the server's, and the server is what this store's scope is.
func (s *store) Bytes(ctx context.Context) (int64, error) {
	return s.statTotal(ctx, iqkvs.OpBytes, "", statBytes)
}

// The stats this driver reads at run time, named once so that the code and the
// documentation cannot disagree about what was asked for.
const (
	statCurrentItems = "curr_items"
	statBytes        = "bytes"
	statItemSizeMax  = "item_size_max"
)

// statTotal sums one statistic over every server.
func (s *store) statTotal(ctx context.Context, op iqkvs.Operation, arg, field string) (int64, error) {
	if err := s.guard(ctx, op); err != nil {
		return 0, err
	}
	answers, err := s.readStats(ctx, arg)
	if err != nil {
		return 0, s.wrap(op, err, false)
	}
	var total int64
	for _, answer := range answers {
		value, ok := answer.fields[field]
		if !ok {
			return 0, s.wrap(op, protocolErr(s.tr.protocol(), "a stats reply carrying "+field), false)
		}
		n, ok := parseUint([]byte(value))
		if !ok || n > uint64(math.MaxInt64) {
			// A statistic larger than a signed count can hold is a statistic
			// this driver cannot report, and reporting it wrapped into a
			// negative number would be worse than saying so.
			return 0, s.wrap(op, protocolErr(s.tr.protocol(), "a "+field+" that is a number"), false)
		}
		total += int64(n)
	}
	return total, nil
}

// Exists reports whether key is present.
//
// It is the meta get that asks for no value, and it is on this shape alone
// because no other protocol here can answer the question without transferring
// the value. Section 16 forbids answering it with a read whose value is thrown
// away: the caller asked to avoid the transfer and would be paying for it
// anyway, and the emulate wrapper is where that trade is made visible.
func (m *metaStore) Exists(ctx context.Context, key string) (bool, error) {
	if err := m.guard(ctx, iqkvs.OpExists); err != nil {
		return false, err
	}
	if err := m.validateKey(iqkvs.OpExists, key); err != nil {
		return false, err
	}
	found, err := m.tr.exists(ctx, m.encodeKey(key))
	if err != nil {
		return false, m.wrap(iqkvs.OpExists, err, false)
	}
	return found, nil
}

// Expiration returns the expiry state of key.
//
// It is on every variant rather than on the meta one alone, and the reason is
// the portable model rather than the protocol. The TTL capability is a family:
// a store that claims it claims the expiring write, the touch, the persist, the
// get-and-touch and this read together, and a wrapper that forwards the family
// keeps this method whatever the store beneath it has. A store claiming TTL
// without it therefore fails the moment it is nested, and claiming the family
// in halves is not something the descriptor can express.
//
// So the variants whose protocol has no command for it ask through the helper,
// which is one meta get on a classic connection this driver owns. Exists is
// different and stays the meta protocol's alone: it is its own capability bit,
// a store can honestly not claim it, and its whole purpose is to avoid a cost
// that answering it through a second connection would reintroduce.
//
// The precision is one second, because that is what the protocol carries and
// what every expiry this driver sets is rounded up to.
func (s *store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if err := s.guard(ctx, iqkvs.OpExpiration); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	if err := s.validateKey(iqkvs.OpExpiration, key); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	ttl, persistent, _, found, err := s.remaining(ctx, s.encodeKey(key))
	if err != nil {
		return iqkvs.ExpirationInfo{}, s.wrap(iqkvs.OpExpiration, err, false)
	}
	switch {
	case !found:
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationMissing}, nil
	case persistent:
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationPersistent}, nil
	}
	return driverutil.ExpirationFrom(ttl, time.Second, s.now()), nil
}
