package memcached

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// versionFormat is the first byte of every token this driver mints.
//
// It is there so that a token from a later format is refused rather than
// misread. A token is opaque to a caller and callers store them, so the day the
// format changes is the day somebody hands this driver an old one.
const versionFormat byte = 1

// versionTokenBytes is the length of a token: the format byte, the store
// instance and the server's own compare-and-swap identifier.
const versionTokenBytes = 1 + 8 + 8

// newInstance returns the identifier that ties a token to the store that minted
// it.
//
// the version representation makes a version opaque and this backend makes it necessary rather
// than tidy. memcached's compare-and-swap identifiers are per server and start
// a fresh sequence when the server restarts, so the same number means different
// things on two servers and different things on one server before and after a
// restart. A token that carried only the number would therefore match a
// different item, which is the one failure a compare-and-swap exists to
// prevent. Tying it to the store means a token from another store, another
// process or a store opened after a restart is refused instead.
//
// The documentation says, and no suite decides, that this does not make
// versions monotonic across a server restart: the store is new, so its tokens
// are refused rather than compared, which is a refusal and not an ordering.
func newInstance() ([8]byte, error) {
	var instance [8]byte
	if _, err := rand.Read(instance[:]); err != nil {
		return instance, err
	}
	return instance, nil
}

// versionOf turns a server's identifier into a portable token.
//
// An identifier of zero is no token at all: the protocols return zero when they
// were not asked for one, and the zero version must never denote an existing
// key.
func (s *store) versionOf(cas uint64) iqkvs.Version {
	if cas == 0 {
		return iqkvs.Version{}
	}
	token := make([]byte, versionTokenBytes)
	token[0] = versionFormat
	copy(token[1:9], s.instance[:])
	binary.BigEndian.PutUint64(token[9:], cas)
	return iqkvs.Version{Driver: driverName, Token: token}
}

// casOf reads a token back, refusing one this store did not mint.
//
// Anything foreign is [iqkvs.ErrInvalidVersion] rather than a swap that fails:
// a caller who passed the wrong token has made a mistake, and a driver that
// answered "the version did not match" would have told them their data had
// changed when it had not.
func (s *store) casOf(op iqkvs.Operation, v iqkvs.Version) (uint64, error) {
	if v.Driver != driverName || len(v.Token) != versionTokenBytes || v.Token[0] != versionFormat {
		return 0, driverutil.Invalid(op, driverName, iqkvs.ErrInvalidVersion)
	}
	if string(v.Token[1:9]) != string(s.instance[:]) {
		return 0, driverutil.Invalid(op, driverName, iqkvs.ErrInvalidVersion)
	}
	cas := binary.BigEndian.Uint64(v.Token[9:])
	if cas == 0 {
		return 0, driverutil.Invalid(op, driverName, iqkvs.ErrInvalidVersion)
	}
	return cas, nil
}

// GetVersioned returns the value stored under key with the token a later write
// can be made conditional on.
func (v *versionedStore) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	value, cas, found, err := v.read(ctx, iqkvs.OpGet, key, true)
	if err != nil || !found {
		return iqkvs.VersionedValue{}, found, err
	}
	if cas == 0 {
		// Every protocol that reaches this shape returns a token with the
		// value. One that did not would produce a version indistinguishable
		// from the zero version, which must never denote an existing key.
		return iqkvs.VersionedValue{}, false, v.wrap(iqkvs.OpGet,
			protocolErr(v.tr.protocol(), "a read carrying the compare-and-swap token it asked for"), false)
	}
	return iqkvs.VersionedValue{Value: value, Version: v.versionOf(cas)}, true, nil
}

// Revision returns the server's own identifier for the current state of key.
//
// It is [iqkvs.NumericVersion], which exists for backends whose versions really
// are increasing integers, and memcached's is: every change takes the next
// value of a counter the server keeps. It is exposed because it is true rather
// than because anything here needs it, and its caveat is the version token's:
// the counter is per server and starts again when a server restarts, so the
// number increases for as long as one server holds the key and says nothing
// across a restart.
func (v *versionedStore) Revision(ctx context.Context, key string) (uint64, bool, error) {
	_, cas, found, err := v.read(ctx, iqkvs.OpGet, key, true)
	if err != nil || !found {
		return 0, found, err
	}
	return cas, true, nil
}

// CompareAndSwap replaces the value under key only if it is still at expected.
//
// The zero version means the caller expects the key to be absent, which is the
// add command: it is how a caller writes "create this, and tell me if somebody
// beat me to it" without a second method.
func (v *versionedStore) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	if err := v.guard(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, iqkvs.Version{}, err
	}
	if err := v.validateWrite(iqkvs.OpCompareAndSwap, key, replacement); err != nil {
		return false, iqkvs.Version{}, err
	}

	request := writeRequest{key: v.encodeKey(key), value: replacement, mode: modeAdd}
	if !expected.IsZero() {
		cas, err := v.casOf(iqkvs.OpCompareAndSwap, expected)
		if err != nil {
			return false, iqkvs.Version{}, err
		}
		request.mode, request.cas, request.useCAS = modeSet, cas, true
	}

	expiry, err := v.writeExpiry(ctx, iqkvs.OpCompareAndSwap, request.key, o)
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	request.expiry = expiry

	out, err := v.tr.write(ctx, request)
	if err != nil {
		return false, iqkvs.Version{}, v.wrap(iqkvs.OpCompareAndSwap, err, true)
	}
	if out.result != writeStored {
		return false, iqkvs.Version{}, nil
	}
	if out.cas == 0 {
		// The write went through and the token did not come back, so this
		// driver cannot tell the caller what state it produced. Saying so is
		// the only honest answer: a zero version would read as "the key is not
		// there", which is the opposite of what just happened.
		return true, iqkvs.Version{}, v.wrap(iqkvs.OpCompareAndSwap,
			protocolErr(v.tr.protocol(), "a write carrying the token it produced"), true)
	}
	return true, v.versionOf(out.cas), nil
}

// CompareAndDelete removes key only if it is still at expected.
//
// The zero version means the caller expects the key to be absent, and a key
// that is not there cannot be deleted, so the answer is false and no command is
// sent.
func (v *versionedStore) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	if err := v.guard(ctx, iqkvs.OpCompareAndDelete); err != nil {
		return false, err
	}
	if err := v.validateKey(iqkvs.OpCompareAndDelete, key); err != nil {
		return false, err
	}
	if expected.IsZero() {
		return false, nil
	}
	cas, err := v.casOf(iqkvs.OpCompareAndDelete, expected)
	if err != nil {
		return false, err
	}

	result, err := v.tr.remove(ctx, v.encodeKey(key), cas, true)
	if err != nil {
		return false, v.wrap(iqkvs.OpCompareAndDelete, err, true)
	}
	return result == writeStored, nil
}

// writeExpiry is the expiry a conditional write sends.
//
// An expiry the caller named is converted and sent. PreserveTTL asks for the
// item's own, which has to be read first for the reason [store.Replace] gives,
// and which is read here on the same key the write is about to change.
func (v *versionedStore) writeExpiry(ctx context.Context, op iqkvs.Operation, encoded string, o iqkvs.WriteOptions) (int64, error) {
	if o.TTL != 0 || !o.PreserveTTL {
		return v.expiry(op, o.TTL)
	}
	ttl, persistent, _, found, err := v.remaining(ctx, encoded)
	switch {
	case err != nil && isUnsupported(err):
		return expiryNever, nil
	case err != nil:
		return 0, v.wrap(op, err, false)
	case !found, persistent:
		return expiryNever, nil
	}
	return driverutil.MemcachedExpiry(max(ttl, time.Second), v.now()), nil
}
