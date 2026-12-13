package redis

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// setOptions are the modifiers one SET carries.
//
// They are a struct rather than a chain of builder calls because the client
// library's builder is a type state machine, and expressing every legal
// combination of NX, XX, GET, PX and KEEPTTL through it would be a separate
// code path per combination, which is how one of them comes to be wrong.
type setOptions struct {
	// onlyIfAbsent and onlyIfPresent are NX and XX. At most one is set.
	onlyIfAbsent  bool
	onlyIfPresent bool
	// returnPrevious is GET, which makes the reply the value that was there.
	returnPrevious bool
	// expiryMillis is PX. Zero means the write clears any expiry the key had,
	// which is what an ordinary write does.
	expiryMillis int64
	// keepExpiry is KEEPTTL, which is the opposite and has to be asked for.
	keepExpiry bool
}

// setCommand builds one SET with its modifiers, on the client's own builder.
func (s *Store) setCommand(key string, value []byte, o setOptions) rueidis.Completed {
	return setCommandOn(s.client.B(), key, value, o)
}

// setCommandOn builds one SET on the builder it is given.
//
// The builder is a parameter because a transaction builds its commands on the
// connection it holds rather than on the client, and both have to produce the
// same SET. A transaction that spelled its writes differently from the ordinary
// path would be a second mapping that nothing holds to the first.
func setCommandOn(b rueidis.Builder, key string, value []byte, o setOptions) rueidis.Completed {
	// The value is passed without copying. The command is written to the
	// connection before Do returns, and the caller's slice is not modified by
	// this driver, so the borrow ends inside the call the caller made.
	cmd := b.Arbitrary("SET").Keys(key).Args(rueidis.BinaryString(value))
	switch {
	case o.onlyIfAbsent:
		cmd = cmd.Args("NX")
	case o.onlyIfPresent:
		cmd = cmd.Args("XX")
	}
	if o.returnPrevious {
		cmd = cmd.Args("GET")
	}
	switch {
	case o.expiryMillis > 0:
		cmd = cmd.Args("PX", strconv.FormatInt(o.expiryMillis, 10))
	case o.keepExpiry:
		cmd = cmd.Args("KEEPTTL")
	}
	return cmd.Build()
}

// expiryFor converts a caller's expiry into whole milliseconds, rounding up.
//
// Up, always: a key that disappears before the caller asked is data loss, and
// one that lingers a millisecond is untidiness.
func expiryFor(op iqkvs.Operation, ttl time.Duration, required bool) (int64, error) {
	switch {
	case ttl < 0:
		return 0, driverutil.Invalid(op, driverName, iqkvs.ErrInvalidTTL)
	case ttl == 0 && required:
		// Zero means something different on every backend and none of those
		// meanings is "expire in no time at all", so the interface refuses it.
		return 0, driverutil.Invalid(op, driverName, iqkvs.ErrInvalidTTL)
	case ttl == 0:
		return 0, nil
	}
	return driverutil.TTLMilliseconds(ttl), nil
}

// read issues the single-key GET both read shapes are built on.
//
// It is one function because Get and Append read the same key with the same
// command, and section 34's client-side cache applies to that read rather than
// to a method name. Two single-key reads of one key that went to different
// places would disagree with each other, which a caller has no way to reason
// about. GetMany stays uncached: it is one MGET rather than a key at a time,
// and the client library's cache is per command.
func (s *Store) read(ctx context.Context, key string) rueidis.RedisResult {
	if s.cfg.ClientSideCacheTTL > 0 {
		return s.client.DoCache(ctx, s.client.B().Get().Key(key).Cache(), s.cfg.ClientSideCacheTTL)
	}
	return s.client.Do(ctx, s.client.B().Get().Key(key).Build())
}

// Get returns the value stored under key.
//
// A missing key is reported through found rather than through err, which is the
// portable contract's most consequential rule. The bytes belong to the caller:
// the client library hands back a view of its own reply buffer, and a driver
// that passed that on would give the caller memory it must not write to.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet); err != nil {
		return nil, false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}

	value, err := s.read(ctx, key).ToString()
	switch {
	case isMiss(err):
		return nil, false, nil
	case err != nil:
		return nil, false, s.wrap(iqkvs.OpGet, err, false, true)
	}
	return []byte(value), true, nil
}

// Append appends the value stored under key to dst.
//
// It is the conformance criteria's requirement of this backend and the allocation-aware read:
// with a buffer pool a read costs nothing per operation, because the reply is
// copied into the caller's buffer rather than into a new one.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet); err != nil {
		return dst, false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return dst, false, err
	}

	value, err := s.read(ctx, key).ToString()
	switch {
	case isMiss(err):
		return dst, false, nil
	case err != nil:
		return dst, false, s.wrap(iqkvs.OpGet, err, false, true)
	}
	return append(dst, value...), true, nil
}

// Set stores value under key without an expiry, removing any the key had.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	if err := s.guard(ctx, iqkvs.OpSet); err != nil {
		return err
	}
	if err := s.validateWrite(iqkvs.OpSet, key, value); err != nil {
		return err
	}
	err := s.client.Do(ctx, s.setCommand(key, value, setOptions{})).Error()
	return s.wrap(iqkvs.OpSet, err, true, true)
}

// SetTTL stores value under key and sets its expiry.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := s.guard(ctx, iqkvs.OpSet); err != nil {
		return err
	}
	if err := s.validateWrite(iqkvs.OpSet, key, value); err != nil {
		return err
	}
	millis, err := expiryFor(iqkvs.OpSet, ttl, true)
	if err != nil {
		return err
	}
	err = s.client.Do(ctx, s.setCommand(key, value, setOptions{expiryMillis: millis})).Error()
	return s.wrap(iqkvs.OpSet, err, true, true)
}

// Delete removes key. Deleting a key that is not there is not an error: the
// caller's intent is satisfied either way.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.guard(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	if err := s.validateKey(iqkvs.OpDelete, key); err != nil {
		return err
	}
	err := s.client.Do(ctx, s.deleteCommand(key)).Error()
	return s.wrap(iqkvs.OpDelete, err, true, true)
}

// deleteCommand is the one place this driver chooses how a key is removed.
//
// UNLINK exists so that a value which is expensive to free is freed in a
// background thread rather than in the one that answered, and the server
// decides which values those are by an object's free effort rather than by the
// bytes it holds. A string's free effort is one however long the string is, and
// every value this driver writes is a string, so for the values a caller stores
// here UNLINK frees in the answering thread exactly as DEL does and the two
// commands do the same work at any size. That is criterion 37, and
// Config.BlockingDelete rather than this line is what settles it for a
// deployment: it asks for DEL and the default is UNLINK.
//
// What would make a difference appear is a value whose free effort exceeds the
// server's threshold, which means an aggregate that has grown past its compact
// encoding, and no command this driver sends creates one. A key of another type
// reaching this keyspace through the escape hatch is removed by whichever
// command this builds, so a deployment that puts one there is the case to
// revisit. TestIntegrationUnlinkDefersNoValueThisDriverWrites holds the claim
// against the pinned servers, so a server whose threshold changes fails there
// rather than leaving this sentence standing.
//
// The single call site is the point. Delete, DeleteMany, AtomicDeleteMany and
// the removal half of DeletePrefix all come through here, so a deployment that
// chooses the other command chooses it everywhere rather than in the operation
// somebody remembered.
func (s *Store) deleteCommand(keys ...string) rueidis.Completed {
	if s.cfg.BlockingDelete {
		return s.client.B().Del().Key(keys...).Build()
	}
	return s.client.B().Unlink().Key(keys...).Build()
}

// Exists reports whether key is present.
//
// It is EXISTS rather than a Get whose value is discarded. Answering it by
// reading would transfer the value across the network to throw it away, and
// the ownership contract makes that emulation rather than support, which the emulate wrapper
// records and a driver must not do quietly.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	if err := s.guard(ctx, iqkvs.OpExists); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpExists, key); err != nil {
		return false, err
	}
	n, err := s.client.Do(ctx, s.client.B().Exists().Key(key).Build()).AsInt64()
	if err != nil {
		return false, s.wrap(iqkvs.OpExists, err, false, true)
	}
	return n > 0, nil
}

// Touch sets a new expiry on an existing key.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if err := s.guard(ctx, iqkvs.OpTouch); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpTouch, key); err != nil {
		return false, err
	}
	millis, err := expiryFor(iqkvs.OpTouch, ttl, true)
	if err != nil {
		return false, err
	}
	applied, err := s.client.Do(ctx,
		s.client.B().Pexpire().Key(key).Milliseconds(millis).Build()).AsInt64()
	if err != nil {
		return false, s.wrap(iqkvs.OpTouch, err, true, true)
	}
	return applied > 0, nil
}

// Persist removes the expiry from key, making it permanent.
//
// PERSIST answers zero both for a key that is not there and for one that was
// already permanent, and the portable contract distinguishes them. So the
// existence check travels with the command rather than after it: the two are
// pipelined into one round trip, and the second is read only when the first
// could not decide.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	if err := s.guard(ctx, iqkvs.OpPersist); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpPersist, key); err != nil {
		return false, err
	}

	replies := s.client.DoMulti(ctx,
		s.client.B().Persist().Key(key).Build(),
		s.client.B().Exists().Key(key).Build())
	if len(replies) != 2 {
		// A reply that has lost an item would answer the wrong question, and a
		// driver that indexed it anyway would answer with a panic.
		return false, s.misaligned(iqkvs.OpPersist)
	}
	removed, err := replies[0].AsInt64()
	if err != nil {
		return false, s.wrap(iqkvs.OpPersist, err, true, true)
	}
	if removed > 0 {
		return true, nil
	}
	present, err := replies[1].AsInt64()
	if err != nil {
		return false, s.wrap(iqkvs.OpPersist, err, false, true)
	}
	return present > 0, nil
}

// GetAndTouch returns the value stored under key and sets a new expiry on it.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGetAndTouch); err != nil {
		return nil, false, err
	}
	if err := s.validateKey(iqkvs.OpGetAndTouch, key); err != nil {
		return nil, false, err
	}
	millis, err := expiryFor(iqkvs.OpGetAndTouch, ttl, true)
	if err != nil {
		return nil, false, err
	}

	value, err := s.client.Do(ctx,
		s.client.B().Getex().Key(key).PxMilliseconds(millis).Build()).ToString()
	switch {
	case isMiss(err):
		return nil, false, nil
	case err != nil:
		return nil, false, s.wrap(iqkvs.OpGetAndTouch, err, true, true)
	}
	return []byte(value), true, nil
}

// Expiration returns the expiry state of key.
//
// PTTL answers all three states in one command: minus two for a key that is not
// there, minus one for one that never expires, and otherwise the milliseconds
// left. The precision it reports is a millisecond because that is what the
// command returns and what PX accepts.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if err := s.guard(ctx, iqkvs.OpExpiration); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	if err := s.validateKey(iqkvs.OpExpiration, key); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}

	millis, err := s.client.Do(ctx, s.client.B().Pttl().Key(key).Build()).AsInt64()
	if err != nil {
		return iqkvs.ExpirationInfo{}, s.wrap(iqkvs.OpExpiration, err, false, true)
	}
	switch millis {
	case -2:
		// The key is not there, which PTTL reports rather than failing.
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationMissing}, nil
	case -1:
		// The key is there and never expires.
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationPersistent}, nil
	}
	remaining := time.Duration(millis) * time.Millisecond
	return driverutil.ExpirationFrom(remaining, time.Millisecond, time.Now()), nil
}

// Create stores value under key only if the key does not exist.
//
// The condition and the write are one command, so there is no window between
// them. A condition that did not hold returns false and no error: it is an
// outcome rather than a failure.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return s.conditionalSet(ctx, iqkvs.OpCreate, key, value, o, setOptions{onlyIfAbsent: true})
}

// Replace stores value under key only if the key already exists.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return s.conditionalSet(ctx, iqkvs.OpReplace, key, value, o, setOptions{onlyIfPresent: true})
}

// conditionalSet is the shared half of Create and Replace.
func (s *Store) conditionalSet(
	ctx context.Context, op iqkvs.Operation, key string, value []byte,
	o iqkvs.WriteOptions, mode setOptions,
) (bool, error) {
	if err := s.guard(ctx, op); err != nil {
		return false, err
	}
	if err := s.validateWrite(op, key, value); err != nil {
		return false, err
	}
	millis, err := expiryFor(op, o.TTL, false)
	if err != nil {
		return false, err
	}
	mode.expiryMillis = millis
	// KEEPTTL on a write that creates the key means nothing, and asking for it
	// alongside an expiry is a contradiction the caller should not have to
	// reason about.
	mode.keepExpiry = o.PreserveTTL && millis == 0 && mode.onlyIfPresent

	err = s.client.Do(ctx, s.setCommand(key, value, mode)).Error()
	switch {
	case isMiss(err):
		// The condition did not hold, which SET reports as a nil reply.
		return false, nil
	case err != nil:
		return false, s.wrap(op, err, true, true)
	}
	return true, nil
}

// Swap stores value under key and returns what was there before.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if err := s.guard(ctx, iqkvs.OpSwap); err != nil {
		return nil, false, err
	}
	if err := s.validateWrite(iqkvs.OpSwap, key, value); err != nil {
		return nil, false, err
	}
	millis, err := expiryFor(iqkvs.OpSwap, o.TTL, false)
	if err != nil {
		return nil, false, err
	}

	previous, err := s.client.Do(ctx, s.setCommand(key, value, setOptions{
		returnPrevious: true,
		expiryMillis:   millis,
		keepExpiry:     o.PreserveTTL && millis == 0,
	})).ToString()
	switch {
	case isMiss(err):
		// There was no previous value. The write happened all the same.
		return nil, false, nil
	case err != nil:
		return nil, false, s.wrap(iqkvs.OpSwap, err, true, true)
	}
	return []byte(previous), true, nil
}

// Increment adds delta to the value under key and returns the result.
//
// The expiry applies only when this call creates the key, which is what the
// portable contract says and is the part Redis has no single command for. A
// conditional write of zero creates the counter with its expiry and does
// nothing to a key that is there, and the increment follows it inside one
// transaction: sent as two requests, a key that expired between them would be
// created again by the increment, with no expiry at all.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := s.guard(ctx, iqkvs.OpIncrement); err != nil {
		return 0, err
	}
	if err := s.validateKey(iqkvs.OpIncrement, key); err != nil {
		return 0, err
	}
	millis, err := expiryFor(iqkvs.OpIncrement, ttl, false)
	if err != nil {
		return 0, err
	}

	if millis > 0 {
		return s.incrementExpiring(ctx, key, delta, millis)
	}
	value, err := s.client.Do(ctx,
		s.client.B().Incrby().Key(key).Increment(delta).Build()).AsInt64()
	if err != nil {
		return 0, s.incrementFailure(err)
	}
	return value, nil
}

// incrementExpiring is the increment that gives the key an expiry if it creates
// it.
//
// The transaction goes out with every other command rather than on a connection
// of its own as [Store.transaction] does. Nothing is read before it, and on a
// cluster this is the form the client library sends again, whole, to the node a
// moved slot is now on, as it does the single command of an increment with no
// expiry. MULTI and EXEC name no slot for that reason: their having none is
// what tells the library there is a transaction to keep together.
func (s *Store) incrementExpiring(ctx context.Context, key string, delta, millis int64) (int64, error) {
	replies := s.client.DoMulti(ctx,
		s.client.B().Multi().Build(),
		s.setCommand(key, driverutil.FormatCounter(0),
			setOptions{onlyIfAbsent: true, expiryMillis: millis}),
		s.client.B().Incrby().Key(key).Increment(delta).Build(),
		s.client.B().Exec().Build())
	if len(replies) != 4 {
		return 0, s.misaligned(iqkvs.OpIncrement)
	}
	if err := s.queueFailure(iqkvs.OpIncrement, replies[:3]); err != nil {
		return 0, err
	}
	results, err := s.execReplies(iqkvs.OpIncrement, 2, replies[3])
	if err != nil {
		return 0, err
	}

	create := results[0].Error()
	if create != nil && !isMiss(create) {
		return 0, s.partlyApplied(iqkvs.OpIncrement, create)
	}
	value, err := results[1].AsInt64()
	switch {
	case err == nil:
		return value, nil
	case create == nil:
		// The counter was created and then not added to, so it stands at zero
		// until its expiry. Calling that a plain refusal would say nothing
		// changed.
		return 0, s.partlyApplied(iqkvs.OpIncrement, err)
	default:
		return 0, s.incrementFailure(err)
	}
}

// incrementFailure names the server's refusal of an increment portably.
func (s *Store) incrementFailure(err error) error {
	if sentinel := counterError(err); sentinel != nil {
		// Both, rather than one of them. The portable sentinel is what a
		// caller branches on, and the server's own error is what they read
		// when they have to know exactly what it said; the error-classification contract requires
		// that errors.As still reach it, and replacing it here was the one
		// path in this driver where it could not.
		return driverutil.Invalid(iqkvs.OpIncrement, driverName,
			fmt.Errorf("%w: %w", sentinel, s.cfg.scrub(err)))
	}
	return s.wrap(iqkvs.OpIncrement, err, true, true)
}

// validateWrite applies the published limits to a key and a value before
// anything is sent.
//
// Before, not after. A driver that learnt an oversized value from the server's
// reply has spent a round trip to discover something it already knew, and has
// put the whole value on the wire to do it.
func (s *Store) validateWrite(op iqkvs.Operation, key string, value []byte) error {
	if err := s.validateKey(op, key); err != nil {
		return err
	}
	return s.validateValue(op, value)
}
