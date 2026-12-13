package goredis

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// setOptions are the modifiers one SET carries.
//
// They are a struct rather than a chain of builder calls because the
// combination is what has to be right: NX with PX, XX with KEEPTTL and GET with
// either are all legal and all mean different things, and the client library's
// own SetArgs orders them its own way. Building the command here is what lets a
// table of expected argument lists decide the mapping, which is the only way to
// tell a SET that keeps an expiry from one that clears it without watching a
// key for long enough to see.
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

// setArgs builds one SET with its modifiers.
//
// The order of the modifiers is the other Redis driver's order, which is the
// order the command's own documentation lists them in. It does not have to be
// that order for the server to accept it, and it does have to be one order for
// the two drivers to be sending the same command: B-RD-01 compares its arms on
// the bytes that went over the wire, and two spellings of one SET are two
// different numbers of bytes for the same work.
//
// The value is passed as a byte slice rather than a string. The client library
// writes it straight into the connection buffer, so there is no copy and no
// interpretation, and a value that is not valid text arrives as the caller
// wrote it.
func setArgs(key string, value []byte, o setOptions) []any {
	args := make([]any, 0, 8)
	args = append(args, "SET", key, value)
	switch {
	case o.onlyIfAbsent:
		args = append(args, "NX")
	case o.onlyIfPresent:
		args = append(args, "XX")
	}
	if o.returnPrevious {
		args = append(args, "GET")
	}
	switch {
	case o.expiryMillis > 0:
		args = append(args, "PX", strconv.FormatInt(o.expiryMillis, 10))
	case o.keepExpiry:
		args = append(args, "KEEPTTL")
	}
	return args
}

// deleteArgs is the one place this driver chooses how a key is removed.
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
func (s *Store) deleteArgs(keys ...string) []any {
	args := make([]any, 0, len(keys)+1)
	switch {
	case s.cfg.BlockingDelete:
		args = append(args, "DEL")
	default:
		args = append(args, "UNLINK")
	}
	for _, key := range keys {
		args = append(args, key)
	}
	return args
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

// Get returns the value stored under key.
//
// A missing key is reported through found rather than through err, which is the
// portable contract's most consequential rule and is the one place this client
// library's shape pushes the other way: go-redis answers a miss with a sentinel
// error, so every read here passes through [isMiss] before its error is looked
// at. The bytes belong to the caller: the reply is converted once into a slice
// nothing else holds.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet); err != nil {
		return nil, false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}

	value, err := s.client.Get(ctx, key).Result()
	switch {
	case isMiss(err):
		return nil, false, nil
	case err != nil:
		return nil, false, s.wrap(ctx, iqkvs.OpGet, err, false, true)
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

	value, err := s.client.Get(ctx, key).Result()
	switch {
	case isMiss(err):
		return dst, false, nil
	case err != nil:
		return dst, false, s.wrap(ctx, iqkvs.OpGet, err, false, true)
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
	err := s.write(ctx, setArgs(key, value, setOptions{})...).Err()
	return s.wrap(ctx, iqkvs.OpSet, err, true, true)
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
	err = s.write(ctx, setArgs(key, value, setOptions{expiryMillis: millis})...).Err()
	return s.wrap(ctx, iqkvs.OpSet, err, true, true)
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
	err := s.write(ctx, s.deleteArgs(key)...).Err()
	return s.wrap(ctx, iqkvs.OpDelete, err, true, true)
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
	n, err := s.client.Exists(ctx, key).Result()
	if err != nil {
		return false, s.wrap(ctx, iqkvs.OpExists, err, false, true)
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
	applied, err := s.write(ctx, "PEXPIRE", key, strconv.FormatInt(millis, 10)).Int64()
	if err != nil {
		return false, s.wrap(ctx, iqkvs.OpTouch, err, true, true)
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

	pipe := s.client.Pipeline()
	persist := s.queueWrite(ctx, pipe, "PERSIST", key)
	exists := pipe.Exists(ctx, key)
	// The pipeline's own error is the first of its commands' errors, so it is
	// read off the commands instead: a failure of the whole pipeline is set on
	// every command in it, and a failure of one is set on that one, and both
	// arrive below by the same route.
	replies, _ := pipe.Exec(ctx)
	if len(replies) != 2 {
		// A reply that has lost an item would answer the wrong question, and a
		// driver that indexed it anyway would answer with a panic.
		return false, s.misaligned(iqkvs.OpPersist)
	}
	removed, err := persist.Int64()
	if err != nil {
		return false, s.wrap(ctx, iqkvs.OpPersist, err, true, true)
	}
	if removed > 0 {
		return true, nil
	}
	present, err := exists.Result()
	if err != nil {
		return false, s.wrap(ctx, iqkvs.OpPersist, err, false, true)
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

	value, err := s.write(ctx, "GETEX", key, "PX", strconv.FormatInt(millis, 10)).Text()
	switch {
	case isMiss(err):
		return nil, false, nil
	case err != nil:
		return nil, false, s.wrap(ctx, iqkvs.OpGetAndTouch, err, true, true)
	}
	return []byte(value), true, nil
}

// Expiration returns the expiry state of key.
//
// PTTL answers all three states in one command: minus two for a key that is not
// there, minus one for one that never expires, and otherwise the milliseconds
// left. It is read as the integer the command returns rather than through the
// client library's duration, which encodes the two sentinels as durations of
// minus one and minus two nanoseconds; that is a shape a reader of this code
// would have to know about to see that the comparison below is right.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if err := s.guard(ctx, iqkvs.OpExpiration); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	if err := s.validateKey(iqkvs.OpExpiration, key); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}

	millis, err := s.client.Do(ctx, "PTTL", key).Int64()
	if err != nil {
		return iqkvs.ExpirationInfo{}, s.wrap(ctx, iqkvs.OpExpiration, err, false, true)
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

	err = s.write(ctx, setArgs(key, value, mode)...).Err()
	switch {
	case isMiss(err):
		// The condition did not hold, which SET reports as a nil reply.
		return false, nil
	case err != nil:
		return false, s.wrap(ctx, op, err, true, true)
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

	previous, err := s.write(ctx, setArgs(key, value, setOptions{
		returnPrevious: true,
		expiryMillis:   millis,
		keepExpiry:     o.PreserveTTL && millis == 0,
	})...).Text()
	switch {
	case isMiss(err):
		// There was no previous value. The write happened all the same.
		return nil, false, nil
	case err != nil:
		return nil, false, s.wrap(ctx, iqkvs.OpSwap, err, true, true)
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
	value, err := s.write(ctx, "INCRBY", key, driverutil.FormatCounter(delta)).Int64()
	if err != nil {
		return 0, s.incrementFailure(ctx, err)
	}
	return value, nil
}

// incrementExpiring is the increment that gives the key an expiry if it creates
// it.
func (s *Store) incrementExpiring(ctx context.Context, key string, delta, millis int64) (int64, error) {
	commands, err := s.commit(ctx, iqkvs.OpIncrement, func(pipe redis.Pipeliner) []*redis.Cmd {
		return []*redis.Cmd{
			s.queueWrite(ctx, pipe, setArgs(key, driverutil.FormatCounter(0),
				setOptions{onlyIfAbsent: true, expiryMillis: millis})...),
			s.queueWrite(ctx, pipe, "INCRBY", key, driverutil.FormatCounter(delta)),
		}
	})
	if err != nil {
		return 0, err
	}

	create := commands[0].Err()
	if create != nil && !isMiss(create) {
		return 0, s.partlyApplied(iqkvs.OpIncrement, create)
	}
	value, err := commands[1].Int64()
	switch {
	case err == nil:
		return value, nil
	case create == nil:
		// The counter was created and then not added to, so it stands at zero
		// until its expiry. Calling that a plain refusal would say nothing
		// changed.
		return 0, s.partlyApplied(iqkvs.OpIncrement, err)
	default:
		return 0, s.incrementFailure(ctx, err)
	}
}

// incrementFailure names the server's refusal of an increment portably.
func (s *Store) incrementFailure(ctx context.Context, err error) error {
	if sentinel := counterError(err); sentinel != nil {
		// Both, rather than one of them. The portable sentinel is what a
		// caller branches on, and the server's own error is what they read
		// when they have to know exactly what it said; the error-classification contract requires
		// that errors.As still reach it.
		return driverutil.Invalid(iqkvs.OpIncrement, driverName,
			fmt.Errorf("%w: %w", sentinel, s.cfg.scrub(err)))
	}
	return s.wrap(ctx, iqkvs.OpIncrement, err, true, true)
}
