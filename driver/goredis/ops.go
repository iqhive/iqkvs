package goredis

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/redis/go-redis/v9"
	"iter"
	"sort"
	"strconv"
	"sync"
	"time"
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
	err := s.client.Do(ctx, setArgs(key, value, setOptions{})...).Err()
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
	err = s.client.Do(ctx, setArgs(key, value, setOptions{expiryMillis: millis})...).Err()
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
	err := s.client.Do(ctx, s.deleteArgs(key)...).Err()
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
	applied, err := s.client.Do(ctx, "PEXPIRE", key, strconv.FormatInt(millis, 10)).Int64()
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
	persist := pipe.Persist(ctx, key)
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
	removed, err := persist.Result()
	if err != nil {
		return false, s.wrap(ctx, iqkvs.OpPersist, err, true, true)
	}
	if removed {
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

	value, err := s.client.Do(ctx, "GETEX", key, "PX", strconv.FormatInt(millis, 10)).Text()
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

	err = s.client.Do(ctx, setArgs(key, value, mode)...).Err()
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

	previous, err := s.client.Do(ctx, setArgs(key, value, setOptions{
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
// portable contract says and is the part Redis has no single command for. It is
// done by writing the counter conditionally first: a SET that only takes effect
// when the key is absent both creates the counter and gives it its expiry
// indivisibly, and an existing key falls through to INCRBY, whose expiry is
// untouched.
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
		create := s.client.Do(ctx, setArgs(key,
			driverutil.FormatCounter(delta),
			setOptions{onlyIfAbsent: true, expiryMillis: millis})...).Err()
		switch {
		case create == nil:
			// The key was absent, so this call created it with its expiry and
			// the counter holds exactly the delta.
			return delta, nil
		case !isMiss(create):
			return 0, s.wrap(ctx, iqkvs.OpIncrement, create, true, true)
		}
		// The key was already there, and its expiry is not this call's
		// business. A later increment that refreshed it would make a counter
		// immortal, which is Touch's job and is spelled differently.
	}

	value, err := s.client.IncrBy(ctx, key, delta).Result()
	if err != nil {
		if sentinel := counterError(err); sentinel != nil {
			// Both, rather than one of them. The portable sentinel is what a
			// caller branches on, and the server's own error is what they read
			// when they have to know exactly what it said; the error-classification contract requires
			// that errors.As still reach it.
			return 0, driverutil.Invalid(iqkvs.OpIncrement, driverName,
				fmt.Errorf("%w: %w", sentinel, s.cfg.scrub(err)))
		}
		return 0, s.wrap(ctx, iqkvs.OpIncrement, err, true, true)
	}
	return value, nil
}

// GetMany reads several keys in one operation.
//
// The results come back in the order the keys were given, duplicates included,
// so that a caller can match them to the input by position. A per-key failure
// is in that key's result rather than in the returned error, which covers the
// batch as a whole.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.guard(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}
	for _, key := range keys {
		// A key the published limits refuse is a mistake in the call rather
		// than the failure of one item, and nothing is sent for any of them.
		if err := s.validateKey(iqkvs.OpGetMany, key); err != nil {
			return dst, err
		}
	}
	if len(keys) == 0 {
		return dst, nil
	}

	values, found, errs, err := s.mget(ctx, iqkvs.OpGetMany, keys)
	if err != nil {
		return dst, err
	}
	for i, key := range keys {
		result := iqkvs.GetResult{Key: key, Found: found[i], Err: errs[i]}
		if found[i] {
			result.Value = []byte(values[i])
		}
		dst = append(dst, result)
	}
	return dst, driverutil.CollectBatchErrors(errs)
}

// mget reads a list of keys with MGET, returning one answer per position.
//
// In a cluster the keys are grouped by slot first, because MGET is one command
// and one command reaches one node; the groups are then sent together, so a
// batch spanning twenty nodes costs one round trip's worth of waiting rather
// than twenty. Outside a cluster the grouping is only the split into requests.
//
// The returned error is a failure of the whole call. A failure of one request,
// or of one key within it, is in the per-position errors instead.
func (s *Store) mget(ctx context.Context, op iqkvs.Operation, keys []string) (
	values []string, found []bool, errs []error, err error,
) {
	groups := s.groupBySlot(keys)
	pipe := s.client.Pipeline()
	commands := make([]*redis.SliceCmd, 0, len(groups))
	for _, group := range groups {
		grouped := make([]string, len(group))
		for i, at := range group {
			grouped[i] = keys[at]
		}
		commands = append(commands, pipe.MGet(ctx, grouped...))
	}

	// The pipeline's own error is the first of its commands' errors, so it is
	// read off the commands below instead: a failure of the whole pipeline is
	// set on every command in it and a failure of one is set on that one, and
	// both then reach the caller per key, which is what a batch owes.
	replies, _ := pipe.Exec(ctx)
	if len(replies) != len(groups) {
		return nil, nil, nil, s.misaligned(op)
	}

	values = make([]string, len(keys))
	found = make([]bool, len(keys))
	errs = make([]error, len(keys))
	for i, group := range groups {
		messages, replyErr := commands[i].Result()
		if replyErr != nil {
			// The whole request failed, so every key in it failed. Marking
			// them one at a time is what lets a caller see which half of a
			// cluster answered.
			wrapped := s.wrap(ctx, op, replyErr, false, true)
			for _, at := range group {
				errs[at] = wrapped
			}
			continue
		}
		if len(messages) != len(group) {
			// A reply that has lost or reordered an item would attribute one
			// key's value to another, which is a correctness problem rather
			// than a formatting one.
			wrapped := s.misaligned(op)
			for _, at := range group {
				errs[at] = wrapped
			}
			continue
		}
		for j, at := range group {
			value, ok := mgetValue(messages[j])
			if !ok {
				// The element is the protocol's null, which is a miss, or it
				// is a shape MGET does not produce. Both are reported as the
				// key not being there rather than as a failure: MGET has no
				// per-key error, so anything that is not a value is the
				// absence of one.
				continue
			}
			values[at], found[at] = value, true
		}
	}
	return values, found, errs, nil
}

// mgetValue reads one element of an MGET reply.
//
// The client library hands back the decoded reply rather than a typed result
// per key, so an element is a string for a key that is there and nil for one
// that is not. A driver that asserted the string type would panic on the miss,
// which is the ordinary case.
func mgetValue(element any) (string, bool) {
	switch v := element.(type) {
	case string:
		return v, true
	case []byte:
		return string(v), true
	default:
		return "", false
	}
}

// SetMany writes several keys.
//
// It is not indivisible: [Store.AtomicSetMany] is, and it has rules this does
// not. A batch with no expiries that is already within one scope is one MSET; a
// batch with expiries, or one spanning slots, is the individual writes sent
// together, which costs the same round trip and applies them one at a time.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.guard(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	if err := s.validateItems(iqkvs.OpSetMany, items); err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}

	if chunks, ok := s.msetChunks(items); ok {
		pipe := s.client.Pipeline()
		commands := make([]*redis.Cmd, 0, len(chunks))
		for _, chunk := range chunks {
			args := make([]any, 0, 1+2*(chunk[1]-chunk[0]))
			args = append(args, "MSET")
			for at := chunk[0]; at < chunk[1]; at++ {
				args = append(args, items[at].Key, items[at].Value)
			}
			commands = append(commands, pipe.Do(ctx, args...))
		}
		replies, _ := pipe.Exec(ctx)
		if len(replies) != len(commands) {
			return s.misaligned(iqkvs.OpSetMany)
		}
		errs := make([]error, len(items))
		for i, cmd := range commands {
			if err := cmd.Err(); err != nil {
				// One MSET covers a whole chunk, and a chunk that failed
				// failed for every item in it.
				wrapped := s.wrap(ctx, iqkvs.OpSetMany, err, true, true)
				for at := chunks[i][0]; at < chunks[i][1]; at++ {
					errs[at] = wrapped
				}
			}
		}
		return driverutil.CollectBatchErrors(errs)
	}

	pipe := s.client.Pipeline()
	commands := make([]*redis.Cmd, len(items))
	for i, item := range items {
		// The expiry cannot be refused here, because validateItems has already
		// refused every batch carrying one that would be.
		millis, _ := expiryFor(iqkvs.OpSetMany, item.TTL, false)
		commands[i] = pipe.Do(ctx, setArgs(item.Key, item.Value, setOptions{expiryMillis: millis})...)
	}
	replies, _ := pipe.Exec(ctx)
	if len(replies) != len(commands) {
		return s.misaligned(iqkvs.OpSetMany)
	}
	errs := make([]error, len(items))
	for i, cmd := range commands {
		if err := cmd.Err(); err != nil {
			errs[i] = s.wrap(ctx, iqkvs.OpSetMany, err, true, true)
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// DeleteMany removes several keys.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if err := s.guard(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
	}
	if len(keys) == 0 {
		return nil
	}

	groups := s.groupBySlot(keys)
	pipe := s.client.Pipeline()
	commands := make([]*redis.Cmd, 0, len(groups))
	for _, group := range groups {
		grouped := make([]string, len(group))
		for i, at := range group {
			grouped[i] = keys[at]
		}
		commands = append(commands, pipe.Do(ctx, s.deleteArgs(grouped...)...))
	}

	replies, _ := pipe.Exec(ctx)
	if len(replies) != len(commands) {
		return s.misaligned(iqkvs.OpDeleteMany)
	}
	errs := make([]error, len(keys))
	for i, cmd := range commands {
		if err := cmd.Err(); err != nil {
			wrapped := s.wrap(ctx, iqkvs.OpDeleteMany, err, true, true)
			for _, at := range groups[i] {
				errs[at] = wrapped
			}
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// AtomicSetMany stores every item or none.
//
// The scope within which that holds is the deployment's, which is why a batch
// spanning two hash slots is refused by name rather than split: two batches
// that are each indivisible are not one batch that is. A batch with no expiries
// is one MSET, which Redis applies as a single command; a batch carrying one
// anywhere in it is a transaction, because there is no single command that sets
// several values and their expiries.
//
// An expiry is per item, so a batch may carry one on some items and not on
// others, and the items without one are written without an expiry rather than
// with an expiry of nothing.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.guard(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	if err := s.validateItems(iqkvs.OpSetMany, items); err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	keys := make([]string, len(items))
	expiring := false
	for i, item := range items {
		keys[i] = item.Key
		expiring = expiring || item.TTL > 0
	}
	if err := s.requireOneScope(iqkvs.OpSetMany, keys); err != nil {
		return err
	}

	if !expiring {
		args := make([]any, 0, 1+2*len(items))
		args = append(args, "MSET")
		for _, item := range items {
			args = append(args, item.Key, item.Value)
		}
		err := s.client.Do(ctx, args...).Err()
		return s.wrap(ctx, iqkvs.OpSetMany, err, true, true)
	}
	return s.transaction(ctx, iqkvs.OpSetMany, func(pipe redis.Pipeliner) []*redis.Cmd {
		commands := make([]*redis.Cmd, len(items))
		for i, item := range items {
			// The expiry cannot be refused here, because validateItems has
			// already refused every batch carrying one that would be. Zero
			// means the item has none, and setArgs then writes it without PX:
			// PX takes a positive number of milliseconds, so a batch that sent
			// PX 0 for the items that carry no expiry would be refused whole
			// by the server and write nothing at all.
			millis, _ := expiryFor(iqkvs.OpSetMany, item.TTL, false)
			commands[i] = pipe.Do(ctx, setArgs(item.Key, item.Value, setOptions{expiryMillis: millis})...)
		}
		return commands
	})
}

// AtomicDeleteMany removes every key or none.
//
// One UNLINK over keys in one scope is a single command, so the indivisibility
// is the server's rather than anything this driver arranges.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	if err := s.guard(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
	}
	if len(keys) == 0 {
		return nil
	}
	if err := s.requireOneScope(iqkvs.OpDeleteMany, keys); err != nil {
		return err
	}
	err := s.client.Do(ctx, s.deleteArgs(keys...)...).Err()
	return s.wrap(ctx, iqkvs.OpDeleteMany, err, true, true)
}

// transaction runs commands between MULTI and EXEC.
//
// It is here because there is no single command that writes several values with
// their expiries. The client library's transactional pipeline holds one
// connection for the batch and routes the whole of it to the node that owns the
// keys, which the caller has already been held to being one of.
//
// What the caller is owed afterwards is not "did the pipeline succeed" but
// which of three things happened, because they mean different things to a
// caller who promised their user that every item would be stored or none:
//
//   - the server refused to queue a command, so it discarded the transaction
//     and nothing was applied;
//   - the server discarded the transaction for its own reasons, so nothing was
//     applied;
//   - the server ran the transaction and a command inside it failed, so some
//     items were stored and some were not, and Redis has no rollback.
//
// Only the third is a promise that did not hold, and only the third must be
// reported as a write that took effect. A driver that read the pipeline's own
// error would report all three the same way.
func (s *Store) transaction(
	ctx context.Context, op iqkvs.Operation,
	build func(redis.Pipeliner) []*redis.Cmd,
) error {
	pipe := s.client.TxPipeline()
	commands := build(pipe)
	replies, err := pipe.Exec(ctx)

	switch {
	case errors.Is(err, redis.TxFailedErr):
		// EXEC answered with the protocol's null, which is a transaction the
		// server discarded. Nothing here watches a key, so this is a server
		// doing something this driver did not ask for; nothing was applied
		// either way.
		return driverutil.Wrap(op, driverName, errTransactionDiscarded,
			driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate})
	case redis.HasErrorPrefix(err, "EXECABORT"):
		// A command was refused at queueing time, or EXEC itself was, so the
		// server abandoned the whole transaction. Nothing was applied, which
		// is the one thing the caller needs to know.
		//
		// A command the server would not queue is reported as the refusal it
		// is, whatever it is, as the other Redis driver reports it and as a
		// single write meeting it is: a batch refused for the memory limit is
		// full, one refused for its credentials is invalid, and one refused
		// for a condition that clears is as retryable as the write, with a
		// breaker or a failover looking at the same backend in trouble. EXEC
		// refused itself for a condition that clears is reported the same way,
		// and for anything else as the discarded transaction it is.
		if refusal := refusedWhenQueued(commands); refusal != nil {
			return s.wrap(ctx, op, refusal, true, false)
		}
		if refusedUntilItClears(err.Error()) {
			return s.wrap(ctx, op, err, true, false)
		}
		return driverutil.Wrap(op, driverName,
			fmt.Errorf("%w: %w", errTransactionDiscarded, s.cfg.scrub(err)),
			driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate})
	case err != nil && !errors.As(err, new(redis.Error)):
		// The pipeline never completed, which is a transport failure. Whether
		// the server ran the transaction is exactly what nothing here can say.
		return s.wrap(ctx, op, err, true, true)
	}
	if len(replies) != len(commands) {
		// A reply with a different number of items from the number of queued
		// commands cannot be attributed to them. The server ran EXEC, so the
		// commands ran; which of them took effect is what nothing here can
		// say, and that is what ambiguous means.
		return driverutil.Wrap(op, driverName, errMisalignedReply,
			driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever, Ambiguous: true})
	}

	for _, cmd := range commands {
		itemErr := cmd.Err()
		switch {
		case itemErr == nil:
			continue
		case isMiss(itemErr):
			// A null element is a command that answered "no" rather than one
			// that failed, which is what a conditional write inside a
			// transaction would answer. Nothing built here is conditional, so
			// this is not a failure of the batch.
			continue
		}
		class := classify(itemErr, true, true)
		// The batch promised every item or none and the server applied some of
		// them, so the write took effect whatever else is true of it.
		class.Ambiguous = true
		return driverutil.Wrap(op, driverName,
			fmt.Errorf("%w: %w", errTransactionPartlyApplied, s.cfg.scrub(itemErr)), class)
	}
	return nil
}

// refusedWhenQueued returns the server's refusal of the first command of a
// discarded transaction that it would not queue, or nil where it queued them
// all and refused EXEC itself.
//
// go-redis answers a discarded transaction with EXEC's reply, which says only
// that there were earlier errors when a command was refused as it was queued;
// that command's own refusal is recorded on the command, and every other
// command carries EXEC's reply. The server ran none of them, so a command's
// own error here can only be the refusal to queue it.
func refusedWhenQueued(commands []*redis.Cmd) error {
	for _, cmd := range commands {
		if err := cmd.Err(); err != nil && !redis.HasErrorPrefix(err, "EXECABORT") {
			return err
		}
	}
	return nil
}

// msetChunks returns the chunks a batch can be written as MSET in, and reports
// false when the batch cannot take that form.
//
// MSET carries no expiry and reaches one node, so a batch with an expiry or one
// that spans slots is written a key at a time instead. Both forms are sent
// together, so the difference is in what the server applies at once rather than
// in how long the caller waits.
func (s *Store) msetChunks(items []iqkvs.SetItem) ([][2]int, bool) {
	keys := make([]string, len(items))
	for i, item := range items {
		if item.TTL > 0 {
			return nil, false
		}
		keys[i] = item.Key
	}
	if s.cfg.Cluster && !sameSlot(keys) {
		return nil, false
	}
	return driverutil.Chunk(len(items), s.cfg.MaxKeysPerRequest), true
}

// misaligned reports a pipeline that answered a different number of commands
// from the number it was given.
//
// It cannot happen against a client library that keeps its contract, and it is
// checked because the alternative to checking is a driver that reads past the
// end of a reply slice and panics inside somebody's request handler.
func (s *Store) misaligned(op iqkvs.Operation) error {
	return driverutil.Wrap(op, driverName, errMisalignedReply,
		driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever})
}

// validateItems applies the published limits to a whole batch before anything
// is sent.
func (s *Store) validateItems(op iqkvs.Operation, items []iqkvs.SetItem) error {
	for _, item := range items {
		if err := s.validateWrite(op, item.Key, item.Value); err != nil {
			return err
		}
		if _, err := expiryFor(op, item.TTL, false); err != nil {
			return err
		}
	}
	return nil
}

// Scan yields the entries matching o.
//
// A sequence cannot report an error before iteration begins, so an option this
// store cannot honour is yielded as the first and only element with a non-nil
// error. Refusing rather than ignoring is the whole point: a reverse
// enumeration that silently ran forwards would produce results that look right
// and are not.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		s.enumerate(ctx, o, func(key string, value []byte, found bool) bool {
			if o.Values && !found {
				// The key was in the keyspace when the cursor passed it and
				// its value was gone by the time the values were read, which
				// is one of the ways this backend's enumeration may miss a
				// key. Yielding the key with no value would read as an empty
				// value, which is a different thing and one a caller would act
				// on, so the entry is dropped instead.
				return true
			}
			entry := iqkvs.ScanEntry{Key: key}
			if o.Values {
				entry.Value = value
			}
			return yield(entry, nil)
		}, func(err error) {
			yield(iqkvs.ScanEntry{}, err)
		})
	}
}

// Keys yields only the keys matching o, so that a caller who does not need
// values does not pay for transferring them.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	o.Values = false
	return func(yield func(string, error) bool) {
		s.enumerate(ctx, o, func(key string, _ []byte, _ bool) bool {
			return yield(key, nil)
		}, func(err error) {
			yield("", err)
		})
	}
}

// pager yields one page of keys and the cursor to ask for the next, which is
// what one node's SCAN is from this driver's point of view.
//
// It is a function rather than the command itself so that the walk below can be
// driven by a scripted pager. Everything that makes an enumeration hard is in
// the walk, not in the command: the pages, the bound, the duplicate
// suppression and the early exit. A server whose SCAN answers everything in one
// page, which every in-process Redis does, exercises none of it.
type pager func(ctx context.Context, cursor uint64) (keys []string, next uint64, err error)

// enumerate walks the keyspace once, handing each entry to visit and each
// failure to fail.
//
// It is one walk shared by both sequence shapes because the interesting parts
// are the same: the options this store refuses, the per-node cursors, the
// duplicate suppression and the bound. Writing it twice is how one of the two
// comes to enumerate without a limit.
func (s *Store) enumerate(
	ctx context.Context, o iqkvs.ScanOptions,
	visit func(key string, value []byte, found bool) bool,
	fail func(error),
) {
	if err := s.scanOptions(ctx, o); err != nil {
		fail(err)
		return
	}

	sources, err := s.pagers(ctx, matchPattern(o.Prefix), s.scanCount(o))
	if err != nil {
		fail(err)
		return
	}
	s.walk(ctx, o, sources, visit, fail)
}

// scanCount is the COUNT one SCAN asks for.
//
// Redis reads COUNT as a hint about how much work one call may do rather than
// as a page size, so it decides the number of round trips and not the answer. A
// low value turns an enumeration into many calls and a high one can occupy the
// server for the whole of one, which is why the caller can set it and why there
// is a default rather than nothing.
func (s *Store) scanCount(o iqkvs.ScanOptions) int64 {
	if o.BatchSize > 0 {
		return int64(o.BatchSize)
	}
	return int64(s.cfg.ScanBatchSize)
}

// pagers returns one page source per server holding a copy of the keyspace.
//
// MATCH and COUNT are both applied by the server, which is what the scan
// descriptor's ServerSide means: a prefix scan does not transfer the keys it
// discards.
func (s *Store) pagers(ctx context.Context, pattern string, count int64) ([]pager, error) {
	nodes, err := s.primaries(ctx, iqkvs.OpScan)
	if err != nil {
		return nil, err
	}
	out := make([]pager, 0, len(nodes))
	for _, node := range nodes {
		out = append(out, func(ctx context.Context, cursor uint64) ([]string, uint64, error) {
			keys, next, err := node.Scan(ctx, cursor, pattern, count).Result()
			if err != nil {
				return nil, 0, s.wrap(ctx, iqkvs.OpScan, err, false, true)
			}
			return keys, next, nil
		})
	}
	return out, nil
}

// primaries returns the servers whose keyspaces together hold this store's keys
// exactly once, in a stable order.
//
// Outside a cluster there is one, and it is this store's client: go-redis
// connects a plain client to one address, and a failover client to whichever
// address the sentinels named, so there is no second copy of the keyspace for
// this driver to enumerate twice. That is where this differs from the other
// Redis driver, whose library holds a connection per server it has discovered
// and which therefore has to ask each of them which role it is playing. The
// difference is in how the set is found rather than in what the set is.
//
// Inside a cluster the client library knows the topology and reports the
// masters, which is the same set and is why no ROLE is issued here either. A
// replica holds a copy of its primary's keys, so a per-server command issued to
// all of them would count every key once per copy, enumerate it once per copy,
// and, for the one command here that writes, be refused by the replicas with
// READONLY. None of those is what the caller asked for, and the count is a
// number that looks entirely plausible while being the truth multiplied by the
// replication factor.
//
// The order is the addresses sorted rather than the topology's, so that two
// runs of one enumeration visit the servers in the same order and a test
// comparing them is comparing the store rather than the runtime.
func (s *Store) primaries(ctx context.Context, op iqkvs.Operation) ([]redis.Cmdable, error) {
	cluster, isCluster := s.client.(*redis.ClusterClient)
	if !isCluster {
		return []redis.Cmdable{s.client}, nil
	}

	// ForEachMaster calls its function once per master and does so
	// concurrently, so the collection is guarded. What is collected is a
	// handle rather than a result, because the enumeration below holds a
	// cursor per node across many calls and a callback cannot.
	var (
		mu    sync.Mutex
		found []*redis.Client
	)
	err := cluster.ForEachMaster(ctx, func(_ context.Context, node *redis.Client) error {
		mu.Lock()
		defer mu.Unlock()
		found = append(found, node)
		return nil
	})
	if err != nil {
		return nil, s.wrap(ctx, op, err, false, true)
	}
	sort.Slice(found, func(i, j int) bool {
		return found[i].Options().Addr < found[j].Options().Addr
	})
	out := make([]redis.Cmdable, 0, len(found))
	for _, node := range found {
		out = append(out, node)
	}
	return out, nil
}

// walk drives the page sources to exhaustion, or to the caller's bound.
func (s *Store) walk(
	ctx context.Context, o iqkvs.ScanOptions, sources []pager,
	visit func(key string, value []byte, found bool) bool,
	fail func(error),
) {
	var seen map[string]struct{}
	if o.Dedup {
		// The cost is a key's worth of memory per distinct key yielded, which
		// the descriptor's MayDuplicate makes a caller's choice rather than
		// this driver's.
		seen = make(map[string]struct{})
	}
	yielded := 0

	for _, next := range sources {
		cursor := uint64(0)
		for {
			if err := ctx.Err(); err != nil {
				fail(driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, false)))
				return
			}

			keys, cursor2, err := next(ctx, cursor)
			if err != nil {
				fail(err)
				return
			}
			cursor = cursor2

			if seen != nil {
				keys = suppressSeen(keys, seen)
			}
			if len(keys) > 0 {
				if !s.yieldPage(ctx, o, keys, &yielded, visit, fail) {
					return
				}
			}
			if !o.Unbounded && yielded >= o.Limit {
				return
			}
			if cursor == 0 {
				break
			}
		}
	}
}

// yieldPage hands one page of keys to the consumer, reading their values first
// when the caller asked for them.
//
// It reports false when the enumeration should stop, which is either the
// consumer breaking out or the bound being reached.
func (s *Store) yieldPage(
	ctx context.Context, o iqkvs.ScanOptions, keys []string, yielded *int,
	visit func(key string, value []byte, found bool) bool,
	fail func(error),
) bool {
	if !o.Unbounded && len(keys) > o.Limit-*yielded {
		keys = keys[:o.Limit-*yielded]
	}

	var (
		values []string
		found  []bool
	)
	if o.Values {
		var errs []error
		var err error
		values, found, errs, err = s.mget(ctx, iqkvs.OpScan, keys)
		if err != nil {
			fail(err)
			return false
		}
		if batchErr := driverutil.CollectBatchErrors(errs); batchErr != nil {
			fail(driverutil.Wrap(iqkvs.OpScan, driverName, batchErr,
				driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff}))
			return false
		}
	}

	for i, key := range keys {
		var (
			value []byte
			ok    bool
		)
		if o.Values && found[i] {
			value, ok = []byte(values[i]), true
		}
		if !visit(key, value, ok) {
			return false
		}
		*yielded++
	}
	return true
}

// suppressSeen removes the keys this enumeration has already yielded.
func suppressSeen(keys []string, seen map[string]struct{}) []string {
	out := keys[:0]
	for _, key := range keys {
		if _, already := seen[key]; already {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, key)
	}
	return out
}

// scanOptions refuses the enumerations this store cannot perform.
//
// Each refusal is a capability this driver does not claim, and refusing by name
// is the explicit-capability rule from the other end: a store that quietly ignored Reverse
// would answer a question that was never asked.
func (s *Store) scanOptions(ctx context.Context, o iqkvs.ScanOptions) error {
	if err := s.guard(ctx, iqkvs.OpScan); err != nil {
		return err
	}
	if err := o.Validate(); err != nil {
		return err
	}
	switch {
	case o.Direction == iqkvs.Reverse:
		return unsupportedScan(errNoOrderedScan)
	case o.Start != "" || o.End != "":
		return unsupportedScan(errNoRangeScan)
	case o.Consistent:
		return unsupportedScan(errNoConsistentScan)
	case o.Cursor != "":
		return unsupportedScan(errNoResumableScan)
	}
	if o.Prefix != "" {
		// An empty prefix means the whole scope rather than the empty key, so
		// only a prefix somebody wrote is held to the key rules.
		return s.validateKey(iqkvs.OpScan, o.Prefix)
	}
	return nil
}

// Len returns the number of entries, which is DBSIZE summed over the primaries.
//
// It is an estimate rather than an exact count, which is why the descriptor
// does not claim an exact length: DBSIZE counts the keys the server still holds,
// including ones whose expiry has passed and which it has not yet reclaimed.
func (s *Store) Len(ctx context.Context) (int64, error) {
	if err := s.guard(ctx, iqkvs.OpLen); err != nil {
		return 0, err
	}
	nodes, err := s.primaries(ctx, iqkvs.OpLen)
	if err != nil {
		return 0, err
	}
	var total int64
	for _, node := range nodes {
		n, err := node.DBSize(ctx).Result()
		if err != nil {
			return 0, s.wrap(ctx, iqkvs.OpLen, err, false, true)
		}
		total += n
	}
	return total, nil
}

// Bytes returns the documented unknown.
//
// Redis can report how much memory the server is using and not how much this
// store's scope is using, and reporting the server's figure would be reporting
// somebody else's number. Minus one says so; the descriptor reports the
// capability as unknown so that a caller who must have a byte count is refused
// rather than given one that is always the same.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	if err := s.guard(ctx, iqkvs.OpBytes); err != nil {
		return -1, err
	}
	return -1, nil
}

// DeletePrefix removes every key beginning with prefix.
//
// It is the scoped removal this driver has, and the reason it has no Clear.
// This store's scope is the database it selected, which it shares with whatever
// else the operator put there, so a Clear would remove keys this store never
// wrote; the portable contract for one is that it removes what the store is
// responsible for. A prefix is a scope that exists, it is what the namespace
// wrapper clears itself by, and emptying the whole database is [Store.FlushDB],
// which is named after the command and refused unless Config.AllowFlush permits
// it.
//
// An empty prefix is refused for the same reason: it matches every key, so it
// is the database rather than a scope within it.
//
// The keys are removed in batches as they are found rather than collected
// first, because collecting first turns removing a large prefix into holding
// all of it in memory.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	if err := s.guard(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	if prefix == "" {
		return driverutil.Invalid(iqkvs.OpDelete, driverName, errUnscopedDelete)
	}

	batch := make([]string, 0, s.cfg.MaxKeysPerRequest)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := s.DeleteMany(ctx, batch)
		batch = batch[:0]
		return err
	}

	for key, err := range s.Keys(ctx, iqkvs.ScanOptions{Prefix: prefix, Unbounded: true}) {
		if err != nil {
			return err
		}
		batch = append(batch, key)
		if len(batch) < cap(batch) {
			continue
		}
		if err := flush(); err != nil {
			return err
		}
	}
	return flush()
}

// FlushDB empties the whole database in one command.
//
// It is named after the command it issues rather than after the portable
// operation, because what it empties is the database and not a scope within it:
// every key it holds goes, including the ones this store did not write. That is
// why this driver has no Clear, and why this is refused unless the
// configuration says otherwise in a line a reviewer can see.
//
// Its errors name the clear operation, because that is the portable name for
// removing everything in a scope and this removes everything in the widest one
// there is. What this driver does not have is the Clear method, not the idea.
func (s *Store) FlushDB(ctx context.Context) error {
	if err := s.guard(ctx, iqkvs.OpClear); err != nil {
		return err
	}
	if !s.cfg.AllowFlush {
		return driverutil.Invalid(iqkvs.OpClear, driverName, errFlushNotAllowed)
	}
	// The primaries, because a replica refuses a write with READONLY and
	// empties itself when its primary tells it to.
	nodes, err := s.primaries(ctx, iqkvs.OpClear)
	if err != nil {
		return err
	}
	for _, node := range nodes {
		if err := node.FlushDB(ctx).Err(); err != nil {
			return s.wrap(ctx, iqkvs.OpClear, err, true, true)
		}
	}
	return nil
}

// NewIterator returns a cursor-shaped enumeration over the entries matching o.
//
// Both shapes ship because both have real users, and this one can do what a
// sequence cannot: refuse an invalid option before the enumeration starts,
// rather than yielding the refusal as the first element. The enumeration behind
// it is the same one Scan runs, so the two cannot disagree about what this
// backend enumerates.
//
// The iterator holds a goroutine driving the sequence, so it must be closed
// even when the enumeration ran to completion.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := s.scanOptions(ctx, o); err != nil {
		return nil, err
	}
	return iqkvs.IterSeq(s.Scan(ctx, o)), nil
}
