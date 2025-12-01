package redis

import (
	"context"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/redis/rueidis"
	"iter"
	"sort"
	"strconv"
	"strings"
	"time"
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
// command, and the driver contract's client-side cache applies to that read rather than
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
		create := s.client.Do(ctx, s.setCommand(key,
			driverutil.FormatCounter(delta),
			setOptions{onlyIfAbsent: true, expiryMillis: millis})).Error()
		switch {
		case create == nil:
			// The key was absent, so this call created it with its expiry and
			// the counter holds exactly the delta.
			return delta, nil
		case !isMiss(create):
			return 0, s.wrap(iqkvs.OpIncrement, create, true, true)
		}
		// The key was already there, and its expiry is not this call's
		// business. A later increment that refreshed it would make a counter
		// immortal, which is Touch's job and is spelled differently.
	}

	value, err := s.client.Do(ctx,
		s.client.B().Incrby().Key(key).Increment(delta).Build()).AsInt64()
	if err != nil {
		if sentinel := counterError(err); sentinel != nil {
			// Both, rather than one of them. The portable sentinel is what a
			// caller branches on, and the server's own error is what they read
			// when they have to know exactly what it said; the error-classification contract requires
			// that errors.As still reach it, and replacing it here was the one
			// path in this driver where it could not.
			return 0, driverutil.Invalid(iqkvs.OpIncrement, driverName,
				fmt.Errorf("%w: %w", sentinel, s.cfg.scrub(err)))
		}
		return 0, s.wrap(iqkvs.OpIncrement, err, true, true)
	}
	return value, nil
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
	commands := make([]rueidis.Completed, 0, len(groups))
	for _, group := range groups {
		grouped := make([]string, len(group))
		for i, at := range group {
			grouped[i] = keys[at]
		}
		commands = append(commands, s.client.B().Mget().Key(grouped...).Build())
	}

	replies := s.client.DoMulti(ctx, commands...)
	if len(replies) != len(groups) {
		return nil, nil, nil, s.misaligned(op)
	}

	values = make([]string, len(keys))
	found = make([]bool, len(keys))
	errs = make([]error, len(keys))
	for i, group := range groups {
		messages, replyErr := replies[i].ToArray()
		if replyErr != nil {
			// The whole request failed, so every key in it failed. Marking
			// them one at a time is what lets a caller see which half of a
			// cluster answered.
			wrapped := s.wrap(op, replyErr, false, true)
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
			value, itemErr := messages[j].ToString()
			switch {
			case isMiss(itemErr):
			case itemErr != nil:
				errs[at] = s.wrap(op, itemErr, false, true)
			default:
				values[at], found[at] = value, true
			}
		}
	}
	return values, found, errs, nil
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

	if commands, ok := s.msetCommands(items); ok {
		replies := s.client.DoMulti(ctx, commands...)
		if len(replies) != len(commands) {
			return s.misaligned(iqkvs.OpSetMany)
		}
		errs := make([]error, len(items))
		for i, reply := range replies {
			if err := reply.Error(); err != nil {
				// One MSET covers a whole chunk, and a chunk that failed
				// failed for every item in it.
				wrapped := s.wrap(iqkvs.OpSetMany, err, true, true)
				for _, at := range s.chunkRange(len(items), i) {
					errs[at] = wrapped
				}
			}
		}
		return driverutil.CollectBatchErrors(errs)
	}

	commands := make([]rueidis.Completed, len(items))
	for i, item := range items {
		// The expiry cannot be refused here, because validateItems has already
		// refused every batch carrying one that would be.
		millis, _ := expiryFor(iqkvs.OpSetMany, item.TTL, false)
		commands[i] = s.setCommand(item.Key, item.Value, setOptions{expiryMillis: millis})
	}
	replies := s.client.DoMulti(ctx, commands...)
	if len(replies) != len(commands) {
		return s.misaligned(iqkvs.OpSetMany)
	}
	errs := make([]error, len(items))
	for i, reply := range replies {
		if err := reply.Error(); err != nil {
			errs[i] = s.wrap(iqkvs.OpSetMany, err, true, true)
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
	commands := make([]rueidis.Completed, 0, len(groups))
	for _, group := range groups {
		grouped := make([]string, len(group))
		for i, at := range group {
			grouped[i] = keys[at]
		}
		commands = append(commands, s.deleteCommand(grouped...))
	}

	replies := s.client.DoMulti(ctx, commands...)
	if len(replies) != len(commands) {
		return s.misaligned(iqkvs.OpDeleteMany)
	}
	errs := make([]error, len(keys))
	for i, reply := range replies {
		if err := reply.Error(); err != nil {
			wrapped := s.wrap(iqkvs.OpDeleteMany, err, true, true)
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
		pairs := s.client.B().Mset().KeyValue()
		for _, item := range items {
			pairs = pairs.KeyValue(item.Key, rueidis.BinaryString(item.Value))
		}
		err := s.client.Do(ctx, pairs.Build()).Error()
		return s.wrap(iqkvs.OpSetMany, err, true, true)
	}
	return s.transaction(ctx, iqkvs.OpSetMany, keys[0], func(c rueidis.DedicatedClient) []rueidis.Completed {
		commands := make([]rueidis.Completed, len(items))
		for i, item := range items {
			// The expiry cannot be refused here, because validateItems has
			// already refused every batch carrying one that would be. Zero
			// means the item has none, and setCommandOn then writes it without
			// PX: PX takes a positive number of milliseconds, so a batch that
			// sent PX 0 for the items that carry no expiry would be refused
			// whole by the server and write nothing at all.
			millis, _ := expiryFor(iqkvs.OpSetMany, item.TTL, false)
			commands[i] = setCommandOn(c.B(), item.Key, item.Value, setOptions{expiryMillis: millis})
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
	err := s.client.Do(ctx, s.deleteCommand(keys...)).Error()
	return s.wrap(iqkvs.OpDeleteMany, err, true, true)
}

// transaction runs commands between MULTI and EXEC on a connection nobody else
// is using.
//
// It is the only place this driver holds a connection to itself, and it is here
// because there is no single command that writes several values with their
// expiries. The connection comes from the pool the configuration sizes, and the
// slot is set on MULTI so that a cluster sends the whole transaction to the node
// that owns the keys, which the caller has already been held to being one of.
func (s *Store) transaction(
	ctx context.Context, op iqkvs.Operation, slotKey string,
	build func(rueidis.DedicatedClient) []rueidis.Completed,
) error {
	var failure error
	err := s.client.Dedicated(func(c rueidis.DedicatedClient) error {
		commands := build(c)
		batch := make([]rueidis.Completed, 0, len(commands)+2)
		batch = append(batch, c.B().Multi().Build().SetSlot(slotKey))
		batch = append(batch, commands...)
		batch = append(batch, c.B().Exec().Build().SetSlot(slotKey))

		replies := c.DoMulti(ctx, batch...)
		if len(replies) != len(batch) {
			failure = s.misaligned(op)
			return nil
		}
		// Everything before EXEC is the queuing. A command the server would
		// not even queue discards the whole transaction, so nothing was
		// applied, which is what the caller needs to know.
		for _, reply := range replies[:len(replies)-1] {
			if replyErr := reply.Error(); replyErr != nil {
				failure = s.wrap(op, replyErr, true, false)
				return nil
			}
		}
		// EXEC's reply is read by itself, because its own error, its absence
		// and its contents each mean something different.
		failure = s.executed(op, len(commands), replies[len(replies)-1])
		return nil
	})
	if err != nil {
		return s.wrap(op, err, true, true)
	}
	return failure
}

// executed reads what happened inside the transaction, rather than what
// happened to it.
//
// EXEC answers with one reply per queued command, and a command that was queued
// successfully can still fail when it runs: the server rejects a write at its
// memory limit, and it re-checks the access control list, so a rule changed
// between MULTI and EXEC refuses one command of the batch and not the call. In
// both cases EXEC itself succeeds, so a driver that read only EXEC's own reply
// reports that every item was stored while some of them were not. That is the
// exact failure this driver refuses to implement Txn over, and an indivisible
// batch has the same exposure.
//
// There is nothing to undo. Redis applied what it applied, so what is owed to
// the caller is the truth: an error saying the promise did not hold, carrying
// the server's own refusal and marked as a write that took effect, which is
// what stops anything above from treating it as a write that certainly did not.
func (s *Store) executed(op iqkvs.Operation, commands int, exec rueidis.RedisResult) error {
	results, err := exec.ToArray()
	switch {
	case isMiss(err):
		// A null EXEC is a transaction the server discarded, which happens
		// where a watched key changed. Nothing here watches, so this is a
		// server doing something this driver did not ask for; nothing was
		// applied either way.
		return driverutil.Wrap(op, driverName, errTransactionDiscarded,
			driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate})
	case err != nil:
		return s.wrap(op, err, true, true)
	case len(results) != commands:
		// A reply with a different number of items from the number of queued
		// commands cannot be attributed to them. The server ran EXEC, so the
		// commands ran; which of them took effect is what nothing here can
		// say, and that is what ambiguous means.
		return driverutil.Wrap(op, driverName, errMisalignedReply,
			driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever, Ambiguous: true})
	}

	for i := range results {
		itemErr := results[i].Error()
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

// groupBySlot returns the positions of the keys, grouped so that every group
// can be one command and no group is larger than one request carries.
//
// Outside a cluster there is one group per chunk, because one server owns every
// key. Inside one there is a group per slot, because a command reaches the node
// that owns its keys and a command whose keys are on two nodes reaches neither.
func (s *Store) groupBySlot(keys []string) [][]int {
	limit := s.cfg.MaxKeysPerRequest
	if !s.cfg.Cluster {
		chunks := driverutil.Chunk(len(keys), limit)
		groups := make([][]int, 0, len(chunks))
		for _, chunk := range chunks {
			group := make([]int, 0, chunk[1]-chunk[0])
			for at := chunk[0]; at < chunk[1]; at++ {
				group = append(group, at)
			}
			groups = append(groups, group)
		}
		return groups
	}

	bySlot := make(map[uint16][]int, len(keys))
	order := make([]uint16, 0, len(keys))
	for at, key := range keys {
		slot := slotOf(key)
		if _, seen := bySlot[slot]; !seen {
			order = append(order, slot)
		}
		bySlot[slot] = append(bySlot[slot], at)
	}

	var groups [][]int
	for _, slot := range order {
		positions := bySlot[slot]
		for _, chunk := range driverutil.Chunk(len(positions), limit) {
			groups = append(groups, positions[chunk[0]:chunk[1]])
		}
	}
	return groups
}

// msetCommands builds the MSET form of a batch, and reports false when the
// batch cannot take it.
//
// MSET carries no expiry and reaches one node, so a batch with an expiry or one
// that spans slots is written a key at a time instead. Both forms are sent
// together, so the difference is in what the server applies at once rather than
// in how long the caller waits.
func (s *Store) msetCommands(items []iqkvs.SetItem) ([]rueidis.Completed, bool) {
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

	chunks := driverutil.Chunk(len(items), s.cfg.MaxKeysPerRequest)
	commands := make([]rueidis.Completed, 0, len(chunks))
	for _, chunk := range chunks {
		pairs := s.client.B().Mset().KeyValue()
		for at := chunk[0]; at < chunk[1]; at++ {
			pairs = pairs.KeyValue(items[at].Key, rueidis.BinaryString(items[at].Value))
		}
		commands = append(commands, pairs.Build())
	}
	return commands, true
}

// chunkRange returns the positions one chunk of a batch covers, so that a
// failure of the request can be attributed to every item that was in it.
func (s *Store) chunkRange(total, chunk int) []int {
	chunks := driverutil.Chunk(total, s.cfg.MaxKeysPerRequest)
	if chunk < 0 || chunk >= len(chunks) {
		return nil
	}
	out := make([]int, 0, chunks[chunk][1]-chunks[chunk][0])
	for at := chunks[chunk][0]; at < chunks[chunk][1]; at++ {
		out = append(out, at)
	}
	return out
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

// scanCommand builds one node's SCAN.
//
// MATCH and COUNT are both applied by the server, which is what the scan
// descriptor's ServerSide means: a prefix scan does not transfer the keys it
// discards.
func (s *Store) scanCommand(node rueidis.Client, pattern string, cursor uint64, count int64) rueidis.Completed {
	return node.B().Scan().Cursor(cursor).Match(pattern).Count(count).Build()
}

// pagers returns one page source per server holding a copy of the keyspace.
//
// A cluster is enumerated server by server, because a cursor belongs to the
// server that issued it, and the servers are the primaries rather than every
// connection the client library holds: a replica answers SCAN with its master's
// keys, so a source per replica would yield every key again.
func (s *Store) pagers(ctx context.Context, pattern string, count int64) ([]pager, error) {
	nodes, err := s.primaries(ctx, iqkvs.OpScan)
	if err != nil {
		return nil, err
	}
	out := make([]pager, 0, len(nodes))
	for _, node := range nodes {
		out = append(out, func(ctx context.Context, cursor uint64) ([]string, uint64, error) {
			page, err := node.Do(ctx, s.scanCommand(node, pattern, cursor, count)).AsScanEntry()
			if err != nil {
				return nil, 0, s.wrap(iqkvs.OpScan, err, false, true)
			}
			return page.Elements, page.Cursor, nil
		})
	}
	return out, nil
}

// primaries returns the servers whose keyspaces together hold this store's keys
// exactly once, in a stable order.
//
// The client library's node set is every connection it holds, which on a
// cluster, and on a replicated deployment read through replicas, is the
// primaries and their replicas together. A replica holds a copy of its
// primary's keys, so a per-server command issued to all of them counts every
// key once per copy, enumerates it once per copy, and, for the one command here
// that writes, is refused by the replicas with READONLY. None of those is what
// the caller asked for, and the count is a number that looks entirely plausible
// while being the truth multiplied by the replication factor.
//
// Which connection is which is not something the client library reports: it
// deliberately keeps no role on a connection, because one server can hold both
// roles at once. So the servers are asked. A deployment the library gives one
// connection to is one server whatever role it is playing, its keys are held
// nowhere else this store can see, and nothing is asked at all.
//
// A server that will not say which it is fails the operation rather than being
// guessed at. Counting it would over-count and dropping it would under-count,
// and a number that is wrong while looking right is the failure this driver is
// written to avoid.
//
// The order is the addresses sorted rather than the map's, so that two runs of
// one enumeration visit the servers in the same order and a test comparing them
// is comparing the store rather than the runtime.
func (s *Store) primaries(ctx context.Context, op iqkvs.Operation) ([]rueidis.Client, error) {
	held := s.client.Nodes()
	addresses := make([]string, 0, len(held))
	for address := range held {
		addresses = append(addresses, address)
	}
	sort.Strings(addresses)

	all := make([]rueidis.Client, 0, len(addresses))
	for _, address := range addresses {
		if client := held[address]; client != nil {
			all = append(all, client)
		}
	}
	if len(all) < 2 {
		return all, nil
	}

	out := make([]rueidis.Client, 0, len(all))
	for _, client := range all {
		replica, err := isReplica(ctx, client)
		if err != nil {
			return nil, s.wrap(op, err, false, true)
		}
		if !replica {
			out = append(out, client)
		}
	}
	return out, nil
}

// isReplica asks one server which role it is playing.
//
// ROLE is read-only, it is answered by every server in this driver's version
// window, and the role is its first element. A reply whose shape is not the
// documented one is read as a primary, because dropping a server whose keys
// nobody else holds loses them from every enumeration.
func isReplica(ctx context.Context, client rueidis.Client) (bool, error) {
	reply, err := client.Do(ctx, client.B().Role().Build()).ToArray()
	if err != nil {
		return false, err
	}
	if len(reply) == 0 {
		return false, nil
	}
	role, err := reply[0].ToString()
	if err != nil {
		return false, err
	}
	// Both spellings are accepted: "slave" is what the command answers and what
	// the protocol documents, and "replica" is the word every other part of the
	// server has moved to.
	return strings.EqualFold(role, "slave") || strings.EqualFold(role, "replica"), nil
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
// The primaries rather than every server the client library is connected to,
// because a replica answers DBSIZE with a copy of its primary's keyspace and
// adding that in would multiply the answer by the replication factor.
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
		n, err := node.Do(ctx, node.B().Dbsize().Build()).AsInt64()
		if err != nil {
			return 0, s.wrap(iqkvs.OpLen, err, false, true)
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
		if err := node.Do(ctx, node.B().Flushdb().Build()).Error(); err != nil {
			return s.wrap(iqkvs.OpClear, err, true, true)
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

// hashSlots is how many slots a Redis cluster divides its key space into.
const hashSlots = 16384

// slotOf returns the cluster slot a key belongs to.
//
// It is computed here rather than taken from the client library because the
// library's own function is not exported, and because this driver has to refuse
// a cross-slot batch before it builds the command: the library's builder panics
// on a batch that spans slots, so a driver that asked it would learn the answer
// by crashing.
//
// The rule is the cluster design's. A key containing a non-empty run
// between the first "{" and the next "}" is hashed on that run alone, which is
// how a caller puts two keys in one slot deliberately; anything else is hashed
// whole.
func slotOf(key string) uint16 {
	_, rest, tagged := strings.Cut(key, "{")
	if !tagged {
		return crc16(key) % hashSlots
	}
	tag, _, closed := strings.Cut(rest, "}")
	if !closed || tag == "" {
		// No closing brace, or an empty tag. Both hash the whole key, which is
		// what keeps "{}" and "{" from all landing in one slot.
		return crc16(key) % hashSlots
	}
	return crc16(tag) % hashSlots
}

// crc16 is the XMODEM cyclic redundancy check the cluster design names.
//
// It is computed a bit at a time rather than from a lookup table, because a
// package-level table is forbidden here and building one per call would cost
// more than the eight shifts a byte costs. A key is short, and this runs once
// per key in a batch rather than once per byte of a value.
func crc16(s string) uint16 {
	var crc uint16
	for i := range len(s) {
		crc ^= uint16(s[i]) << 8
		for range 8 {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
				continue
			}
			crc <<= 1
		}
	}
	return crc
}

// sameSlot reports whether every key belongs to one slot, and is what an
// indivisible multi-key write is allowed over.
func sameSlot(keys []string) bool {
	if len(keys) < 2 {
		return true
	}
	first := slotOf(keys[0])
	for _, key := range keys[1:] {
		if slotOf(key) != first {
			return false
		}
	}
	return true
}

// requireOneScope refuses a multi-key write that cannot be indivisible.
//
// The scope is the deployment's. A cluster commits a command within one hash
// slot and nothing wider, so a batch that spans two is refused by name rather
// than split into two batches that are each atomic and together are not. On one
// server the scope is the database, and every key is in it.
//
// The error names the rule and not the keys. A caller who meant the batch to be
// indivisible fixes it by giving the keys a common hash tag, and a caller who
// did not means SetMany, which has no such rule.
func (s *Store) requireOneScope(op iqkvs.Operation, keys []string) error {
	if !s.cfg.Cluster || sameSlot(keys) {
		return nil
	}
	return driverutil.Invalid(op, driverName,
		errCrossSlot)
}

// errCrossSlot reports an indivisible batch whose keys are not in one slot.
var errCrossSlot = &crossSlotError{}

// crossSlotError is the refusal of a cross-slot atomic batch.
//
// It is a type rather than a wrapped sentinel so that a caller can find it with
// errors.As and tell it from every other invalid argument, which matters
// because it is the one that a hash tag fixes.
type crossSlotError struct{}

// Error names the rule and carries no key, because the error reaches a log and
// a key is the caller's data.
func (*crossSlotError) Error() string {
	return "redis: the keys of an indivisible batch are not in one hash slot; a cluster commits a command within one slot, so give the keys a common {tag} or use the batch that is not indivisible"
}

// Unwrap makes the refusal recognisable as a caller mistake.
func (*crossSlotError) Unwrap() error { return iqkvs.ErrInvalidArgument }

// globEscape turns a literal prefix into a pattern that matches it and nothing
// else.
//
// MATCH takes a glob, and a caller's prefix is not one. A prefix containing "*"
// would otherwise enumerate half the keyspace, and one containing "[" would
// either match nothing or fail, which is worse than either: it looks like an
// empty namespace.
func globEscape(literal string) string {
	if !strings.ContainsAny(literal, `*?[]\`) {
		return literal
	}
	var b strings.Builder
	b.Grow(len(literal) + 8)
	for i := range len(literal) {
		switch c := literal[i]; c {
		case '*', '?', '[', ']', '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// matchPattern is the MATCH argument for an enumeration of one prefix.
func matchPattern(prefix string) string { return globEscape(prefix) + "*" }
