package memcached

import (
	"context"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// counterOutcome is what one attempt at the server's own arithmetic came to.
//
// Four answers rather than an error and a boolean, because three of them are
// answers the next step differs on: a key that is not there is added, a
// creation that lost a race is incremented instead, and a value the server will
// not add to is a different mechanism entirely.
type counterOutcome uint8

// The outcomes of one arithmetic attempt.
const (
	// counterDone is the server having done the arithmetic.
	counterDone counterOutcome = iota
	// counterAbsent is the key not being there, on a protocol that cannot
	// create it in the same command.
	counterAbsent
	// counterRaced is a creating command that did not create, which is another
	// caller having got there first.
	counterRaced
	// counterNotNumeric is a stored value the server will not add to, which is
	// a counter this driver wrote as a negative number or something another
	// client put there.
	counterNotNumeric
)

// Increment adds delta to the value under key and returns the result.
//
// memcached's own arithmetic answers only part of what the portable counter
// asks for, and both gaps are section 7's rather than this driver's
// invention. The server's counters are unsigned and its decrement floors at
// zero instead of going negative, and its increment refuses a key that is not
// there. So the capability is emulated on all four variants, strongly: every
// path below is either one atomic command at the server or a compare-and-swap
// loop that loses rather than overwrites.
//
// A missing key starts at zero, which means the first increment must create the
// key with the delta as its value. Two of the four protocols do that in one
// command, through an initial value and an expiry that apply only on a miss;
// the other two add the key, and a caller who lost that race increments what
// the winner created rather than retrying a read-modify-write, which is what
// keeps a contended counter to one atomic command per caller.
//
// ttl applies only when this call creates the key, which is the portable
// contract: refreshing an expiry on every increment is Touch and is spelled
// differently.
func (s *store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := s.guard(ctx, iqkvs.OpIncrement); err != nil {
		return 0, err
	}
	if err := s.validateKey(iqkvs.OpIncrement, key); err != nil {
		return 0, err
	}
	expiry, err := s.expiry(iqkvs.OpIncrement, ttl)
	if err != nil {
		return 0, err
	}

	encoded := s.encodeKey(key)
	if delta < 0 {
		// The server's decrement floors at zero rather than going negative, so
		// there is nothing here it can do.
		return s.incrementByLoop(ctx, encoded, delta, expiry)
	}

	for range counterAttempts {
		value, outcome, err := s.incrementUp(ctx, encoded, uint64(delta), expiry)
		switch {
		case err != nil:
			return 0, err
		case outcome == counterDone:
			return value, nil
		case outcome == counterNotNumeric:
			// The stored value is not one the server will add to: a counter
			// this driver wrote as a negative number, or something another
			// client put there. The loop below reads it and decides, rather
			// than guessing.
			return s.incrementByLoop(ctx, encoded, delta, expiry)
		case outcome == counterRaced:
			// Another caller created it in the same moment. Round again and
			// add to theirs.
			continue
		}

		created, err := s.addCounter(ctx, encoded, delta, expiry)
		if err != nil {
			return 0, err
		}
		if created {
			return delta, nil
		}
		// Somebody else created it first, so the next turn round is an
		// ordinary increment of what they created. That is the whole reason
		// this is a loop over the server's own arithmetic rather than a
		// read-modify-write: a contended counter costs one atomic command per
		// caller either way, and the other way costs a retry per collision.
	}
	return 0, driverutil.Wrap(iqkvs.OpIncrement, driverName, iqkvs.ErrConflict,
		driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryBackoff})
}

// addCounter creates a counter holding its first value.
//
// It is the creating half of the emulated counter for the two protocols that
// cannot create one in the same command as the arithmetic. The add is atomic at
// the server, so a caller who loses it has lost to somebody who created the
// same counter, which is a retry rather than a failure.
func (s *store) addCounter(ctx context.Context, key string, delta, expiry int64) (bool, error) {
	out, err := s.tr.write(ctx, writeRequest{
		key:    key,
		value:  driverutil.FormatCounter(delta),
		expiry: expiry,
		mode:   modeAdd,
	})
	if err != nil {
		return false, s.wrap(iqkvs.OpIncrement, err, true)
	}
	return out.result == writeStored, nil
}

// incrementUp performs the native, unsigned half of the counter.
func (s *store) incrementUp(ctx context.Context, key string, delta uint64, expiry int64) (int64, counterOutcome, error) {
	create := s.tr.features().counterCreate
	value, found, err := s.tr.counter(ctx, counterRequest{
		key:     key,
		delta:   delta,
		create:  create,
		initial: delta,
		expiry:  expiry,
	})
	switch {
	case isNotNumeric(err):
		return 0, counterNotNumeric, nil
	case err != nil:
		return 0, counterDone, s.wrap(iqkvs.OpIncrement, err, true)
	case !found && create:
		return 0, counterRaced, nil
	case !found:
		return 0, counterAbsent, nil
	case delta > 0 && value < delta:
		// The server's addition is unsigned and wraps at two to the
		// sixty-fourth, so a stored value near the top plus this delta came
		// back as a small number rather than as a large one. That is an
		// overflow whichever way the value is read, and it is invisible in the
		// reply: nothing in it says the arithmetic went round. The test is the
		// arithmetic's own, and it is exact rather than a heuristic. Without a
		// wrap the sum is at least the delta, because the stored value cannot
		// be negative; with one it is the sum less two to the sixty-fourth,
		// which is below the delta because the stored value is below that same
		// bound. So a post-add value below the delta is a wrap and nothing
		// else.
		s.undoWrap(ctx, key, delta)
		return 0, counterDone, driverutil.Invalid(iqkvs.OpIncrement, driverName, iqkvs.ErrOverflow)
	case value > maxCounter:
		// The other shape of the same overflow, and the one that does not go
		// round. memcached counts to sixty-four unsigned bits and the portable
		// counter is signed, so a sum that stayed below the unsigned bound and
		// rose above the signed one is still a value this driver cannot
		// report. Saying so is better than wrapping it into a large negative
		// number, which is the sort of thing that is noticed a long time
		// later.
		//
		// The addition has already happened at the server, and section 7 says
		// an overflow leaves the value alone, so it is taken back with the
		// matching decrement. It is a compensation rather than a rollback:
		// another client reading between the two sees the overflowed value, and
		// there is no way to do better against a backend whose arithmetic
		// cannot be conditioned on a range. The decrement itself is exact,
		// because the value is above the signed maximum and therefore far above
		// the delta, so it cannot reach the floor at zero that makes
		// memcached's decrement lossy.
		s.undoOverflow(ctx, key, delta)
		return 0, counterDone, driverutil.Invalid(iqkvs.OpIncrement, driverName, iqkvs.ErrOverflow)
	default:
		return int64(value), counterDone, nil
	}
}

// undoOverflow takes back an increment that carried a counter out of the range
// this driver can report.
//
// Its failure is deliberately not reported. What the caller asked about is the
// increment, which did not succeed, and an error about the compensation would
// replace [iqkvs.ErrOverflow] with something they cannot act on. A compensation
// that failed leaves the counter above the signed maximum, where the next
// increment reads it, fails to parse it as a counter and reports it as a value
// that is not an integer, which is the truth about what is stored.
func (s *store) undoOverflow(ctx context.Context, key string, delta uint64) {
	_, _, _ = s.tr.counter(ctx, counterRequest{key: key, delta: delta, down: true})
}

// undoWrap takes back an increment that carried a counter past the unsigned
// maximum and round to a small number.
//
// The compensation is another increment rather than a decrement, and the reason
// is the arithmetic that caused the overflow. The addition wraps, which is how
// the value came back below the delta, so adding the delta's two's complement
// wraps it round once more and lands on exactly the value that was there
// before. A decrement could not: memcached's subtraction floors at zero rather
// than borrowing, so taking a delta larger than the value now stored would
// leave a zero where a large number had been, which is the loss this exists to
// prevent.
//
// Its failure is not reported, for the reason [store.undoOverflow] gives: what
// the caller asked about is the increment, which did not succeed.
func (s *store) undoWrap(ctx context.Context, key string, delta uint64) {
	_, _, _ = s.tr.counter(ctx, counterRequest{key: key, delta: ^delta + 1})
}

// maxCounter is the largest counter this driver reports.
//
// The portable counter is signed and memcached's is not, so the two agree only
// up to the signed maximum. Above it a value is refused rather than wrapped.
const maxCounter = uint64(1)<<63 - 1

// incrementByLoop performs a counter the server cannot, as a create followed by
// a compare-and-swap loop.
//
// It is what a negative delta becomes, because memcached's decrement floors at
// zero rather than going negative, and what an increment becomes when the
// stored value is a number memcached will not add to. It is strong emulation
// rather than weak: every write in it is conditioned on the value not having
// changed since it was read, so a loser retries instead of overwriting.
func (s *store) incrementByLoop(ctx context.Context, key string, delta, expiry int64) (int64, error) {
	for range counterAttempts {
		it, found, err := s.tr.get(ctx, key, true)
		if err != nil {
			return 0, s.wrap(iqkvs.OpIncrement, err, false)
		}

		if !found {
			// A missing key starts at zero, so the value to create is the
			// delta itself, and the expiry applies because this call is the
			// one that created it.
			next := delta
			out, err := s.tr.write(ctx, writeRequest{
				key:    key,
				value:  driverutil.FormatCounter(next),
				expiry: expiry,
				mode:   modeAdd,
			})
			if err != nil {
				return 0, s.wrap(iqkvs.OpIncrement, err, true)
			}
			if out.result == writeStored {
				return next, nil
			}
			// Somebody else created it first. Round again and add to theirs.
			continue
		}

		current, err := driverutil.ParseCounter(it.value)
		if err != nil {
			return 0, driverutil.Invalid(iqkvs.OpIncrement, driverName, err)
		}
		next, err := driverutil.AddChecked(current, delta)
		if err != nil {
			return 0, driverutil.Invalid(iqkvs.OpIncrement, driverName, err)
		}

		// The expiry is not sent: this call did not create the key, and the
		// portable contract says an expiry applies only when it did. Every
		// memcached storage command carries one, so what goes on the wire is
		// the item's own remaining expiry, read back first. Against a server
		// that cannot be asked for it this call fails rather than writing the
		// item back without one, for the reason [store.expiryToKeep] gives,
		// and MAPPING.md records it as the one place this emulation is weaker
		// than the native path.
		keep, err := s.expiryToKeep(ctx, key)
		if err != nil {
			return 0, s.wrap(iqkvs.OpIncrement, err, false)
		}
		out, err := s.tr.write(ctx, writeRequest{
			key:    key,
			value:  driverutil.FormatCounter(next),
			expiry: keep,
			mode:   modeSet,
			cas:    it.cas,
			useCAS: true,
		})
		if err != nil {
			return 0, s.wrap(iqkvs.OpIncrement, err, true)
		}
		switch out.result {
		case writeStored:
			return next, nil
		case writeConflict, writeMissing, writeNotStored:
			// Somebody else changed it between the read and the write. Round
			// again rather than overwrite them.
		}
	}
	return 0, driverutil.Wrap(iqkvs.OpIncrement, driverName, iqkvs.ErrConflict,
		driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryBackoff})
}

// counterAttempts bounds both counter loops, for the reason [preserveAttempts]
// gives: a loop that gives way every time it goes round must not be able to go
// round for ever. A caller whose every attempt lost is told so through a
// conflict, which is something they can act on, rather than waited on.
//
// The number is larger than the retry loops elsewhere in this driver because
// this one is reached under contention by design: the emulated creation path
// exists precisely for the moment several callers create the same counter at
// once, and a bound that a handful of concurrent callers could exhaust would
// turn the case the path was written for into a failure.
const counterAttempts = 16

// expiryToKeep is the expiry to send with a write that must not change one.
//
// Every memcached storage command carries an expiry and there is no token for
// "leave it alone", so a write that must preserve one has to read it first. The
// read is a meta get on all four variants, and a server old enough to lack the
// meta commands answers it with a bare ERROR, which arrives here as the
// portable unsupported error.
//
// That answer is passed on rather than turned into "no expiry". Writing the
// item back with no expiry is what a caller cannot see and cannot undo: an item
// the caller created with an hour on it becomes an item that never goes away,
// section 7's rule that an expiry applies only on creation is broken by a
// call that created nothing, and the server fills up with counters nobody can
// find. Refusing is the loss a caller can act on, and it is confined to the
// rewriting path: creating a counter and adding to one both go through commands
// that carry their own expiry or leave the item's alone, so on such a server
// those still work and it is a decrement and a value the server will not add to
// that stop. The descriptor says the same thing from the other side, because
// [store.metaDependent] names the counter among the capabilities a server
// without the meta commands takes with it.
func (s *store) expiryToKeep(ctx context.Context, key string) (int64, error) {
	ttl, persistent, _, found, err := s.remaining(ctx, key)
	switch {
	case err != nil:
		return 0, err
	case !found, persistent:
		return expiryNever, nil
	}
	return driverutil.MemcachedExpiry(max(ttl, time.Second), s.now()), nil
}
