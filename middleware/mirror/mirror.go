package mirror

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/errkind"
)

// Dropped is every capability this wrapper refuses whatever its two members
// declare, because none of them survives being applied to two stores.
//
// The rule behind the list is one sentence: a mirror can offer no operation
// whose result depends on the state it is writing over. A create is conditional
// on a key's absence, which is a different fact in each store; a version minted
// by one member is not one the other will accept, and a mirror cannot mint one
// of its own; an increment applied twice is not an increment applied once.
//
// It is exported so that a caller can see the answer without running the code.
const Dropped = iqkvs.CapConditional | iqkvs.CapVersion | iqkvs.CapValueCAS |
	iqkvs.CapCounter | iqkvs.CapSwap |
	iqkvs.CapAtomicBatch | iqkvs.CapTxn |
	iqkvs.CapExactLen | iqkvs.CapExactBytes |
	iqkvs.CapSnapshot | iqkvs.CapImage

// Acknowledgement says which member a write waits for.
//
// It is a named type with named values rather than a boolean, because it is the
// design decision of this shape rather than a detail of it: it decides the
// durability of an acknowledged write and the availability of the pair, and a
// caller reading a call site should see which of the two they chose.
type Acknowledgement uint8

// The two acknowledgement policies.
const (
	// AckBoth returns only once both members have accepted the write. The
	// durability is the weaker member's and the availability is the less
	// available member's: a write fails when either of them fails.
	//
	// It is the zero value because it is the one that tells the caller the
	// truth. The other reports success over a member that may not have the
	// write.
	AckBoth Acknowledgement = iota
	// AckPrimary returns once the primary has accepted the write. The
	// secondary is still written, synchronously and in the same call, and its
	// failure is counted rather than returned.
	//
	// The durability is the primary's and the secondary lags by exactly the
	// writes that failed on it. [Store.SecondaryFailures] is how many that is,
	// and a migration that ignores it finishes with two stores that differ.
	AckPrimary
)

// String names the policy for a descriptor or a log line.
func (a Acknowledgement) String() string {
	if a == AckPrimary {
		return "primary"
	}
	return "both"
}

// Options configure the mirror.
type Options struct {
	// Acknowledgement says which member a write waits for. The zero value is
	// [AckBoth].
	Acknowledgement Acknowledgement
}

// Option configures the mirror.
type Option func(*Options)

// WithAcknowledgement sets which member a write waits for.
func WithAcknowledgement(a Acknowledgement) Option {
	return func(o *Options) { o.Acknowledgement = a }
}

// Store writes to two stores and reads from one.
//
// It is the shape a migration has: the primary is the store being migrated to
// and the store reads are served from, the secondary is the store being
// migrated from and the one a read falls back to.
type Store struct {
	primary   iqkvs.Store
	secondary iqkvs.Store
	own       driverutil.Ownership
	opts      Options

	desc     iqkvs.Descriptor
	features iqkvs.FeatureSet
	// The members' own sets. A method asks this wrapper's set whether the
	// caller may call it at all, and one of these for the interface to make
	// the call through: a composite that forwarded through its own exposed set
	// would call itself, and would reach the right member on the first call
	// and itself on the second.
	primaryFeatures   iqkvs.FeatureSet
	secondaryFeatures iqkvs.FeatureSet

	closeOnce sync.Once
	closeErr  error
	// closed is read on every call and set once, so it is an atomic rather
	// than a field under the mutex a composite otherwise has no need of.
	closed atomic.Bool

	secondaryFailures atomic.Uint64
	fallbacks         atomic.Uint64

	gets, hits, misses atomic.Uint64
	sets, deletes      atomic.Uint64
	batches, batchKeys atomic.Uint64
}

// New returns a mirror over two stores the caller holds.
//
// Both members are borrowed and [Store.Close] leaves both open.
//
// It panics when it is given no primary, no secondary or one store as both,
// because each is a programming error and finding it at the first operation
// would be worse. [Open] returns the same refusals as errors.
func New(primary, secondary iqkvs.Store, opts ...Option) *Store {
	s, err := build(primary, secondary, driverutil.Borrowed, opts)
	if err != nil {
		var c *configError
		if errors.As(err, &c) {
			panic(c.msg)
		}
		panic(err.Error())
	}
	return s
}

// Open builds both members from connection strings and returns a mirror over
// them.
//
// Both members are owned and [Store.Close] closes both, joining what they
// refused so that a caller reaches each failure with [errors.Is] rather than
// only the first.
//
// Members no mirror can be built over, as where [New] would panic, are refused
// with an [iqkvs.OpError] for [iqkvs.OpOpen] that is never to be retried and
// wraps [iqkvs.ErrInvalidArgument]. Whatever it fails on, it closes what it
// built first, because a constructor that returns an error and leaves backends
// open has leaked them somewhere the caller cannot see.
func Open(ctx context.Context, primary, secondary string, opts ...Option) (*Store, error) {
	var p, sec iqkvs.Store
	var store *Store
	defer func() {
		// Deferred, so that a panic in build closes them as well as an error
		// does.
		if store == nil {
			closeBuilt(p, sec)
		}
	}()
	p, err := dsn.Open(ctx, primary)
	if err != nil {
		// The connection string is not in the message: it carries credentials
		// often enough that printing one is a leak.
		return nil, fmt.Errorf("iqkvs/mirror: opening the primary: %w", err)
	}
	sec, err = dsn.Open(ctx, secondary)
	if err != nil {
		return nil, fmt.Errorf("iqkvs/mirror: opening the secondary: %w", err)
	}
	store, err = build(p, sec, driverutil.Owned, opts)
	return store, err
}

// closeBuilt closes each member Open built, once, for an Open that failed.
// Its failures are not returned: the caller is told why Open failed, and a
// member that refuses to close has nothing more a caller could do with it.
func closeBuilt(p, sec iqkvs.Store) {
	if p != nil {
		_ = iqkvs.Close(p)
	}
	if sec != nil && sec != p {
		_ = iqkvs.Close(sec)
	}
}

// configError is a pair of members no mirror can be built over. Its message
// is what [New] panics with, and it wraps [iqkvs.ErrInvalidArgument], so that
// [errors.Is] finds that through what [Open] returns.
type configError struct{ msg string }

func (e *configError) Error() string { return e.msg }
func (e *configError) Unwrap() error { return iqkvs.ErrInvalidArgument }

// refuse is the error a constructor gives a mirror it cannot build: an open
// that failed, invalid and never to be retried.
func refuse(msg string) error {
	return &iqkvs.OpError{
		Operation: iqkvs.OpOpen,
		Driver:    "mirror",
		Kind:      iqkvs.KindInvalid,
		Retry:     iqkvs.RetryNever,
		Err:       &configError{msg: msg},
	}
}

// build is what both constructors do once ownership is settled, or the
// refusal of members no mirror can be built over, which [New] panics with and
// [Open] returns.
func build(primary, secondary iqkvs.Store, own driverutil.Ownership, opts []Option) (*Store, error) {
	switch {
	case primary == nil:
		return nil, refuse("iqkvs/mirror: New requires a primary store")
	case secondary == nil:
		return nil, refuse("iqkvs/mirror: New requires a secondary store")
	case primary == secondary:
		return nil, refuse("iqkvs/mirror: the primary and the secondary are the same store, " +
			"so every write would be applied to it twice")
	}

	var o Options
	for _, fn := range opts {
		fn(&o)
	}

	s := &Store{primary: primary, secondary: secondary, own: own, opts: o}
	s.primaryFeatures = iqkvs.FeaturesOf(primary)
	s.secondaryFeatures = iqkvs.FeaturesOf(secondary)

	floor := iqkvs.IntersectDescriptors(iqkvs.Inspect(primary), iqkvs.Inspect(secondary))
	if o.Acknowledgement == AckPrimary {
		// An acknowledged write is one the primary accepted, so its durability
		// is the primary's and not the weaker of the two. It is set on the
		// floor rather than in Mutate because a hook that raised it would be
		// strengthening what the members promise, which ApplyRebuild refuses,
		// and this is not that: it is a statement about which member the
		// acknowledgement came from.
		floor.Durability = iqkvs.Inspect(primary).Durability
	}
	s.desc = iqkvs.ApplyRebuild(floor, iqkvs.Rebuild{
		Wrapper:   "mirror",
		Drop:      Dropped,
		Downgrade: spreadOverTwo(floor),
		Mutate: func(d *iqkvs.Descriptor) {
			// The two writes are not simultaneous and a read served by the
			// secondary may precede the primary's write, so nothing stronger
			// than eventual is true of the pair whatever the members are.
			// Capped, and never raised: a pair that promises nothing about
			// consistency still promises nothing through this wrapper. Raising
			// unknown to eventual was once written here, and the rebuild
			// refuses a wrapper that adds a promise, so Wrap panicked over any
			// store that publishes no descriptor.
			if d.Consistency > iqkvs.Eventual {
				d.Consistency = iqkvs.Eventual
			}
			// With the atomic batch and the transaction gone, what is left is
			// one key at a time, and each member commits its own.
			if d.Atomicity > iqkvs.SingleKey {
				d.Atomicity = iqkvs.SingleKey
			}
			d.Notes = append(d.Notes, s.notes()...)
		},
	})
	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities).
		Within(s.primaryFeatures, 0).Within(s.secondaryFeatures, 0)
	return s, nil
}

// spreadOverTwo is what happens to the capabilities that survive being answered
// by one member on behalf of two.
func spreadOverTwo(floor iqkvs.Descriptor) map[iqkvs.Capability]iqkvs.SupportLevel {
	weakened := map[iqkvs.Capability]iqkvs.SupportLevel{}
	for _, c := range []iqkvs.Capability{
		iqkvs.CapLen, iqkvs.CapBytes, iqkvs.CapPrefixLen,
		iqkvs.CapScan, iqkvs.CapWatch, iqkvs.CapClear, iqkvs.CapFlush,
		iqkvs.CapPrefixDelete,
	} {
		// ApplyRebuild panics on a downgrade of something that is not there,
		// rather than ignoring it, which is why this asks first. It panics on
		// a raise too, and a capability a member publishes as Unknown, as the
		// Redis and etcd drivers publish Bytes, is weaker than EmulatedWeak:
		// such a capability keeps its level, which is already no promise.
		if floor.Capabilities.Has(c) && floor.SupportFor(c) > iqkvs.EmulatedWeak {
			weakened[c] = iqkvs.EmulatedWeak
		}
	}
	return weakened
}

// notes are what the descriptor carries about the pair.
func (s *Store) notes() []string {
	return []string{
		"every write is applied to both members and is two writes rather than one, so a " +
			"failure on one of them leaves the pair differing by that write",
		"a write is acknowledged by the " + s.opts.Acknowledgement.String() + " member",
		"a read is served by the primary and falls back to the secondary when the primary " +
			"does not have the key",
		"enumerating, counting, clearing and watching are the primary's alone: the " +
			"secondary is a destination for writes rather than a second source of contents",
	}
}

// Descriptor describes the pair.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// Features returns the optional interfaces this store offers.
func (s *Store) Features() iqkvs.FeatureSet { return s.features }

// Unwrap returns the primary, which is what a caller means by the store
// underneath: it is the one reads are served from.
func (s *Store) Unwrap() iqkvs.Store { return s.primary }

// Stores returns the primary and the secondary.
func (s *Store) Stores() (primary, secondary iqkvs.Store) { return s.primary, s.secondary }

// SecondaryFailures is how many writes the secondary refused and this store did
// not report, which is possible only under [AckPrimary].
//
// It is the size of the gap between the two members, counted in writes. A
// migration that finishes with this above zero has finished with two stores
// that differ.
func (s *Store) SecondaryFailures() uint64 { return s.secondaryFailures.Load() }

// Fallbacks is how many reads the primary did not answer and the secondary did.
//
// During a migration it starts high and falls to zero as the primary fills, so
// it is the number that says whether the migration is done.
func (s *Store) Fallbacks() uint64 { return s.fallbacks.Load() }

// Close releases the members this store owns and leaves the ones it borrowed.
func (s *Store) Close() error {
	s.closed.Store(true)
	s.closeOnce.Do(func() {
		s.closeErr = errors.Join(
			s.own.Release(func() error { return iqkvs.Close(s.primary) }),
			s.own.Release(func() error { return iqkvs.Close(s.secondary) }),
		)
	})
	return s.closeErr
}

// writeBoth applies a write to both members and classifies what happened.
//
// This is the method the shape exists to get right. A write that succeeds on
// one member and fails on the other is this shape's normal case rather than its
// exception, and it has to be classified rather than merely reported: the
// error a caller gets carries the failing member's own kind, retry advice and
// ambiguity, because those are what decide whether anything may reissue it.
//
// Nothing here retries. A write that may have been applied and is then
// reissued has been applied twice, which is the error and retry model's rule, and it binds every
// middleware rather than only the one the record was written for.
func (s *Store) writeBoth(op iqkvs.Operation, to func(iqkvs.Store, iqkvs.FeatureSet) error) error {
	primaryErr := to(s.primary, s.primaryFeatures)
	secondaryErr := to(s.secondary, s.secondaryFeatures)

	if s.opts.Acknowledgement == AckPrimary {
		if secondaryErr != nil {
			s.secondaryFailures.Add(1)
		}
		return primaryErr
	}

	return bothOutcome(op, primaryErr, secondaryErr)
}

// bothOutcome is the error of a call that needed both members.
func bothOutcome(op iqkvs.Operation, primaryErr, secondaryErr error) error {
	switch {
	case primaryErr == nil && secondaryErr == nil:
		return nil
	case primaryErr == nil:
		return fmt.Errorf("iqkvs/mirror: %s succeeded on the primary and failed on the secondary: %w",
			op, secondaryErr)
	case secondaryErr == nil:
		return fmt.Errorf("iqkvs/mirror: %s failed on the primary and succeeded on the secondary: %w",
			op, primaryErr)
	default:
		// Both failures are kept rather than one, and joined rather than
		// reformatted, so that each driver's own redaction survives: a message
		// rebuilt from two error strings is a message nobody redacted.
		//
		// An ambiguous failure goes first whichever member it is from, so that
		// the error is not read as one that may be retried; see
		// [errkind.Join].
		return errkind.Join(
			fmt.Errorf("iqkvs/mirror: %s failed on both members: %w", op, primaryErr),
			secondaryErr,
		)
	}
}

// gate decides whether a call may proceed at all.
//
// Closed first, because a closed store is closed whatever else is true of it,
// and a wrapper that answered "unsupported" after Close would tell a caller to
// change their code when what they have to change is their lifecycle.
//
// A borrowed composite closes none of its members, so nothing underneath will
// refuse on its behalf and this is the only place the refusal can come from.
// That is not a special case of ownership: a store that has been closed is
// closed, and which members it was entitled to close is a separate question.
func (s *Store) gate(op iqkvs.Operation, present bool) error {
	if s.closed.Load() {
		return s.closedErr(op)
	}
	if !present {
		return s.unsupported(op)
	}
	return nil
}

// closedErr reports a call made after Close.
func (s *Store) closedErr(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op,
		Driver:    s.desc.Driver,
		Kind:      iqkvs.KindClosed,
		Retry:     iqkvs.RetryNever,
		Err:       iqkvs.ErrClosed,
	}
}

// nilContext reports a call the pair answers itself that was made with a nil
// context, which is invalid whatever it asks.
func (s *Store) nilContext(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op,
		Driver:    s.desc.Driver,
		Kind:      iqkvs.KindInvalid,
		Retry:     iqkvs.RetryNever,
		Err:       iqkvs.ErrInvalidArgument,
	}
}

// unsupported reports an operation this shape does not offer.
func (s *Store) unsupported(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op,
		Driver:    s.desc.Driver,
		Kind:      iqkvs.KindUnsupported,
		Retry:     iqkvs.RetryNever,
		Err:       iqkvs.ErrUnsupported,
	}
}
