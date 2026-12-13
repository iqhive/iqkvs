package sharded

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Dropped is every capability this wrapper refuses whatever its members
// declare, because none of them survives being spread over several backends
// with its meaning intact.
//
// It is exported so that a caller can see the answer without running the code,
// and so that the reason can be read beside it in the package documentation
// rather than inferred from a descriptor.
const Dropped = iqkvs.CapTxn |
	iqkvs.CapConsistentScan | iqkvs.CapOrderedScan | iqkvs.CapSnapshot |
	iqkvs.CapImage |
	iqkvs.CapExactLen | iqkvs.CapExactBytes

// Options configure the router.
type Options struct {
	// Replicas is how many points each member is given on the ring. Zero means
	// [DefaultReplicas].
	Replicas int
}

// Option configures the router.
type Option func(*Options)

// WithReplicas sets how many points each member is given on the ring.
//
// It changes placement, so two stores over the same members with different
// replica counts do not agree about where a key lives. Set it once, at the
// point the data is first written, or leave it alone.
func WithReplicas(n int) Option {
	return func(o *Options) { o.Replicas = n }
}

// Store spreads keys over several independent backends by consistent hashing.
//
// It is not a cluster. The members do not know about each other, nothing is
// replicated, and a member that is down takes its share of the key space with
// it.
type Store struct {
	members []iqkvs.Store
	ring    *ring
	own     driverutil.Ownership
	opts    Options

	desc     iqkvs.Descriptor
	features iqkvs.FeatureSet
	// memberFeatures[i] is what member i offers. A method asks this wrapper's
	// own set whether the caller may call it at all, and this one for the
	// interface to make the call through, because the two are not the same
	// object and a feature set belongs to one store.
	memberFeatures []iqkvs.FeatureSet

	closeOnce sync.Once
	closeErr  error
	// closed is read on every call and set once, so it is an atomic rather
	// than a field under the mutex a composite otherwise has no need of.
	closed atomic.Bool

	// The wrapper's own traffic, counted at its own seam. A sum of the
	// members' counters would be several backends' whole traffic rather than
	// this store's, and those backends are not this store's alone.
	gets, hits, misses atomic.Uint64
	sets, deletes      atomic.Uint64
	batches, batchKeys atomic.Uint64
}

// New returns a router over stores the caller holds.
//
// The members are borrowed. [Store.Close] leaves every one of them open,
// because the caller created them and may still be using them; section 2
// item 7 gives ownership to Open and borrowing to New, so which of the two ran
// decides it and no option can.
//
// The member count is fixed here and there is no method that changes it. A
// caller who needs a different count builds a second store and migrates
// through a mirror, because changing the count moves keys and that is a
// data-placement decision rather than a tuning knob.
//
// It panics when it is given no member, a nil member or one store twice,
// because each is a programming error and finding it at the first operation
// would be worse. [Open] returns the same refusals as errors.
func New(members []iqkvs.Store, opts ...Option) *Store {
	s, err := build(members, driverutil.Borrowed, opts)
	if err != nil {
		var c *configError
		if errors.As(err, &c) {
			panic(c.msg)
		}
		panic(err.Error())
	}
	return s
}

// Open builds a member from each connection string and returns a router over
// them.
//
// The members are owned. [Store.Close] closes every one of them and joins what
// they refused, so a caller reaches each failure with [errors.Is] rather than
// only the first.
//
// A member that fails to open is reported with its position in the caller's
// list, wrapping its own error, so that [errors.Is] and [errors.As] reach it.
// Members no router can be built over, as where [New] would panic, are
// refused with an [iqkvs.OpError] for [iqkvs.OpOpen] that is never to be
// retried and wraps [iqkvs.ErrInvalidArgument].
//
// A failure partway closes the members already built, and so does a refusal,
// because a constructor that returns an error and leaves backends open has
// leaked them somewhere the caller cannot see.
func Open(ctx context.Context, connections []string, opts ...Option) (*Store, error) {
	if len(connections) == 0 {
		return nil, refuse("iqkvs/sharded: Open requires at least one connection string")
	}
	members := make([]iqkvs.Store, 0, len(connections))
	var store *Store
	defer func() {
		// Deferred, so that a panic in build closes them as well as an error
		// does.
		if store == nil {
			closeBuilt(members)
		}
	}()
	for i, raw := range connections {
		member, err := dsn.Open(ctx, raw)
		if err != nil {
			// The connection string is not in the message: it carries
			// credentials often enough that printing one is a leak, and the
			// position says which of the caller's own list failed. The
			// member's error is wrapped rather than flattened into the
			// message, which left errors.Is and errors.As nothing to find.
			return nil, fmt.Errorf("iqkvs/sharded: opening member %d: %w", i, err)
		}
		members = append(members, member)
	}
	store, err := build(members, driverutil.Owned, opts)
	return store, err
}

// closeBuilt closes each member Open built, once, for an Open that failed.
// Its failures are not returned: the caller is told why Open failed, and a
// member that refuses to close has nothing more a caller could do with it.
func closeBuilt(members []iqkvs.Store) {
	for i, m := range members {
		if m != nil && !slices.Contains(members[:i], m) {
			_ = iqkvs.Close(m)
		}
	}
}

// configError is a set of members no router can be built over. Its message
// is what [New] panics with, and it wraps [iqkvs.ErrInvalidArgument], so that
// [errors.Is] finds that through what [Open] returns.
type configError struct{ msg string }

func (e *configError) Error() string { return e.msg }
func (e *configError) Unwrap() error { return iqkvs.ErrInvalidArgument }

// refuse is the error a constructor gives a router it cannot build: an open
// that failed, invalid and never to be retried.
func refuse(msg string) error {
	return &iqkvs.OpError{
		Operation: iqkvs.OpOpen,
		Driver:    "sharded",
		Kind:      iqkvs.KindInvalid,
		Retry:     iqkvs.RetryNever,
		Err:       &configError{msg: msg},
	}
}

// build is what both constructors do once ownership is settled, or the
// refusal of members no router can be built over, which [New] panics with
// and [Open] returns.
func build(members []iqkvs.Store, own driverutil.Ownership, opts []Option) (*Store, error) {
	if len(members) == 0 {
		return nil, refuse("iqkvs/sharded: a router needs at least one member")
	}
	for i, m := range members {
		if m == nil {
			return nil, refuse("iqkvs/sharded: member " + strconv.Itoa(i) + " is nil")
		}
		for j := range i {
			if members[j] == m {
				return nil, refuse("iqkvs/sharded: members " + strconv.Itoa(j) + " and " + strconv.Itoa(i) +
					" are the same store, so the keys placed on one of them would be placed on both")
			}
		}
	}

	var o Options
	for _, fn := range opts {
		fn(&o)
	}
	if o.Replicas <= 0 {
		o.Replicas = DefaultReplicas
	}

	s := &Store{
		// Copied, because a caller who keeps the slice and reorders it would
		// otherwise move every key without calling anything.
		members: append([]iqkvs.Store(nil), members...),
		own:     own,
		opts:    o,
	}
	s.ring = newRing(len(s.members), o.Replicas)

	s.memberFeatures = make([]iqkvs.FeatureSet, len(s.members))
	descs := make([]iqkvs.Descriptor, len(s.members))
	for i, m := range s.members {
		s.memberFeatures[i] = iqkvs.FeaturesOf(m)
		descs[i] = iqkvs.Inspect(m)
	}

	floor := iqkvs.IntersectDescriptors(descs...)
	s.desc = iqkvs.ApplyRebuild(floor, iqkvs.Rebuild{
		Wrapper:   "sharded",
		Drop:      Dropped,
		Downgrade: spreadOverMembers(floor),
		Mutate: func(d *iqkvs.Descriptor) {
			// An indivisible batch is committed by one member, so it holds
			// within a shard and nowhere wider. That is the same shape a Redis
			// cluster has, where the scope is the hash slot.
			if d.Atomicity > iqkvs.MultiKeyScoped {
				d.Atomicity = iqkvs.MultiKeyScoped
			}
			// N enumerations merged are in no order even where each of them is
			// in one, and N cursors are not one cursor.
			d.Ordering = iqkvs.Unordered
			d.Scan.Ordered = false
			d.Scan.Snapshot = false
			d.Scan.Resumable = false
			d.Notes = append(d.Notes, s.notes()...)
		},
	})
	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities)
	for i := range s.members {
		s.features = s.features.Within(s.memberFeatures[i], 0)
	}
	return s, nil
}

// spreadOverMembers is what happens to the capabilities that survive being
// answered by every member in turn rather than by one.
//
// Each of them is now a fan-out whose parts happen at N moments, so none of
// them is as strong as it was, and none of them is gone: a caller who wants an
// approximate total still gets one, labelled as approximate.
func spreadOverMembers(floor iqkvs.Descriptor) map[iqkvs.Capability]iqkvs.SupportLevel {
	weakened := map[iqkvs.Capability]iqkvs.SupportLevel{}
	for _, c := range []iqkvs.Capability{
		iqkvs.CapLen, iqkvs.CapBytes, iqkvs.CapPrefixLen,
		iqkvs.CapScan, iqkvs.CapWatch, iqkvs.CapClear, iqkvs.CapFlush,
		iqkvs.CapPrefixDelete,
	} {
		// Downgrading a capability the members do not have is a statement
		// about something that is not there, and ApplyRebuild panics on it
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

// notes are what the descriptor carries about the fan-out.
func (s *Store) notes() []string {
	return []string{
		s.ring.placement(s.opts.Replicas),
		"every single-key operation runs entirely on one member, at that member's own strength",
		"an indivisible multi-key operation is refused unless its keys are on one shard; " +
			"the batch that is not indivisible has no such rule",
		"enumerating, counting, clearing and watching fan out to every member, so each is " +
			"several answers from several moments rather than one answer from one",
		"the member count is fixed at construction: changing it moves keys, so it is a " +
			"migration rather than a setting",
	}
}

// Descriptor describes the router.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// Features returns the optional interfaces this store offers.
func (s *Store) Features() iqkvs.FeatureSet { return s.features }

// Members returns the stores keys are spread over, in the order placement uses.
//
// The slice is a copy. Reordering the one this store holds would move every key
// without anything having been called.
func (s *Store) Members() []iqkvs.Store { return append([]iqkvs.Store(nil), s.members...) }

// MemberFor returns the position of the member a key is placed on.
//
// It is for a test, an operator tool and a log line. A caller who routes their
// own calls with it has written the router twice.
func (s *Store) MemberFor(key string) int { return s.ring.memberFor(key) }

// Close releases the members this store owns and leaves the ones it borrowed.
//
// Nothing is closed twice: a second call returns what the first one found.
func (s *Store) Close() error {
	s.closed.Store(true)
	s.closeOnce.Do(func() {
		errs := make([]error, 0, len(s.members))
		for _, m := range s.members {
			member := m
			errs = append(errs, s.own.Release(func() error { return iqkvs.Close(member) }))
		}
		s.closeErr = errors.Join(errs...)
	})
	return s.closeErr
}

// member returns the store a key is placed on, with its feature set.
func (s *Store) member(key string) (iqkvs.Store, iqkvs.FeatureSet) {
	i := s.ring.memberFor(key)
	return s.members[i], s.memberFeatures[i]
}

// group sorts keys into the members they belong to, keeping each key's position
// in the caller's slice so that a result can be put back where it came from.
func (s *Store) group(keys []string) map[int][]int {
	if len(s.members) == 1 {
		positions := make([]int, len(keys))
		for i := range keys {
			positions[i] = i
		}
		return map[int][]int{0: positions}
	}
	by := make(map[int][]int, min(len(keys), len(s.members)))
	for i, key := range keys {
		m := s.ring.memberFor(key)
		by[m] = append(by[m], i)
	}
	return by
}

// oneShard returns the member every key is on, and refuses when they are not
// all on one.
func (s *Store) oneShard(op iqkvs.Operation, keys []string) (int, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	first := s.ring.memberFor(keys[0])
	for _, key := range keys[1:] {
		if s.ring.memberFor(key) != first {
			return 0, driverutil.Invalid(op, s.desc.Driver, errCrossShard)
		}
	}
	return first, nil
}

// errCrossShard reports an indivisible operation whose keys are not on one
// member.
var errCrossShard = &CrossShardError{}

// CrossShardError is the refusal of an indivisible operation spanning shards.
//
// It is a type rather than a wrapped sentinel so that a caller can find it with
// [errors.As] and tell it from every other invalid argument, which matters
// because it is the one a different call fixes.
type CrossShardError struct{}

// Error names the rule and carries no key, because the error reaches a log and
// a key is the caller's data.
func (*CrossShardError) Error() string {
	return "iqkvs/sharded: the keys of an indivisible operation are not on one shard; " +
		"a member commits its own keys and nothing wider, and two batches that are each " +
		"indivisible are not one batch that is, so use the batch that is not indivisible " +
		"(SetMany, DeleteMany) or place the keys on one member"
}

// Unwrap makes the refusal recognisable as a caller mistake.
func (*CrossShardError) Unwrap() error { return iqkvs.ErrInvalidArgument }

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

// nilContext reports a call the router answers itself that was made with a
// nil context, which is invalid whatever it asks.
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

// fanOut runs call against every member and reports which of them failed.
//
// A partial failure is a *iqkvs.BatchError carrying the members that failed,
// because the caller's next question is which part of the key space did not
// answer, and a bare error cannot say. The failure it carries is an ambiguous
// one where any member's was, so that the error is not read as one that may be
// retried.
func (s *Store) fanOut(call func(int) error) error {
	var failed []int
	var first error
	for i := range s.members {
		if err := call(i); err != nil {
			failed = append(failed, i)
			if first == nil || (iqkvs.IsAmbiguous(err) && !iqkvs.IsAmbiguous(first)) {
				first = err
			}
		}
	}
	if first == nil {
		return nil
	}
	if len(failed) == len(s.members) {
		return first
	}
	return &iqkvs.BatchError{Indexes: failed, Partial: true, Err: first}
}
