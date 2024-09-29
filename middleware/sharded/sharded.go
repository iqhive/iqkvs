package sharded

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"io"
	"iter"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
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
// because the caller created them and may still be using them; the portable API contract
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
// answer, and a bare error cannot say.
func (s *Store) fanOut(call func(int) error) error {
	var failed []int
	var first error
	for i := range s.members {
		if err := call(i); err != nil {
			failed = append(failed, i)
			if first == nil {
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

// This file forwards every operation to the member or members it belongs to.
//
// Three shapes repeat. A single-key operation runs entirely on the one member
// the ring placed its key on, at that member's own strength, which is why this
// shape keeps conditional writes, versions, counters and swap where the
// failover wrapper drops them. A multi-key operation is grouped by member and
// issued once per member, and an indivisible one is refused unless the grouping
// came to one. And an operation over the whole key space fans out to every
// member, which makes it several answers from several moments.
//
// The gate at the top of a forwarded method asks this wrapper's own feature
// set, which is the intersection of the members' less what is dropped, so a
// method a caller can reach is a method every member has. The lookup inside
// asks the member the call is going to, because a feature set belongs to one
// store and this wrapper's own would recurse: a composite that forwarded
// through its exposed set would call itself, and would reach the right member
// on the first call and itself on the second.

// Get returns the value stored under key.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.gate(iqkvs.OpGet, true); err != nil {
		return nil, false, err
	}
	member, _ := s.member(key)
	value, found, err := member.Get(ctx, key)
	s.countRead(found, err)
	return value, found, err
}

// Set stores value under key.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	if err := s.gate(iqkvs.OpSet, true); err != nil {
		return err
	}
	member, _ := s.member(key)
	err := member.Set(ctx, key, value)
	s.countWrite(&s.sets, err)
	return err
}

// Delete removes key.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.gate(iqkvs.OpDelete, true); err != nil {
		return err
	}
	member, _ := s.member(key)
	err := member.Delete(ctx, key)
	s.countWrite(&s.deletes, err)
	return err
}

// GetString returns the value under key as a string.
func (s *Store) GetString(ctx context.Context, key string) (string, bool, error) {
	_, has := s.features.ImmutableReader()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return "", false, err
	}
	_, f := s.member(key)
	r, ok := f.ImmutableReader()
	if !ok {
		return "", false, s.unsupported(iqkvs.OpGet)
	}
	value, found, err := r.GetString(ctx, key)
	s.countRead(found, err)
	return value, found, err
}

// Append appends the value under key to dst.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	_, has := s.features.AppendReader()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return dst, false, err
	}
	_, f := s.member(key)
	r, ok := f.AppendReader()
	if !ok {
		return dst, false, s.unsupported(iqkvs.OpGet)
	}
	out, found, err := r.Append(ctx, key, dst)
	s.countRead(found, err)
	return out, found, err
}

// View calls fn with the value under key.
func (s *Store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	_, has := s.features.Viewer()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return false, err
	}
	_, f := s.member(key)
	v, ok := f.Viewer()
	if !ok {
		return false, s.unsupported(iqkvs.OpGet)
	}
	found, err := v.View(ctx, key, fn)
	s.countRead(found, err)
	return found, err
}

// SetString stores a string under key.
func (s *Store) SetString(ctx context.Context, key, value string) error {
	_, has := s.features.StringWriter()
	if err := s.gate(iqkvs.OpSet, has); err != nil {
		return err
	}
	_, f := s.member(key)
	w, ok := f.StringWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSet)
	}
	err := w.SetString(ctx, key, value)
	s.countWrite(&s.sets, err)
	return err
}

// Exists reports whether key is present.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	_, has := s.features.Exister()
	if err := s.gate(iqkvs.OpExists, has); err != nil {
		return false, err
	}
	_, f := s.member(key)
	e, ok := f.Exister()
	if !ok {
		return false, s.unsupported(iqkvs.OpExists)
	}
	return e.Exists(ctx, key)
}

// SetTTL stores value under key with an expiry.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	_, has := s.features.TTLWriter()
	if err := s.gate(iqkvs.OpSet, has); err != nil {
		return err
	}
	_, f := s.member(key)
	w, ok := f.TTLWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSet)
	}
	err := w.SetTTL(ctx, key, value, ttl)
	s.countWrite(&s.sets, err)
	return err
}

// Touch resets the expiry on key.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	_, has := s.features.Toucher()
	if err := s.gate(iqkvs.OpTouch, has); err != nil {
		return false, err
	}
	_, f := s.member(key)
	t, ok := f.Toucher()
	if !ok {
		return false, s.unsupported(iqkvs.OpTouch)
	}
	return t.Touch(ctx, key, ttl)
}

// Persist removes the expiry from key.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	_, has := s.features.Persister()
	if err := s.gate(iqkvs.OpPersist, has); err != nil {
		return false, err
	}
	_, f := s.member(key)
	p, ok := f.Persister()
	if !ok {
		return false, s.unsupported(iqkvs.OpPersist)
	}
	return p.Persist(ctx, key)
}

// GetAndTouch reads key and resets its expiry.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	_, has := s.features.GetToucher()
	if err := s.gate(iqkvs.OpGetAndTouch, has); err != nil {
		return nil, false, err
	}
	_, f := s.member(key)
	g, ok := f.GetToucher()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpGetAndTouch)
	}
	value, found, err := g.GetAndTouch(ctx, key, ttl)
	s.countRead(found, err)
	return value, found, err
}

// Expiration reports when key expires.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	_, has := s.features.ExpirationReader()
	if err := s.gate(iqkvs.OpExpiration, has); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	_, f := s.member(key)
	e, ok := f.ExpirationReader()
	if !ok {
		return iqkvs.ExpirationInfo{}, s.unsupported(iqkvs.OpExpiration)
	}
	return e.Expiration(ctx, key)
}

// Increment adds delta to the counter under key.
//
// It survives the fan-out where the mirror drops it, because a counter lives
// entirely on the one member its key was placed on and is incremented there
// once.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	_, has := s.features.Counter()
	if err := s.gate(iqkvs.OpIncrement, has); err != nil {
		return 0, err
	}
	_, f := s.member(key)
	c, ok := f.Counter()
	if !ok {
		return 0, s.unsupported(iqkvs.OpIncrement)
	}
	return c.Increment(ctx, key, delta, ttl)
}

// Swap replaces the value under key and returns the previous one.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	_, has := s.features.Swapper()
	if err := s.gate(iqkvs.OpSwap, has); err != nil {
		return nil, false, err
	}
	_, f := s.member(key)
	sw, ok := f.Swapper()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpSwap)
	}
	prev, found, err := sw.Swap(ctx, key, value, o)
	s.countWrite(&s.sets, err)
	return prev, found, err
}

// Create stores value under key only if it is absent.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	_, has := s.features.ConditionalWriter()
	if err := s.gate(iqkvs.OpCreate, has); err != nil {
		return false, err
	}
	_, f := s.member(key)
	w, ok := f.ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpCreate)
	}
	created, err := w.Create(ctx, key, value, o)
	s.countWrite(&s.sets, err)
	return created, err
}

// Replace stores value under key only if it is present.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	_, has := s.features.ConditionalWriter()
	if err := s.gate(iqkvs.OpReplace, has); err != nil {
		return false, err
	}
	_, f := s.member(key)
	w, ok := f.ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpReplace)
	}
	replaced, err := w.Replace(ctx, key, value, o)
	s.countWrite(&s.sets, err)
	return replaced, err
}

// GetVersioned returns the value under key with its version.
//
// The version is the member's, and it stays valid because the key stays on
// that member: the ring is fixed at construction, so a token minted here is
// presented to the store that minted it.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	_, has := s.features.VersionedReader()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	_, f := s.member(key)
	r, ok := f.VersionedReader()
	if !ok {
		return iqkvs.VersionedValue{}, false, s.unsupported(iqkvs.OpGet)
	}
	value, found, err := r.GetVersioned(ctx, key)
	s.countRead(found, err)
	return value, found, err
}

// Revision returns the numeric version of key.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	_, has := s.features.NumericVersion()
	if err := s.gate(iqkvs.OpGet, has); err != nil {
		return 0, false, err
	}
	_, f := s.member(key)
	r, ok := f.NumericVersion()
	if !ok {
		return 0, false, s.unsupported(iqkvs.OpGet)
	}
	return r.Revision(ctx, key)
}

// CompareAndSwap replaces the value under key if its version still matches.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version,
	replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	_, has := s.features.CompareAndSwapper()
	if err := s.gate(iqkvs.OpCompareAndSwap, has); err != nil {
		return false, iqkvs.Version{}, err
	}
	_, f := s.member(key)
	c, ok := f.CompareAndSwapper()
	if !ok {
		return false, iqkvs.Version{}, s.unsupported(iqkvs.OpCompareAndSwap)
	}
	swapped, next, err := c.CompareAndSwap(ctx, key, expected, replacement, o)
	s.countWrite(&s.sets, err)
	return swapped, next, err
}

// CompareAndDelete removes key if its version still matches.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	_, has := s.features.CompareAndSwapper()
	if err := s.gate(iqkvs.OpCompareAndDelete, has); err != nil {
		return false, err
	}
	_, f := s.member(key)
	c, ok := f.CompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndDelete)
	}
	deleted, err := c.CompareAndDelete(ctx, key, expected)
	s.countWrite(&s.deletes, err)
	return deleted, err
}

// CompareAndSwapValue replaces the value under key if it still equals old.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	_, has := s.features.ValueCompareAndSwapper()
	if err := s.gate(iqkvs.OpCompareAndSwap, has); err != nil {
		return false, err
	}
	_, f := s.member(key)
	c, ok := f.ValueCompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndSwap)
	}
	swapped, err := c.CompareAndSwapValue(ctx, key, old, replacement, o)
	s.countWrite(&s.sets, err)
	return swapped, err
}

// GetMany reads several keys, one request per member they fall on.
//
// The results are put back where their keys came from, so the slice a caller
// gets aligns with the slice they passed, duplicates included. Grouping is how
// the calls are made and it is not allowed to be visible in the answer: a
// caller matching results to inputs by position would otherwise read one key's
// value as another's, which is the worst failure available here because
// nothing about it looks like an error.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	_, has := s.features.BatchReader()
	if err := s.gate(iqkvs.OpGetMany, has); err != nil {
		return dst, err
	}
	s.countBatch(len(keys))

	aligned := make([]iqkvs.GetResult, len(keys))
	var errs []error
	for member, positions := range s.group(keys) {
		br, ok := s.memberFeatures[member].BatchReader()
		if !ok {
			errs = append(errs, s.unsupported(iqkvs.OpGetMany))
			continue
		}
		part := make([]string, len(positions))
		for i, at := range positions {
			part[i] = keys[at]
		}
		out, err := br.GetMany(ctx, part, nil)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if len(out) != len(part) {
			// The portable contract says a member's results align with its own
			// input, and a member that broke it would otherwise have this
			// wrapper silently attribute one key's value to another.
			errs = append(errs, fmt.Errorf(
				"iqkvs/sharded: member %d returned %d results for %d keys",
				member, len(out), len(part)))
			continue
		}
		for i, at := range positions {
			aligned[at] = out[i]
			s.countResult(out[i])
		}
	}
	if len(errs) > 0 {
		return dst, errors.Join(errs...)
	}
	return append(dst, aligned...), nil
}

// SetMany writes several keys, one request per member they fall on.
//
// It is not indivisible and never was: the portable contract says so, and here
// the reason is visible rather than implied, because the members commit
// separately.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	_, has := s.features.BatchWriter()
	if err := s.gate(iqkvs.OpSetMany, has); err != nil {
		return err
	}
	keys := make([]string, len(items))
	for i, item := range items {
		keys[i] = item.Key
	}
	s.countBatch(len(items))
	s.sets.Add(uint64(len(items)))

	var errs []error
	for member, positions := range s.group(keys) {
		bw, ok := s.memberFeatures[member].BatchWriter()
		if !ok {
			errs = append(errs, s.unsupported(iqkvs.OpSetMany))
			continue
		}
		part := make([]iqkvs.SetItem, len(positions))
		for i, at := range positions {
			part[i] = items[at]
		}
		if err := bw.SetMany(ctx, part); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// DeleteMany removes several keys, one request per member they fall on.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	_, has := s.features.BatchWriter()
	if err := s.gate(iqkvs.OpDeleteMany, has); err != nil {
		return err
	}
	s.countBatch(len(keys))
	s.deletes.Add(uint64(len(keys)))

	var errs []error
	for member, positions := range s.group(keys) {
		bw, ok := s.memberFeatures[member].BatchWriter()
		if !ok {
			errs = append(errs, s.unsupported(iqkvs.OpDeleteMany))
			continue
		}
		part := make([]string, len(positions))
		for i, at := range positions {
			part[i] = keys[at]
		}
		if err := bw.DeleteMany(ctx, part); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// AtomicSetMany writes several keys as one indivisible operation, and refuses
// when they are not all on one member.
//
// Two batches that are each indivisible are not one batch that is. The
// grouping code for the batch that has no such rule is a few lines above this
// one, which is exactly why the refusal is written out rather than left to a
// reader's restraint.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	_, has := s.features.AtomicBatcher()
	if err := s.gate(iqkvs.OpSetMany, has); err != nil {
		return err
	}
	keys := make([]string, len(items))
	for i, item := range items {
		keys[i] = item.Key
	}
	member, err := s.oneShard(iqkvs.OpSetMany, keys)
	if err != nil {
		return err
	}
	ab, ok := s.memberFeatures[member].AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	s.countBatch(len(items))
	err = ab.AtomicSetMany(ctx, items)
	if err == nil {
		s.sets.Add(uint64(len(items)))
	}
	return err
}

// AtomicDeleteMany removes several keys as one indivisible operation, and
// refuses when they are not all on one member.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	_, has := s.features.AtomicBatcher()
	if err := s.gate(iqkvs.OpDeleteMany, has); err != nil {
		return err
	}
	member, err := s.oneShard(iqkvs.OpDeleteMany, keys)
	if err != nil {
		return err
	}
	ab, ok := s.memberFeatures[member].AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	s.countBatch(len(keys))
	err = ab.AtomicDeleteMany(ctx, keys)
	if err == nil {
		s.deletes.Add(uint64(len(keys)))
	}
	return err
}

// Scan yields entries matching o from every member in turn.
//
// One member at a time rather than all at once, because the limit is the
// caller's and a concurrent fan-out would fetch what the limit says not to.
// The order is the members' order and then each member's own, which is no
// order at all: the descriptor says [iqkvs.Unordered] whatever the members say.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	_, has := iqkvs.ScannerOf(s.features)
	if err := s.gate(iqkvs.OpScan, has); err != nil {
		return iqkvs.ScanError(err)
	}
	if err := s.refuseScan(ctx, o); err != nil {
		return iqkvs.ScanError(err)
	}
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		left := o.Limit
		for i := range s.members {
			sc, ok := iqkvs.ScannerOf(s.memberFeatures[i])
			if !ok {
				yield(iqkvs.ScanEntry{}, s.unsupported(iqkvs.OpScan))
				return
			}
			part := o
			if !o.Unbounded {
				part.Limit = left
			}
			for entry, err := range sc.Scan(ctx, part) {
				if !yield(entry, err) {
					return
				}
				if err == nil && !o.Unbounded {
					if left--; left <= 0 {
						return
					}
				}
			}
		}
	}
}

// refuseScan returns the error owed a caller whose enumeration the router
// answers itself, and nil for one it passes to the members: invalid options,
// and a walk [unservable] says the members in turn cannot give.
//
// What is refused here reaches no member, so the router answers in the
// members' place. A closed router has been reported already, by gate, as it is
// for every operation the router offers, one with a nil context included. After
// that, this reports a nil context and then a cancelled one ahead of the
// refusal, which is the order the memory engines at their default report them
// in, before they validate options or judge a walk: a nil context is invalid
// whatever it asks, and a caller who has given up, told unsupported or
// invalid, would be told to change the request when what has to change is
// when it is made. A member that checks them in another order, or, as a memory
// engine built with CheckContext off does, never checks a cancelled context,
// would have answered differently. The options are validated after the two
// contexts and before the walk is judged, so that a malformed request is the
// invalid argument [iqkvs.ScanOptions.Validate] reports, and not an
// unsupported one.
//
// An enumeration the router serves is passed to the members without its
// context being looked at here, and each member says for itself whether it is
// nil or done.
func (s *Store) refuseScan(ctx context.Context, o iqkvs.ScanOptions) error {
	invalid := o.Validate()
	if invalid == nil && !unservable(o) {
		return nil
	}
	if ctx == nil {
		return s.nilContext(iqkvs.OpScan)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if invalid != nil {
		return invalid
	}
	return s.unsupported(iqkvs.OpScan)
}

// unservable reports whether o asks for what an enumeration of every member in
// turn cannot give: a single moment, an order, and so a range or a reverse
// walk, and a place to resume from. Each member's part is in that member's
// order, and the parts follow one another, so a range has no first key across
// them, a limited range is an arbitrary part of it, and a reverse walk
// reverses each member and not the whole. Ranges and reverse walks used to be
// passed to every member and the parts concatenated.
func unservable(o iqkvs.ScanOptions) bool {
	return o.Consistent || o.Direction == iqkvs.Reverse || o.Start != "" || o.End != "" || o.Cursor != ""
}

// Keys yields the keys matching o, on the terms [Store.Scan] states.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	_, has := iqkvs.ScannerOf(s.features)
	if err := s.gate(iqkvs.OpScan, has); err != nil {
		return iqkvs.KeyScanError(err)
	}
	if err := s.refuseScan(ctx, o); err != nil {
		return iqkvs.KeyScanError(err)
	}
	return func(yield func(string, error) bool) {
		left := o.Limit
		for i := range s.members {
			sc, ok := iqkvs.ScannerOf(s.memberFeatures[i])
			if !ok {
				yield("", s.unsupported(iqkvs.OpScan))
				return
			}
			part := o
			if !o.Unbounded {
				part.Limit = left
			}
			for key, err := range sc.Keys(ctx, part) {
				if !yield(key, err) {
					return
				}
				if err == nil && !o.Unbounded {
					if left--; left <= 0 {
						return
					}
				}
			}
		}
	}
}

// NewIterator returns a pull-style enumeration over every member in turn.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	_, has := s.features.IteratorScanner()
	if err := s.gate(iqkvs.OpScan, has); err != nil {
		return nil, err
	}
	if err := s.refuseScan(ctx, o); err != nil {
		return nil, err
	}
	return &chained{store: s, ctx: ctx, opts: o, left: o.Limit}, nil
}

// DeletePrefix removes every key beginning with prefix, on every member.
//
// The prefix is not a placement, so the keys under it are spread over every
// member and each of them must be asked. A partial failure names the members
// that refused.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	_, has := s.features.PrefixDeleter()
	if err := s.gate(iqkvs.OpDelete, has); err != nil {
		return err
	}
	return s.fanOut(func(i int) error {
		p, ok := s.memberFeatures[i].PrefixDeleter()
		if !ok {
			return s.unsupported(iqkvs.OpDelete)
		}
		return p.DeletePrefix(ctx, prefix)
	})
}

// Len returns the number of entries, summed over the members.
//
// It is a sum over N moments rather than a count at one, which is why
// [iqkvs.CapExactLen] is dropped and the level is weakened.
func (s *Store) Len(ctx context.Context) (int64, error) {
	_, has := s.features.Sizer()
	if err := s.gate(iqkvs.OpLen, has); err != nil {
		return -1, err
	}
	return s.sum(iqkvs.OpLen, func(i int) (int64, error) {
		z, ok := s.memberFeatures[i].Sizer()
		if !ok {
			return 0, s.unsupported(iqkvs.OpLen)
		}
		return z.Len(ctx)
	})
}

// Bytes returns the size in bytes, summed over the members.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	_, has := s.features.Sizer()
	if err := s.gate(iqkvs.OpBytes, has); err != nil {
		return -1, err
	}
	return s.sum(iqkvs.OpBytes, func(i int) (int64, error) {
		z, ok := s.memberFeatures[i].Sizer()
		if !ok {
			return 0, s.unsupported(iqkvs.OpBytes)
		}
		return z.Bytes(ctx)
	})
}

// LenPrefix returns the number of entries under prefix, summed over the members.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	_, has := s.features.PrefixCounter()
	if err := s.gate(iqkvs.OpLen, has); err != nil {
		return -1, err
	}
	return s.sum(iqkvs.OpLen, func(i int) (int64, error) {
		p, ok := s.memberFeatures[i].PrefixCounter()
		if !ok {
			return 0, s.unsupported(iqkvs.OpLen)
		}
		return p.LenPrefix(ctx, prefix)
	})
}

// sum adds one number from each member, and reports no number at all when any
// of them could not answer.
//
// A sum missing a member is not a smaller store, it is a store one of whose
// parts did not reply, and returning it would let a caller act on a total that
// is wrong by an unknown amount.
func (s *Store) sum(op iqkvs.Operation, of func(int) (int64, error)) (int64, error) {
	var total int64
	for i := range s.members {
		n, err := of(i)
		if err != nil {
			return -1, err
		}
		if n < 0 {
			return -1, s.unsupported(op)
		}
		total += n
	}
	return total, nil
}

// Clear empties every member.
//
// N clears are not one clear: a failure partway leaves some members empty and
// others as they were, and the error names which.
func (s *Store) Clear(ctx context.Context) error {
	_, has := s.features.Clearer()
	if err := s.gate(iqkvs.OpClear, has); err != nil {
		return err
	}
	return s.fanOut(func(i int) error {
		c, ok := s.memberFeatures[i].Clearer()
		if !ok {
			return s.unsupported(iqkvs.OpClear)
		}
		return c.Clear(ctx)
	})
}

// Flush pushes every member's buffered writes to its backend.
func (s *Store) Flush(ctx context.Context) error {
	_, has := s.features.Flusher()
	if err := s.gate(iqkvs.OpFlush, has); err != nil {
		return err
	}
	return s.fanOut(func(i int) error {
		fl, ok := s.memberFeatures[i].Flusher()
		if !ok {
			return s.unsupported(iqkvs.OpFlush)
		}
		return fl.Flush(ctx)
	})
}

// Ping reports whether every member responds.
//
// Every one of them, not one: a member that is down takes its share of the key
// space with it, so a router with a member down is not a healthy store and
// saying otherwise would be the most misleading answer available.
func (s *Store) Ping(ctx context.Context) error {
	_, has := s.features.Pinger()
	if s.closed.Load() {
		return s.closedErr(iqkvs.OpPing)
	}
	if !has {
		return nil
	}
	return s.fanOut(func(i int) error {
		p, ok := s.memberFeatures[i].Pinger()
		if !ok {
			return nil
		}
		return p.Ping(ctx)
	})
}

// Watch merges the members' feeds into one.
//
// Each member's events arrive on their own goroutine and are funnelled into one
// sequence, which ends when the caller stops ranging or the context ends. A
// [iqkvs.WatchOptions.FromVersion] is refused: a version belongs to the member
// that minted it, and there is no one position in a merged feed to resume from.
//
// A nil context is reported as [iqkvs.ErrInvalidArgument] after a closed store
// and ahead of that refusal, because it is invalid whatever it asks. It has to
// be reported here rather than by the members: the merged feed derives its
// own context from the caller's, and deriving one from a nil context panicked.
// A context that has already ended is reported next, with its own error, ahead
// of that refusal and of the merge, as the router's walks report it ahead of
// refusing one: a caller who has given up, told unsupported, would be told to
// change the request when what has to change is when it is made. It is
// reported ahead of the merge because the merged feed, ranged over with a
// context that has ended, can end with no error: each member's goroutine
// chooses at random between passing on what its member reported and seeing
// the context end, and the feed ends silently whenever every one of them
// chooses the second.
func (s *Store) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	_, has := s.features.Watcher()
	if err := s.gate(iqkvs.OpWatch, has); err != nil {
		return watchError(err)
	}
	if ctx == nil {
		return watchError(s.nilContext(iqkvs.OpWatch))
	}
	if err := ctx.Err(); err != nil {
		return watchError(err)
	}
	if len(o.FromVersion.Token) != 0 {
		return watchError(s.unsupported(iqkvs.OpWatch))
	}
	return func(yield func(iqkvs.Event, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		type message struct {
			event iqkvs.Event
			err   error
		}
		// Unbuffered, so that a member producing events faster than the caller
		// consumes them blocks on its own goroutine rather than growing a
		// buffer this wrapper would then have to bound. Each member's own
		// watch already bounds itself and reports what it dropped.
		ch := make(chan message)
		var wg sync.WaitGroup
		for i := range s.members {
			w, ok := s.memberFeatures[i].Watcher()
			if !ok {
				yield(iqkvs.Event{}, s.unsupported(iqkvs.OpWatch))
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				for event, err := range w.Watch(ctx, o) {
					select {
					case ch <- message{event: event, err: err}:
					case <-ctx.Done():
						return
					}
				}
			}()
		}
		go func() {
			wg.Wait()
			close(ch)
		}()

		for m := range ch {
			if !yield(m.event, m.err) {
				cancel()
				// Drained rather than abandoned: a member's goroutine blocked
				// on the send would otherwise outlive this call, and the count
				// kvtest takes would find it.
				for range ch {
				}
				return
			}
		}
	}
}

// watchError is a feed that yields one failure, for the refusals above.
func watchError(err error) iter.Seq2[iqkvs.Event, error] {
	return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
}

// Stats returns this wrapper's own counters.
//
// Its own, not the members' summed: the members are independent backends whose
// counters are the whole of each backend's traffic, and adding them reports a
// store that does not exist. What is counted here is what passed through this
// seam, which is what a caller of this store asked for.
//
// [iqkvs.Stats.Entries] stays at zero, which the field documents as unknown
// rather than none. The number of entries is [Store.Len]'s question and it
// costs a call to every member.
func (s *Store) Stats() iqkvs.Stats {
	st := iqkvs.Stats{
		ReadAccounting: true,
		Gets:           s.gets.Load(),
		Hits:           s.hits.Load(),
		Misses:         s.misses.Load(),
		Sets:           s.sets.Load(),
		Deletes:        s.deletes.Load(),
		Batches:        s.batches.Load(),
		BatchKeys:      s.batchKeys.Load(),
	}
	if writes := st.Sets + st.Deletes; writes > 0 {
		st.ObservedReadWriteRatio = float64(st.Gets) / float64(writes)
	}
	return st
}

// countRead records one read at this seam.
func (s *Store) countRead(found bool, err error) {
	if err != nil {
		return
	}
	s.gets.Add(1)
	switch {
	case found:
		s.hits.Add(1)
	default:
		s.misses.Add(1)
	}
}

// countResult records one key of a batch read.
func (s *Store) countResult(r iqkvs.GetResult) {
	if r.Err != nil {
		return
	}
	s.gets.Add(1)
	switch {
	case r.Found:
		s.hits.Add(1)
	default:
		s.misses.Add(1)
	}
}

// countWrite records one write at this seam.
func (s *Store) countWrite(counter *atomic.Uint64, err error) {
	if err == nil {
		counter.Add(1)
	}
}

// countBatch records one batch and the keys it carried.
func (s *Store) countBatch(keys int) {
	s.batches.Add(1)
	s.batchKeys.Add(uint64(keys)) //nolint:gosec // a count of keys in a batch, never negative
}

// Txn refuses because a callback can discover keys after the transaction
// begins, preventing the router from rejecting cross-shard work up front.
// Forwarding would advertise atomicity across independently committed shards.
func (s *Store) Txn(context.Context, func(iqkvs.Tx) error) error {
	return s.unsupported(iqkvs.OpTxn)
}

// SaveImage refuses: N images taken at N moments are not one image, and one
// restored into a different member count would place every key elsewhere.
func (s *Store) SaveImage(context.Context, io.Writer) error {
	return s.unsupported(iqkvs.OpSaveImage)
}

// LoadImage refuses, for the reason [Store.SaveImage] does.
func (s *Store) LoadImage(context.Context, io.Reader) error {
	return s.unsupported(iqkvs.OpLoadImage)
}

// chained is the pull-style enumeration over every member in turn.
type chained struct {
	store *Store
	ctx   context.Context //nolint:containedctx // an Iterator's Next takes one too, and this is the one it was opened with
	opts  iqkvs.ScanOptions

	at   int
	left int
	it   iqkvs.Iterator
	err  error
	done bool
}

// Next advances to the next entry, moving to the next member when one is
// exhausted.
func (c *chained) Next(ctx context.Context) bool {
	for !c.done && c.err == nil {
		if c.it == nil {
			if c.at >= len(c.store.members) {
				c.done = true
				return false
			}
			is, ok := c.store.memberFeatures[c.at].IteratorScanner()
			if !ok {
				c.err = c.store.unsupported(iqkvs.OpScan)
				return false
			}
			part := c.opts
			if !c.opts.Unbounded {
				part.Limit = c.left
			}
			it, err := is.NewIterator(c.ctx, part)
			if err != nil {
				c.err = err
				return false
			}
			c.it = it
			c.at++
		}
		if c.it.Next(ctx) {
			if !c.opts.Unbounded {
				if c.left--; c.left <= 0 {
					c.done = true
				}
			}
			return true
		}
		if err := c.it.Err(); err != nil {
			c.err = err
			return false
		}
		c.err = c.it.Close()
		c.it = nil
		if c.err != nil {
			return false
		}
	}
	return false
}

// Key returns the current entry's key.
func (c *chained) Key() string {
	if c.it == nil {
		return ""
	}
	return c.it.Key()
}

// Value returns the current entry's value.
func (c *chained) Value() []byte {
	if c.it == nil {
		return nil
	}
	return c.it.Value()
}

// Version returns the current entry's version, which is the member's.
func (c *chained) Version() iqkvs.Version {
	if c.it == nil {
		return iqkvs.Version{}
	}
	return c.it.Version()
}

// Err reports what stopped the enumeration.
func (c *chained) Err() error { return c.err }

// Close releases the member iterator that is open, if any.
func (c *chained) Close() error {
	c.done = true
	if c.it == nil {
		return nil
	}
	it := c.it
	c.it = nil
	return it.Close()
}

// DefaultReplicas is how many points each member is given on the ring.
//
// It is the smoothing factor of a consistent hash, and nothing else: more
// points make the shares of the key space more even and cost memory and one
// extra step of a binary search. A hundred and twenty-eight over eight members
// keeps the largest share within a few percent of the smallest, which is close
// enough that a workload's own key distribution dominates it.
const DefaultReplicas = 128

// ringSalt separates this ring's point hashes from any other use of the same
// hash function, so that a key and a point that happen to be the same string
// do not land on the same number.
const ringSalt = "iqkvs/sharded\x00"

// ring places keys on members by consistent hashing.
//
// It is the package's own and not the caller's. A ring a caller supplies is a
// ring a caller changes, and changing it moves every key that it moves: that
// makes placement a data-placement decision rather than a tuning knob, and the
// only safe way to change it is to build a second store and migrate through a
// mirror.
type ring struct {
	// hashes are the point hashes in ascending order, and owners[i] is the
	// member owning hashes[i]. Two parallel slices rather than a slice of
	// structs, because the search only ever reads the hashes and this keeps
	// the scanned bytes to eight per point.
	hashes []uint64
	owners []int

	members int
}

// newRing builds the ring for a fixed number of members.
func newRing(members, replicas int) *ring {
	r := &ring{
		hashes:  make([]uint64, 0, members*replicas),
		owners:  make([]int, 0, members*replicas),
		members: members,
	}

	type point struct {
		hash  uint64
		owner int
	}
	points := make([]point, 0, members*replicas)
	var buf []byte
	for member := range members {
		for replica := range replicas {
			buf = append(buf[:0], ringSalt...)
			buf = strconv.AppendInt(buf, int64(member), 10)
			buf = append(buf, '#')
			buf = strconv.AppendInt(buf, int64(replica), 10)
			points = append(points, point{hash: fnv1a(string(buf)), owner: member})
		}
	}
	sort.Slice(points, func(i, j int) bool {
		if points[i].hash != points[j].hash {
			return points[i].hash < points[j].hash
		}
		// A collision between two members' points would otherwise make
		// placement depend on the order the sort happened to settle on, which
		// is not a property a hash ring is allowed to have.
		return points[i].owner < points[j].owner
	})
	for _, p := range points {
		r.hashes = append(r.hashes, p.hash)
		r.owners = append(r.owners, p.owner)
	}
	return r
}

// memberFor returns the member a key belongs to.
//
// The first point at or after the key's hash owns it, wrapping at the end,
// which is the placement every consistent hash uses and the reason adding a
// member moves one member's share of the keys rather than all of them.
func (r *ring) memberFor(key string) int {
	if r.members == 1 {
		return 0
	}
	h := fnv1a(key)
	i := sort.Search(len(r.hashes), func(i int) bool { return r.hashes[i] >= h })
	if i == len(r.hashes) {
		i = 0
	}
	return r.owners[i]
}

// fnv1a is the 64-bit FNV-1a hash of a string.
//
// Written out rather than taken from hash/fnv because that package's
// constructor allocates a hash.Hash64 on the heap per call and placement is on
// every operation's path. It is the same function: the same offset basis, the
// same prime, the same order of the exclusive-or and the multiply.
//
// It is not a hash a key can be recovered from and it is not meant to resist
// anybody choosing keys to collide. A caller whose keys come from an adversary
// has a key-distribution problem this ring cannot solve, and picking a keyed
// hash here would change placement between processes, which is the one thing a
// shard router may never do.
func fnv1a(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := range len(s) {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}

// placement names the function keys are placed with, for the descriptor.
//
// The descriptor says it rather than leaving a reader to find it in the source,
// because two stores built by different versions of this package must place
// keys identically or a migration silently loses them, and the only way a
// caller can check that is to read what each one says it does.
func (r *ring) placement(replicas int) string {
	return "keys are placed by FNV-1a/64 on a ring of " + strconv.Itoa(replicas) +
		" points per member over " + strconv.Itoa(r.members) + " members"
}
