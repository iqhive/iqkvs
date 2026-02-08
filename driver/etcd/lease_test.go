package etcd

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/kvtest"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"math"
	"strings"
	"testing"
	"time"
)

// What "provably" means here, which criterion 41 leaves to this
// checkpoint.
//
// The criterion keeps the dedicated lease unless a pooled strategy is several
// times quicker AND provably never shortens a requested expiry. Nothing here
// measures the speed half, so what this checkpoint settles is the second half.
// A checkpoint cannot be green on a paragraph of reasoning, so it is fixed as
// five things, all of which are in this file and in lease.go beside the
// function they are about:
//
//  1. The choice is a pure function of a declared input, [ChooseLease] over
//     [LeaseRequest], so that it can be exercised without a cluster.
//  2. The property it must have is written down as a function,
//     [LeaseInvariant], rather than as prose: the life claimed at the moment of
//     attachment is at least the expiry asked for after rounding up.
//  3. The inputs are the cluster's own answers. A pooled candidate's remaining
//     life is read from the cluster immediately before attaching, and the
//     margin covers the interval between the reading and the attachment and
//     the disagreement between the two clocks. A configuration that claims a
//     margin finer than the second the cluster reports a lease's life in is
//     refused.
//  4. The invariant is checked over a grid and over a fuzzer, seeded with the
//     cases the plan names: a pooled lease found near its own expiry, a failed
//     keepalive, skew in both directions, an expiry at the configured minimum
//     and one on a bucket boundary.
//  5. Two strategies known to be wrong are kept and shown to fail both the
//     property test and an end-to-end assertion, because a proof whose tests
//     pass on a strategy known to be wrong has proved nothing.
//
// What is not proved here is the speed half. Nothing in this checkpoint has
// measured it, so the default stays dedicated and the etcd lease strategy says the measurement
// is owed.

// TestLeaseInvariantOverAGrid drives the pure choice function over every
// strategy and a spread of expiries, candidates and clocks.
func TestLeaseInvariantOverAGrid(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC)
	strategies := []LeaseStrategy{LeaseDedicated, LeaseReuseExact, LeaseBucketed, LeaseProvided, LeaseHybrid}
	requested := []time.Duration{
		time.Millisecond, time.Second, 1500 * time.Millisecond, 2 * time.Second,
		9*time.Second + 999*time.Millisecond, 10 * time.Second, time.Minute, time.Hour,
	}
	buckets := []time.Duration{0, time.Second, 5 * time.Second, time.Minute}
	margins := []time.Duration{0, time.Second, 3 * time.Second}
	candidates := []LeaseState{
		{},
		{ID: 7, Known: true, Remaining: 0, ReadAt: now},
		{ID: 7, Known: true, Remaining: time.Second, ReadAt: now},
		{ID: 7, Known: true, Remaining: 30 * time.Second, ReadAt: now},
		{ID: 7, Known: true, Remaining: time.Hour, ReadAt: now},
		// Read a while ago, which is what makes the difference between the life
		// a lease was reported to have and the life it has now.
		{ID: 7, Known: true, Remaining: 30 * time.Second, ReadAt: now.Add(-29 * time.Second)},
		{ID: 7, Known: true, Remaining: 30 * time.Second, ReadAt: now.Add(-time.Hour)},
		// A clock that went backwards between the reading and now.
		{ID: 7, Known: true, Remaining: 30 * time.Second, ReadAt: now.Add(time.Minute)},
	}

	for _, strategy := range strategies {
		for _, ttl := range requested {
			for _, bucket := range buckets {
				for _, margin := range margins {
					for _, candidate := range candidates {
						req := LeaseRequest{
							Strategy:   strategy,
							Requested:  ttl,
							Now:        now,
							Candidate:  candidate,
							MinTTL:     time.Second,
							Margin:     margin,
							Bucket:     bucket,
							Threshold:  time.Minute,
							ProvidedID: candidate.ID,
						}
						if err := LeaseInvariant(req, ChooseLease(req)); err != nil {
							t.Fatalf("%s with ttl=%v bucket=%v margin=%v candidate=%+v: %v",
								strategy, ttl, bucket, margin, candidate, err)
						}
					}
				}
			}
		}
	}
}

// TestRequiredLifeNeverRoundsDown pins the arithmetic the invariant rests on.
func TestRequiredLifeNeverRoundsDown(t *testing.T) {
	t.Parallel()

	for _, ttl := range []time.Duration{
		time.Nanosecond, time.Millisecond, 999 * time.Millisecond, time.Second,
		time.Second + time.Nanosecond, 59 * time.Second, time.Minute,
	} {
		req := LeaseRequest{Requested: ttl, MinTTL: time.Second, Margin: time.Second}
		got := RequiredLife(req)
		switch {
		case got < ttl:
			t.Errorf("an expiry of %v required only %v", ttl, got)
		case got%LeaseResolution != 0:
			t.Errorf("an expiry of %v required %v, which is not a whole number of seconds", ttl, got)
		case got < req.MinTTL:
			t.Errorf("an expiry of %v required %v, which is below the cluster's minimum lease life", ttl, got)
		}
	}
}

// brokenBucketRoundsDown is a bucketed strategy that rounds the requested life
// down to a bucket boundary instead of up.
//
// It is kept deliberately. It is the plausible mistake: the arithmetic looks
// like every other bucketing in the tree, it passes every test written against
// a request that happens to land on a boundary, and it shortens every other
// request invisibly.
func brokenBucketRoundsDown(req LeaseRequest) LeaseChoice {
	required := RequiredLife(req)
	bucket := max(req.Bucket, LeaseResolution)
	life := (required / bucket) * bucket
	if remaining := req.Candidate.RemainingAt(req.Now); remaining >= required {
		return LeaseChoice{Attach: req.Candidate.ID, Claimed: remaining}
	}
	return LeaseChoice{Grant: true, GrantTTL: life, Claimed: life}
}

// brokenTrustsCachedGrant is a pooled strategy that reuses a lease on the
// strength of what it was granted for rather than what it has left.
//
// It is the other plausible mistake, and it is the expensive one: it saves the
// round trip that reads the candidate's remaining life, so it is the strategy
// somebody reaches for when the pooled variant turns out not to be quick enough
// to earn its place, and it shortens exactly those expiries that are written
// late in a pooled lease's life.
func brokenTrustsCachedGrant(req LeaseRequest) LeaseChoice {
	required := RequiredLife(req)
	life := bucketLife(required, req.Bucket)
	if req.Candidate.Known && req.Candidate.ID != 0 && life >= required {
		return LeaseChoice{Attach: req.Candidate.ID, Claimed: life}
	}
	return LeaseChoice{Grant: true, GrantTTL: life, Claimed: life}
}

// TestBrokenStrategiesFailTheInvariant is the half of the proof that decides
// the proof is worth anything.
//
// A property test that passed on a strategy known to shorten an expiry would
// have shown that the property test cannot see the defect, not that the
// shipping strategies are right.
func TestBrokenStrategiesFailTheInvariant(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC)
	cases := map[string]struct {
		choose func(LeaseRequest) LeaseChoice
		req    LeaseRequest
	}{
		"a bucket that rounds down": {
			choose: brokenBucketRoundsDown,
			req: LeaseRequest{
				Strategy: LeaseBucketed, Requested: 3 * time.Second, Now: now,
				MinTTL: time.Second, Margin: time.Second, Bucket: 5 * time.Second,
			},
		},
		"an attach that trusts a cached grant": {
			choose: brokenTrustsCachedGrant,
			req: LeaseRequest{
				Strategy: LeaseBucketed, Requested: 3 * time.Second, Now: now,
				MinTTL: time.Second, Margin: time.Second, Bucket: 10 * time.Second,
				Candidate: LeaseState{ID: 9, Known: true, Remaining: 10 * time.Second, ReadAt: now.Add(-9 * time.Second)},
			},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if err := LeaseInvariant(tc.req, tc.choose(tc.req)); err == nil {
				t.Fatal("the invariant held for a strategy that is known to shorten an expiry, so it cannot decide anything about the ones that ship")
			}
			// And the strategy that ships, on the same input, holds.
			if err := LeaseInvariant(tc.req, ChooseLease(tc.req)); err != nil {
				t.Errorf("the shipping strategy failed its own invariant on the same input: %v", err)
			}
		})
	}
}

// TestExpiryIsNeverShortenedEndToEnd is the other end of the same proof: the
// assertion against a running cluster, taking its deadline from the cluster's
// acceptance of the write rather than from the caller's own call, and reading
// what the cluster gave the key rather than trusting what was asked for it.
// How close to that acceptance a caller on this side of the socket can get is
// [pooledExpiryShortfall]'s to say, and it says it.
func TestExpiryIsNeverShortenedEndToEnd(t *testing.T) {
	t.Parallel()
	h := newHarness()

	shipping := []struct {
		name string
		opts []Option
	}{
		{"dedicated", []Option{WithLeases(LeaseDedicated)}},
		{"reuse", []Option{WithLeases(LeaseReuseExact)}},
		{"bucketed", []Option{WithLeases(LeaseBucketed), withBucket(10 * time.Second)}},
		{"hybrid", []Option{WithLeases(LeaseHybrid), withBucket(10 * time.Second)}},
	}
	for _, tc := range shipping {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := h.open(t, tc.opts...)
			if err := pooledExpiryShortfall(t.Context(), store); err != nil {
				t.Errorf("%s shortened an expiry: %v", tc.name, err)
			}
		})
	}

	broken := map[string]func(LeaseRequest) LeaseChoice{
		"a bucket that rounds down":            brokenBucketRoundsDown,
		"an attach that trusts a cached grant": brokenTrustsCachedGrant,
	}
	for name, choose := range broken {
		t.Run("broken/"+name, func(t *testing.T) {
			t.Parallel()
			store := h.open(t, WithLeases(LeaseBucketed), withBucket(10*time.Second))
			store.leases.choose = choose
			// The renewal a write makes once it is accepted is switched off.
			// It renews whatever lease does not cover the expiry asked for,
			// so it rescues these strategies as surely as it rescues a slow
			// write, and what this decides is whether the assertion can see a
			// strategy's own defect.
			store.leases.renew = func(context.Context, clientv3.LeaseID) error { return nil }
			if err := pooledExpiryShortfall(t.Context(), store); err == nil {
				t.Errorf("%s passed the end-to-end assertion, so the assertion cannot decide anything about the strategies that ship", name)
			}
		})
	}
}

// pooledExpiryShortfall writes into a pooled lease late in its life and reports
// whether the key was gone before the expiry it was written with.
//
// The shape is what makes a pooled strategy interesting and what makes a wrong
// one wrong: the first write grants a lease for the bucket's width, and the
// second write arrives when most of that width has already gone.
//
// Where the deadline comes from is the rest of it, and it is what the caller's
// comment claims. The moment the cluster accepted the write cannot be observed
// from here, but it is bounded: it happened before the call returned, so a
// deadline taken from the return is never earlier than the cluster's own. Taken
// from before the call, as this used to, the wait ended a round trip early and
// a shortfall smaller than a round trip passed, which is the direction criterion 41's
// criterion is about. The lease the key ended up on is read back as well,
// because that is the cluster's own account of how long the key has and is the
// only form of the question that can be answered without waiting for it.
func pooledExpiryShortfall(ctx context.Context, store *Store) error {
	if err := store.SetTTL(ctx, "first", []byte("v"), 2*time.Second); err != nil {
		return fmt.Errorf("the first write failed: %w", err)
	}

	// Long enough that a lease granted for the bucket's width has little left.
	time.Sleep(8 * time.Second)

	const asked = 4 * time.Second
	if err := store.SetTTL(ctx, "second", []byte("v"), asked); err != nil {
		return fmt.Errorf("the second write failed: %w", err)
	}
	accepted := time.Now()

	// A lease's remaining life is reported in whole seconds truncated
	// downwards, so a report can be a second under the truth, and the time
	// this read itself takes is added back for the same reason: both are
	// allowances for what the cluster's answer cannot say. A strategy that
	// attached a lease with most of a bucket already gone is under by several
	// seconds rather than by one, which is what the broken strategies driven
	// through this helper are.
	_, remaining, err := leaseLife(ctx, store, "second")
	if err != nil {
		return fmt.Errorf("reading the life the cluster gave the key: %w", err)
	}
	if elapsed := time.Since(accepted); remaining+LeaseResolution+elapsed < asked {
		return fmt.Errorf("the cluster reports %v left on a key it accepted %v ago carrying an expiry of %v",
			remaining, elapsed.Round(time.Millisecond), asked)
	}

	for time.Since(accepted) < asked {
		_, found, err := store.Get(ctx, "second")
		if err != nil {
			return fmt.Errorf("reading back: %w", err)
		}
		if !found {
			return fmt.Errorf("the key was gone %v after the cluster accepted a write asking for %v", time.Since(accepted), asked)
		}
		time.Sleep(200 * time.Millisecond)
	}
	return nil
}

// FuzzEtcd_LeaseBucketing drives the pure choice function over inputs no
// cluster would produce.
//
// The seeds are the cases the plan names: a pooled lease found near its own
// expiry, a failed keepalive, which is a candidate whose remaining life is
// nothing, skew in both directions, an expiry at the configured minimum and one
// on a bucket boundary.
func FuzzEtcd_LeaseBucketing(f *testing.F) {
	// strategy, requested, minTTL, margin, bucket, threshold, candidateRemaining, readAgo
	f.Add(0, int64(time.Second), int64(time.Second), int64(0), int64(time.Second), int64(time.Minute), int64(0), int64(0))
	f.Add(2, int64(3*time.Second), int64(time.Second), int64(time.Second), int64(10*time.Second), int64(time.Minute), int64(10*time.Second), int64(9*time.Second))
	f.Add(2, int64(time.Second), int64(time.Second), int64(time.Second), int64(10*time.Second), int64(time.Minute), int64(0), int64(0))
	f.Add(1, int64(5*time.Second), int64(time.Second), int64(2*time.Second), int64(time.Second), int64(time.Minute), int64(30*time.Second), int64(-time.Minute))
	f.Add(1, int64(5*time.Second), int64(time.Second), int64(2*time.Second), int64(time.Second), int64(time.Minute), int64(30*time.Second), int64(time.Minute))
	f.Add(2, int64(10*time.Second), int64(time.Second), int64(time.Second), int64(10*time.Second), int64(time.Minute), int64(20*time.Second), int64(time.Second))
	f.Add(4, int64(time.Hour), int64(time.Second), int64(time.Second), int64(time.Minute), int64(time.Minute), int64(0), int64(0))
	f.Add(3, int64(time.Second), int64(time.Second), int64(time.Second), int64(time.Second), int64(time.Minute), int64(time.Hour), int64(0))

	strategies := []LeaseStrategy{LeaseDedicated, LeaseReuseExact, LeaseBucketed, LeaseProvided, LeaseHybrid}
	now := time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC)

	f.Fuzz(func(t *testing.T, strategy int, requested, minTTL, margin, bucket, threshold, remaining, readAgo int64) {
		clamp := func(v int64) time.Duration {
			// A duration beyond a century is arithmetic nobody is asking about
			// and is where an addition overflows, which would be a defect in
			// the test rather than in the strategy.
			const limit = int64(100 * 365 * 24 * time.Hour)
			if v > limit {
				v = limit
			}
			if v < -limit {
				v = -limit
			}
			return time.Duration(v)
		}

		req := LeaseRequest{
			Strategy:   strategies[((strategy%len(strategies))+len(strategies))%len(strategies)],
			Requested:  clamp(requested),
			Now:        now,
			MinTTL:     clamp(minTTL),
			Margin:     clamp(margin),
			Bucket:     clamp(bucket),
			Threshold:  clamp(threshold),
			ProvidedID: 11,
			Candidate: LeaseState{
				ID: 11, Known: true, Remaining: clamp(remaining), ReadAt: now.Add(-clamp(readAgo)),
			},
		}
		if req.Requested <= 0 || req.MinTTL <= 0 {
			// A store never asks for a lease for a non-positive expiry: a write
			// with one is a write with no lease, which the seam decides before
			// the strategy is reached.
			return
		}
		if err := LeaseInvariant(req, ChooseLease(req)); err != nil {
			t.Fatalf("%+v: %v", req, err)
		}
	})
}

// TestPooledLeasesAreShared decides that a pooled strategy actually pools,
// which is the only reason to have one.
func TestPooledLeasesAreShared(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t, WithLeases(LeaseBucketed), withBucket(pooledBucket))
	ctx := t.Context()

	for _, key := range []string{"a", "b", "c"} {
		if err := store.SetTTL(ctx, key, []byte("v"), 5*time.Second); err != nil {
			t.Fatalf("writing %q: %v", key, err)
		}
	}

	leases := map[int64]struct{}{}
	for _, key := range []string{"a", "b", "c"} {
		resp, err := store.Client().Get(ctx, store.native(key))
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.Kvs) != 1 {
			t.Fatalf("%q is not there", key)
		}
		leases[resp.Kvs[0].Lease] = struct{}{}
	}
	if len(leases) != 1 {
		t.Errorf("three writes with one expiry took %d leases, so the pooled strategy is not pooling", len(leases))
	}

	// And the dedicated strategy takes one each, which is what it costs and
	// what criterion 41's speed half is about.
	dedicated := newHarness().open(t, WithLeases(LeaseDedicated))
	own := map[int64]struct{}{}
	for _, key := range []string{"a", "b", "c"} {
		if err := dedicated.SetTTL(ctx, key, []byte("v"), 5*time.Second); err != nil {
			t.Fatal(err)
		}
		resp, err := dedicated.Client().Get(ctx, dedicated.native(key))
		if err != nil {
			t.Fatal(err)
		}
		own[resp.Kvs[0].Lease] = struct{}{}
	}
	if len(own) != 3 {
		t.Errorf("three writes under the dedicated strategy took %d leases, want three", len(own))
	}
}

// leaseOf returns the lease the cluster says a key carries.
func leaseOf(tb testing.TB, store *Store, key string) int64 {
	tb.Helper()
	resp, err := store.Client().Get(tb.Context(), store.native(key))
	if err != nil {
		tb.Fatalf("reading %q off the cluster: %v", key, err)
	}
	if len(resp.Kvs) != 1 {
		tb.Fatalf("%q is not in the cluster", key)
	}
	if resp.Kvs[0].Lease == 0 {
		tb.Fatalf("%q carries no lease, so it has no expiry at all", key)
	}
	return resp.Kvs[0].Lease
}

// TestProvidedLeaseIsNotShipped decides criterion 41's rule that a strategy which
// cannot pass the conformance suite is not shipped, and records why this one
// cannot.
//
// The strategy itself is sound: the choice function attaches the application's
// lease when it can honour the expiry and refuses when it cannot, and the
// property test and the fuzz target cover both. What it cannot do is report an
// expiry the portable way, because a key on a lease with ten minutes left has
// ten minutes left whatever expiry the caller asked for, and the suite's
// expiry-reporting case reads that number. So Open refuses the configuration
// and the seam keeps the implementation.
func TestProvidedLeaseIsNotShipped(t *testing.T) {
	t.Parallel()
	h := newHarness()
	ctx := t.Context()

	client := rawClient(t, []string{shared.Endpoint()})
	grant, err := client.Grant(ctx, 5)
	if err != nil {
		t.Fatalf("granting a lease to provide: %v", err)
	}

	_, err = Open(ctx, h.config(WithProvidedLease(int64(grant.ID))))
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("opening a store with an application-provided lease returned %v, want a refusal", err)
	}

	// The strategy behind the seam still refuses a write it cannot honour,
	// which is the property the refusal above is not a substitute for.
	now := time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC)
	req := LeaseRequest{
		Strategy: LeaseProvided, Requested: time.Hour, Now: now,
		MinTTL: time.Second, Margin: time.Second, ProvidedID: 11,
		Candidate: LeaseState{ID: 11, Known: true, Remaining: 5 * time.Second, ReadAt: now},
	}
	choice := ChooseLease(req)
	if choice.Refusal == "" {
		t.Error("a lease with five seconds left was attached to an hour-long expiry")
	}
	if err := LeaseInvariant(req, choice); err != nil {
		t.Errorf("the refusal broke the invariant: %v", err)
	}

	req.Requested = time.Second
	choice = ChooseLease(req)
	if choice.Refusal != "" || choice.Attach != 11 {
		t.Errorf("a lease with five seconds left was not attached to a one second expiry: %+v", choice)
	}
}

// TestAnExpiryLongerThanAnyLeaseIsRefusedBeforeAnythingIsSent decides the
// refusal this driver makes on the caller's own side, which is what the test
// named for a failed grant used to decide.
//
// [ChooseLease] refuses an expiry longer than the longest lease the cluster
// grants, so nothing is sent and the caller pays no round trip for an answer
// that is known here. That is a different fact from the one
// [TestLeaseGrantFailureIsClassified] decides, and it is now under a name that
// says which of the two it is: a reader looking for the cluster's refusal of a
// grant used to find this instead, and a grant whose failure was swallowed
// passed it.
func TestAnExpiryLongerThanAnyLeaseIsRefusedBeforeAnythingIsSent(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	err := store.SetTTL(ctx, "k", []byte("v"), time.Duration(math.MaxInt64))
	if err == nil {
		t.Fatal("a lease beyond what the cluster can represent was granted")
	}
	if !errors.Is(err, iqkvs.ErrInvalidTTL) {
		t.Errorf("an expiry longer than any lease is %v, want the sentinel this driver refuses an expiry with", err)
	}
	var opErr *iqkvs.OpError
	ok := errors.As(err, &opErr)
	if !ok {
		t.Fatalf("the failure is not an *OpError: %v", err)
	}
	if opErr.Kind != iqkvs.KindInvalid {
		t.Errorf("a lease the cluster cannot represent is classified %v, want an argument the caller got wrong", opErr.Kind)
	}
	if _, found, _ := store.Get(ctx, "k"); found {
		t.Error("a write whose expiry was refused was applied anyway")
	}
}

// TestLeaseGrantFailureIsClassified decides what a caller is told when the
// cluster refuses to grant the lease their expiry needs, and it is the only
// thing in this module that drives [wrapLeaseError].
//
// The refusal has to be the cluster's own, and arranging that is the whole
// difficulty. This driver refuses an impossible expiry before it sends
// anything, so a test that asked for one exercised that refusal and never
// reached [leaseSeam.grant]: a grant whose error was thrown away, handing a
// caller who asked for an expiry a key that has none, passed such a test and
// passed the rest of the module with a cluster up. So the grant is failed at
// the seam the deliberately broken strategies already use, by asking the
// cluster for a lease longer than it will grant, and what comes back is the
// cluster's own answer to a grant it read and refused.
//
// Two things are then held. The classification, because a caller branches on
// it and a request the cluster read and refused is an argument that caller got
// wrong rather than an outage worth retrying. And the scrub, because the text
// is the cluster's rather than this driver's and a lease call is the one
// surface in this module where such text reaches a caller through a function of
// its own.
func TestLeaseGrantFailureIsClassified(t *testing.T) {
	t.Parallel()
	h := newHarness()
	ctx := t.Context()

	store := h.open(t)
	store.leases.choose = askForALeaseTheClusterWillRefuse

	err := store.SetTTL(ctx, "k", []byte("v"), time.Second)
	if err == nil {
		t.Fatal("the write succeeded, so either the cluster granted a lease longer than the longest it grants or the grant failed " +
			"and its failure was swallowed, which is a caller who asked for an expiry holding a key with none")
	}
	if !errors.Is(err, rpctypes.ErrLeaseTTLTooLarge) {
		t.Fatalf("the failure is not the cluster's refusal of the grant, so this test is deciding something else: %v", err)
	}

	var opErr *iqkvs.OpError
	ok := errors.As(err, &opErr)
	if !ok {
		t.Fatalf("a grant that failed is not an *OpError: %v", err)
	}
	switch {
	case opErr.Kind != iqkvs.KindInvalid:
		t.Errorf("a grant the cluster read and refused is classified %v, want an argument the caller got wrong", opErr.Kind)
	case opErr.Retry != iqkvs.RetryNever:
		t.Errorf("a grant the cluster read and refused says %v, and asking again for what it has just refused changes nothing", opErr.Retry)
	case opErr.Ambiguous:
		t.Error("a grant that failed is reported as ambiguous, and a lease that was never granted is carrying nobody's key")
	}
	if _, found, _ := store.Get(ctx, "k"); found {
		t.Error("a write whose lease could not be granted was applied anyway, so a caller who asked for an expiry holds a key with none")
	}

	t.Run("TheClustersOwnTextIsScrubbed", func(t *testing.T) {
		// The credential is the cluster's own words rather than a string
		// written here, so the check cannot go quiet the day the cluster words
		// its refusal differently: what the scrub is asked to remove is text
		// this run has just watched the cluster produce, and the first
		// assertion below is that it produced it.
		refusal := clustersOwnText(t, err)
		if !strings.Contains(err.Error(), refusal) {
			t.Fatal("the failure does not carry the cluster's own words, so a store configured with them would have nothing to scrub")
		}

		cfg := h.config()
		cfg.Username = testUsername
		cfg.Password = refusal
		credentialled, openErr := Open(ctx, cfg)
		if openErr != nil {
			t.Fatalf("opening a store whose configuration carries a credential: %v", openErr)
		}
		t.Cleanup(func() { _ = credentialled.Close() })
		credentialled.leases.choose = askForALeaseTheClusterWillRefuse

		// Nothing below prints the error, because the error is what is under
		// test and this test's credential is a run of it.
		scrubbed := credentialled.SetTTL(ctx, "k", []byte("v"), time.Second)
		if scrubbed == nil {
			t.Fatal("the second store's grant was accepted, so there is no failure to scrub")
		}
		if strings.Contains(scrubbed.Error(), refusal) {
			t.Errorf("a failed grant's error carries the configured credential; the message is %d bytes and is not printed here", len(scrubbed.Error()))
		}
		if errors.Is(scrubbed, rpctypes.ErrLeaseTTLTooLarge) {
			t.Error("the cluster's own error is still under the text the scrub replaced, so the credential is still printable through the cause")
		}
		// The classification survives a scrub that could not keep the cause,
		// which is the trade [scrubbedError] documents and the reason a caller
		// branches on the kind rather than on the chain.
		var scrubbedOp *iqkvs.OpError
		ok := errors.As(scrubbed, &scrubbedOp)
		if !ok {
			t.Fatal("a scrubbed failure is not an *OpError, so the classification went with the text")
		}
		if scrubbedOp.Kind != opErr.Kind || scrubbedOp.Retry != opErr.Retry {
			t.Errorf("the scrub changed the classification to %v and %v, from %v and %v over the same refusal",
				scrubbedOp.Kind, scrubbedOp.Retry, opErr.Kind, opErr.Retry)
		}
	})
}

// askForALeaseTheClusterWillRefuse is a strategy that asks for a lease longer
// than the longest the cluster grants.
//
// It is how a grant is failed at the server without breaking the cluster, and
// it is the only way this test can reach the grant at all: [ChooseLease]
// refuses such an expiry before anything is sent, so no argument a caller can
// pass produces a lease call the cluster then refuses. Everything else about
// the choice is what the shipping strategies would have decided, so what fails
// is the grant and nothing before it.
func askForALeaseTheClusterWillRefuse(req LeaseRequest) LeaseChoice {
	required := RequiredLife(req)
	return LeaseChoice{Grant: true, GrantTTL: MaxLeaseLife + time.Hour, Claimed: required}
}

// clustersOwnText returns the words the cluster itself used in a failure,
// without this driver's wrapping around them.
//
// It is read out of the error rather than written down, so that a test asking
// the scrub to remove it is asking about text the cluster really produced
// rather than about a sentence somebody copied here once.
func clustersOwnText(tb testing.TB, err error) string {
	tb.Helper()
	var etcdErr rpctypes.EtcdError
	ok := errors.As(err, &etcdErr)
	if !ok {
		tb.Fatalf("the failure carries no error of the cluster's own: %v", err)
	}
	return etcdErr.Error()
}

// TestStaleLeaseLeftBySupersededWrite decides the third thing the leases owe
// under any strategy: a key written with an expiry and then written without one
// is persistent, and the lease it was on is left alone rather than revoked.
//
// Left alone matters because a pooled lease carries other keys, and revoking
// one at the moment a single key stops needing it would delete them.
func TestStaleLeaseLeftBySupersededWrite(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t, WithLeases(LeaseBucketed), withBucket(pooledBucket))
	ctx := t.Context()

	if err := store.SetTTL(ctx, "a", []byte("v"), 20*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := store.SetTTL(ctx, "b", []byte("v"), 20*time.Second); err != nil {
		t.Fatal(err)
	}
	resp, err := store.Client().Get(ctx, store.native("a"))
	if err != nil {
		t.Fatal(err)
	}
	lease := resp.Kvs[0].Lease

	if err := store.Set(ctx, "a", []byte("w")); err != nil {
		t.Fatal(err)
	}
	info, err := store.Expiration(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if info.State != iqkvs.ExpirationPersistent {
		t.Errorf("the superseded key is %v, want persistent", info.State)
	}

	ttl, err := store.Client().TimeToLive(ctx, clientv3ID(lease))
	if err != nil {
		t.Fatal(err)
	}
	if ttl.TTL <= 0 {
		t.Error("the lease the superseded write was on has been revoked, which would take the other keys on it with it")
	}
	if _, found, err := store.Get(ctx, "b"); err != nil || !found {
		t.Errorf("the other key on the shared lease is gone: found=%v err=%v", found, err)
	}
}

// TestEveryStrategyPassesConformance decides the clause that a strategy which
// cannot pass the suite is not shipped.
//
// The bucket widths are the point of the table rather than a detail of it. At
// the default width of one second a bucket holds exactly the life a request
// needs, so the bucketed strategy is exact reuse under another name and the run
// decides nothing about bucketing; the widths below are the ones at which the
// strategy actually rounds, which is where it either keeps the portable
// contract or does not. They are the same widths [TestPooledLeasesAreShared]
// uses to show that pooling pools, so the two cannot be true of different
// stores.
func TestEveryStrategyPassesConformance(t *testing.T) {
	h := newHarness()

	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{"dedicated", []Option{WithLeases(LeaseDedicated)}},
		{"reuse", []Option{WithLeases(LeaseReuseExact)}},
		{"bucketed/default", []Option{WithLeases(LeaseBucketed)}},
		{"bucketed/pooling", []Option{WithLeases(LeaseBucketed), withBucket(pooledBucket)}},
		{"bucketed/wide", []Option{WithLeases(LeaseBucketed), withBucket(2 * time.Minute)}},
		{"hybrid/default", []Option{WithLeases(LeaseHybrid)}},
		{"hybrid/pooling", []Option{
			WithLeases(LeaseHybrid),
			withBucket(pooledBucket),
			// The suite asks its expiry questions with a minute-long expiry and
			// the hybrid's default threshold is a minute, so at the default
			// every one of them takes the dedicated branch and the pooled half
			// of the strategy is never reached. An hour puts them all on the
			// pooled side.
			func(c *Config) { c.LeaseHybridThreshold = time.Hour },
		}},
		// A skew bound is the other thing that lengthens an expiry beyond what
		// the caller asked for, and it does it under every strategy including
		// the dedicated one.
		{"dedicated/withSkewBound", []Option{func(c *Config) { c.ClockSkewBound = 5 * time.Second }}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kvtest.Conformance(t, h.factory(tc.opts...))
		})
	}
}

// TestPooledLeasesPassTheNestedTable runs the wrappers over the one
// configuration whose descriptor differs.
//
// A pooled strategy publishes approximate expiration and a resolution that is
// the bucket rather than a second, and every wrapper builds its own descriptor
// from the store it wraps. A wrapper that dropped the resolution would hand the
// suite a contract that expects an expiry this store cannot give, and the
// failure would look like the driver's. So the nested table is run once for a
// pooled store as well as for the default one, which is where the wrappers are
// otherwise decided.
//
// The two nestings that skip in TestNestedConformance skip here for the same
// reason and are not repeated.
func TestPooledLeasesPassTheNestedTable(t *testing.T) {
	h := newHarness()
	pooled := h.factory(WithLeases(LeaseBucketed), withBucket(pooledBucket))

	t.Run("Emulate", func(t *testing.T) {
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return emulate.Wrap(pooled(tb))
		})
	})

	t.Run("Faulty", func(t *testing.T) {
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return kvtest.NewFaulty(pooled(tb), kvtest.FaultConfig{Seed: 1})
		})
	})

	t.Run("Timeout", func(t *testing.T) {
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return iqkvs.WithTimeout(pooled(tb), timeoutPerOperation)
		})
	})
}

// TestExpiryResolutionBoundsTheOverrun decides the descriptor field the table
// above rests on.
//
// TTL.Resolution is what a caller reads to know how much longer than they asked
// a key may live, and three separate things lengthen an expiry here: the second
// a lease is granted in, the margin every expiry is raised by, and the bucket a
// pooled strategy rounds up to. The check is that the life the cluster actually
// granted is inside the expiry asked for plus exactly what the descriptor
// published, whatever the strategy and whatever the width.
//
// Two things about the shape of it, because the check this replaces could not
// fail. It reads the granted life from the cluster rather than the life the
// store reports remaining: a remaining life is reported in whole seconds and
// truncated downwards, which hides up to a second of an overrun, while the
// grant is the number the cluster agreed to and is exact. And the expiries
// include fractions of a second, because a whole-second expiry is the one shape
// where rounding to a lease's second adds nothing at all, so a row that asked
// only for whole seconds would pass over a published bound that had forgotten
// the rounding entirely.
func TestExpiryResolutionBoundsTheOverrun(t *testing.T) {
	t.Parallel()
	h := newHarness()

	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{"dedicated", []Option{WithLeases(LeaseDedicated)}},
		{"reuse", []Option{WithLeases(LeaseReuseExact)}},
		{"bucketed", []Option{WithLeases(LeaseBucketed), withBucket(pooledBucket)}},
		{"hybrid", []Option{WithLeases(LeaseHybrid), withBucket(pooledBucket), func(c *Config) {
			c.LeaseHybridThreshold = time.Hour
		}}},
		{"skewBound", []Option{func(c *Config) { c.ClockSkewBound = 5 * time.Second }}},
		// The two lengthening terms that are configuration, together. It is the
		// configuration where a published resolution that took the coarsest of
		// the terms rather than their sum is wrong by the widest margin, and
		// Validate accepts it.
		{"bucketedWithSkewBound", []Option{
			WithLeases(LeaseBucketed),
			withBucket(30 * time.Second),
			func(c *Config) { c.ClockSkewBound = 5 * time.Second },
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := h.open(t, tc.opts...)
			ctx := t.Context()
			resolution := iqkvs.Inspect(store).TTL.Resolution

			for _, asked := range []time.Duration{
				20 * time.Second,
				20500 * time.Millisecond,
				25001 * time.Millisecond,
				2500 * time.Millisecond,
			} {
				key := "k" + asked.String()
				if err := store.SetTTL(ctx, key, []byte("v"), asked); err != nil {
					t.Fatalf("writing with an expiry of %v: %v", asked, err)
				}
				returned := time.Now()
				granted, remaining := leaseLifeOf(t, store, key)
				if granted < asked {
					t.Errorf("an expiry of %v was granted a lease of %v, which is shorter than the caller asked for", asked, granted)
				}
				if granted > asked+resolution {
					t.Errorf("an expiry of %v was granted a lease of %v, which is %v beyond it and the descriptor publishes a resolution of %v",
						asked, granted, granted-asked, resolution)
				}

				if since := time.Since(returned); remaining+LeaseResolution+since < asked {
					t.Errorf("the key written with an expiry of %v has %v left %v after the write returned",
						asked, remaining, since.Round(time.Millisecond))
				}
				if remaining > asked+resolution {
					t.Errorf("the key written with an expiry of %v has %v left, which is beyond the %v resolution the descriptor publishes",
						asked, remaining, resolution)
				}
			}
		})
	}
}

// leaseLifeOf reads the life the cluster granted the lease a key carries, and
// the life it has left.
//
// Both numbers come from the cluster rather than from this process, which is
// what makes them evidence about the driver: the grant is what the server
// agreed to at the moment of the write and is what an overrun is measured
// against, and the remaining life is what the portable expiry reader would
// report.
func leaseLifeOf(tb testing.TB, store *Store, key string) (granted, remaining time.Duration) {
	tb.Helper()
	granted, remaining, err := leaseLife(tb.Context(), store, key)
	if err != nil {
		tb.Fatal(err)
	}
	return granted, remaining
}

// leaseLife is the same read for a caller that reports rather than fails.
//
// [pooledExpiryShortfall] needs it in that shape. It is run behind strategies
// that are deliberately broken, where a key with no lease left is the answer
// being asked for rather than an accident, and a helper that ended the test on
// finding one would end it before the assertion had been made.
func leaseLife(ctx context.Context, store *Store, key string) (granted, remaining time.Duration, err error) {
	resp, err := store.Client().Get(ctx, store.native(key))
	if err != nil {
		return 0, 0, fmt.Errorf("reading %q off the cluster: %w", key, err)
	}
	if len(resp.Kvs) != 1 {
		return 0, 0, fmt.Errorf("%q is not in the cluster", key)
	}
	if resp.Kvs[0].Lease == 0 {
		return 0, 0, fmt.Errorf("%q carries no lease, so it has no expiry at all", key)
	}
	life, err := store.Client().TimeToLive(ctx, clientv3ID(resp.Kvs[0].Lease))
	if err != nil {
		return 0, 0, fmt.Errorf("reading the lease of %q: %w", key, err)
	}
	return time.Duration(life.GrantedTTL) * time.Second, time.Duration(life.TTL) * time.Second, nil
}

// withBucket sets the width of a pooled lease's bucket, which no named option
// sets because it is a tuning number rather than a decision.
func withBucket(d time.Duration) Option { return func(c *Config) { c.LeaseBucket = d } }

// pooledBucket is the bucket width the tests that need pooling to happen use.
//
// It has to be wider than a request's own requirement or the bucket holds
// exactly that requirement and the strategy is exact reuse wearing another
// name.
const pooledBucket = time.Minute

// TestClockSkewBoundIsRefusedWhenItClaimsMoreThanTheClusterReports decides the
// configuration refusal the proof obligation asks for.
func TestClockSkewBoundIsRefusedWhenItClaimsMoreThanTheClusterReports(t *testing.T) {
	t.Parallel()

	cfg := Config{Endpoints: []string{"127.0.0.1:2379"}, ClockSkewBound: 250 * time.Millisecond}
	if err := cfg.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a skew bound finer than the cluster's own resolution was accepted: %v", err)
	}
	cfg.ClockSkewBound = 2 * time.Second
	if err := cfg.Validate(); err != nil {
		t.Errorf("a skew bound coarser than the resolution was refused: %v", err)
	}
}

// TestRoundUpUsesTheSharedConversion pins that the expiry arithmetic is
// internal/driverutil's rather than this driver's own, which is what keeps a
// fix to it reaching every driver.
func TestRoundUpUsesTheSharedConversion(t *testing.T) {
	t.Parallel()
	if got, want := driverutil.RoundUpTTL(1500*time.Millisecond, LeaseResolution), 2*time.Second; got != want {
		t.Errorf("rounding 1.5s to the lease resolution gave %v, want %v", got, want)
	}
}

// clientv3ID converts a lease number to the client library's own type, for the
// tests that read a key's lease straight off the cluster.
func clientv3ID(id int64) clientv3.LeaseID { return clientv3.LeaseID(id) }

// TestAWriteRefusedForTheQuotaMayHaveBeenApplied decides the classification of
// the refusal etcd gives a write once its backend quota is exhausted.
//
// etcd refuses a write for its quota in three places, and the client sees the
// same error from each: before proposing it, while applying it once the alarm
// is raised, and after applying it, for the write that crossed the quota, which
// the server's applier stores and then reports as refused (quotaApplierV3 in
// server/etcdserver/apply/apply.go at v3.6.14). So a write that was sent and
// met the refusal may have been applied, which is what ambiguous means, and it
// must not be retried automatically: it was classified as full, never to be
// retried and not ambiguous, which told a caller the write had certainly not
// happened.
//
// A write that never left is not in doubt: it certainly was not applied, and
// the same write succeeds once an operator has given the cluster room, so it
// is full and to be retried after a pause. That is the write whose lease the
// cluster refused to grant, which the driver asks for before it sends the
// write; see the test below. A read never meets the refusal, and keeps full and
// never to be retried.
func TestAWriteRefusedForTheQuotaMayHaveBeenApplied(t *testing.T) {
	for _, native := range []error{rpctypes.ErrNoSpace, rpctypes.ErrGRPCNoSpace} {
		for _, row := range []struct {
			name          string
			isWrite, sent bool
			retry         iqkvs.RetryClass
			ambiguous     bool
		}{
			{"SentWrite", true, true, iqkvs.RetryUnsafe, true},
			{"UnsentWrite", true, false, iqkvs.RetryBackoff, false},
			{"Read", false, true, iqkvs.RetryNever, false},
		} {
			t.Run(fmt.Sprintf("%T/%s", native, row.name), func(t *testing.T) {
				got := classify(native, row.isWrite, row.sent)
				if got.Kind != iqkvs.KindCapacity || got.Retry != row.retry || got.Ambiguous != row.ambiguous {
					t.Errorf("classified as %v, retry class %v, ambiguous %v; want %v, %v, ambiguous %v",
						got.Kind, got.Retry, got.Ambiguous, iqkvs.KindCapacity, row.retry, row.ambiguous)
				}
			})
		}
	}
}

// TestAClusterOutOfQuotaRefusesAWriteAsOneThatMayHaveBeenApplied drives the
// refusal from a real member whose quota is smaller than anything it could
// store, so that every write that stores data is refused for it.
//
// The refusal here is the one made before the write is proposed, so this
// write was not applied; what the test decides is that the refusal reaches a
// caller as the classification above, through the client library and the
// store, and not that etcd applied it. The write the server applies and then
// refuses is the one that crosses the quota while another is in flight, which
// is a race nothing here can make happen on demand.
func TestAClusterOutOfQuotaRefusesAWriteAsOneThatMayHaveBeenApplied(t *testing.T) {
	t.Parallel()
	store := openOutOfQuota(t)
	ctx := t.Context()

	err := store.Set(ctx, "k", []byte("v"))
	if !errors.Is(err, rpctypes.ErrNoSpace) {
		t.Fatalf("a write to a member whose quota is exhausted came back as %v rather than the quota's refusal", err)
	}
	var opErr *iqkvs.OpError
	ok := errors.As(err, &opErr)
	if !ok {
		t.Fatalf("the refusal is not an *OpError: %v", err)
	}
	if opErr.Kind != iqkvs.KindCapacity {
		t.Errorf("the refusal is classified as %v, want %v", opErr.Kind, iqkvs.KindCapacity)
	}
	if !iqkvs.IsAmbiguous(err) {
		t.Error("a write the cluster may have applied before refusing it is reported as one that certainly did not happen")
	}
	if iqkvs.IsRetryable(err) {
		t.Error("a write that may have been applied is reported as one to retry")
	}
	if opErr.Retry != iqkvs.RetryUnsafe {
		t.Errorf("the refusal carries retry class %v, want %v", opErr.Retry, iqkvs.RetryUnsafe)
	}

	// A read is not a write, and the quota refuses no read.
	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Errorf("a read of a member whose quota is exhausted failed: %v", err)
	}
}

// TestAWriteWhoseLeaseTheQuotaRefusedMayBeRetried drives the refusal of a
// write with an expiry from a member whose quota is exhausted.
//
// The driver grants the write's lease before it sends the write, and the
// cluster refuses the grant for its quota, so the write never left: it is
// certainly not applied, and the same write succeeds once an operator has
// given the cluster room. It was classified as full and never to be retried,
// which had a write-back tier drop a write it had acknowledged and a retrying
// wrapper give up on one it could have made. A grant refused for the quota may
// still have created a lease, which carries no key and expires on its own.
func TestAWriteWhoseLeaseTheQuotaRefusedMayBeRetried(t *testing.T) {
	t.Parallel()
	store := openOutOfQuota(t)
	ctx := t.Context()

	for _, row := range []struct {
		name  string
		write func() error
	}{
		{"SetTTL", func() error { return store.SetTTL(ctx, "ttl", []byte("v"), time.Minute) }},
		{"CreateWithAnExpiry", func() error {
			_, err := store.Create(ctx, "created", []byte("v"), iqkvs.WriteOptions{TTL: time.Minute})
			return err
		}},
		{"SetManyWithAnExpiry", func() error {
			return store.SetMany(ctx, []iqkvs.SetItem{{Key: "many", Value: []byte("v"), TTL: time.Minute}})
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			err := row.write()
			if !errors.Is(err, rpctypes.ErrNoSpace) {
				t.Fatalf("a write with an expiry to a member whose quota is exhausted came back as %v rather than the quota's refusal", err)
			}
			var opErr *iqkvs.OpError
			ok := errors.As(err, &opErr)
			if !ok {
				t.Fatalf("the refusal is not an *OpError: %v", err)
			}
			if opErr.Kind != iqkvs.KindCapacity || opErr.Retry != iqkvs.RetryBackoff || opErr.Ambiguous {
				t.Errorf("the refusal is classified as %v, retry class %v, ambiguous %v; want %v, %v, not ambiguous",
					opErr.Kind, opErr.Retry, opErr.Ambiguous, iqkvs.KindCapacity, iqkvs.RetryBackoff)
			}
			if !iqkvs.IsRetryable(err) {
				t.Error("a write that was never sent, and that the cluster takes once it has room, is reported as not worth retrying")
			}
		})
	}

	for _, key := range []string{"ttl", "created", "many"} {
		if _, found, err := store.Get(ctx, key); err != nil || found {
			t.Errorf("a write whose lease was refused is found (%v) or its read failed (%v), so it was not refused before it was sent", found, err)
		}
	}
}

// openOutOfQuota starts a member whose quota is smaller than anything it could
// store, so that every write that stores data, and every lease grant, is
// refused for it, and opens a store over it.
func openOutOfQuota(tb testing.TB) *Store {
	tb.Helper()
	node, err := startMemberWith(fmt.Sprintf("quota-%d", prefixCounter.Add(1)), freePorts(2), "",
		func(cfg *embed.Config) { cfg.QuotaBackendBytes = 1 })
	if err != nil {
		tb.Skipf("a member with a quota of its own would not start: %v", err)
	}
	tb.Cleanup(node.close)
	h := &harness{endpoints: []string{node.Endpoint()}}
	return h.open(tb)
}
