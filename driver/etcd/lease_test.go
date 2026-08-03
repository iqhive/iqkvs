package etcd

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/kvtest"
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
//
// It runs for every shipping strategy and then for each broken one, and a
// broken one that did not fail it would mean the assertion cannot see the
// defect either. The shipping strategies run as a store runs, renewal and
// all; [TestALateWriteKeepsItsWholeExpiry] is where the renewal is decided on
// its own.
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

// TestExactReuseAttachesAcrossATwoSecondStep decides the step LeaseReuseExact
// reuses across, which is the whole of what the strategy can do and is not the
// step three documents used to name.
//
// A repair last round gave the strategy a reuse path, and what it reuses across
// had then to be taken from a run rather than from the sentence that had been
// wrong before it. The rule the run gives is arithmetic. A lease is accepted
// only when it still has what this write needs and no more than a second past
// it, the cluster reports a lease's remaining life truncated to a whole second,
// and the report is taken before the attachment rather than at it, so the one
// report that is accepted is the requirement and one second. A write asking a
// second less than the standing lease is therefore refused, because that lease
// has already reported its extra second away, and a write asking two seconds
// less is accepted for as long as the lease has been alive for under a second.
//
// The table is the whole rule rather than the one case that works: a step of
// one and a step of three are both refused when the write follows at once, and
// the step of three is accepted once the lease it is reusing has run down to
// the report that fits, which is what "the window is a second of the lease's
// life" means when it is stated as a test rather than as prose.
//
// Every row runs twice, the second time on a clock that moves only in Windows'
// timer ticks. On that clock the lease's life was read and used within one
// tick, so the time between the two read as none, and on CI's Windows legs the
// write two seconds shorter, made after the window had closed, attached to a
// lease that had reported exactly what it needed. The coarse run is how that
// is held on every platform rather than only on the one whose clock found it.
//
// Each row's expectation is worked out for a lease read in a particular second
// of its life, the first when the write follows at once and the second when it
// waits, and a slow cluster can push the read out of it, which makes the row
// about a different run. So the expectation is held when the run is known to
// have stayed inside that second with some room at both ends, and reported
// otherwise; on a machine of ordinary speed it always has.
func TestExactReuseAttachesAcrossATwoSecondStep(t *testing.T) {
	t.Parallel()

	type row struct {
		name string
		// step is how much shorter the second write's expiry is.
		step time.Duration
		// after is how long the second write waits before it is made.
		after time.Duration
		// attaches is whether the second write is expected to carry the first
		// write's lease.
		attaches bool
		// skew is the clock skew bound the store is opened with, which widens
		// the margin every expiry is raised by. The last row uses it because
		// the step is a property of the strategy rather than of the default
		// configuration: the margin is added to both requirements and cancels
		// between them, and a table that only ever ran at one margin could not
		// say so.
		skew time.Duration
	}
	rows := []row{
		{"two seconds shorter, written at once", 2 * time.Second, 0, true, 0},
		{"one second shorter, written at once", time.Second, 0, false, 0},
		{"three seconds shorter, written at once", 3 * time.Second, 0, false, 0},
		{"three seconds shorter, written once the lease has run down to it", 3 * time.Second, 1400 * time.Millisecond, true, 0},
		{"two seconds shorter, written after its window has closed", 2 * time.Second, 1400 * time.Millisecond, false, 0},
		{"two seconds shorter, under a wider clock skew bound", 2 * time.Second, 0, true, 3 * time.Second},
	}
	for _, coarse := range []bool{false, true} {
		for _, tc := range rows {
			name := tc.name
			if coarse {
				name += ", on a clock that moves in Windows' ticks"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				opts := []Option{WithLeases(LeaseReuseExact)}
				if tc.skew > 0 {
					opts = append(opts, func(c *Config) { c.ClockSkewBound = tc.skew })
				}
				store := newHarness().open(t, opts...)
				if coarse {
					store.leases.now = tickingClock(windowsTick)
				}
				ctx := t.Context()

				const standing = 40 * time.Second
				before := time.Now()
				if err := store.SetTTL(ctx, "standing", []byte("v"), standing); err != nil {
					t.Fatalf("writing the key whose lease the second write may reuse: %v", err)
				}
				granted := time.Now()
				switch {
				case tc.after > 0:
					time.Sleep(tc.after)
				default:
					afterTheGrantsTick()
				}
				shorter := standing - tc.step
				reading := time.Now()
				if err := store.SetTTL(ctx, "shorter", []byte("v"), shorter); err != nil {
					t.Fatalf("writing the shorter expiry: %v", err)
				}
				returned := time.Now()

				// The lease was granted between before and granted, and its
				// life was read between reading and returned, so its age at
				// that read is no less than the first difference and no more
				// than the second. The room at each end covers the readings
				// themselves, which on a coarse clock are each a tick wide.
				second := tc.after.Truncate(LeaseResolution)
				youngest, oldest := reading.Sub(granted), returned.Sub(before)
				const room = 100 * time.Millisecond
				switch shared := leaseOf(t, store, "standing") == leaseOf(t, store, "shorter"); {
				case (second > 0 && youngest < second+room) || oldest > second+LeaseResolution-room:
					t.Logf("the lease was between %v and %v old when its life was read, which is not inside the second this row "+
						"is worked out for, so whether it was shared (%v) decides nothing", youngest, oldest, shared)
				case shared != tc.attaches:
					t.Errorf("a write of %v following a lease granted for %v %v ago shared that lease=%v, want %v",
						shorter, standing, tc.after, shared, tc.attaches)
				}

				// The reuse may not cost the invariant, so what the shorter
				// write ended up with is read from the cluster rather than taken
				// from the choice. The expiry runs from the cluster's acceptance
				// of the write, which was before it returned, and the life left
				// is read some time after that and truncated to a whole second,
				// so both are added back; without them the check would be about
				// how quickly the life was read back rather than about the store.
				_, remaining := leaseLifeOf(t, store, "shorter")
				if since := time.Since(returned); remaining+LeaseResolution+since < shorter {
					t.Errorf("the write of %v carries a lease with %v left %v after it returned",
						shorter, remaining, since.Round(time.Millisecond))
				}
			})
		}
	}
}

// windowsTick is how often the monotonic clock Go reads on Windows moves, unless
// something on the machine has asked for finer.
const windowsTick = 15625 * time.Microsecond

// afterTheGrantsTick lets the tick a lease was just granted in pass, before a
// test reads that lease to reuse it.
//
// The embedded member reads this process's monotonic clock, which on Windows
// moves in ticks, so a lease read in the tick it was granted in has lost no
// time at all and reports its whole granted life rather than a second less.
// That is over exact reuse's ceiling and the strategy rightly grants instead.
// Both Windows legs refused reuses that way once the members stopped syncing
// to disk and a grant and the next read began to fall in one tick. A test
// that reuses "at once" means within the second a lease is reusable for, and
// two ticks are a sliver of it.
func afterTheGrantsTick() { time.Sleep(2 * clockTick) }

// tickingClock is a clock that moves only in steps of tick, which is what the
// monotonic clock does on Windows, so that what a store does on that clock can
// be decided on every platform.
func tickingClock(tick time.Duration) func() time.Time {
	origin := time.Now()
	return func() time.Time {
		elapsed := time.Since(origin)
		return origin.Add(elapsed - elapsed%tick)
	}
}

// TestExactReuseOverADescendingRunReusesWhereThePoolHoldsTheStep decides what a
// run of falling expiries actually gets, and says which leases it gets rather
// than only that it gets fewer than it wrote.
//
// This is the run the last round's repair was shown with, and the count is the
// finding it left behind: eleven writes, ten leases, the same ten every time,
// under a test that asserted only "fewer leases than writes" while its comment
// said every second of the descent was a window for two of these requests. It
// was not: a step of one second cannot reuse at all, and the only write that
// attached was the one that stepped by two.
//
// What the run gets now is decidable rather than incidental, and the derivation
// is the reason this test states a number. Every write here is made within a
// second of every other, so each pooled lease is under a second old when it is
// read and reports the life it was granted for less one. A write needing a
// requirement therefore attaches exactly when the pool holds a lease granted
// for two seconds more than that requirement, and nothing else about the timing
// enters. The requirements descend 41, 39, 38 and on to 30, each grant files
// itself under its own requirement, and working down the run: 40 grants, 38
// attaches to it, 37 and 36 grant, 35 and 34 attach to those two, 33 and 32
// grant, 31 and 30 attach to those two, and 29 grants. Six leases for eleven
// writes.
//
// The count is held only when the run did fit inside that second, because a
// stall longer than one would age a pooled lease out of the report the
// derivation assumes and the arithmetic above would be about a different run.
// The step itself is held either way.
func TestExactReuseOverADescendingRunReusesWhereThePoolHoldsTheStep(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t, WithLeases(LeaseReuseExact))
	ctx := t.Context()

	started := time.Now()
	if err := store.SetTTL(ctx, "first", []byte("v"), 40*time.Second); err != nil {
		t.Fatalf("writing the key whose lease the rest may reuse: %v", err)
	}
	written := map[string]time.Duration{"first": 40 * time.Second}
	for asked := 38 * time.Second; asked >= 29*time.Second; asked -= time.Second {
		key := "k" + asked.String()
		afterTheGrantsTick()
		if err := store.SetTTL(ctx, key, []byte("v"), asked); err != nil {
			t.Fatalf("writing %q: %v", key, err)
		}
		written[key] = asked
	}
	descent := time.Since(started)

	leases := map[int64]struct{}{}
	for key, asked := range written {
		leases[leaseOf(t, store, key)] = struct{}{}
		// The reuse may not cost the invariant, so the life each key ended up
		// with is read from the cluster rather than taken from the choice.
		//
		// Both halves of it, and neither of them is the reported remaining
		// life on its own. The cluster reports that life in whole seconds
		// rounded down and it falls as the run proceeds, so a lease granted
		// for exactly what its key asked reports one second less as soon as
		// the run has taken a second, and a check against the reported number
		// alone fails on a machine that was busy rather than on a store that
		// was wrong. What the grant was is a fact about the lease and does not
		// decay; what is left is held to what it can be, which is the report
		// plus the second the truncation hides plus the age of the oldest
		// lease this run could have granted.
		granted, remaining := leaseLifeOf(t, store, key)
		age := time.Since(started)
		switch {
		case granted < asked:
			t.Errorf("%q asked for an expiry of %v and the lease it carries was granted for %v",
				key, asked, granted)
		case remaining+age+LeaseResolution < asked:
			t.Errorf("%q asked for an expiry of %v and the lease it carries has %v left after %v",
				key, asked, remaining, age)
		}
	}
	if first, stepped := leaseOf(t, store, "first"), leaseOf(t, store, "k38s"); first != stepped {
		t.Error("the write of 38s did not attach to the lease the write of 40s granted, and two seconds is the step " +
			"this strategy reuses across")
	}
	if descent >= LeaseResolution {
		t.Logf("the descent took %v, which is past the second the count below is derived inside, so only the step was held", descent)
		return
	}
	if want := 6; len(leases) != want {
		t.Errorf("%d writes of descending expiry under exact reuse took %d leases, want %d: a write attaches when the "+
			"pool holds a lease granted for two seconds more than that write needs, and grants otherwise",
			len(written), len(leases), want)
	}
}

// TestExactReuseStaysInsideThePublishedResolution decides the descriptor field
// against the one case the resolution test further down cannot reach.
//
// TestExpiryResolutionBoundsTheOverrun writes a spread of expiries and none of
// them attaches to anything: attaching needs a pooled lease granted for two
// seconds more than the write needs, its expiries do not step that way, and so
// the bound it holds the store to was held on writes that all granted their own
// lease. The strategy's own case was therefore unchecked, and it is the case
// where the bound is tightest.
//
// It is also where the truncation is paid for. The cluster reports a lease's
// remaining life in whole seconds rounded down, so a key attached to a lease
// reporting what this write needs and a second may in truth hold up to a second
// more than that and live it. The descriptor carries that second for this
// strategy and this check adds it back before comparing, because a check that
// took the reported number as the life would pass on a published bound a second
// too small, which is the bound this strategy shipped with.
func TestExactReuseStaysInsideThePublishedResolution(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t, WithLeases(LeaseReuseExact))
	ctx := t.Context()
	resolution := iqkvs.Inspect(store).TTL.Resolution

	const standing = 30 * time.Second
	const shorter = standing - 2*time.Second
	before := time.Now()
	if err := store.SetTTL(ctx, "standing", []byte("v"), standing); err != nil {
		t.Fatalf("writing the key whose lease the shorter expiry reuses: %v", err)
	}
	afterTheGrantsTick()
	if err := store.SetTTL(ctx, "shorter", []byte("v"), shorter); err != nil {
		t.Fatalf("writing the shorter expiry: %v", err)
	}
	returned := time.Now()
	if leaseOf(t, store, "shorter") != leaseOf(t, store, "standing") {
		// A reuse needs the lease to be read within a second of its grant, and
		// a cluster slow enough to take most of that second over two writes
		// leaves this test nothing to hold rather than showing a defect.
		if took := returned.Sub(before); took > LeaseResolution/2 {
			t.Skipf("the two writes took %v, so the lease may have been read past the second a reuse needs", took)
		}
		t.Fatal("the write two seconds shorter granted its own lease, so this test is not holding a reuse to anything")
	}

	granted, remaining := leaseLifeOf(t, store, "shorter")
	if since := time.Since(returned); remaining+LeaseResolution+since < shorter {
		t.Errorf("the key written with an expiry of %v has %v left %v after the write returned",
			shorter, remaining, since.Round(time.Millisecond))
	}
	if granted > shorter+resolution {
		t.Errorf("an expiry of %v attached to a lease the cluster granted %v, which is %v beyond it and the descriptor "+
			"publishes a resolution of %v", shorter, granted, granted-shorter, resolution)
	}
	if remaining+LeaseResolution > shorter+resolution {
		t.Errorf("an expiry of %v attached to a lease reporting %v left, which is up to %v once the report's own second "+
			"is added back, and the descriptor publishes a resolution of %v",
			shorter, remaining, remaining+LeaseResolution, resolution)
	}
}

// TestExactReuseReadsNoLeaseItCouldNotAttach decides that the round trip this
// strategy pays for is a round trip that could buy something.
//
// The candidate lookup offers a pooled lease only when it was granted for at
// least two seconds more than this write needs, because a lease granted for the
// requirement, or for a second more than it, can never report the requirement
// and a second by the time it is read. Without that bar a workload of one
// expiry length paid a lease read on every write and attached on none of them,
// which is the dedicated strategy's behaviour at a round trip more; with it
// that workload costs what the dedicated strategy costs, and the read happens
// where a reuse is possible.
func TestExactReuseReadsNoLeaseItCouldNotAttach(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	client, _, count := countingClientByMethod(t, []string{shared.Endpoint()})
	store, err := New(ctx, client, Config{Prefix: uniquePrefix(), ProbeServer: new(bool), Leases: LeaseReuseExact})
	if err != nil {
		t.Fatalf("opening over a counting client: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	const same = 30 * time.Second
	keys := []string{"a", "b", "c", "d", "e"}
	for _, key := range keys {
		if err := store.SetTTL(ctx, key, []byte("v"), same); err != nil {
			t.Fatalf("writing %q: %v", key, err)
		}
	}
	if reads := count(leaseTimeToLiveMethod); reads != 0 {
		t.Errorf("%d writes of one expiry read a lease's remaining life %d times, and the pool held nothing any of "+
			"them could have attached to", len(keys), reads)
	}
	if grants := count(leaseGrantMethod); grants != int64(len(keys)) {
		t.Errorf("%d writes of one expiry granted %d leases, want one each", len(keys), grants)
	}

	// And the write the pool does hold something for reads that something once
	// and attaches to it, so the bar above is a bar on candidates that cannot
	// be accepted rather than on the lookup altogether.
	afterTheGrantsTick()
	before := count(leaseTimeToLiveMethod)
	if err := store.SetTTL(ctx, "shorter", []byte("v"), same-2*time.Second); err != nil {
		t.Fatalf("writing the shorter expiry: %v", err)
	}
	if reads := count(leaseTimeToLiveMethod) - before; reads != 1 {
		t.Errorf("the write two seconds shorter read a lease's remaining life %d times, want once", reads)
	}
	if leaseOf(t, store, "shorter") != leaseOf(t, store, keys[len(keys)-1]) {
		t.Error("the write two seconds shorter did not attach to the lease the write before it granted")
	}
}

// TestPooledReusableOffersOnlyALeaseThatCouldBeAccepted decides the bar the
// candidate lookup applies, over a pool assembled by hand rather than by a run.
//
// A run cannot reach every case: the pool a store builds holds the lives that
// store was asked for, and the entries that matter here are the ones a lookup
// has to pass over. The bar is two seconds above the requirement, and the two
// entries below it are the ones whose read could only ever be refused.
func TestPooledReusableOffersOnlyALeaseThatCouldBeAccepted(t *testing.T) {
	t.Parallel()

	const required = 30 * time.Second
	for _, tc := range []struct {
		name string
		pool map[time.Duration]int64
		want int64
	}{
		{"a lease granted for the requirement itself", map[time.Duration]int64{required: 11}, 0},
		{"a lease granted for a second more", map[time.Duration]int64{required + time.Second: 12}, 0},
		{"a lease granted for two seconds more", map[time.Duration]int64{required + 2*time.Second: 13}, 13},
		{"the shortest of those that clear the bar", map[time.Duration]int64{
			required:                  11,
			required + time.Second:    12,
			required + 2*time.Second:  13,
			required + 10*time.Second: 14,
		}, 13},
		{"nothing at all", map[time.Duration]int64{}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			seam := &leaseSeam{cfg: &Config{Leases: LeaseReuseExact}, pool: tc.pool}
			id, found := seam.pooledReusable(required)
			if found != (tc.want != 0) {
				t.Fatalf("the lookup offered a candidate=%v over %v, want %v", found, tc.pool, tc.want != 0)
			}
			if id != tc.want {
				t.Errorf("the lookup offered lease %d, want %d", id, tc.want)
			}
		})
	}
}

// TestExactReuseRefusesALeaseWithMoreLifeThanTheDescriptorPublishes decides the
// upper end of that window, which is what keeps this strategy's descriptor
// true.
//
// The strategy publishes coarse expiration and a resolution of a second and the
// margin. A key attached to a lease holding far more life than its write asked
// for would be reported by the portable expiry reader as living that much
// longer, which is past what the caller was told, and the driver refuses the
// application-provided lease for exactly that reason. So the candidate is
// refused above the ceiling as well as below the requirement, and the strategy
// grants instead.
//
// The lower end is the requirement exclusive, and a report read at what the
// clock calls the same instant is where that shows. A report is the answer to a
// round trip, so the time since it is never taken as less than a tick of the
// clock, and a report of exactly what the write needs is under it by then. This
// row said otherwise until a Windows runner, whose clock read the round trip as
// no time at all, attached such a lease a second and a half after it had been
// granted.
func TestExactReuseRefusesALeaseWithMoreLifeThanTheDescriptorPublishes(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name      string
		remaining time.Duration
		attach    bool
	}{
		{"exactly what the write needs, which the time since the report has taken it under", 29 * time.Second, false},
		{"at the resolution the descriptor publishes", 30 * time.Second, true},
		{"a second short of what the write needs", 28 * time.Second, false},
		{"a lease granted for a much longer expiry", 10 * time.Minute, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := LeaseRequest{
				Strategy:  LeaseReuseExact,
				Requested: 28 * time.Second,
				Now:       now,
				MinTTL:    time.Second,
				Margin:    time.Second,
				Bucket:    time.Second,
				Threshold: time.Minute,
				Candidate: LeaseState{ID: 7, Known: true, Remaining: tc.remaining, ReadAt: now},
			}
			choice := ChooseLease(req)
			if err := LeaseInvariant(req, choice); err != nil {
				t.Fatalf("the choice broke the invariant: %v", err)
			}
			if attached := choice.Attach != 0; attached != tc.attach {
				t.Errorf("a candidate with %v left was attached=%v, want attached=%v", tc.remaining, attached, tc.attach)
			}
			if tc.attach {
				return
			}
			if !choice.Grant {
				t.Error("the candidate was refused and no lease was granted in its place")
			}
			if choice.GrantTTL != RequiredLife(req) {
				t.Errorf("the lease granted in its place is for %v, and this strategy grants exactly what the write needs, which is %v",
					choice.GrantTTL, RequiredLife(req))
			}
		})
	}
}

// TestExactReuseTakesALeaseEachAtOneExpiry decides the other half of what the
// strategy's documentation claims, which is the half a caller pays for.
//
// A lease granted for exactly one request's requirement has less than that left
// by the time the next request of the same length reads it, so a workload whose
// expiries are all one length takes a lease per write. That is the sentence
// config.go and MAPPING.md put in front of somebody choosing this strategy, and
// it is the reason the reuse above is stated as a two second step rather than
// as pooling.
func TestExactReuseTakesALeaseEachAtOneExpiry(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t, WithLeases(LeaseReuseExact))
	ctx := t.Context()

	keys := []string{"a", "b", "c", "d", "e"}
	leases := map[int64]struct{}{}
	for _, key := range keys {
		if err := store.SetTTL(ctx, key, []byte("v"), 30*time.Second); err != nil {
			t.Fatalf("writing %q: %v", key, err)
		}
		leases[leaseOf(t, store, key)] = struct{}{}
	}
	if len(leases) != len(keys) {
		t.Errorf("%d writes of one expiry under exact reuse took %d leases, want one each: a lease granted for a "+
			"requirement does not still cover that requirement when the next write reads it", len(keys), len(leases))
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
				// The life left is held to the expiry with two things added
				// back. The expiry runs from the cluster's acceptance of the
				// write, which was before the call returned, and the life left
				// is read after it, so the time since the return is one of
				// them; the other is the second the report is truncated by.
				// Held to the bare number, this failed on CI's Windows legs
				// with a key written for twenty seconds that had nineteen left,
				// and could not say whether the write or the read had been
				// slow. A slow write was a real shortfall, which
				// [TestALateWriteKeepsItsWholeExpiry] decides; a slow read
				// is not one, and this no longer fails on it.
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
