package etcd

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"

	"github.com/iqhive/iqkvs"
)

// TestALateWriteKeepsItsWholeExpiry decides that a key's expiry runs from the
// moment the cluster accepted the write, rather than from the moment the life
// of the lease it carries was fixed.
//
// Those two moments are a request apart: the grant, or the read of a pooled
// lease's remaining life, and then the write. The margin every expiry is raised
// by was all that covered the time between them, and nothing bounded that time.
// On CI's Windows legs, where the cluster synced every entry to a slow disk, a
// key written for twenty seconds had nineteen left once it was read back, and a
// write the cluster takes longer than the margin to accept is a key that goes
// before its caller asked. Here the write is held back on its way to the
// cluster, which is that slow cluster as the lease sees it, for longer than the
// margin and the second a report is truncated by together, so that a store
// which let the lease run from its grant leaves the key short by more than this
// test's own measurement can hide. Against the store before the renewal, every
// row failed.
//
// Every write that attaches a lease is a row, because each one settles its own
// lease once the cluster has accepted the write, and a path that forgot to
// would shorten its own keys and nobody else's. The batches and the
// transaction write two keys, each on a lease of its own, because a settle
// that renewed only the first of them passed when they wrote one. The last two
// rows hold the answer rather than the write back: the answer to the grant, and
// the answer to the read of a pooled lease's life. A lease's life is counted
// from before the request that fixed it was sent, and a store that counted it
// from when the answer arrived would believe a late answer's lease had more
// life than it has, and renew nothing.
func TestALateWriteKeepsItsWholeExpiry(t *testing.T) {
	t.Parallel()

	const asked = 20 * time.Second
	value := []byte("v")
	set := func(ctx context.Context, s *Store) error { return s.Set(ctx, "k", value) }
	standing := func(ctx context.Context, s *Store) error {
		return s.SetTTL(ctx, "standing", value, asked+2*time.Second)
	}
	timed := iqkvs.WriteOptions{TTL: asked}
	held := func(ok bool, err error) error {
		if err == nil && !ok {
			return errors.New("the write's condition did not hold, so nothing was written")
		}
		return err
	}
	two := []iqkvs.SetItem{{Key: "k", Value: value, TTL: asked}, {Key: "k2", Value: value, TTL: asked}}
	one, both := []string{"k"}, []string{"k", "k2"}

	for _, tc := range []struct {
		name     string
		strategy LeaseStrategy
		// hold is what is held back and for how long. It is past what the
		// strategy covers by more than the second this test allows for the
		// truncated report: the margin's second under the dedicated strategy,
		// and under exact reuse the margin and the second its window leaves on
		// top of the requirement.
		hold holding
		// setup prepares the store, with nothing held back.
		setup func(context.Context, *Store) error
		// write is the late write, which leaves each of keys with the expiry.
		write func(context.Context, *Store) error
		// keys are the keys the write leaves.
		keys []string
	}{
		{
			"Set", LeaseDedicated,
			holding{writes: 2500 * time.Millisecond},
			nil,
			func(ctx context.Context, s *Store) error { return s.SetTTL(ctx, "k", value, asked) },
			one,
		},
		{
			"Create", LeaseDedicated,
			holding{writes: 2500 * time.Millisecond},
			nil,
			func(ctx context.Context, s *Store) error { return held(s.Create(ctx, "k", value, timed)) },
			one,
		},
		{
			"Replace", LeaseDedicated,
			holding{writes: 2500 * time.Millisecond},
			set,
			func(ctx context.Context, s *Store) error { return held(s.Replace(ctx, "k", value, timed)) },
			one,
		},
		{
			"CompareAndSwap", LeaseDedicated,
			holding{writes: 2500 * time.Millisecond},
			set,
			func(ctx context.Context, s *Store) error {
				current, _, err := s.GetVersioned(ctx, "k")
				if err != nil {
					return err
				}
				swapped, _, err := s.CompareAndSwap(ctx, "k", current.Version, value, timed)
				return held(swapped, err)
			},
			one,
		},
		{
			"Swap", LeaseDedicated,
			holding{writes: 2500 * time.Millisecond},
			nil,
			func(ctx context.Context, s *Store) error {
				_, _, err := s.Swap(ctx, "k", value, timed)
				return err
			},
			one,
		},
		{
			"Increment", LeaseDedicated,
			holding{writes: 2500 * time.Millisecond},
			nil,
			func(ctx context.Context, s *Store) error {
				_, err := s.Increment(ctx, "k", 1, asked)
				return err
			},
			one,
		},
		{
			"Touch", LeaseDedicated,
			holding{writes: 2500 * time.Millisecond},
			set,
			func(ctx context.Context, s *Store) error { return held(s.Touch(ctx, "k", asked)) },
			one,
		},
		{
			"SetMany of two", LeaseDedicated,
			holding{writes: 2500 * time.Millisecond},
			nil,
			func(ctx context.Context, s *Store) error { return s.SetMany(ctx, two) },
			both,
		},
		{
			"AtomicSetMany of two", LeaseDedicated,
			holding{writes: 2500 * time.Millisecond},
			nil,
			func(ctx context.Context, s *Store) error { return s.AtomicSetMany(ctx, two) },
			both,
		},
		{
			"Txn of two", LeaseDedicated,
			holding{writes: 2500 * time.Millisecond},
			nil,
			func(ctx context.Context, s *Store) error {
				return s.Txn(ctx, func(tx iqkvs.Tx) error {
					if err := tx.Set("k", value, timed); err != nil {
						return err
					}
					return tx.Set("k2", value, timed)
				})
			},
			both,
		},
		{
			"Set attaching under exact reuse", LeaseReuseExact,
			holding{writes: 4500 * time.Millisecond},
			standing,
			func(ctx context.Context, s *Store) error { return s.SetTTL(ctx, "k", value, asked) },
			one,
		},
		{
			"Set whose grant is answered late", LeaseDedicated,
			holding{grants: 2500 * time.Millisecond},
			nil,
			func(ctx context.Context, s *Store) error { return s.SetTTL(ctx, "k", value, asked) },
			one,
		},
		{
			"Set whose candidate's life is answered late under exact reuse", LeaseReuseExact,
			holding{lifeReads: 4500 * time.Millisecond},
			standing,
			func(ctx context.Context, s *Store) error { return s.SetTTL(ctx, "k", value, asked) },
			one,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			client, hold := heldBackClient(t, []string{shared.Endpoint()})
			store, err := New(ctx, client, Config{Prefix: uniquePrefix(), ProbeServer: new(bool), Leases: tc.strategy})
			if err != nil {
				t.Fatalf("opening over a client that holds requests back: %v", err)
			}
			t.Cleanup(func() { _ = store.Close() })

			if tc.setup != nil {
				if err := tc.setup(ctx, store); err != nil {
					t.Fatalf("preparing the store: %v", err)
				}
			}
			hold.set(tc.hold)
			err = tc.write(ctx, store)
			returned := time.Now()
			hold.set(holding{})
			if err != nil {
				t.Fatalf("the write with %v held back: %v", tc.hold, err)
			}

			// The expiry runs from the cluster's acceptance of the write, which
			// was before the call returned, and the life left is read after it
			// and truncated to a whole second, so both are added back. What is
			// not added back is the time the request was held, because that is
			// the time the lease ran before the key was on it.
			for _, key := range tc.keys {
				requireLifeFromReturn(t, store, key, asked, returned)
			}
		})
	}
}

// requireLifeFromReturn fails when a key provably has less life left than it
// was written with, counting from when the write returned.
//
// The bound is the only one a caller on this side of the socket can prove. The
// cluster accepted the write before it returned, and reports the life left
// truncated to a whole second, so the report, the second and the time since
// the return together are at least what the key has had since it was accepted.
func requireLifeFromReturn(tb testing.TB, store *Store, key string, asked time.Duration, returned time.Time) {
	tb.Helper()
	_, remaining := leaseLifeOf(tb, store, key)
	if since := time.Since(returned); remaining+LeaseResolution+since < asked {
		tb.Errorf("%q was written with an expiry of %v and has %v left %v after the write returned",
			key, asked, remaining, since.Round(time.Millisecond))
	}
}

// holding is what [heldBackClient] holds back, and for how long.
type holding struct {
	// writes is how long a put or a transaction waits before it is sent.
	writes time.Duration
	// grants is how long the answer to a grant waits before it is returned.
	grants time.Duration
	// lifeReads is how long the answer to a read of a lease's remaining life
	// waits before it is returned.
	lifeReads time.Duration
}

// heldBack is the switch a [heldBackClient] reads on every request.
type heldBack struct {
	writes, grants, lifeReads atomic.Int64
}

// set holds back what h says, from the next request on.
func (b *heldBack) set(h holding) {
	b.writes.Store(int64(h.writes))
	b.grants.Store(int64(h.grants))
	b.lifeReads.Store(int64(h.lifeReads))
}

// heldBackClient builds a client that holds requests back, before they are
// sent or after they are answered, for as long as the returned switch says.
//
// Holding a write back before it is sent is a cluster slow to accept it, as
// far as the lease it carries is concerned: the lease's life was fixed
// promptly and the write arrived late, which is what a disk that takes most of
// a second to sync each entry produced. Holding an answer back is the other
// half of the same arithmetic, a lease whose life the cluster fixed some time
// before this process heard about it.
func heldBackClient(tb testing.TB, endpoints []string) (*clientv3.Client, *heldBack) {
	tb.Helper()
	hold := new(heldBack)
	wait := func(ctx context.Context, d time.Duration) error {
		if d <= 0 {
			return nil
		}
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	}
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 10 * time.Second,
		Logger:      nopLogger(),
		DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(func(
			ctx context.Context, method string, req, reply any,
			cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption,
		) error {
			if method == putMethod || method == txnMethod {
				if err := wait(ctx, time.Duration(hold.writes.Load())); err != nil {
					return err
				}
			}
			if err := invoker(ctx, method, req, reply, cc, opts...); err != nil {
				return err
			}
			switch method {
			case leaseGrantMethod:
				return wait(ctx, time.Duration(hold.grants.Load()))
			case leaseTimeToLiveMethod:
				return wait(ctx, time.Duration(hold.lifeReads.Load()))
			default:
				return nil
			}
		})},
	})
	if err != nil {
		tb.Fatalf("building a client that holds requests back: %v", err)
	}
	tb.Cleanup(func() { _ = client.Close() })
	return client, hold
}

// countRenewals wraps a store's renewal so that a test can count it, and
// returns the count.
func countRenewals(store *Store) *atomic.Int64 {
	renewals := new(atomic.Int64)
	renew := store.leases.renew
	store.leases.renew = func(ctx context.Context, id clientv3.LeaseID) error {
		renewals.Add(1)
		return renew(ctx, id)
	}
	return renewals
}

// TestAQuickWriteRenewsNothing decides the other half of the renewal's cost,
// which is that it has none where nothing was late.
//
// The renewal is decided on this process's clock, so the claim that a quick
// write sends nothing more is a claim about arithmetic and is the arithmetic
// most easily got wrong without any other test noticing: a lease counted as
// running from the moment its grant was sent with nothing added, or a
// requirement that had lost its margin, renews after every write, every key
// still lives as long as it should, and the end-to-end tests pass. Counting
// the renewals is what sees it. Every strategy runs, through the paths that
// grant and the paths that attach, and a write that took long enough for a
// renewal to be due is reported rather than counted against the store.
func TestAQuickWriteRenewsNothing(t *testing.T) {
	t.Parallel()

	value := []byte("v")
	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{"dedicated", []Option{WithLeases(LeaseDedicated)}},
		{"reuse", []Option{WithLeases(LeaseReuseExact)}},
		{"bucketed", []Option{WithLeases(LeaseBucketed), withBucket(10 * time.Second)}},
		{"hybrid", []Option{WithLeases(LeaseHybrid), withBucket(10 * time.Second)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := newHarness().open(t, tc.opts...)
			renewals := countRenewals(store)
			ctx := t.Context()

			writes := []struct {
				name  string
				write func() error
			}{
				{"a first write", func() error { return store.SetTTL(ctx, "a", value, 22*time.Second) }},
				{"a write two seconds shorter", func() error { return store.SetTTL(ctx, "b", value, 20*time.Second) }},
				{"a write of the same length", func() error { return store.SetTTL(ctx, "c", value, 20*time.Second) }},
				{"a short write", func() error { return store.SetTTL(ctx, "d", value, 3*time.Second) }},
				{"a batch of three", func() error {
					return store.SetMany(ctx, []iqkvs.SetItem{
						{Key: "e", Value: value, TTL: 5 * time.Second},
						{Key: "f", Value: value, TTL: 5 * time.Second},
						{Key: "g", Value: value, TTL: 7 * time.Second},
					})
				}},
				{"a transaction", func() error {
					return store.Txn(ctx, func(tx iqkvs.Tx) error {
						return tx.Set("h", value, iqkvs.WriteOptions{TTL: 5 * time.Second})
					})
				}},
			}
			for _, w := range writes {
				before := renewals.Load()
				started := time.Now()
				if err := w.write(); err != nil {
					t.Fatalf("%s: %v", w.name, err)
				}
				took := time.Since(started)
				renewed := renewals.Load() - before
				switch {
				case renewed == 0:
				case took > LeaseResolution/2:
					t.Logf("%s took %v, long enough for a renewal to have been due, and renewed %d leases", w.name, took, renewed)
				default:
					t.Errorf("%s took %v and renewed %d leases, where a write that quick needs none", w.name, took, renewed)
				}
			}
		})
	}
}

// TestARenewedPooledLeaseLeavesThePool decides the bound on how long a renewal
// can keep somebody else's key.
//
// A renewal lengthens every key the lease carries, and under a pooled
// strategy those include keys other writes made. Left in the pool, a renewed
// lease was found by the next write of its bucket, which was as late as the
// last on a slow cluster and renewed it again, so a key written before a run of
// late writes lived as long as the run did: a reviewer's reproduction kept a
// key asked for two seconds alive for twenty, through eight renewals. A lease
// leaves the pool when it is renewed, so a late write renews a pooled lease
// once, the next write of its length takes a new one, and the first key goes
// a bucket's life after that one renewal.
//
// Nothing here depends on how quickly this runner gets from one request to the
// next. Whether a write attaches to a pooled lease is the strategy's choice,
// and that choice depends on how much of the lease's life is left when it is
// read, which a slow runner changes; so the choice is made for it: any write
// offered the first key's lease takes it while it still has the life to
// outlast the write being held back. With the lease left in the pool after its
// renewal, that is every late write, and the count of renewals the first key's
// lease receives is what fails; with the lease out of the pool, no write is
// offered it. Every late write asks for nearly a bucket, so the one that takes
// the first key's lease must renew it, and each must keep its own expiry
// whole. The first key's going is waited for rather than looked for once,
// because the cluster notices an expired lease on a timer and revokes it
// through its log, and neither is quick on a busy runner.
func TestARenewedPooledLeaseLeavesThePool(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	const (
		bucket = 10 * time.Second
		// first is the first key's expiry, and late is every late write's.
		// Both round up to the one bucket, and late is long enough that a
		// write held back for hold on the first key's lease must renew it.
		first = 2 * time.Second
		late  = 8 * time.Second
		hold  = 1500 * time.Millisecond
		// patience is how long the cluster is given to remove a key whose
		// lease has run out.
		patience = 10 * time.Second
	)
	value := []byte("v")

	client, held := heldBackClient(t, []string{shared.Endpoint()})
	store, err := New(ctx, client, Config{
		Prefix: uniquePrefix(), ProbeServer: new(bool), Leases: LeaseBucketed, LeaseBucket: bucket,
	})
	if err != nil {
		t.Fatalf("opening over a client that holds writes back: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	var (
		mu       sync.Mutex
		renewals = map[clientv3.LeaseID]int{}
	)
	renew := store.leases.renew
	store.leases.renew = func(ctx context.Context, id clientv3.LeaseID) error {
		mu.Lock()
		renewals[id]++
		mu.Unlock()
		return renew(ctx, id)
	}
	renewalsOf := func(id clientv3.LeaseID) int {
		mu.Lock()
		defer mu.Unlock()
		return renewals[id]
	}

	if err := store.SetTTL(ctx, "first", value, first); err != nil {
		t.Fatalf("writing the first key: %v", err)
	}
	firstLease := clientv3.LeaseID(leaseOf(t, store, "first"))
	granted, _ := leaseLifeOf(t, store, "first")
	store.leases.choose = func(req LeaseRequest) LeaseChoice {
		if req.Candidate.ID == int64(firstLease) {
			if remaining := req.Candidate.RemainingAt(req.Now); remaining >= hold+LeaseResolution {
				return LeaseChoice{Attach: req.Candidate.ID, Claimed: remaining}
			}
		}
		return ChooseLease(req)
	}

	held.set(holding{writes: hold})
	defer held.set(holding{})
	if err := store.SetTTL(ctx, "late-0", value, late); err != nil {
		t.Fatalf("the first late write: %v", err)
	}
	renewed := time.Now()
	if clientv3.LeaseID(leaseOf(t, store, "late-0")) != firstLease {
		t.Fatal("the first late write did not attach to the first key's lease, which it is made to whenever the lease " +
			"can outlast it, so the lease had all but run out before the write read it")
	}
	if n := renewalsOf(firstLease); n != 1 {
		t.Fatalf("a late write on a pooled lease renewed it %d times, want once", n)
	}
	requireLifeFromReturn(t, store, "late-0", late, renewed)

	// Writes stay late for as long as the renewed lease lives, which is the
	// stretch in which a lease left in the pool would be found and renewed.
	for i := 1; time.Since(renewed) < granted; i++ {
		key := fmt.Sprintf("late-%d", i)
		if err := store.SetTTL(ctx, key, value, late); err != nil {
			t.Fatalf("late write %d: %v", i, err)
		}
		returned := time.Now()
		if clientv3.LeaseID(leaseOf(t, store, key)) == firstLease {
			t.Errorf("late write %d attached to the lease a renewal had already taken out of the pool", i)
		}
		requireLifeFromReturn(t, store, key, late, returned)
	}
	held.set(holding{})
	if n := renewalsOf(firstLease); n != 1 {
		t.Errorf("the first key's lease was renewed %d times through a run of late writes, want once", n)
	}

	// The renewal was answered before the first late write returned, so the
	// lease ran out no later than its granted life after that.
	deadline := renewed.Add(granted + patience)
	for {
		_, found, err := store.Get(ctx, "first")
		if err != nil {
			t.Fatalf("reading the first key back: %v", err)
		}
		if !found {
			t.Logf("the first key went %v after the one renewal of its lease, which was granted for %v",
				time.Since(renewed).Round(time.Millisecond), granted)
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("a key asked for %v was still there %v after the one renewal of a lease granted for %v",
				first, time.Since(renewed).Round(time.Millisecond), granted)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// TestSettleRenewsOnlyWhatItMustAndReportsWhatItCannot decides the edges of
// the renewal a write makes once it is accepted, without a write.
//
// The boundary is the expiry itself: a lease that will last the expiry from
// now is left alone, and one a tenth of a second short of it is renewed, which
// is what a settle that trusted the margin to cover the shortfall got wrong. A
// batch whose items share a lease renews that lease once rather than once an
// item, and one whose items are on different leases renews every one of them,
// even when one of the renewals fails. A renewed lease leaves the pool. The
// application's own lease is never renewed. And a renewal that cannot be made
// is a write in doubt, because the write it follows was applied.
func TestSettleRenewsOnlyWhatItMustAndReportsWhatItCannot(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	grant := func(life int64) clientv3.LeaseID {
		t.Helper()
		resp, err := store.Client().Grant(ctx, life)
		if err != nil {
			t.Fatalf("granting a lease: %v", err)
		}
		return resp.ID
	}
	revoked := func() clientv3.LeaseID {
		t.Helper()
		id := grant(5)
		if _, err := store.Client().Revoke(ctx, id); err != nil {
			t.Fatalf("revoking a lease: %v", err)
		}
		return id
	}
	const asked = 5 * time.Second
	renewals := countRenewals(store)
	settled := func(t *testing.T, ctx context.Context, want int64, attached ...attachment) error {
		t.Helper()
		before := renewals.Load()
		err := store.leases.settle(ctx, iqkvs.OpSetMany, attached...)
		if n := renewals.Load() - before; n != want {
			t.Errorf("settling renewed %d leases, want %d", n, want)
		}
		return err
	}

	t.Run("a lease that covers the expiry is left alone", func(t *testing.T) {
		// The lease has gone, so a renewal would fail; that this returns
		// nothing is what shows no renewal was asked for.
		covered := attachment{lease: revoked(), lasts: time.Now().Add(asked + time.Second), asked: asked}
		if err := settled(t, ctx, 0, covered); err != nil {
			t.Errorf("settling a write whose lease outlasts its expiry: %v", err)
		}
	})

	t.Run("a lease a tenth of a second short is renewed", func(t *testing.T) {
		short := attachment{lease: grant(30), lasts: time.Now().Add(asked - 100*time.Millisecond), asked: asked}
		if err := settled(t, ctx, 1, short); err != nil {
			t.Errorf("settling a write whose lease falls just short of its expiry: %v", err)
		}
	})

	t.Run("a lease two items share is renewed once", func(t *testing.T) {
		id := grant(30)
		short := attachment{lease: id, lasts: time.Now(), asked: asked}
		if err := settled(t, ctx, 1, short, attachment{}, short); err != nil {
			t.Fatalf("settling two items on a short lease: %v", err)
		}
		life, err := store.Client().TimeToLive(ctx, id)
		if err != nil {
			t.Fatalf("reading the renewed lease: %v", err)
		}
		if remaining := time.Duration(life.TTL) * time.Second; remaining+LeaseResolution < asked {
			t.Errorf("the renewed lease has %v left, under the %v its items asked for", remaining, asked)
		}
	})

	t.Run("every short lease in a batch is renewed, and every failure reported", func(t *testing.T) {
		// The count is of renewals asked for, so the second lease's being in it
		// is what shows the first one's failure did not stop the call.
		gone, kept := revoked(), grant(30)
		err := settled(t, ctx, 2,
			attachment{lease: gone, lasts: time.Now(), asked: asked},
			attachment{lease: kept, lasts: time.Now(), asked: asked})
		requireExpiryNotKept(t, err)
		if strings.Count(err.Error(), errLeaseEnded.Error()) != 1 {
			t.Errorf("the one lease that had ended is not reported once: %v", err)
		}
	})

	t.Run("a renewed lease leaves the pool", func(t *testing.T) {
		id := grant(30)
		store.leases.mu.Lock()
		store.leases.pool[42*time.Second] = int64(id)
		store.leases.mu.Unlock()
		if err := settled(t, ctx, 1, attachment{lease: id, lasts: time.Now(), asked: asked}); err != nil {
			t.Fatalf("settling a write on a pooled lease: %v", err)
		}
		store.leases.mu.Lock()
		_, pooled := store.leases.pool[42*time.Second]
		store.leases.mu.Unlock()
		if pooled {
			t.Error("a renewed lease is still in the pool, so the next write of its length can renew it again")
		}
	})

	t.Run("an application's own lease is never renewed", func(t *testing.T) {
		id := grant(30)
		seam := newLeaseSeam(Config{Leases: LeaseProvided, LeaseID: int64(id)}, store.Client())
		var provided atomic.Int64
		seam.renew = func(context.Context, clientv3.LeaseID) error {
			provided.Add(1)
			return nil
		}
		if err := seam.settle(ctx, iqkvs.OpSet, attachment{lease: id, lasts: time.Now(), asked: asked}); err != nil {
			t.Errorf("settling a write on the application's lease: %v", err)
		}
		if n := provided.Load(); n != 0 {
			t.Errorf("the application's own lease was renewed %d times", n)
		}
	})

	t.Run("a lease the cluster has let go", func(t *testing.T) {
		err := settled(t, ctx, 1, attachment{lease: revoked(), lasts: time.Now(), asked: asked})
		requireExpiryNotKept(t, err)
		var opErr *iqkvs.OpError
		if errors.As(err, &opErr) && opErr.Kind != iqkvs.KindConflict {
			t.Errorf("a key whose lease ended before it could be renewed is reported as %v, want a conflict", opErr.Kind)
		}
		if errors.Is(err, ErrNoLease) {
			t.Errorf("the error carries ErrNoLease, which says the write did not happen: %v", err)
		}
		// etcd's own error stays reachable, as every native error does.
		var native rpctypes.EtcdError
		if !errors.Is(err, rpctypes.ErrLeaseNotFound) || !errors.As(err, &native) {
			t.Errorf("the cluster's own error is not in the chain: %v", err)
		}
	})

	t.Run("a renewal the caller's context stopped", func(t *testing.T) {
		stopped, cancel := context.WithCancel(ctx)
		cancel()
		err := settled(t, stopped, 1, attachment{lease: grant(30), lasts: time.Now(), asked: asked})
		requireExpiryNotKept(t, err)
		var opErr *iqkvs.OpError
		if errors.As(err, &opErr) && opErr.Kind != iqkvs.KindTimeout {
			t.Errorf("a renewal the caller's context stopped is reported as %v, want a timeout", opErr.Kind)
		}
	})

	t.Run("renewals that fail alike are reported once", func(t *testing.T) {
		const leases = 5
		stopped, cancel := context.WithCancel(ctx)
		cancel()
		attached := make([]attachment, 0, leases)
		for range leases {
			attached = append(attached, attachment{lease: grant(30), lasts: time.Now(), asked: asked})
		}
		err := settled(t, stopped, leases, attached...)
		requireExpiryNotKept(t, err)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("the cancellation is not in the chain: %v", err)
		}
		if n := strings.Count(err.Error(), context.Canceled.Error()); n != 1 {
			t.Errorf("%d renewals stopped by one cancellation said so %d times: %v", leases, n, err)
		}
		if !strings.Contains(err.Error(), fmt.Sprintf("(%d leases)", leases)) {
			t.Errorf("the error does not say how many renewals failed alike: %v", err)
		}
	})
}

// requireExpiryNotKept fails unless err reports a write that was applied, whose
// expiry could not be kept, and which must not be retried on the caller's
// behalf.
func requireExpiryNotKept(tb testing.TB, err error) {
	tb.Helper()
	var opErr *iqkvs.OpError
	switch {
	case !errors.As(err, &opErr):
		tb.Fatalf("a renewal that could not be made returned %v, want the driver's own error", err)
	case !errors.Is(err, ErrExpiryNotKept):
		tb.Errorf("a renewal that could not be made does not say the expiry was not kept: %v", err)
	case !iqkvs.IsAmbiguous(err):
		tb.Errorf("a renewal that could not be made after an applied write is not reported as a write in doubt: %v", err)
	case opErr.Retry != iqkvs.RetryUnsafe:
		tb.Errorf("a renewal that could not be made after an applied write may be retried %v, want unsafe", opErr.Retry)
	}
}
