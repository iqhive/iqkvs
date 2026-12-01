package etcd

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// The run against the pinned containers.
//
// Everything else in this package is decided against an in-process etcd, which
// is a real server over a real socket with a real raft log and is not the
// server an operator runs: it is one binary of one version, linked into the
// test process, with no proxy in front of it and no second node to lose. What
// this file holds is the table the integration job runs when the container
// stack is up.
//
// It has now run: the table below passes against the pinned 3.6 and 3.7
// containers, and [TestIntegrationConformanceWithRealExpiries] passes beside it
// with the contract's bound on waiting raised. The stack now carries a
// three-member service as well, and the cases that need one are in
// integrationcluster_test.go under [etcdClusterVar].
//
// What each case here needs is in its own skip, and the skips are the contract
// with whoever runs this file rather than anything a makefile happens to
// export. Nothing talks to a container without [integrationEnabled]; the table
// needs [etcdEndpointsVar] and fails rather than skips without it, because a
// job that asked for the integration run and gave no address ran nothing while
// reporting success; the second pinned version and the three-member service are
// each a variable whose absence costs the cases that need it and nothing else.
// The run with real expiries asks for one more, [realExpiriesVar], because it
// waits for minute-long expiries in real time and a reader who has not asked
// for minutes should not be given them.
//
// The variables are read here rather than through dev/integration's resolver,
// which is the same gap the memcached driver records: the resolver is in the
// development module, a driver module must not require it, and what a driver
// can hold is the skip and the namespace. What is missing is the refusal of an
// address that came from neither the compose file nor an explicit variable.
const (
	integrationEnabled  = "IQKVS_IT"
	etcdEndpointsVar    = "IQKVS_ETCD_ENDPOINTS"
	etcdAltEndpointsVar = "IQKVS_ETCD_ENDPOINTS_ALT"
	etcdClusterVar      = "IQKVS_ETCD_CLUSTER"
)

// integrationEndpoints returns the deployment the table runs against, or skips.
//
// The skip is here rather than in each test, so that no test can reach a
// backend without passing through it and an ordinary run of this package waits
// on nothing.
func integrationEndpoints(tb testing.TB) []string {
	tb.Helper()
	if os.Getenv(integrationEnabled) == "" {
		tb.Skipf("%s is unset, so nothing here talks to a container", integrationEnabled)
	}
	return endpointsFrom(tb, etcdEndpointsVar, true)
}

// endpointsFrom reads one variable's comma-separated endpoints. A variable that
// is required and empty fails rather than skips, because a job that set
// IQKVS_IT and forgot the address is a job whose integration run passed by
// doing nothing.
func endpointsFrom(tb testing.TB, name string, required bool) []string {
	tb.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		if required {
			tb.Fatalf("%s is set and %s is not, so there is no server to run against", integrationEnabled, name)
		}
		return nil
	}
	endpoints := strings.Split(raw, ",")
	for i, endpoint := range endpoints {
		endpoints[i] = strings.TrimSpace(endpoint)
		if endpoints[i] == "" {
			tb.Fatalf("%s carries an empty endpoint", name)
		}
	}
	return endpoints
}

// integrationStore builds a store against a deployment, inside a keyspace of
// this run's own.
func integrationStore(tb testing.TB, endpoints []string, prefix string, opts ...Option) iqkvs.Store {
	tb.Helper()
	store, err := Open(tb.Context(), Config{
		Endpoints:     endpoints,
		Prefix:        prefix,
		DialTimeout:   10 * time.Second,
		HealthTimeout: 10 * time.Second,
	}, opts...)
	if err != nil {
		tb.Fatalf("opening against %v: %v", endpoints, err)
	}
	tb.Cleanup(func() { _ = store.Close() })
	return store
}

// TestIntegrationConformance runs the enumerated table of checkpoint 3.5b.
//
// The table is a named list rather than a description because its cost is real:
// an etcd store cannot inject the suite's clock, so every expiry case waits for
// real time, and the run prints its own wall time so that the next person to
// add a nesting knows what they are adding to.
//
// One unnested run against each pinned deployment, and against the first of
// them a run under each wrapper: a prefixed store, an emulating store, the two
// composed, the typed layer over an identity codec and over one that transforms,
// a store under the portable timeout, and the fault-injecting wrapper injecting
// nothing, which is the only configuration the conformance suite can pass
// through. Every run is inside a prefix of its own, and the run asserts
// that prefix is empty afterwards, which is the cleanup rule a shared backend
// needs and which this backend can actually check because it enumerates.
func TestIntegrationConformance(t *testing.T) {
	endpoints := integrationEndpoints(t)
	started := time.Now()
	t.Cleanup(func() { t.Logf("the integration table took %v", time.Since(started).Round(time.Second)) })

	t.Run("Plain", func(t *testing.T) {
		runIntegrationConformance(t, endpoints, func(tb testing.TB, store iqkvs.Store) iqkvs.Store { return store })
	})

	switch alt := endpointsFrom(t, etcdAltEndpointsVar, false); {
	case alt != nil:
		t.Run("PlainOnTheOtherVersion", func(t *testing.T) {
			runIntegrationConformance(t, alt, func(tb testing.TB, store iqkvs.Store) iqkvs.Store { return store })
		})
	default:
		t.Logf("%s is unset, so only one of the pinned versions was run; the window this driver claims is two", etcdAltEndpointsVar)
	}

	t.Run("Prefix", func(t *testing.T) {
		runIntegrationConformance(t, endpoints, func(tb testing.TB, store iqkvs.Store) iqkvs.Store {
			return namespace.Prefix(store, "ns/")
		})
	})
	t.Run("Emulate", func(t *testing.T) {
		runIntegrationConformance(t, endpoints, func(tb testing.TB, store iqkvs.Store) iqkvs.Store {
			return emulate.Wrap(store)
		})
	})
	t.Run("PrefixOverEmulate", func(t *testing.T) {
		runIntegrationConformance(t, endpoints, func(tb testing.TB, store iqkvs.Store) iqkvs.Store {
			return namespace.Prefix(emulate.Wrap(store), "ns/")
		})
	})
	// The two typed nestings the driver report's fourth item names, against the pinned
	// server rather than only against the in-process one this driver's report
	// uses. The transforming one is where the typed wrapper drops anything at
	// all: through an identity codec its drop set is empty.
	t.Run("Typed", func(t *testing.T) {
		runIntegrationConformance(t, endpoints, func(tb testing.TB, store iqkvs.Store) iqkvs.Store {
			return kvtest.TypedBytes(store)
		})
	})
	t.Run("TypedTransforming", func(t *testing.T) {
		runIntegrationConformance(t, endpoints, func(tb testing.TB, store iqkvs.Store) iqkvs.Store {
			return kvtest.TypedTransforming(store)
		})
	})
	t.Run("Timeout", func(t *testing.T) {
		runIntegrationConformance(t, endpoints, func(tb testing.TB, store iqkvs.Store) iqkvs.Store {
			return iqkvs.WithTimeout(store, timeoutPerOperation)
		})
	})
	t.Run("Faulty", func(t *testing.T) {
		runIntegrationConformance(t, endpoints, func(tb testing.TB, store iqkvs.Store) iqkvs.Store {
			return kvtest.NewFaulty(store, kvtest.FaultConfig{})
		})
	})
}

// runIntegrationConformance runs one row of the table and holds it to the
// cleanup rule.
func runIntegrationConformance(t *testing.T, endpoints []string, wrap func(testing.TB, iqkvs.Store) iqkvs.Store) {
	t.Helper()

	prefix := kvtest.UniquePrefix(t)
	started := time.Now()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		// A keyspace of its own per store as well as per row: the suite builds
		// many stores and each needs one with nothing in it, and a prefix
		// nobody has written to is empty.
		return wrap(tb, integrationStore(tb, endpoints, prefix+kvtest.UniquePrefix(tb)))
	})
	t.Logf("the row took %v", time.Since(started).Round(time.Second))

	// The rule a shared backend needs: a run leaves nothing behind. It is
	// checked rather than asserted in a comment, through a store over the
	// row's whole prefix.
	sweeper := integrationStore(t, endpoints, prefix)
	n, err := sweeper.(*Store).Len(t.Context())
	if err != nil {
		t.Fatalf("counting what the row left behind: %v", err)
	}
	if n != 0 {
		t.Errorf("the row left %d keys under %q", n, prefix)
	}
}

// TestIntegrationConformanceWithRealExpiries runs the suite against the pinned
// servers with the contract's bound on waiting raised, so that the expiry cases
// run rather than skip.
//
// The table above skips every one of them, for the reason its own comment
// gives, and until this existed the only place any of them ran against a real
// expiry was against the in-process member. That is the same binary as the
// container but not the same deployment: the expiry a caller observes here is a
// lease's granted life, and a lease is granted by the cluster's own clock,
// rounded by the server's own second and kept alive by the server's own timer.
// A run against a member inside the test process shares that process's
// scheduler with everything else the suite is doing.
//
// It is behind the same variable as the in-process run of the same name,
// because they answer the same question at different distances and a reader who
// wants one wants the other. It costs minutes, which is why it is behind a
// variable at all.
//
// The bound is derived from the running store rather than written down. The
// suite asks its longest affordable question at an expiry of a minute and then
// waits the contract's own margin past it, and a store whose published
// resolution is coarser, which every pooled lease strategy's is, raises its own
// bound rather than starting to skip again. The default store is what runs
// here, for the reason the in-process run gives: a pooled store's margin
// carries its bucket as well, so admitting one would multiply the wall time by
// the bucket rather than add to it, and TestIntegrationExpiryIsNeverShortened
// below is what decides a pooled store's expiries against these servers.
//
// Two cases still skip, and both are the same two the table above skips. The
// first is the one whose name a reader would most want: ExpiryNeverArrivesEarly
// asks for an hour-long expiry and waits half of it, so admitting it would cost
// half an hour, and TestIntegrationExpiryIsNeverShortened decides that property
// here by another route, against every strategy. The second is a resumption of
// a subscription into history the cluster has discarded, which needs a
// compaction, and a compaction is a property of the whole cluster's history
// rather than of a keyspace: doing one against a shared container would discard
// the revisions every other run on that stack is watching from. That case is
// decided by TestConformanceAtARevision, over a node of its own.
//
// It logs its own wall time, like the table above, so that the next person to
// add a case knows what they are adding to rather than finding out.
func TestIntegrationConformanceWithRealExpiries(t *testing.T) {
	endpoints := integrationEndpoints(t)
	if os.Getenv(realExpiriesVar) == "" {
		t.Skipf("set %s=1 to run the conformance suite's expiry cases against the pinned servers, which wait for real minute-long expiries", realExpiriesVar)
	}

	prefix := kvtest.UniquePrefix(t)
	factory := func(tb testing.TB) iqkvs.Store {
		return integrationStore(tb, endpoints, prefix+kvtest.UniquePrefix(tb))
	}
	contract := kvtest.ContractOf(iqkvs.Inspect(factory(t)))
	contract.MaxTTLWait = contract.TTLFor(time.Minute) + contract.ExpiryWait() + time.Second

	started := time.Now()
	kvtest.Conformance(t, factory, kvtest.WithScanCursor(scanCursor), kvtest.WithContract(contract))
	t.Logf("the suite with real expiries took %v", time.Since(started).Round(time.Second))

	// The same cleanup rule the table above is held to, because this run writes
	// into the same shared cluster and leaves the same kind of mess.
	sweeper := integrationStore(t, endpoints, prefix)
	n, err := sweeper.(*Store).Len(t.Context())
	if err != nil {
		t.Fatalf("counting what the run left behind: %v", err)
	}
	if n != 0 {
		t.Errorf("the run left %d keys under %q", n, prefix)
	}
}

// TestIntegrationTheClusterHasThreeMembers decides that the serialisable and
// leader-change cases are talking to a cluster rather than to one node.
//
// Loudly rather than quietly: a case that needs a lagging member and gets a
// single node passes by doing nothing, and a passing test nobody can
// distinguish from a vacuous one is the failure this whole phase is about.
func TestIntegrationTheClusterHasThreeMembers(t *testing.T) {
	endpoints := integrationCluster(t)
	store := integrationStore(t, endpoints, kvtest.UniquePrefix(t)).(*Store)
	members, err := store.Client().MemberList(t.Context())
	if err != nil {
		t.Fatalf("asking for the member list: %v", err)
	}
	if len(members.Members) != 3 {
		t.Fatalf("the cluster has %d member(s); the cases that need a leader to change and a member to lag cannot decide anything against fewer than three", len(members.Members))
	}
}

// TestIntegrationExactReuseAttachesAcrossTheTwoSecondStep decides criterion 41's
// candidate (b) against the servers a deployment runs.
//
// The step is arithmetic over what a server reports rather than over what this
// driver computes: a lease's remaining life comes back truncated to a whole
// second, so a lease one second longer than this write needs has already
// reported that second away and a lease two seconds longer has not. An
// in-process member answers the same way, which is why the claim has to be put
// to the pinned images as well: a rule taken from one server is a rule about
// one server, and the etcd lease strategy tells a caller to arrange their expiries around this
// one.
//
// Every deployment a run names is driven, the single pinned server, the older
// pinned server and the three member cluster, because a cluster grants a lease
// through raft and the report a follower answers with is the question being
// asked here.
func TestIntegrationExactReuseAttachesAcrossTheTwoSecondStep(t *testing.T) {
	endpoints := integrationEndpoints(t)

	for _, deployment := range []struct {
		name      string
		endpoints []string
	}{
		{"pinned", endpoints},
		{"other-version", endpointsFrom(t, etcdAltEndpointsVar, false)},
		{"cluster", endpointsFrom(t, etcdClusterVar, false)},
	} {
		if deployment.endpoints == nil {
			t.Logf("%s was not run: no endpoints for it", deployment.name)
			continue
		}
		t.Run(deployment.name, func(t *testing.T) {
			for _, tc := range []struct {
				name string
				// step is how much shorter the second write's expiry is.
				step time.Duration
				// attaches is whether the second write is expected to carry the
				// first write's lease.
				attaches bool
			}{
				{"two seconds shorter", 2 * time.Second, true},
				{"one second shorter", time.Second, false},
				{"a minute shorter", time.Minute, false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					store := integrationStore(t, deployment.endpoints, kvtest.UniquePrefix(t),
						WithLeases(LeaseReuseExact)).(*Store)
					ctx := t.Context()

					const standing = 2 * time.Minute
					if err := store.SetTTL(ctx, "standing", []byte("v"), standing); err != nil {
						t.Fatalf("writing the key whose lease the second write may reuse: %v", err)
					}
					shorter := standing - tc.step
					if err := store.SetTTL(ctx, "shorter", []byte("v"), shorter); err != nil {
						t.Fatalf("writing the shorter expiry: %v", err)
					}
					returned := time.Now()

					if shared := leaseOf(t, store, "standing") == leaseOf(t, store, "shorter"); shared != tc.attaches {
						t.Errorf("a write of %v following a lease granted for %v shared that lease=%v, want %v",
							shorter, standing, shared, tc.attaches)
					}
					// The expiry runs from the write's acceptance and the
					// report is truncated, so the time since the write
					// returned and the truncated second are added back, as
					// TestExactReuseAttachesAcrossATwoSecondStep does.
					_, remaining := leaseLifeOf(t, store, "shorter")
					if since := time.Since(returned); remaining+LeaseResolution+since < shorter {
						t.Errorf("the write of %v carries a lease with %v left %v after it returned",
							shorter, remaining, since.Round(time.Millisecond))
					}
				})
			}
		})
	}
}

// TestIntegrationExpiryIsNeverShortened runs criterion 41's end-to-end assertion
// against the pinned servers.
//
// It is the half of the lease proof that a property test cannot make: the pure
// function is exercised without a cluster, and this is the same claim made
// against a cluster whose clock is its own. Each shipping strategy is driven,
// and a deliberately broken one is driven beside them, because an assertion
// that passes on a strategy known to be wrong has decided nothing.
func TestIntegrationExpiryIsNeverShortened(t *testing.T) {
	endpoints := integrationEndpoints(t)

	for _, deployment := range []struct {
		name      string
		endpoints []string
	}{
		{"pinned", endpoints},
		{"other-version", endpointsFrom(t, etcdAltEndpointsVar, false)},
	} {
		if deployment.endpoints == nil {
			t.Logf("%s was not run: no endpoints for it", deployment.name)
			continue
		}
		t.Run(deployment.name, func(t *testing.T) {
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
					store := integrationStore(t, deployment.endpoints, kvtest.UniquePrefix(t), tc.opts...).(*Store)
					if err := pooledExpiryShortfall(t.Context(), store); err != nil {
						t.Errorf("%s shortened an expiry: %v", tc.name, err)
					}
				})
			}
			t.Run("broken/a bucket that rounds down", func(t *testing.T) {
				store := integrationStore(t, deployment.endpoints, kvtest.UniquePrefix(t),
					WithLeases(LeaseBucketed), withBucket(10*time.Second)).(*Store)
				store.leases.choose = brokenBucketRoundsDown
				if err := pooledExpiryShortfall(t.Context(), store); err == nil {
					t.Error("a bucket that rounds down passed the end-to-end assertion against a real cluster, so the assertion decides nothing here")
				}
			})
		})
	}
}
