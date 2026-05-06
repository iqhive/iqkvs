package etcd

import (
	"os"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// FuzzEtcd_Differential is section 31's differential target with this driver
// as one of its arms.
//
// It is here rather than beside the shared target in kvtest, and that is a rule
// of the repository rather than a preference: kvtest is a package of the root
// module, this driver is a module of its own that requires the root by version,
// and a root that imported a driver would close a cycle the dependency rule
// forbids. So what the plan calls an etcd arm on the shared target is the
// shared harness called from this module, running the same program against the
// same reference model with the same comparisons.
//
// The documented difference is expiry, and it is documented by the harness
// rather than here: this arm keeps its own time, on a cluster, and the run's
// clock cannot move it, so the run compares everything that does not depend on
// when and nothing that does. What decides this driver's expiries instead is
// the conformance suite's own TTL cases, TestExpiry beside them, and
// TestExpiryIsNeverShortenedEndToEnd over every strategy.
//
// Which deployment the arm runs against is [differentialEndpoints]'s decision
// and is the campaign's to make: the plan asks for this target against the
// pinned containers, and a target wired to the member inside this process
// would have answered a question about a library whatever the campaign's
// environment said.
func FuzzEtcd_Differential(f *testing.F) {
	endpoints := differentialEndpoints(f)

	// One client for the whole campaign, borrowed by every store the run
	// builds. A target that opened a connection per iteration spent the
	// campaign dialling: a fuzzer runs this hundreds of times a second, and the
	// cluster refused connections long before the program under test found
	// anything. What each iteration needs is an empty store, and a keyspace
	// nothing has written to is empty.
	client := rawClient(f, endpoints)
	noProbe := false

	kvtest.FuzzDifferential(f,
		kvtest.NamedFactory{
			Name: "fake",
			New: func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
				return kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
			},
		},
		kvtest.NamedFactory{
			Name: "etcd",
			// The cluster keeps the expiry, so the run stops comparing
			// expiries for every arm rather than pretending this one follows
			// a clock in this process.
			IgnoresTheClock: true,
			New: func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
				store, err := New(tb.Context(), client, Config{
					Prefix: uniquePrefix(),
					// The probe is two requests per store and decides nothing
					// this target compares, which is what a store does rather
					// than what it says about the cluster.
					ProbeServer: &noProbe,
					// Nor does the health check, for the same reason and one
					// more: the client is dialled once for the whole campaign
					// and a liveness call per iteration is a round trip a
					// fuzzer makes hundreds of times a second. A cluster that
					// has stopped answering fails the iteration anyway, on the
					// first request the program makes.
					DisableHealthCheck: true,
				})
				if err != nil {
					tb.Fatalf("building a store over the shared client: %v", err)
				}
				return store
			},
		},
	)
}

// differentialEndpoints says which deployment the etcd arm runs against.
//
// The member inside this process is the default, because a campaign on a
// machine with no stack up still has to run this target: one that skipped
// there would be a target nobody ever ran, and the program it drives is the
// same program either way. When [integrationEnabled] is set it runs against
// the deployment [etcdEndpointsVar] names instead, which is what the plan asks
// of it and what the scheduled campaign, with the stack up, gets: a cluster on
// the other side of a socket, keeping its own time and answering a client that
// has to reconnect.
//
// A run that asked for the containers and named no address fails rather than
// falling back, for the reason [integrationEndpoints] gives: the fall-back
// would be a campaign reporting a cluster it never reached.
func differentialEndpoints(tb testing.TB) []string {
	tb.Helper()
	if os.Getenv(integrationEnabled) == "" {
		tb.Logf("%s is unset, so the etcd arm runs against the member inside this process", integrationEnabled)
		return []string{shared.Endpoint()}
	}
	tb.Logf("the etcd arm runs against the deployment %s names", etcdEndpointsVar)
	return endpointsFrom(tb, etcdEndpointsVar, true)
}
