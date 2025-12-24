package redis

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// FuzzRedisAdapter is section 31's differential target with this driver as
// one of its arms.
//
// It is here rather than beside the shared target in kvtest, and that is a rule
// of the repository rather than a preference: kvtest is a package of the root
// module, this driver is a module of its own that requires the root by version,
// and a root that imported a driver would close a cycle the dependency rule
// forbids. So the shared harness is called from this module, running the same
// program against the same reference model with the same comparisons.
//
// What it is for is the sequences nobody wrote a test for. The conformance suite
// checks the situations somebody thought of; this runs a decoded program against
// an oracle, so an answer that is surprising rather than wrong is caught too.
//
// The documented difference is expiry. This arm's expiries are the server's own
// countdown from a number of milliseconds, and the run's clock cannot move a
// server, so the arm declares it and the run stops comparing anything that
// depends on when. What decides this driver's expiries instead is the
// conformance suite, which hands kvtest a clock that fast-forwards the
// in-process server, and the expiry cases there run against the same store this
// arm builds.
func FuzzRedisAdapter(f *testing.F) {
	// One server and one client for the whole campaign, borrowed by every store
	// the run builds. A target that dialled per iteration would spend the
	// campaign dialling: a fuzzer runs this hundreds of times a second, and what
	// each iteration needs is an empty store rather than a new connection.
	server := miniredis.RunT(f)
	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress:       []string{server.Addr()},
		ForceSingleClient: true,
		DisableCache:      true,
	})
	if err != nil {
		f.Fatalf("building the client this campaign borrows: %v", err)
	}
	f.Cleanup(client.Close)

	kvtest.FuzzDifferential(f,
		kvtest.NamedFactory{
			Name: "fake",
			New: func(_ testing.TB, clock kvtest.ClockControl) iqkvs.Store {
				return kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
			},
		},
		kvtest.NamedFactory{
			Name: "redis",
			// The server keeps the expiry, so the run stops comparing expiries
			// for every arm rather than pretending this one follows a clock in
			// this process.
			IgnoresTheClock: true,
			New: func(tb testing.TB, _ kvtest.ClockControl) iqkvs.Store {
				// An empty keyspace rather than a new server: what the harness
				// needs of an arm is a store with nothing in it.
				server.FlushAll()
				store, err := New(tb.Context(), client, Config{Name: "fuzz"})
				if err != nil {
					tb.Fatalf("building a store over the borrowed client: %v", err)
				}
				tb.Cleanup(func() {
					if err := store.Close(); err != nil {
						tb.Errorf("closing the store: %v", err)
					}
				})
				return store
			},
		},
	)
}
