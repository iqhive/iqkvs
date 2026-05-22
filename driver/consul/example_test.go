package consul_test

import (
	"context"
	"errors"
	"log"
	"os"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/consul"
)

// Example opens a Consul store the way a production program should.
//
// It is the runnable example the driver report's ninth item asks for, and every part
// of it is one of the things that item names: transport security on with the
// agent's certificate verified, a bound on every wait, a stated requirement
// checked before the store is used, and an enumeration that is bounded.
//
// Every import in it is one a program outside this repository may write,
// because this is code a reader is invited to copy.
// TestTheExampleImportsNothingACallerCannotImport holds it to that, and
// TestTheExampleShowsWhatASecureConfigurationNeeds holds it to the item.
//
// It is not run, because running it needs a Consul agent.
func Example() {
	ctx := context.Background()

	// The work is in a function of its own so that the deferred close runs:
	// an example whose failure path called log.Fatal after a defer would be
	// showing a reader a leak.
	if err := run(ctx); err != nil {
		log.Printf("the store could not be used: %v", err)
	}
}

// run is the example's body, written to return rather than to exit.
func run(ctx context.Context) error {
	// Open makes one request of the agent, for its leader, and that request
	// is bounded by the context it is given: the configuration has no
	// timeout of its own, so this is where the bound goes.
	openCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	store, err := consul.Open(openCtx, consul.Config{
		// The agent's HTTPS port, and HTTPS on, with the certificate verified
		// against the private authority that signed the agents' certificates.
		// Everything the store sends comes from this configuration: it reads
		// none of the CONSUL_* environment unless ReadEnvironment says so,
		// and nothing can turn verification off but a field named
		// InsecureSkipVerify, which has no place here.
		Address: "consul.example:8501",
		HTTPS:   true,
		TLS: consul.TLS{
			ServerName: "consul.example",
			RootCAFile: "/etc/billing/consul-ca.pem",
		},
		// The access control token is read by the program, from wherever it
		// keeps its secrets, and handed over; it travels in a header rather
		// than in a URL, and it is redacted wherever this configuration is
		// printed.
		Token: environment("BILLING_CONSUL_TOKEN"),
		// The store's scope. Everything it enumerates and clears is under it,
		// and a store with none would have the agent's whole key-value store
		// as its scope.
		Prefix: "billing/",
		// Every read goes through the leader, so the descriptor publishes a
		// linearizable store and the requirement below can ask for one.
		Consistent: true,
		// A watch's blocking query returns at least this often.
		WatchWait: 30 * time.Second,
	})
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	// A bound on every operation, for the calls whose context carries no
	// deadline of its own. A watch is exempt, because a subscription is
	// meant to last.
	bounded := iqkvs.WithTimeout(store, 2*time.Second)

	// What this program needs, stated rather than assumed, and checked before
	// anything is written.
	if err := iqkvs.Require(bounded, iqkvs.Requirements{
		Capabilities:   iqkvs.CapConditional | iqkvs.CapVersion | iqkvs.CapScan,
		MinConsistency: iqkvs.Linearizable,
		MinDurability:  iqkvs.Replicated,
		NoEviction:     true,
		Strict:         true,
	}); err != nil {
		return err
	}

	if err := bounded.Set(ctx, "session/42", []byte("payload")); err != nil {
		return err
	}

	value, found, err := bounded.Get(ctx, "session/42")
	switch {
	case err != nil:
		return err
	case !found:
		log.Print("the session was deleted by another process")
	default:
		log.Printf("the session is %d bytes", len(value))
	}

	// An enumeration is bounded. Unbounded exists, and a program that wants
	// every key of a large prefix should have to say so.
	for key, err := range bounded.Keys(ctx, iqkvs.ScanOptions{Prefix: "session/", Limit: 100}) {
		if err != nil {
			return err
		}
		log.Printf("a session key: %s", key)
	}

	// A conditional write is how a program learns that it lost a race rather
	// than overwriting whoever won it. Consul has no per-key expiry, so the
	// lock is released by deleting it rather than by letting it lapse.
	created, err := bounded.Create(ctx, "lock/nightly-report", []byte("this process"), iqkvs.WriteOptions{})
	switch {
	case errors.Is(err, iqkvs.ErrUnavailable):
		log.Print("the agent is unreachable, so the report runs without the lock")
	case err != nil:
		return err
	case !created:
		log.Print("another process holds the lock")
	default:
		defer func() { _ = bounded.Delete(ctx, "lock/nightly-report") }()
	}
	return nil
}

// environment reads a credential from the process's environment.
//
// It is a function rather than a literal because the example is code a reader
// copies, and the shortest path from an example with a token in it to a token
// in somebody's source tree is a reader copying it.
func environment(name string) string { return os.Getenv(name) }
