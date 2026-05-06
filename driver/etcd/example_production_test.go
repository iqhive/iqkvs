package etcd_test

import (
	"context"
	"errors"
	"log"
	"os"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/etcd"
)

// Example opens an etcd store the way a production program should.
//
// It is the runnable example the driver report's ninth item asks for, and every part
// of it is one of the things that item names: transport security on with the
// certificate verified, a bound on every wait, a stated requirement checked
// before the store is used, and an enumeration that is bounded.
//
// Every import in it is one a program outside this repository may write,
// because this is code a reader is invited to copy.
// TestTheExampleImportsNothingACallerCannotImport holds it to that, and
// TestTheExampleShowsWhatASecureConfigurationNeeds holds it to the item.
//
// It is not run, because running it needs an etcd cluster.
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
	cfg := etcd.Config{
		// Three members of one cluster, written without a scheme. An http://
		// endpoint is dialled in plaintext whatever the transport security
		// says, which is why Open refuses one while it is on.
		Endpoints: []string{"etcd-1.example:2379", "etcd-2.example:2379", "etcd-3.example:2379"},
		// The store's scope. Everything it enumerates, counts and clears is
		// under it, so a program sharing the cluster cannot reach another's
		// keys through this store.
		Prefix: "billing/",
		// Credentials come from the environment rather than from source. This
		// driver keeps the password out of every error and every rendering of
		// the configuration, but a literal here would escape through the
		// source tree, which is read by more people than a log is.
		Username: environment("ETCD_USERNAME"),
		Password: environment("ETCD_PASSWORD"),
		// Every wait is bounded, including the ones whose caller passed a
		// context with no deadline: the dial, the probe of a connection that
		// has gone quiet, and the one check Open performs.
		DialTimeout:      2 * time.Second,
		KeepAlive:        10 * time.Second,
		KeepAliveTimeout: 3 * time.Second,
		HealthTimeout:    5 * time.Second,
		// The three facts the client API cannot read, stated from the
		// cluster's own flags. A store left to the defaults publishes limits
		// nobody verified, and the strict requirement below refuses it.
		MaxTxnOps:       128,
		MaxRequestBytes: 1536 * 1024,
		MinLeaseTTL:     2 * time.Second,
	}
	// Transport security on, with the members' certificates verified against
	// the cluster's own authority; the etcds scheme of a connection string
	// turns it on the same way. The one field that turns verification off is
	// named InsecureSkipVerify, and it is not here. A cluster that
	// authenticates clients by certificate takes ClientCertFile and
	// ClientKeyFile beside these instead of a password.
	cfg.TLS.Enabled = true
	cfg.TLS.RootCAFile = "/etc/etcd/pki/ca.pem"

	store, err := etcd.Open(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	// A bound on every operation, for the calls whose context carries no
	// deadline of its own. A watch is exempt, because a subscription is
	// meant to last.
	bounded := iqkvs.WithTimeout(store, 2*time.Second)

	// What this program needs, stated rather than assumed, and checked before
	// anything is written. Replicated refuses a cluster of one member, whose
	// writes reach one disk, and Strict refuses a store whose server-dependent
	// fields nobody verified.
	if err := iqkvs.Require(bounded, iqkvs.Requirements{
		Capabilities:   iqkvs.CapTTL | iqkvs.CapConditional | iqkvs.CapScan,
		MinConsistency: iqkvs.Linearizable,
		MinDurability:  iqkvs.Replicated,
		NoEviction:     true,
		Strict:         true,
	}); err != nil {
		return err
	}

	// An expiry is a lease, and the key lives at least as long as asked.
	if err := bounded.SetTTL(ctx, "session/42", []byte("payload"), time.Hour); err != nil {
		return err
	}

	value, found, err := bounded.Get(ctx, "session/42")
	switch {
	case err != nil:
		return err
	case !found:
		log.Print("the session has expired")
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
	// than overwriting whoever won it.
	created, err := bounded.Create(ctx, "lock/nightly-report", []byte("this process"), iqkvs.WriteOptions{TTL: time.Minute})
	switch {
	case errors.Is(err, iqkvs.ErrUnavailable):
		log.Print("the cluster is unreachable, so the report runs without the lock")
	case err != nil:
		return err
	case !created:
		log.Print("another process holds the lock")
	}
	return nil
}

// environment reads a credential from the process's environment.
//
// It is a function rather than a literal because the example is code a reader
// copies, and the shortest path from an example with a password in it to a
// password in somebody's source tree is a reader copying it.
func environment(name string) string { return os.Getenv(name) }
