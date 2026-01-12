package goredis_test

import (
	"context"
	"errors"
	"log"
	"os"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/goredis"
)

// Example opens a Redis store through go-redis the way a production program
// should.
//
// It is the runnable example the driver report's ninth item asks for, and every line of
// it is one of the things that item names: transport security on with
// verification, a bound on every operation, a stated requirement checked before
// the store is used, an enumeration that is bounded, and a capability asked for
// by type assertion rather than assumed.
//
// Every import in it is one a program outside this repository may write, which
// is not a detail: this is code a reader is invited to copy, and an example that
// reached into an internal package would compile here and nowhere else.
//
// It is not run, because running it needs a Redis.
func Example() {
	ctx := context.Background()

	// The work is in a function of its own so that the deferred close runs: an
	// example whose failure path called log.Fatal after a defer would be showing
	// a reader a leak.
	if err := run(ctx); err != nil {
		log.Printf("the store could not be used: %v", err)
	}
}

// run is the example's body, written to return rather than to exit.
func run(ctx context.Context) error {
	store, err := goredis.Open(ctx, goredis.Config{
		Addrs: []string{"redis.example:6380"},
		// Verification is on by default and nothing in a connection string can
		// turn it off. The one field that would is named InsecureSkipVerify and
		// lives here, where a reviewer sees it.
		TLS: goredis.TLS{Enabled: true, ServerName: "redis.example"},
		// Credentials come from the environment rather than from source. This
		// driver takes the password out of every error it builds, including the
		// handshake's own, but an error is not the only way a literal here
		// would escape: a source tree is read by more people than a log is.
		Username: environment("REDIS_USERNAME"),
		Password: environment("REDIS_PASSWORD"),
		// Every wait is bounded, including the ones whose caller passed a
		// context with no deadline: the dial, the one check Open performs, and
		// the wait for a reply on a connection that has gone quiet.
		DialTimeout:   250 * time.Millisecond,
		HealthTimeout: 2 * time.Second,
		ReadTimeout:   5 * time.Second,
		WriteTimeout:  5 * time.Second,
	})
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	// What this program needs, stated rather than assumed, and checked before
	// anything is written. Strict refuses a store whose server-dependent fields
	// nobody verified, which is what a probe an access control list refused
	// produces: the store works and what it may not do is claim what it could
	// not read.
	if err := iqkvs.Require(store, iqkvs.Requirements{
		Capabilities: iqkvs.CapTTL | iqkvs.CapConditional | iqkvs.CapScan,
		Strict:       true,
	}); err != nil {
		return err
	}

	if err := store.SetTTL(ctx, "session/42", []byte("payload"), time.Hour); err != nil {
		return err
	}

	value, found, err := store.Get(ctx, "session/42")
	switch {
	case err != nil:
		return err
	case !found:
		// The server is shared and may be configured to evict, so a value that
		// is not there is a case a program handles rather than a failure. It is
		// also where this client library's shape would otherwise show through:
		// go-redis reports a miss as an error, and the driver has already
		// turned it back into this boolean.
		log.Print("the session was not in the store")
	default:
		log.Printf("the session is %d bytes", len(value))
	}

	// An enumeration is bounded. SCAN walks a keyspace this store shares with
	// whatever else the operator put there, so a prefix and a limit are how a
	// program asks for its own keys and how it stops: Unbounded exists, and a
	// program that wants every key of a large prefix should mean it.
	for key, err := range store.Keys(ctx, iqkvs.ScanOptions{Prefix: "session/", Limit: 100}) {
		if err != nil {
			return err
		}
		log.Printf("a session key: %s", key)
	}

	// A write can lose a race with anything else on the same server, and a
	// conditional write is how a program finds out rather than overwriting
	// somebody.
	created, err := store.Create(ctx, "lock/nightly-report", []byte("this process"), iqkvs.WriteOptions{TTL: time.Minute})
	switch {
	case errors.Is(err, iqkvs.ErrUnavailable):
		log.Print("the server is unreachable, so the report runs without the lock")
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
