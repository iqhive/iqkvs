package redis_test

import (
	"context"
	"errors"
	"log"
	"os"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/redis"
)

// Example opens a Redis store the way a production program should.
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
// TestTheExampleImportsNothingACallerCannotImport is what holds it to that.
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
	store, err := redis.Open(ctx, redis.Config{
		Addrs: []string{"redis.example:6380"},
		// Verification is on by default and nothing in a connection string can
		// turn it off. The one field that would is named InsecureSkipVerify and
		// lives here, where a reviewer sees it.
		TLS: redis.TLS{Enabled: true, ServerName: "redis.example"},
		// Credentials come from the environment rather than from source. This
		// driver takes the password out of every error it builds, including the
		// handshake's own, but an error is not the only way a literal here
		// would escape: a source tree is read by more people than a log is.
		Username: environment("REDIS_USERNAME"),
		Password: environment("REDIS_PASSWORD"),
		// Every wait is bounded, including the ones whose caller passed a
		// context with no deadline: the dial, the one check Open performs and
		// the wait for replies on a connection that has gone quiet.
		DialTimeout:   250 * time.Millisecond,
		HealthTimeout: 2 * time.Second,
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
		// is not there is a case a program handles rather than a failure.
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

// ExampleOpenWatching subscribes to the changes another process makes.
//
// It is here rather than in the example above because a subscription is a
// different store: the capability depends on the server's own
// notify-keyspace-events, so a store with a Watch is one whose probe found the
// server publishing, and a caller who cannot have one is told at construction
// rather than left with a feed that never fires.
//
// It is not run, because running it needs a Redis with notifications on.
func ExampleOpenWatching() {
	ctx := context.Background()
	if err := follow(ctx); err != nil {
		log.Printf("the changes could not be followed: %v", err)
	}
}

// follow is that example's body.
func follow(ctx context.Context) error {
	store, err := redis.OpenWatching(ctx, redis.Config{
		Addrs:         []string{"redis.example:6380"},
		TLS:           redis.TLS{Enabled: true, ServerName: "redis.example"},
		Username:      environment("REDIS_USERNAME"),
		Password:      environment("REDIS_PASSWORD"),
		DialTimeout:   250 * time.Millisecond,
		HealthTimeout: 2 * time.Second,
		WriteTimeout:  5 * time.Second,
	})
	if err != nil {
		// A server whose operator has not turned notifications on refuses here,
		// naming the setting. That is the whole reason this is a constructor of
		// its own rather than a method that sometimes delivers nothing.
		return err
	}
	defer func() { _ = store.Close() }()

	// The subscription ends when this context does, and nothing of this
	// driver's is still running when the loop returns.
	ctx, stop := context.WithCancel(ctx)
	defer stop()

	for event, err := range store.Watch(ctx, iqkvs.WatchOptions{Prefix: "session/", WithValues: true}) {
		if err != nil {
			return err
		}
		switch event.Type {
		case iqkvs.EventLagged:
			// This consumer is slower than the rate of change and lost the
			// oldest events. What a program does about it is read the keys that
			// matter again, because the feed cannot replay them.
			log.Printf("%d changes were lost before they reached this program", event.Dropped)
		case iqkvs.EventResyncRequired:
			// The subscription was re-established after a gap. Nothing was
			// delivered while it was down and the server kept none of it.
			log.Print("the subscription was re-established, so this program's picture is stale")
		case iqkvs.EventDelete, iqkvs.EventExpire, iqkvs.EventEvict:
			log.Printf("%s is gone: %v", event.Key, event.Type)
		default:
			// The value is a read this driver made after the event arrived, so
			// it is what the key holds now rather than what it held then.
			log.Printf("%s is %d bytes", event.Key, len(event.Value))
		}
	}
	return nil
}

// environment reads a credential from the process's environment.
//
// It is a function rather than a literal because the example is code a reader
// copies, and the shortest path from an example with a password in it to a
// password in somebody's source tree is a reader copying it.
func environment(name string) string { return os.Getenv(name) }
