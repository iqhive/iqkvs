package memcached_test

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/memcached"
)

// Example opens a memcached store the way a production program should.
//
// It is the runnable example the driver report's ninth item asks for, and every line
// of it is one of the things that item names: transport security on with
// verification, a bound on every operation, a stated requirement checked before
// the store is used, and a capability asked for by type assertion rather than
// assumed. There is no bounded scan in it because this backend has no
// enumeration at all, which is the honest reason rather than an omission.
//
// Every import in it is one a program outside this repository may write, which
// is not a detail: this is code a reader is invited to copy, and an example
// that reached into an internal package would compile here and nowhere else.
// TestTheExampleImportsNothingACallerCannotImport is what holds it to that.
//
// It is not run, because running it needs a memcached.
func Example() {
	ctx := context.Background()

	// The work is in a function of its own so that the deferred close runs:
	// an example whose failure path called log.Fatal after a defer would be
	// showing a reader a leak.
	if err := run(ctx); err != nil {
		log.Printf("the cache could not be used: %v", err)
	}
}

// run is the example's body, written to return rather than to exit.
func run(ctx context.Context) error {
	store, err := memcached.Open(ctx, memcached.Config{
		Addrs: []string{"cache.example:11211"},
		// The meta protocol is what a caller who names none gets. Naming it
		// says that this program's code was written against what it can do,
		// which is what makes Open refuse a server that cannot speak it rather
		// than quietly giving less.
		Protocol: memcached.ProtocolMeta,
		// Verification is on by default and there is no way to turn it off in
		// a connection string. The one field that would is named
		// InsecureSkipVerify and lives here, where a reviewer sees it.
		TLS: memcached.TLS{Enabled: true, ServerName: "cache.example"},
		// Every operation is bounded, including the ones whose caller passed a
		// context with no deadline.
		Timeout:       250 * time.Millisecond,
		HealthTimeout: 2 * time.Second,
	})
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	// What this program needs, stated rather than assumed, and checked before
	// anything is written. Strict refuses a store whose limits nobody verified,
	// which is what a probe that was refused produces.
	if err := iqkvs.Require(store, iqkvs.Requirements{
		Capabilities: iqkvs.CapTTL | iqkvs.CapConditional,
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
		// A cache is allowed to lose things, and this is where a program says
		// what it does about that rather than treating it as a failure.
		log.Print("the session was not in the cache")
	default:
		log.Printf("the session is %d bytes", len(value))
	}

	// A capability the four protocols do not share is asked for rather than
	// assumed: only the meta protocol can answer this one without transferring
	// the value, so a program that wants it checks.
	if exister, ok := store.(iqkvs.Exister); ok {
		if present, err := exister.Exists(ctx, "session/42"); err == nil && present {
			log.Print("the session is there")
		}
	}

	// A cache is shared, so a write can lose a race, and a conditional write is
	// how a program finds out rather than overwriting somebody.
	created, err := store.Create(ctx, "lock/nightly-report", []byte("this process"), iqkvs.WriteOptions{TTL: time.Minute})
	switch {
	case errors.Is(err, iqkvs.ErrUnavailable):
		log.Print("the cache is unreachable, so the report runs without the lock")
	case err != nil:
		return err
	case !created:
		log.Print("another process holds the lock")
	}
	return nil
}
