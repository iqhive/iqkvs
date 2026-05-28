package nats_test

import (
	"context"
	"errors"
	"log"
	"os"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/nats"
)

// Example opens a NATS store the way a production program should.
//
// It is the runnable example the driver report's ninth item asks for, and every line
// of it is one of the things that item names: transport security on with the
// server's certificate verified against the authority that signed it, a bound
// on dialling and on every call, a stated requirement checked before the store
// is used, and an enumeration with a limit.
//
// Every import in it is one a program outside this repository may write, which
// TestTheExampleImportsNothingACallerCannotImport holds it to, and
// TestTheExampleShowsWhatASecureConfigurationNeeds holds it to the four things
// above.
//
// It is not run, because running it needs a NATS server with JetStream and a
// certificate.
func Example() {
	ctx := context.Background()

	// The work is in a function of its own so that the deferred close runs:
	// an example whose failure path called log.Fatal after a defer would be
	// showing a reader a leak.
	if err := runExample(ctx); err != nil {
		log.Printf("the configuration store could not be used: %v", err)
	}
}

// runExample is the example's body, written to return rather than to exit.
func runExample(ctx context.Context) error {
	store, err := nats.Open(ctx, nats.Config{
		Servers:  []string{"nats-0.example:4222", "nats-1.example:4222", "nats-2.example:4222"},
		Bucket:   "config",
		Username: "billing",
		// A credential comes from the environment or a file, never from the
		// source, and it is redacted wherever this configuration is printed.
		Password: os.Getenv("NATS_PASSWORD"),
		// Verification is on by default and there is no way to turn it off in
		// a connection string. The one field that would is named
		// InsecureSkipVerify and lives here, where a reviewer sees it; this
		// configuration names the private authority that signed the servers'
		// certificates instead.
		TLS: nats.TLS{
			Enabled:    true,
			ServerName: "nats.example",
			RootCAFile: "/etc/billing/nats-ca.pem",
		},
		// Dialling is bounded, and so is the read-and-conditional-write loop
		// the value-conditioned operations are built on.
		ConnectTimeout: 2 * time.Second,
		CASAttempts:    16,
		Name:           "billing",
	})
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	// What this program needs, stated rather than assumed, and checked before
	// anything is written: revision-conditioned writes and a watch.
	if err := iqkvs.Require(store, iqkvs.Requirements{
		Capabilities: iqkvs.CapConditional | iqkvs.CapVersion | iqkvs.CapWatch,
		Strict:       true,
	}); err != nil {
		return err
	}

	// Every call is bounded, whatever the caller's own context says.
	call, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()

	created, err := store.Create(call, "features.invoice-v2", []byte("off"), iqkvs.WriteOptions{})
	switch {
	case errors.Is(err, iqkvs.ErrUnavailable):
		log.Print("the servers are unreachable, so the flag keeps its default")
	case err != nil:
		return err
	case !created:
		log.Print("another process set the flag first")
	}

	// An enumeration has a limit, because a bucket's key list is read whole
	// before the first entry is yielded.
	for entry, err := range store.Scan(call, iqkvs.ScanOptions{Prefix: "features.", Limit: 100}) {
		if err != nil {
			return err
		}
		log.Printf("flag %s is at revision %v", entry.Key, entry.Version)
	}
	return nil
}
