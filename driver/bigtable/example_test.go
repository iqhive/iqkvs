package bigtable_test

import (
	"context"
	"errors"
	"log"
	"os"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bigtable"
)

// Example opens a Bigtable store the way a production program should.
//
// It is the runnable example the driver report's ninth item asks for, and every part
// of it is one of the things that item names: transport security on with the
// endpoint's certificate verified, a bound on every wait, a stated requirement
// checked before the store is used, and an enumeration that is bounded.
//
// Every import in it is one a program outside this repository may write,
// because this is code a reader is invited to copy.
// TestTheExampleImportsNothingACallerCannotImport holds it to that, and
// TestTheExampleShowsWhatASecureConfigurationNeeds holds it to the item.
//
// It is not run, because running it needs a Bigtable instance and the
// credentials to reach it. an administration client must provision the table.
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
	// The client library reads this variable itself, and when it is set it
	// connects to whatever it names with neither transport security nor
	// authentication. A production program refuses to start with it rather
	// than finding out which of its environments had it.
	if emulator := os.Getenv("BIGTABLE_EMULATOR_HOST"); emulator != "" {
		return errors.New("BIGTABLE_EMULATOR_HOST is set, which would turn transport security off")
	}

	store, err := bigtable.Open(ctx, bigtable.Config{
		Project:  "billing-prod",
		Instance: "billing",
		Table:    "sessions",
		// No Emulator and no ClientOptions. The client library then dials
		// Bigtable's own endpoint over TLS, verified against the host's
		// authorities, and authenticates with the credentials the environment
		// supplies, such as the service account a workload runs as, rather
		// than a key in source. Emulator is for an emulator, and naming one
		// turns both off.
		//
		// An app profile that routes to one cluster, which is what makes reads
		// linearizable. The data API cannot say how a profile routes, so
		// MultiCluster is where a caller says it routes to several; the
		// descriptor then publishes eventual reads, and the requirement below
		// refuses them.
		AppProfile: "billing-single-cluster",
		// The one check Open makes, a read of at most one row, is bounded
		// whatever the caller's context says.
		OpenTimeout: 5 * time.Second,
	})
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	// A bound on every operation, for the calls whose context carries no
	// deadline of its own.
	bounded := iqkvs.WithTimeout(store, 2*time.Second)

	// What this program needs, stated rather than assumed, and checked before
	// anything is written. It does not ask for NoEviction: the table's
	// garbage-collection policy decides what is kept, the data API cannot read
	// it, and the descriptor says so rather than promising.
	if err := iqkvs.Require(bounded, iqkvs.Requirements{
		Capabilities:   iqkvs.CapConditional | iqkvs.CapCounter | iqkvs.CapScan,
		MinConsistency: iqkvs.Linearizable,
		MinDurability:  iqkvs.Replicated,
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
	// every row of a large prefix should have to say so.
	for key, err := range bounded.Keys(ctx, iqkvs.ScanOptions{Prefix: "session/", Limit: 100}) {
		if err != nil {
			return err
		}
		log.Printf("a session key: %s", key)
	}

	// A conditional write is one CheckAndMutate, so the server compares and
	// writes in one step, and a program learns that it lost a race rather
	// than overwriting whoever won it.
	created, err := bounded.Create(ctx, "lock/nightly-report", []byte("this process"), iqkvs.WriteOptions{})
	switch {
	case errors.Is(err, iqkvs.ErrUnavailable):
		log.Print("Bigtable is unreachable, so the report runs without the lock")
	case err != nil:
		return err
	case !created:
		log.Print("another process holds the lock")
	default:
		defer func() { _ = bounded.Delete(ctx, "lock/nightly-report") }()
	}
	return nil
}
