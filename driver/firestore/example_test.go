package firestore_test

import (
	"context"
	"log"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/firestore"
)

// Example opens a Firestore store the way a production program should.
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
// It is not run, because running it needs a Firestore database and the
// credentials to reach it.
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
	// Open refuses to start when FIRESTORE_EMULATOR_HOST is set and the
	// configuration names no Emulator: a program that sets the variable
	// believes it is talking to an emulator, and this driver never connects to
	// the address it holds, so it would reach production with its default
	// credentials. The refusal is the driver's, so the program needs no check
	// of its own, and it must not pass the variable to Emulator, which would
	// let whatever the environment holds turn transport security off.
	store, err := firestore.Open(ctx, firestore.Config{
		ProjectID:  "billing-prod",
		DatabaseID: "(default)",
		Collection: "sessions",
		// No Emulator and no ClientOptions. The client library then dials
		// Firestore's own endpoint over TLS, verified against the host's
		// authorities, and authenticates with the credentials the environment
		// supplies, such as the service account a workload runs as, rather
		// than a key in source. Emulator is for an emulator, and naming one
		// turns both off.
		//
		// Open's checks of the database, three read-only queries, are bounded
		// whatever the caller's context says.
		OpenTimeout: 5 * time.Second,
	})
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	// A bound on every operation, for the calls whose context carries no
	// deadline of its own. Firestore's streaming reads have no default
	// deadline at all, so without this a read waits as long as the context.
	bounded := iqkvs.WithTimeout(store, 2*time.Second)

	// What this program needs, stated rather than assumed, and checked before
	// anything is written.
	if err := iqkvs.Require(bounded, iqkvs.Requirements{
		Capabilities:   iqkvs.CapConditional | iqkvs.CapTTL | iqkvs.CapScan | iqkvs.CapTxn,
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
	// every document of a large prefix should have to say so. Keys are data,
	// and data never goes to a log: this counts them rather than printing
	// them.
	sessions := 0
	for _, err := range bounded.Keys(ctx, iqkvs.ScanOptions{Prefix: "session/", Limit: 100}) {
		if err != nil {
			return err
		}
		sessions++
	}
	log.Printf("%d sessions, at most 100 counted", sessions)

	// A conditional write is a commit carrying a precondition, so Firestore
	// checks and writes in one step, and a program learns that it lost a race
	// rather than overwriting whoever won it. The lock lapses by itself if
	// this process dies holding it.
	created, err := bounded.Create(ctx, "lock/nightly-report", []byte("this process"), iqkvs.WriteOptions{TTL: 10 * time.Minute})
	switch {
	case iqkvs.IsAmbiguous(err):
		// The request was sent and its answer lost, so the lock may have been
		// taken, by this process, and nothing here knows. Running the report
		// would risk running it twice, and deleting the key would risk
		// releasing another process's lock; the report is skipped, and the
		// lock lapses by itself if it was taken.
		log.Print("whether this process took the lock is unknown, so the report is skipped")
	case err != nil:
		return err
	case !created:
		log.Print("another process holds the lock")
	default:
		defer func() { _ = bounded.Delete(ctx, "lock/nightly-report") }()
		log.Print("this process holds the lock and runs the report")
	}
	return nil
}
