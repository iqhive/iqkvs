package dynamodb_test

import (
	"context"
	"errors"
	"log"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/dynamodb"
)

// Example opens a DynamoDB store the way a production program should.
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
// It is not run, because running it needs a DynamoDB table.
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
	// Open describes the table and its time to live, and those requests are
	// bounded by the context they are given: the configuration has no
	// timeout of its own, so this is where the bound goes.
	openCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	store, err := dynamodb.Open(openCtx, dynamodb.Config{
		Region: "eu-west-1",
		Table:  "sessions",
		// No Endpoint. The SDK's regional endpoint is HTTPS, verified against
		// the host's authorities; Endpoint is for DynamoDB Local, and an
		// http:// one there is a plaintext connection.
		//
		// Every read is strongly consistent, so the descriptor publishes a
		// linearizable store and the requirement below can ask for one.
		ConsistentRead: true,
		// A program running on AWS usually loads this with the SDK's
		// config.LoadDefaultConfig, which finds a role's credentials. It is
		// built by hand here so that everything the store depends on is in
		// view, with the keys read from the environment rather than written
		// in source.
		AWS: &aws.Config{
			Credentials: credentials.NewStaticCredentialsProvider(
				environment("AWS_ACCESS_KEY_ID"),
				environment("AWS_SECRET_ACCESS_KEY"),
				environment("AWS_SESSION_TOKEN"),
			),
			// The SDK retries a request that failed in a way it considers
			// transient, and a conditional write that was applied and whose
			// reply was lost fails its own condition when it is sent again:
			// a Create that succeeded would report that somebody else holds
			// the key. One attempt leaves the retry to this program, which
			// the error's classification is for.
			RetryMaxAttempts: 1,
		},
	})
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	// A bound on every operation, for the calls whose context carries no
	// deadline of its own.
	bounded := iqkvs.WithTimeout(store, 2*time.Second)

	// What this program needs, stated rather than assumed, and checked before
	// anything is written.
	if err := iqkvs.Require(bounded, iqkvs.Requirements{
		Capabilities:   iqkvs.CapTTL | iqkvs.CapConditional | iqkvs.CapVersion | iqkvs.CapScan,
		MinConsistency: iqkvs.Linearizable,
		MinDurability:  iqkvs.Replicated,
		NoEviction:     true,
		Strict:         true,
	}); err != nil {
		return err
	}

	// The expiry is judged on every read, whether or not the table's time to
	// live has deleted the item yet.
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

	// An enumeration is bounded. A scan of this table reads it from the start
	// and filters after reading, so a prefix narrows what comes back and not
	// what is read: the limit, and the bound on the operation, are what stop
	// it.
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
		log.Print("DynamoDB is unreachable, so the report runs without the lock")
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
// copies, and the shortest path from an example with a key in it to a key in
// somebody's source tree is a reader copying it.
func environment(name string) string { return os.Getenv(name) }
