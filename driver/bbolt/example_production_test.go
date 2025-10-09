package bbolt_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bbolt"
)

// Example opens a bbolt store the way a production program should.
//
// It is the runnable example the driver report's ninth item asks for. bbolt is a
// library in this process, so there is no connection to secure: what a secure
// configuration means here is who may read the file, what a write that
// returned has survived, and how long Open waits for another process holding
// the file. The rest is what the item names for every driver: a stated
// requirement checked before the store is used, and an enumeration that is
// bounded.
//
// Every import in it is one a program outside this repository may write,
// because this is code a reader is invited to copy.
// TestTheExampleImportsNothingACallerCannotImport holds it to that, and
// TestTheExampleShowsWhatASecureConfigurationNeeds holds it to the item.
//
// It runs, and go test compares what it prints.
func Example() {
	// A directory of the example's own, standing in for the one a service is
	// given, such as /var/lib/billing, and removed when the example ends.
	parent, err := os.MkdirTemp("", "iqkvs-bbolt-production")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = os.RemoveAll(parent) }()

	// The work is in a function of its own so that the deferred close runs
	// before the directory is removed.
	if err := run(context.Background(), filepath.Join(parent, "billing")); err != nil {
		fmt.Println(err)
	}

	// Output:
	// durability: fsynced
	// sessions: [session/1 session/2]
	// the lock was taken: true
}

// run is the example's body, written to return rather than to exit.
func run(ctx context.Context, root string) error {
	// Only the service's own user may reach the data: the directory is its
	// alone, and so is the file below. A directory that already exists keeps
	// its own permissions, so a deployment that creates it creates it the
	// same way.
	if err := os.MkdirAll(root, 0o700); err != nil {
		return err
	}

	store, err := bbolt.Open(ctx, bbolt.Config{
		Path: filepath.Join(root, "sessions.db"),
		// Readable and writable by its owner alone. It is the default, and it
		// is written out because it is the line a reviewer looks for; it
		// applies to a file Open creates, and a file that already exists keeps
		// its own.
		FileMode: 0o600,
		// Construction provisions nothing it is not asked to, and a new file
		// has no bucket until somebody says to make one.
		CreateBucket: true,
		// Two processes cannot hold one file. The second one is refused after
		// this long rather than left waiting for the first to exit.
		LockTimeout: time.Second,
		// Every commit reaches the disk before it returns. NoSync is the
		// setting that trades that away, and it is not here: bbolt's own
		// documentation says a crash with it on can corrupt the file.
		//
		// The largest value this program means to store, published so that a
		// value beyond it is refused before it is written.
		MaxValueBytes: 1 << 20,
	})
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	// What this program needs, stated rather than assumed, and checked before
	// anything is written. MinDurability refuses a store opened with NoSync.
	if err := iqkvs.Require(store, iqkvs.Requirements{
		Capabilities:  iqkvs.CapTTL | iqkvs.CapConditional | iqkvs.CapScan | iqkvs.CapTxn,
		MinDurability: iqkvs.Fsynced,
		NoEviction:    true,
		MaxValueBytes: 64 << 10,
		Strict:        true,
	}); err != nil {
		return err
	}
	fmt.Println("durability:", iqkvs.Inspect(store).Durability)

	// Both sessions or neither: the transaction is one bbolt commit.
	err = store.Txn(ctx, func(tx iqkvs.Tx) error {
		for _, key := range []string{"session/2", "session/1"} {
			if err := tx.Set(key, []byte("payload"), iqkvs.WriteOptions{TTL: time.Hour}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}

	// An enumeration is bounded, and in key order. Unbounded exists, and a
	// program that wants every key of a large prefix should have to say so.
	var sessions []string
	for key, err := range store.Keys(ctx, iqkvs.ScanOptions{Prefix: "session/", Limit: 100}) {
		if err != nil {
			return err
		}
		sessions = append(sessions, key)
	}
	fmt.Println("sessions:", sessions)

	// A conditional write is how a program learns that another goroutine got
	// there first rather than overwriting it.
	created, err := store.Create(ctx, "lock/nightly-report", []byte("this process"), iqkvs.WriteOptions{TTL: time.Minute})
	if err != nil {
		return err
	}
	fmt.Println("the lock was taken:", created)
	return nil
}
