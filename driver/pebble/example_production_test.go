package pebble_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/pebble"
)

// Example opens a Pebble store the way a production program should.
//
// It is the runnable example the driver report's ninth item asks for. Pebble is a
// library in this process, so there is no connection to secure: what a secure
// configuration means here is who may read the files and what a write that
// returned has survived. The rest is what the item names for every driver: a
// stated requirement checked before the store is used, and an enumeration that
// is bounded.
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
	parent, err := os.MkdirTemp("", "iqkvs-pebble-production")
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
	// Only the service's own user may reach the data. Pebble creates its
	// directory and files with the process's umask, so the directory they are
	// in is the permission that decides who can read them, and it is created
	// here, before Pebble creates anything. A directory that already exists
	// keeps its own permissions, so a deployment that creates it creates it
	// the same way.
	if err := os.MkdirAll(root, 0o700); err != nil {
		return err
	}

	store, err := pebble.Open(ctx, pebble.Config{
		Dir: filepath.Join(root, "sessions"),
		// Every write reaches the disk before it returns. NoSync is the
		// setting that trades that away, and it is not here: with it, a power
		// loss can lose the most recent writes, though never the store.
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
		Capabilities:  iqkvs.CapTTL | iqkvs.CapConditional | iqkvs.CapScan | iqkvs.CapConsistentScan,
		MinDurability: iqkvs.Fsynced,
		NoEviction:    true,
		MaxValueBytes: 64 << 10,
		Strict:        true,
	}); err != nil {
		return err
	}
	fmt.Println("durability:", iqkvs.Inspect(store).Durability)

	for _, key := range []string{"session/2", "session/1"} {
		if err := store.SetTTL(ctx, key, []byte("payload"), time.Hour); err != nil {
			return err
		}
	}

	// An enumeration is bounded, and this one is a snapshot: it sees the
	// store as it was when it began, in key order. Unbounded exists, and a
	// program that wants every key of a large prefix should have to say so.
	var sessions []string
	for key, err := range store.Keys(ctx, iqkvs.ScanOptions{Prefix: "session/", Limit: 100, Consistent: true}) {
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
