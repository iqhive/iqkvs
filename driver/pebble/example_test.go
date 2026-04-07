package pebble_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/pebble"
)

// ExampleOpen keeps values in a Pebble directory, in key order, and reads a
// scan from a snapshot.
func ExampleOpen() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "iqkvs-pebble-example")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = os.RemoveAll(dir) }()

	store, err := pebble.Open(ctx, pebble.Config{Dir: filepath.Join(dir, "db")})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = store.Close() }()

	for _, k := range []string{"b", "a", "c"} {
		if err := store.Set(ctx, k, []byte(k)); err != nil {
			fmt.Println(err)
			return
		}
	}

	// A scan is in key order and sees the store as it was when it began, so a
	// write made from inside the loop is not in it.
	var keys []string
	for key, err := range store.Keys(ctx, iqkvs.ScanOptions{Limit: 10, Consistent: true}) {
		if err != nil {
			fmt.Println(err)
			return
		}
		keys = append(keys, key)
		_ = store.Set(ctx, "d", []byte("d"))
	}
	fmt.Println(keys)

	// Several keys at once, all or nothing: one Pebble batch.
	err = store.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "x", Value: []byte("1")}, {Key: "y", Value: []byte("2")}})
	fmt.Println(err)
	fmt.Println(iqkvs.Inspect(store).Ordering, iqkvs.Inspect(store).Capabilities.Has(iqkvs.CapTxn))

	// Output:
	// [a b c]
	// <nil>
	// bytewise false
}
