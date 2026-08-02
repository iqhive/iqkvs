// Command driver-skeleton opens the skeleton driver and uses it.
package main

import (
	"context"
	"fmt"
	"os"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/examples/driver-skeleton/skeleton"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	ctx := context.Background()
	store, err := skeleton.Open(ctx, skeleton.Config{})
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	if err := store.Set(ctx, "greeting", []byte("hello")); err != nil {
		return err
	}
	value, found, err := store.Get(ctx, "greeting")
	if err != nil {
		return err
	}
	d := iqkvs.Inspect(store)
	fmt.Printf("%s: %s (found=%v), %v\n", d.Driver, value, found, d.Capabilities)
	return nil
}
