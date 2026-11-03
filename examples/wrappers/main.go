// Command wrappers builds a store out of a stack of them and shows what each
// one changed about the descriptor.
//
// The order is the one docs/middleware/index.md argues for, read outside in:
// validate refuses a bad request before anything else sees it, retry sits above
// breaker so a retry is refused once the breaker is open rather than counting
// against it, and breaker sits closest to the backend so what it counts is the
// backend's own failures.
//
// It runs against a memory engine, so it needs nothing started.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/middleware/breaker"
	"github.com/iqhive/iqkvs/middleware/retry"
	"github.com/iqhive/iqkvs/middleware/validate"
)

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run() error {
	ctx := context.Background()

	inner := memory.NewBalanced(memory.Config{})
	defer func() { _ = iqkvs.Close(inner) }()

	guarded := breaker.Wrap(inner)
	defer func() { _ = guarded.Close() }()

	store := validate.Wrap(retry.Wrap(guarded), validate.MaxKeyBytes(64))

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		return err
	}
	value, found, err := store.Get(ctx, "k")
	if err != nil {
		return err
	}
	fmt.Println(found, string(value))

	// A key the store's own limits refuse, which fails here rather than after
	// a round trip: the message names the length and the limit and no key.
	long := make([]byte, 0, 128)
	for range 128 {
		long = append(long, 'x')
	}
	err = store.Set(ctx, string(long), []byte("v"))
	if err == nil {
		return errors.New("an oversized key was accepted")
	}
	// The refusal is ErrKeyTooLarge, which wraps ErrInvalidArgument, and it
	// happened in this goroutine rather than after a round trip.
	fmt.Println("oversized key refused:", errors.Is(err, iqkvs.ErrKeyTooLarge))

	// What the stack says it is, which is what a caller's Require reads.
	d := iqkvs.Inspect(store)
	fmt.Println("driver:", d.Driver)
	fmt.Println("consistency:", d.Consistency)
	fmt.Println("durability:", d.Durability)
	fmt.Println("max key bytes:", d.Limits.MaxKeyBytes)

	return nil
}
