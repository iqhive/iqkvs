package iqkvs_test

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory"
)

// Example_quickStart is the README's opening snippet. It lives here so that the
// documentation cannot drift from code that compiles and runs: the README block
// is compared against this region by dev/tools/cmd/readmecheck, and the example
// itself runs in CI.
func Example_quickStart() {
	// snippet:begin quickstart
	ctx := context.Background()

	store := memory.NewReadMostly(memory.Config{ExpectedEntries: 1 << 20})
	defer iqkvs.Close(store) //nolint:errcheck // closing an in-memory store cannot fail

	if err := store.Set(ctx, "greeting", []byte("hello")); err != nil {
		log.Print(err)
		return
	}

	value, found, err := store.Get(ctx, "greeting")
	if err != nil {
		log.Print(err)
		return
	}
	fmt.Println(found, string(value))
	// snippet:end quickstart

	// Output:
	// true hello
}

// Example_capabilities shows the part that distinguishes this library: a store
// says what it can do, and a caller can insist on it at startup rather than
// discovering the answer at the first call that needs it.
func Example_capabilities() {
	store := memory.NewBalanced(memory.Config{})
	defer func() { _ = iqkvs.Close(store) }()

	// Fail fast if the store cannot do what this program depends on.
	err := iqkvs.Require(store, iqkvs.Requirements{
		Capabilities: iqkvs.CapTTL | iqkvs.CapCounter,
		MinSupport:   iqkvs.Native,
		NoEviction:   true,
	})
	fmt.Println("requirements met:", err == nil)

	d := iqkvs.Inspect(store)
	fmt.Println("consistency:", d.Consistency)
	fmt.Println("durability:", d.Durability)
	fmt.Println("counters stored as:", d.CounterEncoding)

	// Output:
	// requirements met: true
	// consistency: process-linearizable
	// durability: process-local
	// counters stored as: decimal-ascii
}

// Example_missIsNotAnError shows the convention that most affects calling code.
func Example_missIsNotAnError() {
	ctx := context.Background()
	store := memory.NewReadMostly(memory.Config{})
	defer func() { _ = iqkvs.Close(store) }()

	// A missing key is an ordinary outcome, reported by the boolean.
	value, found, err := store.Get(ctx, "never-written")
	fmt.Println(value == nil, found, err == nil)

	// For code that prefers errors, the helper returns an unwrapped sentinel.
	_, err = iqkvs.GetErr(ctx, store, "never-written")
	fmt.Println(errors.Is(err, iqkvs.ErrNotFound))

	// Output:
	// true false true
	// true
}
