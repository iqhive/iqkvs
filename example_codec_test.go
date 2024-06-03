package iqkvs_test

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/namespace"
)

// Example_typedStore is the codecs page's opening snippet. It lives here so
// that the page cannot drift from code that compiles and runs.
func Example_typedStore() {
	// snippet:begin typed
	ctx := context.Background()

	store := memory.NewReadMostly(memory.Config{})
	defer iqkvs.Close(store) //nolint:errcheck // closing an in-memory store cannot fail

	sessions := iqkvs.Typed(store, codec.JSON[session]())
	if err := sessions.Set(ctx, "u1", session{User: "ada", N: 3}); err != nil {
		log.Print(err)
		return
	}

	got, found, err := sessions.Get(ctx, "u1")
	if err != nil {
		log.Print(err)
		return
	}
	fmt.Println(found, got.User, got.N)
	// snippet:end typed

	// Output:
	// true ada 3
}

// Example_codecDropsWhatItInvalidates shows how a caller finds out what a codec
// costs them, which is by reading the store rather than by reasoning about the
// codec they passed.
func Example_codecDropsWhatItInvalidates() {
	// snippet:begin dropped
	store := memory.NewReadMostly(memory.Config{})
	defer iqkvs.Close(store) //nolint:errcheck // closing an in-memory store cannot fail

	bytesOnly := iqkvs.Typed(store, codec.Bytes())
	encoded := iqkvs.Typed(store, codec.JSON[session]())

	fmt.Println("counters, identity codec:    ", bytesOnly.Descriptor().Capabilities.Has(iqkvs.CapCounter))
	fmt.Println("counters, transforming codec:", encoded.Descriptor().Capabilities.Has(iqkvs.CapCounter))

	// The method is still there, because a Go method set is fixed, and it
	// refuses rather than doing something that is not an increment.
	_, err := encoded.Increment(context.Background(), "u1", 1, 0)
	fmt.Println("incrementing anyway:         ", errors.Is(err, iqkvs.ErrUnsupported))
	// snippet:end dropped

	// Output:
	// counters, identity codec:     true
	// counters, transforming codec: false
	// incrementing anyway:          true
}

// Example_versionedEncoding shows what a versioned envelope buys: a value
// written by an older encoding is an error a caller can act on rather than a
// value silently misread.
func Example_versionedEncoding() {
	// snippet:begin envelope
	ctx := context.Background()

	store := memory.NewReadMostly(memory.Config{})
	defer iqkvs.Close(store) //nolint:errcheck // closing an in-memory store cannot fail

	v1 := iqkvs.Typed(store, codec.Envelope(codec.JSON[session](), 1, nil))
	if err := v1.Set(ctx, "u1", session{User: "ada"}); err != nil {
		log.Print(err)
		return
	}

	// A later version of the program, which accepts only its own encoding.
	v2 := iqkvs.Typed(store, codec.Envelope(codec.JSON[session](), 2, nil))
	_, _, err := v2.Get(ctx, "u1")
	fmt.Println("read of an older encoding:", errors.Is(err, iqkvs.ErrCorrupt))
	// snippet:end envelope

	// Output:
	// read of an older encoding: true
}

// Example_typedAndScoped is the README's typed-values snippet. It is compiled
// here rather than typed into the README, because a block that names a function
// which exists but takes other arguments passes every check that reads names
// and fails the first person who copies it.
func Example_typedAndScoped() {
	store := memory.NewReadMostly(memory.Config{})
	defer iqkvs.Close(store) //nolint:errcheck // closing an in-memory store cannot fail

	// snippet:begin typedAndScoped
	typed := iqkvs.Typed(store, codec.JSON[session]())
	scoped := namespace.Prefix(store, "app:")
	// snippet:end typedAndScoped

	fmt.Println(typed.Descriptor().Capabilities.Has(iqkvs.CapCounter))
	fmt.Println(scoped.Descriptor().Driver)
	// Output:
	// false
	// memory
}
