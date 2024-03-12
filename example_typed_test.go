package iqkvs_test

import (
	"context"
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/memory"
)

// ExampleTyped puts a value type on a store that holds bytes.
//
// The codec is chosen once, at the point the store is built, rather than at
// every call site, and what it costs is published: a codec that invalidates a
// capability removes it from the typed store's descriptor.
func ExampleTyped() {
	ctx := context.Background()

	type session struct {
		User string
		Hits int
	}

	store := memory.NewBalanced(memory.Config{})
	defer func() { _ = iqkvs.Close(store) }()

	typed := iqkvs.Typed(store, codec.JSON[session]())

	if err := typed.Set(ctx, "session/42", session{User: "ada", Hits: 1}); err != nil {
		fmt.Println(err)
		return
	}

	value, found, err := typed.Get(ctx, "session/42")
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(found, value.User, value.Hits)

	// A miss is still a miss, and the zero value is not a value.
	_, found, err = typed.Get(ctx, "session/absent")
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(found)

	// Output:
	// true ada 1
	// false
}
