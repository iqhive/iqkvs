package namespace_test

import (
	"context"
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/namespace"
)

// ExamplePrefix scopes a store to a prefix, so that two subsystems sharing a
// backend do not collide.
//
// It is not an isolation boundary: anybody who can reach the store underneath
// can reach every key in it. What it is, is a way to stop two parts of one
// program choosing the same key by accident.
func ExamplePrefix() {
	ctx := context.Background()

	backend := memory.NewBalanced(memory.Config{})
	defer func() { _ = iqkvs.Close(backend) }()

	sessions := namespace.Prefix(backend, "session:")
	features := namespace.Prefix(backend, "feature:")

	if err := sessions.Set(ctx, "42", []byte("ada")); err != nil {
		fmt.Println(err)
		return
	}
	if err := features.Set(ctx, "42", []byte("on")); err != nil {
		fmt.Println(err)
		return
	}

	// The same key in both, and they are two different entries.
	s, _, _ := sessions.Get(ctx, "42")
	f, _, _ := features.Get(ctx, "42")
	fmt.Println(string(s), string(f))

	// The backend holds the prefixed keys, which is where the scoping lives.
	_, found, _ := backend.Get(ctx, "session:42")
	fmt.Println(found)

	// The longest key a caller may use is shortened by the prefix, and the
	// descriptor says so rather than letting a write fail at the backend.
	fmt.Println(iqkvs.Inspect(backend).Limits.MaxKeyBytes-len("session:") ==
		iqkvs.Inspect(sessions).Limits.MaxKeyBytes)

	// Output:
	// ada on
	// true
	// true
}
