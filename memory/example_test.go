package memory_test

import (
	"context"
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory"
)

// ExampleNewBalanced is the engine to start with: flat across the whole
// read-to-write range, with no cliff at either end.
func ExampleNewBalanced() {
	ctx := context.Background()

	store := memory.NewBalanced(memory.Config{ExpectedEntries: 1 << 10})
	defer func() { _ = iqkvs.Close(store) }()

	if err := store.Set(ctx, "greeting", []byte("hello")); err != nil {
		fmt.Println(err)
		return
	}
	value, found, err := store.Get(ctx, "greeting")
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(found, string(value))

	n, err := store.Len(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(n)

	// Output:
	// true hello
	// 1
}

// ExampleNewReadMostly is the other bet: a read path with no lock and no
// shared memory write, paid for by a write whose cost grows with the store.
//
// It is the right choice when reads outnumber writes by thousands to one and
// the store is small enough that rebuilding it is cheap. When it is not, the
// balanced engine is.
func ExampleNewReadMostly() {
	ctx := context.Background()

	store := memory.NewReadMostly(memory.Config{ExpectedEntries: 1 << 10})
	defer func() { _ = iqkvs.Close(store) }()

	if err := store.Set(ctx, "flag/dark-mode", []byte("on")); err != nil {
		fmt.Println(err)
		return
	}

	// A read that allocates nothing: the value is borrowed for the duration of
	// the call and must not be kept or modified.
	found, err := store.View(ctx, "flag/dark-mode", func(value []byte) error {
		fmt.Println(string(value))
		return nil
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(found)

	// Output:
	// on
	// true
}

// ExampleNewBalancedCache bounds the store and evicts.
func ExampleNewBalancedCache() {
	ctx := context.Background()

	store := memory.NewBalancedCache(memory.Config{MaxEntries: 128})
	defer func() { _ = iqkvs.Close(store) }()

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		fmt.Println(err)
		return
	}

	// A bounded store may discard entries, and it says so, so a program that
	// must not lose a write is refused here rather than later.
	fmt.Println(iqkvs.Inspect(store).Retention)
	fmt.Println(iqkvs.Require(store, iqkvs.Requirements{NoEviction: true}) != nil)

	// Output:
	// may-evict
	// true
}
