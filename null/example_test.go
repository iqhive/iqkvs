package null_test

import (
	"context"
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/null"
)

// ExampleNew turns a cache off without a branch at every call site.
//
// It is also the sharpest test of whether code treats a miss as an ordinary
// outcome: code that works against this store works when a real cache is cold,
// evicts, restarts, or is flushed by somebody at three in the morning.
func ExampleNew() {
	ctx := context.Background()

	store := null.New()

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		fmt.Println(err)
		return
	}

	// The write succeeded and the read misses. That is not a bug.
	_, found, err := store.Get(ctx, "k")
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(found)

	// The descriptor is honest rather than flattering, so a program that needs
	// its writes back is refused at startup instead of losing them quietly.
	fmt.Println(iqkvs.Require(store, iqkvs.Requirements{NoEviction: true}) != nil)

	// Output:
	// false
	// true
}
