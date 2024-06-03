package emulate_test

import (
	"context"
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
)

// ExampleWrap gives a store the batch it does not have, and says so.
//
// What it composes is only what composing cannot get wrong. Nothing atomic is
// ever composed: a compare-and-swap built from a read and a write is not a
// compare-and-swap, and it loses an update the first time two callers race.
func ExampleWrap() {
	ctx := context.Background()

	// A store with no batch, which is what several real backends are.
	inner := kvtest.NewFake(kvtest.FakeOptions{Withhold: iqkvs.CapBatch})
	if _, ok := iqkvs.FeaturesOf(inner).BatchReader(); ok {
		fmt.Println("the fake kept its batch")
		return
	}

	store := emulate.Wrap(inner, emulate.Options{Concurrency: 4})

	if err := store.Set(ctx, "a", []byte("1")); err != nil {
		fmt.Println(err)
		return
	}
	results, err := store.GetMany(ctx, []string{"a", "absent"}, nil)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(string(results[0].Value), results[0].Found, results[1].Found)

	// The composed capability is published as emulated rather than native, so
	// a caller who needs a real batch is refused rather than surprised by N
	// round trips wearing the name of one.
	fmt.Println(iqkvs.Inspect(store).SupportFor(iqkvs.CapBatch))
	fmt.Println(iqkvs.Require(store, iqkvs.Requirements{
		Capabilities: iqkvs.CapBatch,
		MinSupport:   iqkvs.Native,
	}) != nil)

	// Output:
	// 1 true false
	// emulated-weak
	// true
}
