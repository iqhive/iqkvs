package kvtest_test

import (
	"context"
	"fmt"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// ExampleNewFake builds a store that cannot do everything, which is what code
// written for several backends has to work against.
func ExampleNewFake() {
	ctx := context.Background()

	clock := kvtest.NewClock()
	store := kvtest.NewFake(kvtest.FakeOptions{
		Clock:    clock,
		Withhold: iqkvs.CapScan,
	})

	// A withheld capability disappears from the descriptor, from the feature
	// set and from the methods, so all three agree and a test cannot pass
	// because one of them was forgotten.
	_, hasScan := iqkvs.FeaturesOf(store).Scanner()
	fmt.Println(hasScan, iqkvs.Inspect(store).Capabilities.Has(iqkvs.CapScan))

	// An expiry test is immediate and exact rather than a sleep.
	if err := store.SetTTL(ctx, "k", []byte("v"), time.Minute); err != nil {
		fmt.Println(err)
		return
	}
	clock.Advance(2 * time.Minute)
	_, found, err := store.Get(ctx, "k")
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(found)

	// Output:
	// false false
	// false
}

// ExampleNewFaulty injects the failure almost no test suite covers: a write
// that succeeded and then reported an error.
//
// Code that retries on error without asking whether the failure was ambiguous
// duplicates its effect here, in a test, rather than in production.
func ExampleNewFaulty() {
	ctx := context.Background()

	store := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{
		Seed:               1,
		AmbiguousWriteRate: 1,
	})

	err := store.Set(ctx, "k", []byte("v"))
	fmt.Println(err != nil, iqkvs.IsAmbiguous(err), iqkvs.IsRetryable(err))

	// Output:
	// true true false
}
