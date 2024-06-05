package validate_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/validate"
)

// ExampleWrap refuses a request that breaks the store's declared limits before
// it leaves the process.
//
// The value of that is not only the round trip saved. The failure happens in
// the caller's own goroutine, with a message naming the length and the limit,
// rather than after a retry and a backoff somewhere else entirely.
func ExampleWrap() {
	ctx := context.Background()

	inner := kvtest.NewFake(kvtest.FakeOptions{
		Limits: &iqkvs.Limits{MaxKeyBytes: 16, MaxValueBytes: 1 << 20},
	})
	store := validate.Wrap(inner)

	if err := store.Set(ctx, "short", []byte("v")); err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("accepted")

	err := store.Set(ctx, "a key longer than the store accepts", []byte("v"))
	fmt.Println(errors.Is(err, iqkvs.ErrKeyTooLarge))

	// The limits are the store's own, read from its descriptor, so a wrapper
	// like this one never has to be told them twice.
	fmt.Println(iqkvs.Inspect(store).Limits.MaxKeyBytes)

	// Output:
	// accepted
	// true
	// 16
}
