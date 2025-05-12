package aead_test

import (
	"context"
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/codec/aead"
	"github.com/iqhive/iqkvs/memory"
)

// account is a value that carries the key it belongs under, which is how an
// application binds a sealed value to its store key where this package cannot.
type account struct {
	Key     string `json:"key"`
	Balance int64  `json:"balance"`
}

// Example_carryingTheKeyInTheValue shows what a sealed value is not bound to,
// and what an application does about it. A transform is given the bytes of a
// value and not the key they are stored under, so anybody who can write to the
// backend can copy a sealed value to another key, where it opens without an
// error. A value that carries its own key is caught by comparing that key with
// the one it was read under, and being sealed, it cannot be edited to pass.
func Example_carryingTheKeyInTheValue() {
	ctx := context.Background()
	store := memory.NewReadMostly(memory.Config{})
	defer iqkvs.Close(store) //nolint:errcheck // closing an in-memory store cannot fail

	// Key material comes from a key manager; thirty-two zero bytes are for an
	// example and nothing else.
	transform, err := aead.AESGCM(aead.Keyring{Primary: aead.Key{ID: "primary-key", Material: make([]byte, 32)}})
	if err != nil {
		fmt.Println(err)
		return
	}
	accounts := iqkvs.Typed(store, codec.Chain(codec.JSON[account](), transform))

	if err := accounts.Set(ctx, "alice", account{Key: "alice", Balance: 100}); err != nil {
		fmt.Println(err)
		return
	}

	// Somebody who can write to the backend, and holds no key, copies the
	// sealed value under "alice" over the one under "bob".
	sealed, _, err := store.Get(ctx, "alice")
	if err != nil {
		fmt.Println(err)
		return
	}
	if err := store.Set(ctx, "bob", sealed); err != nil {
		fmt.Println(err)
		return
	}

	got, found, err := accounts.Get(ctx, "bob")
	fmt.Println("the copy opens under bob:", found && err == nil)
	fmt.Println("the value says it belongs under bob:", got.Key == "bob")

	// Output:
	// the copy opens under bob: true
	// the value says it belongs under bob: false
}
