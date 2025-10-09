package dsn_test

import (
	"context"
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/null"
)

// Example_open opens a store from a string, so that which backend a program
// uses is configuration rather than code.
//
// A program says which schemes it understands by registering them, in a
// registry of its own: importing a driver changes nothing.
func Example_open() {
	ctx := context.Background()

	r := dsn.NewRegistry()
	r.MustRegisterGrammar(memory.OpenDSN, memory.DSNGrammar())
	r.MustRegisterGrammar(null.OpenDSN, null.DSNGrammar())

	store, err := r.Open(ctx, "memory://balanced?entries=1024")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = iqkvs.Close(store) }()

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		fmt.Println(err)
		return
	}
	value, found, err := store.Get(ctx, "k")
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(found, string(value))

	// Turning the cache off is a connection string rather than a branch at
	// every call site.
	off, err := r.Open(ctx, "null://")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = iqkvs.Close(off) }()

	if err := off.Set(ctx, "k", []byte("v")); err != nil {
		fmt.Println(err)
		return
	}
	_, found, err = off.Get(ctx, "k")
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(found)

	// Output:
	// true v
	// false
}

// Example_redact shows what a connection string may be written to a log as.
//
// There is one implementation of redaction in this repository, because two
// means fixing one and leaving the other leaking.
func Example_redact() {
	fmt.Println(dsn.Redact("redis://user:s3cr3t@cache:6379/0"))
	// Output:
	// redis://user:***@cache:6379/0
}
