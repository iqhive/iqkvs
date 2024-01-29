// Command quickstart is the README's first block, as a program that runs.
//
// README.md sends a reader here, and readmecheck holds the block in the README
// to this file, so the two cannot drift. It runs against a memory engine, so it
// needs nothing started.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory"
)

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run() error {
	ctx := context.Background()

	// An engine for a store that is read far more often than it is written.
	// The other one is memory.NewBalanced, and choosing between them is a
	// question about the read-to-write ratio rather than about speed.
	store := memory.NewReadMostly(memory.Config{ExpectedEntries: 1 << 20})
	defer func() { _ = iqkvs.Close(store) }()

	if err := store.Set(ctx, "greeting", []byte("hello")); err != nil {
		return err
	}

	// Three results, and the middle one is the point: a key that is not there
	// is reported by found, not by err.
	value, found, err := store.Get(ctx, "greeting")
	if err != nil {
		return err
	}
	fmt.Println(found, string(value))

	// A miss, to show that it is an ordinary outcome and costs nothing.
	{
		_, found, err := store.Get(ctx, "absent")
		if err != nil {
			return err
		}
		{
			if found {
				return errors.New("a key nobody wrote was found")
			}
		}
	}
	fmt.Println("absent:", false)

	// An expiry is strictly positive. Zero would be an error rather than
	// "no expiry" or "delete it now", because backends disagreed about which.
	if err := store.SetTTL(ctx, "session/42", []byte("..."), 30*time.Minute); err != nil {
		return err
	}

	// What this store can do, asked before anything depends on the answer.
	if err := iqkvs.Require(store, iqkvs.Requirements{
		Capabilities:  iqkvs.CapTTL | iqkvs.CapExists,
		MinDurability: iqkvs.ProcessLocal,
	}); err != nil {
		return err
	}
	fmt.Println("requirements: met")

	return nil
}
