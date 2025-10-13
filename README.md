# iqkvs

Capability-aware key-value storage for Go. The root module and its tests use
only the standard library.

<!-- snippet:examples/quickstart/main.go -->
```go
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
```

Import `github.com/iqhive/iqkvs/memory` for both `ReadMostly` and `Balanced`.
A missing key returns `(nil, false, nil)`. Ordinary byte reads return
caller-owned data; string and view interfaces offer explicit immutable reads.
Close a store to release watchers and any lazily started expiry work.

The byte stores expose the engine alternatives through `Config.Engine`.
Use bounded mode explicitly to select eviction. Batched reads, versions,
conditional updates, scans, watches and checksummed saved images have contract
tests. Check the descriptor before relying on an optional interface.

The root also contains standard-library codecs, typed and namespace wrappers,
a null store, DSN registration and the durable file driver. The separate
`middleware/validate` module adds portable-key and tighter-limit validation.
Opt-in `middleware/retry` and `middleware/breaker` modules add bounded retries
and circuit breaking while preserving the inner store's operation contracts.
`middleware/loader` coalesces duplicate loads with bounded waiters;
`middleware/failover` selects secondary stores under explicit failure policies.
`middleware/mirror` and `middleware/sharded` compose stores with explicit policies;
`middleware/slog` records operation metadata while excluding keys and values.
`middleware/tiered` combines caches with an authoritative store, including bounded
fills, invalidation and explicit write-through or write-back policies.
Managed writers add bounded queues with explicit flush, close and optional
coalescing behavior. `Flush` waits for accepted work, including writes already
inside the target. Generic-key stores in `memory/generic` use comparable keys and typed values.

The `kvtest` toolkit provides driver acceptance reports, shared fault injection
and checks for cancellation, ownership, privacy and wrapper nesting.

The PostgreSQL and MySQL modules add owned or borrowed connection pools,
explicit TLS policies and the shared SQL operation contracts.

With the Go version in `.go-version`, run `go vet ./...` and `go test ./...` from each module you change.

Separate codec modules provide authenticated encryption (`aead`), canonical CBOR,
MessagePack and generated protobuf messages. Each module pins its own libraries;
protobuf encoding uses the pinned decoder's recursion accounting.

The `driver/bbolt` module provides transactional embedded storage over bbolt,
with versioned records, expiry, scans and explicit owned or borrowed handles.
The DSN registry can register a driver together with its generated grammar.
