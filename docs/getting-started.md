# Getting started

## Install

```
go get github.com/iqhive/iqkvs
```

The root module has no third-party dependencies at all, tests included. A
program that uses only the in-memory engines pulls in nothing else, and a
backend is a separate module you add when you want it.

## A store, a write, a read

```go
import (
	"context"
	"fmt"
	"log"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory"
)

ctx := context.Background()

store := memory.NewReadMostly(memory.Config{ExpectedEntries: 1 << 20})
defer iqkvs.Close(store)

if err := store.Set(ctx, "greeting", []byte("hello")); err != nil {
	log.Fatal(err)
}

value, found, err := store.Get(ctx, "greeting")
if err != nil {
	log.Fatal(err)
}
fmt.Println(found, string(value))
```

Three things in that are worth noticing before anything else.

**`Get` returns three values.** `found` says whether the key was there; `err`
says whether something went wrong. A key that is not there is not an error, on
any backend, ever. That is the single most consequential decision in this
interface and everything else follows from it.

**`iqkvs.Close`** closes a store if it owns anything and does nothing if it does
not, so a caller does not have to know which. A Redis store owns a connection;
a memory store owns the goroutines it starts on its first expiry, and closing
it stops them. A memory store that is never closed has them stopped when the
garbage collector frees it, but that is a backstop for a forgotten `Close`,
not a reason to leave one out ([semantics](semantics.md#close)).

**The bytes are yours.** The value `Get` returns belongs to you and you may
modify it. Stores that can return a value without copying offer that separately,
under names that say so, because the saving comes with an obligation — see
[reads and ownership](ownership.md).

## An expiry

```go
store := memory.NewBalanced(memory.Config{})

if err := store.SetTTL(ctx, "session/42", []byte("..."), 30*time.Minute); err != nil {
	log.Fatal(err)
}
```

A TTL is strictly positive. Zero is an error, not "no expiry" and not "delete
it now", because backends disagreed about which and the disagreement was
silent. `Set` has no expiry, `Persist` removes one, `Touch` extends one.

## The same code on Redis

```go
import "github.com/iqhive/iqkvs/driver/redis"

store, err := redis.Open(ctx, redis.Config{Addrs: []string{"cache:6379"}})
if err != nil {
	log.Fatal(err)
}
defer store.Close()
```

Nothing above this line changes. `driver/redis` is its own module, so a program
that does not use Redis does not link a Redis client.

Or from a connection string, so that which backend a program uses is
configuration rather than code:

```go
import (
	"github.com/iqhive/iqkvs/driver/redis"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/memory"
)

registry := dsn.NewRegistry()
if err := redis.Register(registry); err != nil {
	log.Fatal(err)
}
if err := registry.RegisterGrammar(memory.OpenDSN, memory.DSNGrammar()); err != nil {
	log.Fatal(err)
}
store, err := registry.Open(ctx, os.Getenv("CACHE_URL"))
if err != nil {
	log.Fatal(err)
}
defer iqkvs.Close(store)
```

`memory://readmostly` in a test, `rediss://cache:6379/0` in production.
[Connection strings](connection-strings.md) has the grammar, and
[the standard bundle](bundle.md) is the one import that registers every shipped
driver at once.

## Say what your program needs

A backend that cannot do something does not have the method. So instead of
finding out at the first call, say it at startup:

```go
store := memory.NewBalanced(memory.Config{})

err := iqkvs.Require(store, iqkvs.Requirements{
	Capabilities:  iqkvs.CapTTL | iqkvs.CapCounter,
	MinDurability: iqkvs.ProcessLocal,
})
if err != nil {
	log.Fatal(err)
}
```

That call performs no I/O — a descriptor is computed at open time and does not
change — and it fails with a message naming what is missing.

## Use an optional capability

```go
store := memory.NewBalanced(memory.Config{})

if counter, ok := iqkvs.FeaturesOf(store).Counter(); ok {
	n, err := counter.Increment(ctx, "hits", 1, 0)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(n)
}
```

Ask through `iqkvs.FeaturesOf` rather than a bare type assertion: a wrapper
withdraws from its feature set what it cannot serve, where a bare assertion
would find the method on the wrapper and reach the store underneath with the
wrapper bypassed.

## Typed values

```go
type session struct{ User string }

store := memory.NewBalanced(memory.Config{})
typed := iqkvs.Typed(store, codec.JSON[session]())

if err := typed.Set(ctx, "session/42", session{User: "ada"}); err != nil {
	log.Fatal(err)
}
```

[Codecs and typed values](codecs.md) has the list of codecs and what each one
costs in capabilities — an encrypting codec drops the comparisons that would
otherwise compare ciphertext.

## Where to go next

| If you want to | Read |
|---|---|
| know what the interface promises | [the semantics contract](semantics.md) |
| pick between the two memory engines | [choosing an engine](choosing-an-engine.md) |
| know what each backend can do | [the capability matrix](capabilities.md) |
| add retries, a breaker, a cache in front | [wrappers](middleware/index.md) |
| see logs, metrics and traces | [observability](observability.md) |
| test your own code against a store | [testing](testing.md) |
| make it faster | [performance tuning](tuning.md) |
