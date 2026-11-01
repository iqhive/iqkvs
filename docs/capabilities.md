# The capability matrix

Every store in this repository describes itself. This table is that
description, generated from the descriptors rather than written by hand.

A capability is what a store performs and the level beside it is how, which is
the distinction a caller needs: somebody who needs an indivisible multi-key
write reads the level rather than the tick.

<!-- benchtable:matrix:capabilities -->
What each store performs, taken from its own descriptor. `✓` is the backend's own operation; `✓ strong` and `✓ weak` are ones this library composes, keeping the atomicity guarantee or not; `?` is a field only the server can settle that nobody has; `–` is an operation the store does not perform.

| Capability | `memory.NewReadMostly` | `memory.NewBalanced` | `driver/file` | `driver/bbolt` | `driver/pebble` | `driver/bigtable` | `driver/nats` | `null` |
|---|---|---|---|---|---|---|---|---|
| TTL (resolution) | ✓ 1 ms, native-coarse | ✓ 1 ms, native-coarse | ✓ 1 s, native-coarse | ✓ strong 1 ms, logically-enforced | ✓ strong 1 ms, logically-enforced | – | ✓ 1 s, native-coarse | ✓ 1 ns, native-exact |
| Exists / Batch / AtomicBatch | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | ✓ / ✓ / – | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | ✓ / ✓ / – | – / – / – | ✓ / ✓ / – |
| Create/Replace / CAS / Version | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | ✓ strong / ✓ strong / ✓ strong | ✓ / ✓ / – | ✓ / ✓ strong / ✓ | – / – / – |
| Counter (encoding) | ✓ decimal-ascii | ✓ decimal-ascii | ✓ decimal-ascii | ✓ decimal-ascii | ✓ strong decimal-ascii | ✓ native | ✓ strong decimal-ascii | – |
| Swap | ✓ | ✓ | ✓ | ✓ | ✓ strong | – | ✓ strong | – |
| View / Append / GetString | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | – / ✓ / – | – / – / – | – / – / – |
| Scan (ordered / snapshot) | ✓ (ordered –, snapshot ✓) | ✓ (ordered –, snapshot –) | ✓ (ordered –, snapshot –) | ✓ (ordered ✓, snapshot –) | ✓ (ordered ✓, snapshot ✓) | ✓ (ordered ✓, snapshot –) | ✓ (ordered –, snapshot –) | ✓ (ordered –, snapshot –) |
| Watch tier (Prev) | complete-while-connected (✓) | complete-while-connected (✓) | – | – | – | – | revisioned (–) | – |
| Snapshot / Image | ✓ / ✓ | – / ✓ | – / – | – / – | ✓ / – | – / – | – / – | – / – |
| Txn | – | – | – | ✓ serializable | – | – | – | – |
| Len / Bytes / Clear / Flush | ✓ / ✓ / ✓ / ✓ | ✓ / ✓ / ✓ / ✓ | ✓ / ✓ / ✓ / ✓ | ✓ / ✓ / ✓ / ✓ | ✓ / ✓ / ✓ / ✓ | – / – / – / – | – / – / – / – | ✓ / ✓ / ✓ / ✓ |
| Retention / Durability | no-eviction / process-local | no-eviction / process-local | no-eviction / fsynced | no-eviction / fsynced | no-eviction / fsynced | backend-configured / replicated | no-eviction / volatile | may-evict / volatile |
| Consistency | process-linearizable | process-linearizable | process-linearizable | process-linearizable | process-linearizable | linearizable | linearizable | process-linearizable |
| Tier | root module | root module | root module | 2 | 2 | 2 | 2 | root module |

Every cell is generated from the store's own descriptor, and `–` means the
store does not perform the operation rather than that nobody has looked.

`memory.NewReadMostly`, `memory.NewBalanced`, `driver/file`, `driver/bbolt`, `driver/pebble`, `driver/bigtable`, `driver/nats`, `null` are opened when this table is generated, so their columns are as current as the commit.
<!-- /benchtable -->

## How to use it

Not by reading it at the moment you choose a backend and then forgetting. Read
it once to know what is possible, and then say what your program needs in the
program, where a check can enforce it:

```go
store := memory.NewBalanced(memory.Config{})

err := iqkvs.Require(store, iqkvs.Requirements{
	Capabilities:   iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapCounter,
	MinSupport:     iqkvs.Native,
	MinDurability:  iqkvs.ProcessLocal,
	MinConsistency: iqkvs.ProcessLinearizable,
	Strict:         true,
})
if err != nil {
	log.Fatal(err)
}
```

That call fails at startup with a message naming what is missing. The
alternative is a call that fails in production, or worse, one that succeeds and
does something subtly different.

`Strict: true` treats an unknown capability as absent. Unknown means a field
that depends on server configuration which was not verified, usually because
probing was disabled or the credentials could not run the command. An
unverified capability is not a capability.

## Why a `–` is a missing method, not an error

A capability a store does not have is an **interface it does not implement**,
so a caller asks with a type assertion and gets a compile-time shape rather
than a runtime surprise:

```go
store := memory.NewBalanced(memory.Config{})

if counter, ok := iqkvs.FeaturesOf(store).Counter(); ok {
	_, _ = counter.Increment(ctx, "hits", 1, 0)
}
```

`iqkvs.FeaturesOf` is the way to ask, rather than a bare type assertion,
because it returns a feature set a wrapper has already narrowed: a wrapper that
cannot serve an operation withdraws it from the set, where a type assertion on
the wrapper would find the method and reach the store underneath.

## Server-dependent capabilities

The current matrix lists stores the generator can open itself. A remote
server's configuration can change its capabilities; client declarations alone
do not establish what that server supports.

A remote column requires a descriptor captured against the configured
integration stack. Start `dev/integration/compose.yml`, export its addresses,
and run:

```
go run ./dev/tools/cmd/benchtables --capture
```

Review the source commit, dirty status, client identity and backend image before
adding a captured column to the matrix definition. A saved descriptor does not
establish that a later server or source revision behaves identically.

## Where each of these is decided

Each driver's capability model is its descriptor together with the probe that
reports it.
[Guarantees per driver](guarantees.md) explains what the retention, durability
and consistency rows mean. Each driver's own conformance mapping, next to its
source, is where a row is held to a running store.
