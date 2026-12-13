# Migrating off the incumbent

The incumbent is IQ Hive's earlier internal key-value package: about 22 KB of Go
across four files, with a memory backend over `patrickmn/go-cache`, a Redis
backend over `redigo` with a hand-written pool, and a Google Cloud Bigtable
backend. It works, and it is the concrete inventory of what this library exists
to fix.

The `legacy` module moves call sites one at a time, in either direction:

| | |
|---|---|
| `legacy.Adapt(store, opts...)` | a store from this repository behind the incumbent's interface, so a call site keeps compiling while what is underneath changes |
| `legacy.Import(incumbent, opts...)` | an incumbent store behind this repository's interface, so new code runs over a backend the migration has not reached |
| `legacy.ParseRedisLocation(s)` | the incumbent's `tls://host:port/password` format, converted, with TLS whenever it says `tls://`, without ever printing the password |

It has no dependencies. The incumbent's interface is redeclared in it rather
than imported, because importing it would bring `apierror`, `iqlog`, `go-cache`,
`redigo` and the Bigtable client into this repository, two of them private
modules CI cannot fetch. Go satisfies interfaces structurally, so the
incumbent's own `*KVSMemory`, `*KVSRedis` and `*KVSBigTable` satisfy
`legacy.GenericKVStore` with nothing imported on either side.

## The one thing to decide before the first call

`StorageLoad` has to return something for a key that is not there, and the
incumbent returned three different things depending on which backend answered.
Whatever this module picks is wrong for somebody, so it is an option, and it is
the option to set.

Your callers almost certainly test a miss with `apierror.Is404Error`, which is
`GetErrorCode(err) == 404`. `GetErrorCode` reaches 404 only through `apierror`'s
own `ErrObjectNotFound`, an `*apierror.APIError` found by `errors.As`, or a gRPC
status; everything else is 500. **No error this module can construct satisfies
it**, because doing so would mean importing `apierror`. So:

<!-- fragment: the application's own apierror, which this repository deliberately does not depend on -->

```go
kvs := legacy.Adapt(store, legacy.WithMissError(func() error {
        return apierror.NewAPIDebug(nil, 404, "KVSMemory", "not found")
}))
```

The application already imports `apierror`; the library does not. If the call
sites came from `KVSRedis` instead, they test `value == nil` and
`legacy.WithRedisMissSemantics()` is what they want.

## What each incumbent behaviour becomes

| Incumbent | Problem | What this library does |
|---|---|---|
| `StoragePrefixScan` returns `[]string`; Redis uses `KEYS` | materialises the keyspace, and `KEYS` blocks the server | streaming `Scan` with a bounded `Limit` and an explicit `Unbounded` |
| memory is one `sync.RWMutex` and a map; `Items()` copies it per scan | a shared read-modify-write on every read | the read-mostly engine's read path takes no lock |
| `[]byte` stored in an `interface{}` | boxing, and a pointer per entry for the collector | immutable strings and a pointer-free arena |
| no `context.Context` anywhere | no cancellation, no deadlines, no trace propagation | `ctx` on every portable method |
| errors are `apierror` values with HTTP status codes | couples storage to HTTP, and allocates on every miss | sentinels and `(value, found, err)`; a miss is never an error |
| the Redis pool is a slice under a mutex, with `AUTH` and `PING` per checkout | two extra round trips per operation | a maintained client with auto-pipelining |
| a miss is `(nil, nil)` on Redis and a 404 elsewhere | three miss semantics behind one interface | one, enforced by the conformance suite |
| no batch operations | N round trips for N keys | `GetMany`, `SetMany`, `DeleteMany` |
| memory's increment is read, `Atoi`, add, `Itoa`, write | lost updates | an atomic `Counter` with one documented encoding |
| save then expire as two calls | a non-atomic TTL | `SetTTL`, atomic |
| zero TTL means different things per backend | silent divergence | a TTL is strictly positive; zero is `ErrInvalidTTL` |
| memory values alias the caller's slice | a caller's mutation corrupts the store | the ownership contract |
| counters are decimal on memory and Redis, big-endian on Bigtable | silently incompatible | `CounterEncoding` in the descriptor |
| constructors log and return `nil` | a nil-pointer panic later, somewhere else | `Open` returns an error and never `(nil, nil)` |
| the Bigtable constructor provisions tables | hidden administrative I/O | a separate administrative tool |
| `Ready()` is a boolean fixed at construction | stale health for ever | `Pinger.Ping(ctx)` |
| no capability model | "not implemented" discovered in production | optional interfaces, a descriptor and `Require` |

Method by method: `StorageLoad` becomes `Get` (`apierror.Is404Error` becomes
`!found`), `StorageSave` becomes `Set`, `StorageSave` followed by
`StorageExpire` becomes one `SetTTL`, `StorageDelete` becomes `Delete`,
`StorageIncr` and `StorageDecr` become `Increment(±1)`, `StoragePrefixScan`
becomes a bounded `Scan` or `Keys` with an explicit `Limit`, and `Ready` becomes
a constructor that returns an error plus `Ping(ctx)`.

## Data migration

Bigtable's ordinary values are read as they are by `driver/bigtable`: the row
key, the configured family and qualifier, the latest cell. Bigtable counters
keep their native big-endian encoding. Memory and Redis counters are decimal
text, so moving them to Bigtable needs a conversion that knows they are
counters; a blind byte copy produces a number nobody meant.

Two things to audit in the callers before the switch: anything relying on the
memory backend handing back the slice it is holding, which is intentionally
broken here, and anything passing zero or a negative number of seconds to
`StorageExpire`, which meant opposite things on the two backends.

## The preserved behaviours

Each heading below is what a `// Compat:` marker in the `legacy` source links
to. [The register](quirks.md) lists them with the source line each was read
from and the test that holds it.

### Three miss representations

`KVSMemory.StorageLoad` returns `apierror.NewAPIDebug(nil, 404, "KVSMemory",
"not found")` (`storage_memory.go:50`). `KVSRedis.StorageLoad` returns `(nil,
nil)` (`storage_redis.go:135`). `KVSBigTable.StorageLoad` returns a 404 from two
places under two different subsystem strings: `"KVSBigTable.ColumnFamilyName"`
when the row has no columns in the family (`storage_bigtable.go:164`) and
`"KVSBigTable.ColumnName"` when the column is not among them
(`storage_bigtable.go:174`).

`Adapt` defaults to an error, because two of the three did and because a call
site that tests `err` is the common one. `WithRedisMissSemantics()` selects
`(nil, nil)`. `WithMissError` supplies your own.

**What to do about it:** set the option that matches where the call sites came
from, then, as each call site is rewritten, replace its miss test with `!found`.

### Expire on an absent key

`KVSMemory.StorageExpire` returns a 404 (`storage_memory.go:66`).
`KVSRedis.StorageExpire` returns `nil`, because `EXPIRE` reports zero rather
than an error and the incumbent only looked at the error
(`storage_redis.go:198`). `KVSBigTable.StorageExpire` always fails, for every
key, with a 500 reading `"Not implemented (Not practical with bigtable)"`
(`storage_bigtable.go:215`).

`Adapt` follows the memory backend by default and the Redis backend under
`WithRedisMissSemantics()`.

`Import` over `KVSRedis`, or over a backend you did not name, cannot learn from
`StorageExpire` whether the key was there. Its `Touch` calls `StorageExists`
first and reports `found == false` without setting an expiry if the key is
absent. The two calls are not atomic, so a key that goes away between them is
still reported as found. The descriptor says so in a note.

**What to do about it:** `Touch` reports a missing key as `found == false`, not
as an error.

### Save and expire were two calls

The incumbent had no way to write a value and its expiry together, so a caller
that wanted one wrote `StorageSave` and then `StorageExpire`, and a crash or a
reader in between saw a permanent key.

`Adapt` preserves that by default. `WithAtomicExpire()` closes the window by
deferring the save until it knows whether an expiry is coming, which changes
when a write happens and when its error is reported; read the option's
documentation before turning it on. Saves of one key land in the order they were
made, even when calls from several goroutines flush them.

Going the other way, `Import` still makes the two calls. If the save succeeds
and the expiry fails, `SetTTL` and `Increment` return an error for which
`iqkvs.IsAmbiguous` is true, because the value is stored without its expiry.

**What to do about it:** `SetTTL` does both in one call.

### A non-positive expiry

`StorageExpire(key, 0)` and `StorageExpire(key, -5)` meant opposite things.
go-cache stores a duration at or below zero as no expiry at all
(`cache.go:57-64` via `storage_memory.go:68-69`), so the key became permanent.
Redis's `EXPIRE` with zero or a negative number of seconds deletes the key.

`Adapt` follows the memory backend by default and the Redis backend under
`WithRedisMissSemantics()`.

**What to do about it:** a TTL here is strictly positive and zero is
`ErrInvalidTTL`. "Make this key permanent" is `Persist`, and "delete it" is
`Delete`; they are different intentions and they are spelled differently.

### Prefix scan was unbounded

`KVSMemory.StoragePrefixScan` copies the whole key space and filters it
(`storage_memory.go:128`), and `KVSRedis.StoragePrefixScan` runs `KEYS`
(`storage_redis.go:275`), which blocks the server for the duration.

`Adapt` bounds it at `DefaultScanLimit` and returns `ErrBatchTooLarge` above
that, rather than logging a warning nobody reads and returning a truncated list
that looks complete. `WithScanLimit(0)` restores the incumbent's behaviour.

**What to do about it:** `Scan` and `Keys` take a `Limit`, stream, and make
`Unbounded` something you have to write down.

### Prefix scan means two things

The prefix is literal on memory (`strings.HasPrefix`) and on Bigtable
(`PrefixRange`), and a glob on Redis, which appends `"*"` and escapes nothing
(`storage_redis.go:275`). A caller whose keys contain `[`, `?` or `*` gets
different key sets from the two backends today.

`Adapt` reads the prefix literally. This is **not** preserved for the Redis
arm, and there is no option: an adapter that globbed would change the key set
for the callers who were on memory.

**What to do about it:** audit any prefix containing a glob metacharacter
before switching a Redis-backed call site.

### An empty scan returns nil

`KVSMemory` and `KVSRedis` return a nil slice when nothing matches
(`storage_memory.go:127`, `storage_redis.go:267`); `KVSBigTable` returns an
empty non-nil one (`storage_bigtable.go:292`). Code that distinguishes them
exists.

`Adapt` returns nil, which is what two of three did.

**What to do about it:** `Keys` yields a sequence, and an empty sequence is not
a value you can compare with nil.

### Redis exists discarded its error

`KVSRedis.StorageExists` fetches the whole value with `GET` and replaces every
error that is not `redis.ErrNil` with `errors.New("Database query execution 1")`
(`storage_redis.go:160`), discarding the original.

This is **not** preserved, and there is no option to restore it. Reproducing it
means deliberately destroying an error, and nothing in this repository does
that.

**What to do about it:** expect a real error from `StorageExists` where you
previously saw that fixed string, and stop matching on the string.

### A value and a counter share a representation

The incumbent's own `TestStorageIncr` saves the text `"12345"` with
`StorageSave` and increments it in place to 12346
(`storage_memory_test.go:66-78`). An ordinary value and a counter are the same
thing to this interface.

`Adapt` preserves it, which is only possible over a store whose counters are
decimal text. Over a store that declares another encoding, `StorageIncr` and
`StorageDecr` refuse with `ErrUnsupported` rather than quietly producing
different numbers.

**What to do about it:** `CounterEncoding` is in the descriptor, and
`Require` will refuse a store that does not have the one you need.

`KVSBigTable` was the exception: its counters were Bigtable's own eight-byte
big-endian integers (`storage_bigtable.go:253-254`), and text was not a counter
there either. A call site migrating off it onto `driver/bigtable` passes
`legacy.WithNativeCounters()`, and its increments behave as they did. The
incumbent's own interface test runs that way, against `bttest`, in
`dev/legacyport`.

### Counters narrow to int

`StorageIncr` returns `int` while Redis's `INCR` is 64-bit, so the value
truncated silently where `int` is 32 bits.

`Adapt` returns `ErrOverflow` instead of truncating.

**What to do about it:** `Increment` returns `int64`.

### Memory values aliased the caller's slice

`KVSMemory.StorageSave` stores the caller's `[]byte` as it is
(`storage_memory.go:39`) and `StorageLoad` hands the same slice back
(`storage_memory.go:56`), so a caller that reused its buffer changed what was
stored, and a caller that modified a result modified the store.

This is **not** preserved. Every store here copies what it keeps and returns
bytes that belong to the caller, and `Import` copies in both directions so that
an incumbent store underneath cannot leak the behaviour through.

**What to do about it:** this is the audit item most likely to find something.
Look for code that keeps a result and mutates it, or that reuses a write
buffer.

### A tls location always uses TLS

The incumbent could drop TLS for a `tls://` location with no password. It took
the password from after the last slash (`storage_redis.go:29`) before it removed
the `tls://` prefix (`storage_redis.go:40`), so on `tls://host` the last slash
was the prefix's own: it dialled `tls:/`, with `host` as the password and
without TLS. On `tls://host/pw` the colon in `tls:` stopped the default port
being appended (`storage_redis.go:34`), so it dialled `host` with no port.

This adapter always dials TLS for `tls://`. `ParseRedisLocation` removes the
prefix first and reads the rest as it would a location without one, so
`tls://host` is `host:6379` with TLS and no password, and every location the
incumbent read correctly gives the same result. This is not preserved and no
option restores it (the TLS location rule).
A caller whose server did not actually speak TLS will now get a handshake error
instead of a plaintext connection.

The password is still whatever follows the last slash, so a password containing
`/` cannot be written in this format.

**What to do about it:** a `tls://` location with no password connected without
TLS until now, so check that its server has TLS enabled. Convert the location
to a connection string once, where the store is opened, and stop passing the
incumbent's format around. `RedisLocation.String()` never prints the password;
`dsn.Redact` does not recognise this format and must not be used on it.

### A location with no colon gets 6379

`NewKVSRedis` appends `:6379` when what is left after the password is removed
contains no colon (`storage_redis.go:34`). `ParseRedisLocation` does the same,
with the `tls://` prefix removed as well, so a TLS location with no port gets
6379 too.

**What to do about it:** write the port.

### A location with no host is refused

An empty location, or one such as `:6379` whose host is empty, became an address
with no host (`storage_redis.go:34`), which Go dials on the local machine. An
unset environment variable is the usual way to write one. `ParseRedisLocation`
returns `ErrNoHost` instead, and this is not preserved.

The same goes for `/password` and `tls:///password`. The incumbent did not treat
a slash at the very start as the separator (`storage_redis.go:29`), so it took
the password for the host and dialled it, which put the password in the dial
error.

**What to do about it:** name the host.

### A nil store is not ready

The incumbent's constructors logged and returned `nil` on failure
(`storage_redis.go:47`, `storage_bigtable.go:33`), so callers routinely held a
nil store, and every method answered that by testing `Ready()` first and
returning a 500 rather than panicking (`storage_memory.go:28`,
`storage_redis.go:57`, `storage_bigtable.go:131`).

`Adapt(nil)` behaves the same way: `Ready()` reports false and every method
returns `ErrNotReady`.

**What to do about it:** `Open` returns an error. There is no nil store to hold.
