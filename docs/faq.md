# Frequently asked questions

## Why is a miss not an error?

Because it is not a failure. A key that is not there is an ordinary outcome of
asking, and conflating it with a failure is how callers end up retrying it,
alerting on it and logging it. `Get` returns `(value, found, err)`: when `err`
is non-nil something went wrong, and when `found` is false nothing did.

The incumbent this library replaces had three different miss representations
behind one interface, and the third of them allocated an error object on every
miss of a cache.

## Why does a TTL have to be positive?

Because zero meant three different things. On one backend it made the key
permanent, on another it deleted the key immediately, and the disagreement was
silent. `SetTTL` with zero is `ErrInvalidTTL`. "Make this permanent" is
`Persist` and "delete it" is `Delete`.

## Why does `Set` remove an expiry?

Because the alternative is worse. If a plain write kept the existing expiry, a
routine update to a temporary key would silently make it permanent, or keep an
expiry the writer had forgotten about. A write that means "keep the expiry" is a
different intention and is spelled differently.

## Why so many modules?

So that a program links what it uses. The root module has **no** third-party
dependencies at all, tests included, so a program that uses the memory engines
pulls in nothing. A Redis driver needs a Redis client, and a program that does
not use Redis should not have one in its build, its SBOM or its vulnerability
report.

A synthetic consumer is built in CI to prove it: a program that uses only the
memory store has exactly two lines in its module graph.

## Why does a capability disappear instead of returning an error?

A capability a store does not have is an interface it does not implement, so
asking is a type assertion and the answer is available at compile time in the
shape of your code. A method that exists and always returns "unsupported" is a
runtime surprise dressed as an API.

Ask through `iqkvs.FeaturesOf(store)` rather than a bare type assertion: a
wrapper withdraws from its feature set what it cannot serve, where a bare
assertion would find the method on the wrapper and reach the store underneath.

## Do I have to use `Require`?

No, and you should. It turns "this backend does not support transactions" from
an error at the first transaction into an error at startup with a message
naming what is missing. It costs one call and no round trips — a descriptor
performs no I/O.

## Why does `Get` copy, when the store has the bytes?

Because the caller owns what a read returns and may modify it, which is what
almost every caller assumes and what almost no cache library guarantees. A
store that handed back its own memory would be corrupted by a caller that
appended to the result.

The zero-copy reads exist and are named so that using one is a decision:
`Append` into your own buffer, `GetString` and `View`. Each comes with a
retention hazard the [ownership page](ownership.md) describes.

## Can I use this as a database?

Only if the store you point it at is one. This library is an interface over
key-value backends and the guarantees are the backend's. `Require` with
`MinDurability` and `NoEviction` is how you say your data has to survive, and a
cache is refused there.

## Is `namespace.Prefix` a security boundary?

No. It scopes keys so that two subsystems do not collide. Anybody who can reach
the store can reach every key in the backend, prefix or no prefix. Use separate
credentials or separate backends for anything that is an isolation boundary.
See [security](security.md).

## Why is there no connection pool option?

Because the client underneath has one and it is the client's. This library does
not reimplement a pool, does not second-guess one, and does not hide what the
client was configured with: `driver/goredis` publishes the retry policy of the
client it was lent, precisely so that two retry layers do not silently multiply.

## Why does the benchmark table have a date and a machine on it?

Because a performance number without them is not a fact. Every number in this
documentation is generated into a marked region or carries a label saying
whether it was measured here, inherited from somewhere else, or is a target.
Nothing is typed by hand, and a build fails if somebody types one.

## What happens if two processes open the same `driver/file` directory?

The second one fails. The directory is locked, and that is a refusal rather
than a limitation to work around.

## Which Go versions are supported?

The two most recent major releases. A new Go release does not become a
requirement until the older of the two is out of support.

## How do I migrate from go-cache, ristretto, or a Redis client I call directly?

[The migration guides](migration/index.md) have one page each.

## Something is slow. Where do I start?

[Performance tuning](tuning.md), which is ordered by how much each choice moves
the numbers. The first item is choosing the right engine and it is worth more
than the rest together.
