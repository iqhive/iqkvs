# Observability

The core and the drivers emit no logs, no metrics and no spans, start no
telemetry goroutines, and record no keys or values. Everything on this page is
something a program asks for.

That default is not tidiness. A library that logs on your behalf writes to a
destination you did not choose, at a level you did not set, in a format your
pipeline may not parse; and a library that starts a telemetry goroutine has
added one to every process that links it, including the ones that only wanted a
map.

## Two kinds of record, configured separately

**Lifecycle events** come from a driver: open, health check, probe outcome and
close. Hand a driver a `*slog.Logger` and it writes them; hand it none and it
writes nothing.

```go
logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
store, err := redis.Open(ctx, redis.Config{
	Addrs:  []string{"localhost:6379"},
	Logger: logger, // lifecycle events only: open, health check, probe, close
})
```

That the records carry no credential is a check rather than a promise:
`kvtest`'s driver report opens each driver against a configuration carrying
every value the driver names as a secret, with a capturing handler, and fails if
any of them appears in any record in any form a printer gives it. The other half
of the same check opens the store with no logger, with a handler installed as
the process default, and fails if anything reaches it.

**Per-operation records** come from a wrapper. There are three, and they are
wrappers rather than options because a program that does not want them should
not link them.

| Module | What it publishes |
|---|---|
| [`middleware/slog`](middleware/slog.md) | one log record per operation |
| [`middleware/prometheus`](middleware/prometheus.md) | the metric list section 1 sets out |
| [`middleware/otel`](middleware/otel.md) | spans and metrics through OpenTelemetry |

All three sit on the ordinary call path, so all three are measured: an
instrumented call allocates nothing over a wrapper that only forwards. That is
asserted by a test in each module rather than claimed here.

## The four labels nothing carries

Keys, values, user identifiers and raw backend errors are forbidden as default
labels, attributes and log fields.

The last is the one that looks harmless. An error's text is unbounded, may carry
an address or a credential, and as a label it turns one counter into a new time
series per distinct failure. What the three modules record instead is the
error's classification — `KindNotAvailable`, `KindTimeout`, `KindInvalid` and
the rest — which is a small enumeration this library defines.

Keys are recordable and it takes an explicit sanitizer:

<!-- fragment: one option, where bucketOf is the program's own function -->

```go
kvslog.WithKeySanitizer(func(key string) string { return bucketOf(key) })
```

The sanitizer is the program's, because only the program knows which part of a
key is safe and bounded. With none supplied, no key reaches the wrapper's own
event, so there is nothing for a recorder to record: it is structural rather
than documented.

## Span names

Six, and they are the design's rather than each tracing library's idea of
a good default: `iqkvs.get`, `iqkvs.set`, `iqkvs.delete`, `iqkvs.batch_get`,
`iqkvs.scan` and `iqkvs.watch`.

A span name is a low-cardinality dimension in every tracing backend, and one per
method would make a hundred. The mapping is wider than the six: a conditional
write is a set, a compare-and-delete is a delete, and an existence check is a
get, because what a span is for is the shape of the call rather than the method
that made it.

Spans are started for remote operations only by default. A span per call against
an in-process map is an allocation and an export for something that took a
hundred nanoseconds.

## What a store reports about itself

`Stats` is the store's own snapshot: entries, key and value bytes, evictions,
expirations and what it turned away for want of room. The metrics wrappers read
it at scrape time rather than counting it themselves.

Read-side traffic in `Stats` is off by default on the memory engines, because
counting a read means writing to shared memory on the path that exists not to.
`Stats.ReadAccounting` says whether those fields mean anything; zero means
nothing was counted rather than that nothing happened.

## A worked example

[`examples/logging`](https://github.com/iqhive/iqkvs/tree/main/examples/logging)
is a program that configures both kinds of record and runs against a memory
engine, so it needs nothing started.
