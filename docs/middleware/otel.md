# The OpenTelemetry wrapper

`middleware/otel` traces and measures a store's operations:

```go
import kvotel "github.com/iqhive/iqkvs/middleware/otel"
```

Throughout this page `inner` is the store being instrumented:

<!-- preamble -->

```go
inner := memory.NewBalanced(memory.Config{})
```

```go
store, err := kvotel.Wrap(inner)
if err != nil {
    log.Fatal(err)
}
```

## The span names are the design's

`iqkvs.get`, `iqkvs.set`, `iqkvs.delete`, `iqkvs.batch_get`, `iqkvs.scan` and
`iqkvs.watch`.

Six names for a store's whole surface, because a span name is a low-cardinality
dimension in every tracing backend and one per method would make a hundred. The
mapping is wider than the six: a conditional write is a set, a
compare-and-delete is a delete, and an existence check is a get, because what a
span is for is the shape of the call rather than the method that made it. An
operation with no name among the six — a transaction, an image, a ping — gets
metrics and no span.

## Spans over remote operations only, by default

A span per call against an in-process map is an allocation and an export for
something that took a hundred nanoseconds, and it is the fastest way to make a
trace backend useless. So the default reads the store's own descriptor: a store
that is distributed is one whose calls leave the process.

`WithSpans(kvotel.SpanAlways)` overrides it for a caller tracing an in-process
store deliberately, and `SpanNever` turns spans off entirely.

Metrics are over everything, because a counter costs an atomic add whatever the
store is.

## It installs nothing

There is no package-level provider and nothing runs at package initialisation.
`Wrap` reads the global providers at the moment it is called — a no-op tracer
and a no-op meter in a program that has configured neither — and
`WithTracerProvider` and `WithMeterProvider` are how a program that wires its
own passes them in.

The module depends on the OpenTelemetry API and not the SDK. A library
instruments; a program decides what to do with the instrumentation, and a
library that pulled in an exporter would be deciding that for it.

## The metrics

`iqkvs.operations`, `iqkvs.operation.duration`, `iqkvs.request.bytes`,
`iqkvs.response.bytes`, `iqkvs.batch.size` and `iqkvs.partial_failures`, each
with the driver, the operation and the result class.

## The four forbidden attributes

No span and no metric carries a key, a value, a user identifier or an error's
text. A failed span is marked `codes.Error` and its description is the error's
classification, which is a small enumeration this library defines, rather than
the error's own words.

`WithKeySanitizer` records a key as an attribute, put through the caller's
function first.

## Cost

An instrumented call allocates nothing, and it took work. The obvious spelling
builds three attributes per event, turns them into a set, and passes that set to
each instrument through a variadic parameter which escapes into an interface
method: six allocations per operation, measured. What is here instead builds one
option slice per operation and result class at wrap time, so the request path is
an index and a call.
