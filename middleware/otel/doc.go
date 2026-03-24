// Package otel traces and measures a store's operations through OpenTelemetry.
//
// It is the telemetry contract's contract as instrumentation: the six span names the
// design sets out, spans over remote operations only by default, metrics
// over all of them, and low-cardinality attributes with no key unless a
// sanitizer was supplied.
//
// # The span names are the design's
//
// `iqkvs.get`, `iqkvs.set`, `iqkvs.delete`, `iqkvs.batch_get`, `iqkvs.scan` and
// `iqkvs.watch`. Six names for a store's whole surface, because a span name is
// a low-cardinality dimension in every tracing backend and one per method would
// make a hundred. An operation with no name among the six gets metrics and no
// span, which is the same decision the design makes by naming six.
//
// # Spans over remote operations only, by default
//
// A span per call against an in-process map is an allocation and an export for
// something that took a hundred nanoseconds, and it is the fastest way to make
// a trace backend useless. So [SpanRemote] is the default and decides from the
// store's own descriptor: a store that is distributed is one whose calls leave
// the process. [WithSpans] overrides it in either direction.
//
// Metrics are over everything, because a counter costs an atomic add whatever
// the store is.
//
// # It installs nothing
//
// There is no package-level provider, nothing runs at package initialisation,
// and importing this package changes no global state. [Wrap] reads the global
// providers at the moment it is called, which is a no-op tracer and a no-op
// meter in a program that has configured neither, and [WithTracerProvider] and
// [WithMeterProvider] are how a program that wires its own passes them in.
//
// # The attributes, and the four that are forbidden
//
// Spans and metrics carry the driver, the operation and the result class. A
// span also carries the number of keys and the bytes where they are not zero.
// None of them carries a key, a value, a user identifier or an error's text:
// the telemetry contract forbids all four, and the last is the one that looks harmless,
// because an error's text is unbounded and may carry an address or a credential.
//
// A failed span is marked with [codes.Error] and its description is the error's
// classification, which is a small enumeration this library defines, rather
// than the error's own words.
//
// A caller who wants keys recorded supplies [WithKeySanitizer] and gets an
// attribute of their own making, which is what the telemetry contract means by key
// recording needing an explicit sanitizer.
package otel

// This file is documentation only.
