// Package slog logs every operation a store performs.
//
// It is the telemetry contract's contract through [log/slog]: one record per completed
// operation, with the operation, the result class, the duration and the sizes
// as attributes, and nothing that the telemetry contract forbids.
//
// # What is not in a record, and why
//
// No value, ever. No key unless [WithKeySanitizer] was given one, which is what
// the telemetry contract means by key recording needing an explicit sanitizer. And no error
// text unless [WithErrorText] was passed.
//
// The last of those is the surprising one, so it is worth the sentence. A
// driver's error text is the driver's, and a driver that ever renders a
// configuration into one puts an address and possibly a credential into every
// record this wrapper writes. Each driver in this repository redacts, and
// "each driver in this repository" is not the same as "every store anybody
// wraps". So the default is the classification, which is a small enumeration
// this library defines, and the text is something a caller turns on for their
// own drivers having thought about it.
//
// # It logs at one level for success and another for failure
//
// A record per operation is a record per operation: at [log/slog.LevelDebug] by
// default, so that a program which has not enabled debug logging pays a level
// check and nothing else. A failure is logged at [log/slog.LevelWarn], because
// a store that stopped answering is worth seeing without turning on the rest.
//
// Both are configurable, and a caller who wants failures only sets the success
// level above their handler's.
package slog
