// Package iqkvs is a capability-aware key-value storage library for Go.
//
// One small portable interface covers in-process engines, Redis and Valkey,
// memcached, etcd, embedded stores and cloud stores. Optional capability
// interfaces cover everything beyond that, and a store implements exactly what
// it can honour rather than everything a caller might ask for.
//
// # Status
//
// Pre-v1. The API is frozen only after the bake-offs described in
// the design notes, and every default is provisional until its criterion
// benchmark has run and its decision is merged.
//
// # The portable contract
//
// These hold for every store in this repository, and a conformance suite
// enforces them rather than trusting each driver to remember.
//
// A miss is not a failure. [Reader.Get] reports an absent key through its
// found return; it is an ordinary outcome, and conflating it with an error is
// how callers end up retrying and alerting on the normal case. [GetErr] offers
// the error-shaped alternative for code that prefers it, returning
// [ErrNotFound] unwrapped so the comparison is exact.
//
// Deleting a key that is not there succeeds. The caller's intent is that the
// key should not exist, and it does not.
//
// An expiry is strictly positive wherever one is required. Zero is
// [ErrInvalidTTL] rather than a synonym for "no expiry": backends disagreed
// about what zero meant, and the disagreement was silent. A plain [Writer.Set]
// clears any expiry the key had; keeping it is [WriteOptions.PreserveTTL], and
// asking for it explicitly is what stops a routine update from silently making
// a temporary key permanent. A key never disappears earlier than requested:
// its deadline is measured from a reading of the clock taken as the write is
// made, and rounded up, never down, to the store's resolution.
//
// Bytes from [Reader.Get] belong to the caller. Stores that can return a value
// without copying offer that through separately named methods, because the
// saving comes with an obligation. See "Ownership" below.
//
// Scans are bounded. A [ScanOptions] with no positive limit is rejected unless
// [ScanOptions.Unbounded] is set, because an unbounded scan over a production
// keyspace is one of the two easiest ways to take a system down with a storage
// library.
//
// Watches never block writers. A subscriber that falls behind loses its oldest
// events and is told how many through an [EventLagged] event. Blocking the
// writer instead, which is the other option, turns an observability feature
// into an outage on the write path.
//
// Nothing is emulated silently. An operation a backend cannot perform returns
// [ErrUnsupported]. A caller who wants a portable approximation asks for one
// through the emulate wrapper, which records the weakening in the descriptor so
// that it remains visible afterwards. Atomic operations are never emulated: a
// process-local lock around a remote read and write is not a compare-and-swap,
// and offering it as one loses data under concurrency.
//
// Keys and values never appear in logs, traces, metrics or error text.
//
// # Ownership
//
// Who owns the bytes a call returns:
//
//	Get, GetMany, GetVersioned  a copy, which the caller owns and may modify
//	Scan, Iterator.Value        a copy, valid indefinitely
//	Event.Value, Event.Prev     a copy, valid indefinitely
//	Append(dst)                 appended into dst, which the caller owns
//	View(key, fn)               borrowed for the duration of fn, and no longer
//	GetString, LoadString       an immutable string that may alias store memory
//
// A driver never hands out a buffer whose lifetime is tied to an iterator or a
// transaction, however much cheaper that would be, because it turns an
// ordinary-looking read into a use-after-free.
//
// Retention hazard: a zero-copy result keeps the backing memory alive. With
// arena or struct-of-arrays layouts a 20-byte value may pin a multi-megabyte
// arena or a whole superseded table for as long as the result is referenced.
// Copy (Get/Append) before long-term storage. [Stats.SupersededTablesLive]
// makes it observable rather than theoretical.
//
// # Knowing what a store can do
//
// Five views of one fact, each answering a different question cheaply:
//
//	store.(iqkvs.Counter)              a type assertion, for one capability
//	iqkvs.FeaturesOf(store).Counter()  a feature set, which a wrapper cannot lose
//	iqkvs.Caps(store)                  a bitmask, for a quick test
//	iqkvs.Require(store, req)          fail fast at startup, not at the call
//	iqkvs.Inspect(store)               the full descriptor, with semantics
//
// They are useful only because they cannot disagree, which
// [CheckDescriptorConsistency] enforces. The conformance suite runs it over
// every store it is given, and the repository's wrapper gate gives it every
// wrapper constructor the repository declares, each built over several
// different stores. A stack of several wrappers is checked where a test builds
// that stack, which is not every stack.
//
// Presence is not enough. The descriptor also says how well each capability is
// supported, because an operation a wrapper emulates with several round trips
// is not the same as one the backend performs atomically, and a caller that
// needs the difference must be able to see it. [Unknown] means a capability
// depends on backend configuration nobody verified, and a strict [Require]
// treats it as absent: an unverified capability is not a capability.
//
// # Errors
//
// Failures are wrapped in an [OpError] carrying the operation, the driver, a
// kind, a retry class and, for writes, whether the operation may have taken
// effect anyway. The backend's own error stays reachable through errors.As and
// the sentinel through errors.Is.
//
// [IsAmbiguous] deserves particular attention. A connection that fails after
// the request was sent but before the response arrived leaves nobody able to
// say whether the write happened. Nothing in this repository retries such an
// operation automatically, because doing so turns a network hiccup into
// duplicated effects.
//
// # Dependencies
//
// This module has no third-party dependencies, in tests or otherwise, and a
// synthetic consumer is built in CI to prove it. Drivers, middleware and codecs
// that need third-party code are separate modules under this repository.
//
// # Platform support
//
// This library targets 64-bit platforms. The engines pack their entries
// against a 64-bit word and a 64-byte cache line, several structures are sized
// so that a whole number of them fits in a line, and the layout tests pin
// those numbers. None of that holds where a pointer is four bytes wide and a
// uint64 aligns to four, so a 32-bit build is not supported, and is refused:
// it fails with "undefined: iqkvs_requires_a_64_bit_platform", which says why,
// rather than with the constant overflows behind it.
//
// Byte order is a separate question and is supported: big-endian targets are
// built and tested, because a stored image written on one machine has to be
// readable on another.
package iqkvs
