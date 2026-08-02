// Package skeleton is a driver that starts green: a store over a map, written
// to be copied by somebody writing a driver of their own.
//
// Everything a driver owes this library is here in its smallest form. [Open]
// validates its configuration before it does anything else and returns a
// usable store or an error, never both and never neither. Every operation
// checks its context first, refuses a key or value the descriptor's limits
// refuse, and returns [iqkvs.ErrClosed] after [Store.Close]. A miss is
// (nil, false, nil). The descriptor is built once and says exactly what the
// store does. The tests beside it run [kvtest.Conformance], [kvtest.DriverReport]
// and [kvtest.CheckMapping], and the mapping document, MAPPING.md, is the one
// the last of those holds to the running store.
//
// To start a driver from it: copy the directory, rename the package and the
// driver name, replace the map with the backend, and keep the tests passing
// while each operation moves onto it. The places a real backend changes
// something are marked "A real driver" in comments.
//
// # Backend versions
//
// The backend is a Go map in this process, so there is no version window. A
// real driver states here the backend versions its integration tests run
// against, and its MAPPING.md front matter says the same.
//
// # Unsupported capabilities
//
// No expiry, no enumeration, no batches, no conditional writes, no counters,
// no watch. Each is a capability a driver adds when its backend has it, with a
// row in MAPPING.md and the conformance suite testing it as soon as the
// descriptor advertises it; MAPPING.md's refusals table says why each is
// absent here.
//
// # Backend configuration
//
// Nothing in the descriptor depends on how a backend is configured, because
// there is no backend to configure. A real driver lists here every server
// setting its descriptor reads or assumes, such as a server's eviction policy,
// and probes what it can at Open.
//
// # Escape hatch
//
// A real driver offers its native client through a method, so that a caller
// can reach what the portable interface does not cover, and documents that
// what is done through it is outside the descriptor's promises. This one has
// no client; its map is not exposed, because a caller holding it could break
// every invariant above.
package skeleton
