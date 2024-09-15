// Package kvtest is the conformance, model and fuzzing toolkit for iqkvs
// stores.
//
// Anyone implementing a store, in this repository or outside it, uses this
// package to prove that the implementation honours the portable contract: the
// conformance suite exercises exactly the capabilities a store advertises, the
// reference model provides an independent oracle for differential testing, and
// the fuzz helpers drive both against the same operation stream.
//
// # Why this is not a separate module
//
// The design's layout places kvtest in its own module. It is a package
// of the root module instead, for a reason that only becomes visible when the
// tests are written: the root module's own packages must use it, and a nested
// module cannot be required by its parent without creating a cycle and breaking
// the rule that the root's module graph is a single line.
//
// Nothing is lost by the change. This package imports only the standard
// library, so a driver author who depends on it acquires no third-party code,
// which was the point of separating it. The checker that consumes recorded
// histories with a third-party linearizability checker lives in the
// development module, which is never released.
//
// See the module and registry layout and the fuzzing programme.
package kvtest
