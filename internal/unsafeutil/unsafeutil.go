// Package unsafeutil is the only package in this repository, outside test
// files, that is permitted to import "unsafe".
//
// # Why confinement
//
// Zero-copy conversion between strings and byte slices is the most tempting use
// of unsafe in a storage library and the easiest place for a memory-safety bug
// to hide behind a benchmark win. Confining it to one package makes the whole
// of the project's unsafe surface reviewable in a single sitting, and lets the
// rule be enforced mechanically rather than remembered: dev/tools/cmd/unsafecheck
// walks every file in the repository, including build-tagged ones that a
// tag-filtered analysis would skip, and rejects an import of "unsafe" anywhere
// else, along with //go:linkname and the reflect header types.
//
// Every exported function here states the invariant its safety depends on. If
// you cannot state the invariant, the function does not belong here.
//
// # Which implementation is compiled
//
// Both implementations always compile and both always run under the race
// detector and under pointer checking.
//
//   - Copying is the default. Criterion 1 requires a measured headline
//     benefit before zero-copy can be the default.
//   - Building with the tag iqkvs_unsafe selects the zero-copy implementation.
//   - Building with the tag iqkvs_safe forces the copying implementation even
//     when iqkvs_unsafe is also set, so that a consumer can always opt out of
//     unsafe regardless of what the default becomes.
//
// Because the two implementations differ in whether the result aliases its
// input, the contracts below are written to be true of both. Code that relies
// on aliasing, or on its absence, is relying on a build tag and is wrong.
package unsafeutil
