// Package unsafeutil is the only package in this repository, outside test
// files, that is permitted to import "unsafe".
//
// # Why confinement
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
