//go:build !iqkvs_unsafe || iqkvs_safe

package unsafeutil

import "slices"

// Unsafe reports whether this build uses zero-copy conversions. It exists so
// that tests and diagnostics can state which implementation they exercised
// rather than infer it.
const Unsafe = false

// String returns the bytes of b as a string.
//
// The caller must not mutate b afterwards if it retains the result. That is a
// contract of this function, not an observation about the implementation: this
// build copies, but the zero-copy build does not, and code that depends on the
// difference is depending on a build tag.
//
// The empty slice and the nil slice both yield the empty string.
func String(b []byte) string {
	return string(b)
}

// Bytes returns the bytes of s.
//
// The caller must not mutate the result. In the zero-copy build it aliases the
// string's backing array, and strings are immutable in Go: writing through the
// result would break every other holder of that string, including interned
// constants. This build returns a copy, which makes such a mutation invisible
// rather than safe.
//
// The capacity is clamped to the length even though this build owns the copy,
// so that appending reallocates in both builds. Without the clamp a caller
// could append into spare capacity here and silently corrupt a string in the
// zero-copy build, which is precisely the kind of difference the two
// implementations must not have.
//
// The empty string yields a non-nil empty slice.
func Bytes(s string) []byte {
	if len(s) == 0 {
		return []byte{}
	}
	b := []byte(s)
	return slices.Clip(b)
}
