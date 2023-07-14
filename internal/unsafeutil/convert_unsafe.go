//go:build iqkvs_unsafe && !iqkvs_safe

package unsafeutil

import "unsafe"

// Unsafe reports whether this build uses zero-copy conversions. It exists so
// that tests and diagnostics can state which implementation they exercised
// rather than infer it.
const Unsafe = true

// String returns the bytes of b as a string without copying.
//
// Proof of safety. unsafe.String(ptr, len) requires that the bytes at ptr are
// not modified for the lifetime of the returned string. That obligation is the
// caller's, and it is stated in this function's contract: a caller that retains
// the result must not mutate b afterwards. Inside this repository the only
// callers are the memory engines, which build a byte slice, convert it once,
// and never write to it again, because a stored value is immutable by
// construction.
//
// unsafe.SliceData on an empty slice may return an unspecified pointer, so the
// empty case is handled separately rather than relying on it.
//
// The empty slice and the nil slice both yield the empty string.
func String(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(b), len(b))
}

// Bytes returns the bytes of s without copying.
//
// Proof of safety. unsafe.Slice(ptr, len) produces a slice over the string's
// backing array. Strings are immutable in Go and their backing arrays may be
// shared with string constants in read-only memory, so writing through the
// result is undefined behaviour and may fault. The contract is therefore that
// the caller must not mutate the result, and inside this repository the only
// callers are read paths that hand the slice to a caller-supplied function
// which is likewise forbidden to mutate it.
//
// The capacity is set to the length, so appending to the result reallocates
// rather than writing past the string.
//
// The empty string yields a non-nil empty slice, matching the copying build.
func Bytes(s string) []byte {
	if len(s) == 0 {
		return []byte{}
	}
	return unsafe.Slice(unsafe.StringData(s), len(s))[:len(s):len(s)]
}
