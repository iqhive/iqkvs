//go:build !iqkvs_unsafe || iqkvs_safe

package memory_test

// unsafeBuild reports whether zero-copy conversions are compiled in.
const unsafeBuild = false
