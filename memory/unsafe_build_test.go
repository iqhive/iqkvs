//go:build iqkvs_unsafe && !iqkvs_safe

package memory_test

// unsafeBuild reports whether zero-copy conversions are compiled in, so that
// the allocation assertions can state what the unsafe build actually buys.
const unsafeBuild = true
