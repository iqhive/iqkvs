package hash

// byteSource is the set of key shapes every hasher in this package accepts.
//
// The engines depend on String(s) equalling Bytes([]byte(s)), and the surest
// way to guarantee that is to have one implementation rather than two: each
// algorithm is written once against this constraint and instantiated twice, so
// the string path and the byte path cannot drift apart as the code is edited.
// The obvious alternative, having String convert its argument and call the byte
// path, would allocate and copy the key on the hot path of every lookup.
type byteSource interface {
	~string | ~[]byte
}

// readLE32 returns the little-endian 32-bit word at offset i.
//
// The published hash functions in this package are all defined over
// little-endian reads, so a big-endian machine must byte-swap rather than load
// natively, or it would produce different digests from the same key and break
// every published test vector. Assembling the word from bytes is how that is
// expressed portably: the compiler recognises the pattern and emits a single
// unaligned load plus, where needed, one byte swap, so the portable spelling
// costs nothing against a cast and keeps this package clear of unsafe.
func readLE32[T byteSource](d T, i int) uint32 {
	return uint32(d[i]) | uint32(d[i+1])<<8 | uint32(d[i+2])<<16 | uint32(d[i+3])<<24
}

// readLE64 returns the little-endian 64-bit word at offset i. See readLE32 for
// why the word is assembled from bytes rather than cast.
func readLE64[T byteSource](d T, i int) uint64 {
	return uint64(d[i]) | uint64(d[i+1])<<8 | uint64(d[i+2])<<16 | uint64(d[i+3])<<24 |
		uint64(d[i+4])<<32 | uint64(d[i+5])<<40 | uint64(d[i+6])<<48 | uint64(d[i+7])<<56
}
