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
// The hash functions in this package are all defined over little-endian reads,
// so a big-endian machine must byte-swap rather than load natively, or it would
// produce different digests from the same key and break every pinned test
// vector. Assembling the word from bytes is how that is expressed portably: the
// compiler recognises the pattern and emits a single unaligned load plus, where
// needed, one byte swap, so the portable spelling costs nothing against a cast
// and keeps this package clear of unsafe.
//
// The word is sliced out first, and that is what makes the read cheap. Indexed
// straight out of the key at i, i+1 and onwards, each byte is a separate bounds
// check, because the compiler proves each index on its own, so a four-byte read
// costs four compares and branches around its one load. Slicing costs one
// check, and the constant indexes into the slice then need none. The spelling
// is the one github.com/iqhive/iqhash uses for its own reads, and the word read
// is the same either way, so no digest in this package depends on the choice.
func readLE32[T byteSource](d T, i int) uint32 {
	b := d[i : i+4]
	return uint32(b[0]) | uint32(b[1])<<8 | uint32(b[2])<<16 | uint32(b[3])<<24
}

// readLE64 returns the little-endian 64-bit word at offset i. See readLE32 for
// why the word is assembled from bytes rather than cast, and why it is sliced
// out before it is assembled.
func readLE64[T byteSource](d T, i int) uint64 {
	b := d[i : i+8]
	return uint64(b[0]) | uint64(b[1])<<8 | uint64(b[2])<<16 | uint64(b[3])<<24 |
		uint64(b[4])<<32 | uint64(b[5])<<40 | uint64(b[6])<<48 | uint64(b[7])<<56
}
