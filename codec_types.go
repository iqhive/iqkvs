package iqkvs

// Codec converts between a Go value and the bytes a store holds.
//
// The encoding half appends to a caller-supplied buffer rather than returning a
// fresh slice. That composes with [AppendReader] and with a buffer pool, so a
// hot loop encoding and storing values need not allocate per operation, which a
// Marshal-shaped interface cannot offer however it is used.
//
// A codec must never panic on malformed input: stored bytes may be corrupt,
// may come from an older version of the program, or may have been written by
// something else entirely. Decode failures wrap [ErrCorrupt].
type Codec[T any] interface {
	// Encode appends the encoding of v to dst and returns the result. It
	// allocates only when dst lacks the capacity.
	Encode(dst []byte, v T) ([]byte, error)

	// Decode returns the value encoded in src. It must not retain src: the
	// caller may reuse the buffer, and a store may have handed over memory it
	// still owns.
	Decode(src []byte) (T, error)
}

// IdentityCodec is implemented by codecs that do not change the bytes they are
// given.
//
// It matters because a wrapper that transforms stored bytes invalidates
// operations the backend performs on those bytes: an atomic increment of
// ciphertext is nonsense, and so is a value comparison against compressed data.
// A codec that changes nothing invalidates nothing, and a typed store built on
// one keeps every capability its inner store had.
type IdentityCodec interface {
	// Identity reports that this codec passes bytes through unchanged.
	Identity() bool
}
