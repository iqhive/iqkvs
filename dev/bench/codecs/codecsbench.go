// Package codecsbench holds the cells of codec comparison.
//
// criterion 6 is what shape a codec's interface takes. Candidate (a)
// appends into a buffer the caller owns, Encode(dst []byte, v T) ([]byte,
// error); candidate (b) returns a new slice, Marshal(v) ([]byte, error). The
// design's selection criterion is allocations per operation with buffer
// reuse, for JSON, msgpack and protobuf, at 100 B and 10 KiB.
//
// The cells are here rather than in the cells package because two of the three
// encodings are third-party and therefore modules of their own, and the
// development module is the only one that may import them. A suite registered
// before those modules existed would have claimed the identifier while
// measuring one arm of three.
//
// # What each arm is
//
// The append arm is the codec this repository ships for that encoding, called
// with a buffer that is already large enough and reused between iterations.
// The marshal arm is the same library's own Marshal and Unmarshal, reached
// through codec.FromMarshaler, which is the adapter criterion 6's candidate (a)
// ships so that a codec written in the other shape is still usable.
//
// The adapter is on that arm deliberately, and it costs it one copy into a
// buffer that already has room. That copy is not an allocation, so the
// criterion, which is allocations, is unchanged by it, and what the comparison
// then shows is the two shapes as this library would offer them rather than one
// shape as it would be in a library that had chosen it.
//
// # What the value is
//
// One string, of the size the cell names, holding characters no encoding here
// escapes or treats specially. A value with more shape to it would charge both
// arms the same extra work for walking it, which is the encoder's cost rather
// than the interface's, and would leave the difference these cells exist to
// measure sitting underneath a larger number.
//
// The size is the value's. Each encoding adds a header of its own, a dozen
// bytes at most, so the bytes column differs slightly between encodings and the
// cells do not claim otherwise.
//
// # What is not here
//
// Decoding. The criterion is a property of the encode path, because it is the
// only one of the two a caller can hand a buffer to: a decode returns a value,
// and where that value holds memory it is the value's rather than a buffer the
// caller could have lent. A suite that measured both would double its cells and
// compute the same criterion.
package codecsbench
