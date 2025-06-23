package compress

import (
	"encoding/binary"
	"slices"

	strictsnappy "github.com/golang/snappy"
	"github.com/klauspost/compress/snappy"

	"github.com/iqhive/iqkvs/codec"
)

// snappyTransform compresses with snappy.
type snappyTransform struct{ limit int }

// Snappy returns a transform that compresses with snappy.
//
// Snappy has one level, so [WithLevel] is refused rather than ignored: a
// configuration that has no effect is worse than one that is rejected, because
// the caller believes they asked for something.
//
// It reads the standard Snappy block format, which is what it writes. A block
// using the S2 format's extension to it, a copy that repeats the previous
// offset, is refused as corrupt, because with that extension a few bytes can
// describe megabytes and the claim a value makes could not be held to its
// bytes; the package documentation says why that matters.
func Snappy(opts ...Option) (codec.Transform, error) {
	o := optionsFrom(opts)
	if o.Level != 0 {
		return nil, invalid("snappy has one compression level, so WithLevel cannot be honoured")
	}
	return snappyTransform{limit: o.limit()}, nil
}

// Apply appends the compressed form of src to dst.
//
// A value larger than the limit is refused with codec.ErrTooLarge, because
// Reverse would refuse it on every read: a store would hold a value nobody can
// read back. So is one larger than snappy can state, which is 4 GiB less a
// byte; the room made for it would be negative, and making it would panic.
func (t snappyTransform) Apply(dst, src []byte) ([]byte, error) {
	if err := codec.CheckDecodedSize(len(src), t.limit); err != nil {
		return dst, err
	}
	n := snappy.MaxEncodedLen(len(src))
	if n < 0 {
		return dst, codec.ErrTooLarge
	}
	return appendWith(dst, n, func(into []byte) ([]byte, error) {
		return snappy.Encode(into, src), nil
	})
}

// Reverse appends the decompressed form of src to dst.
//
// Snappy states the decompressed length in its header, and the room for it is
// made before a byte is decompressed, so the claim is checked twice first:
// against the limit, and against what the bytes after the header could expand
// to. The most any standard Snappy element produces for its size is a
// three-byte copy of sixty-four bytes, so a value that claims more than
// sixty-four bytes for every three it carries claims what it cannot hold, and
// is corrupt. Six bytes claiming a gigabyte were allocated a gigabyte before
// the second check.
//
// The value is read as standard Snappy, which is what Apply writes. The S2
// format's one extension to it, a copy that repeats the previous offset, is
// refused as corrupt: with it five bytes can describe sixteen megabytes, and
// the check above would hold nothing.
func (t snappyTransform) Reverse(dst, src []byte) ([]byte, error) {
	size, err := snappy.DecodedLen(src)
	if err != nil {
		return dst, corrupt("the value is not snappy-compressed", err)
	}
	if cerr := codec.CheckDecodedSize(size, t.limit); cerr != nil {
		return dst, cerr
	}
	// DecodedLen has read the header, so it is a varint of one to five bytes.
	_, header := binary.Uvarint(src)
	if int64(size)*3 > int64(len(src)-header)*snappyMostPerThreeBytes {
		return dst, corrupt("the snappy value claims to expand to more than its bytes can", nil)
	}

	return appendWith(dst, size, func(into []byte) ([]byte, error) {
		out, derr := strictsnappy.Decode(into, src)
		if derr != nil {
			return nil, corrupt("the snappy value could not be read", derr)
		}
		return out, nil
	})
}

// snappyMostPerThreeBytes is the most output standard Snappy produces from
// three bytes of elements: a copy with a two-byte offset, three bytes long,
// copies at most sixty-four. A literal produces no more than it carries, a copy
// with a one-byte offset at most eleven from two bytes, and one with a
// four-byte offset at most sixty-four from five.
const snappyMostPerThreeBytes = 64

// Name identifies the transform.
func (snappyTransform) Name() string { return "snappy" }

// appendWith runs a library that writes into a destination slice, and returns
// the caller's buffer extended by what it wrote.
//
// It is what lets a transform write into a caller's buffer rather than into one
// of its own: these libraries take a slice and fill it rather than appending,
// so the room is made at the end of the caller's buffer, the library is given
// exactly that room, and the length is corrected by what it used. The buffer
// grows only when the caller's has no room, which is what keeps a caller who
// reuses one free of allocation, and the grown slice is what is returned,
// because a caller writing through a slice header that was reallocated
// underneath them would see none of the work.
func appendWith(dst []byte, n int, write func(into []byte) ([]byte, error)) ([]byte, error) {
	start := len(dst)
	grown := slices.Grow(dst, n)[:start+n]
	out, err := write(grown[start : start+n : start+n])
	if err != nil {
		return dst, err
	}
	return grown[:start+len(out)], nil
}
