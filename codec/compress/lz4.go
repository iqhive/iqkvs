package compress

import (
	"bytes"
	"encoding/binary"
	"io"
	"math"

	"github.com/pierrec/lz4/v4"

	"github.com/iqhive/iqkvs/codec"
)

// lz4Transform compresses with LZ4's frame format.
type lz4Transform struct {
	limit int
	level lz4.CompressionLevel
}

// LZ4 returns a transform that compresses with LZ4.
//
// The frame format rather than the block format, because a block carries no
// length and a reader of one has to be told the decompressed size by something
// else. A store holds the bytes it was given and nothing beside them, so a
// format that cannot be read on its own terms is not one this package can offer.
//
// The level is one of lz4's own [lz4.CompressionLevel] values: zero, which is
// [lz4.Fast], or [lz4.Level1] (512) to [lz4.Level9], each twice the one before.
// Any other is refused here, with [iqkvs.ErrInvalidArgument], rather than by
// every write that would use it.
func LZ4(opts ...Option) (codec.Transform, error) {
	o := optionsFrom(opts)
	// CompressionLevel is a uint32, so a level outside that range is refused
	// before the conversion rather than truncated into it: 1<<32 + 512 would
	// otherwise become Level1, a level the caller never asked for. The bound
	// is taken in int64 so that it compiles where int is 32 bits.
	if o.Level < 0 || int64(o.Level) > math.MaxUint32 {
		return nil, invalid("lz4 has no such compression level")
	}
	level := lz4.CompressionLevel(o.Level)
	// lz4 knows its levels only when a writer is given one, so a writer is
	// asked now, once, instead of the first write finding out.
	if err := lz4.NewWriter(io.Discard).Apply(lz4.CompressionLevelOption(level)); err != nil {
		return nil, invalid("lz4 has no such compression level: " + err.Error())
	}
	return lz4Transform{limit: o.limit(), level: level}, nil
}

// Apply appends the compressed form of src to dst.
//
// A value larger than the limit is refused with codec.ErrTooLarge, because
// Reverse would refuse it on every read: a store would hold a value nobody can
// read back.
func (t lz4Transform) Apply(dst, src []byte) ([]byte, error) {
	if err := codec.CheckDecodedSize(len(src), t.limit); err != nil {
		return dst, err
	}
	out := bytes.NewBuffer(dst)
	w := lz4.NewWriter(out)
	// LZ4 has already had this level accepted by a writer, so a refusal here
	// is not expected; it is reported rather than ignored all the same.
	if err := w.Apply(lz4.CompressionLevelOption(t.level)); err != nil {
		return dst, invalid("the LZ4 writer refused this level: " + err.Error())
	}
	if _, err := w.Write(src); err != nil {
		return dst, invalid("the LZ4 writer failed: " + err.Error())
	}
	if err := w.Close(); err != nil {
		return dst, invalid("the LZ4 frame could not be finished: " + err.Error())
	}
	return out.Bytes(), nil
}

// Reverse appends the decompressed form of src to dst.
//
// An LZ4 frame states no decompressed size that can be trusted before the
// stream is read, so the limit is enforced while reading rather than before:
// one byte more than the limit is read, and a value that produced it is refused.
// Reading to the end and measuring afterwards is what a bomb is written for.
//
// Two more things are done around the reader underneath. The value is walked
// first, by [lz4Whole], because that reader treats a stream that stops between
// blocks as finished: a value cut short after its header read back as empty,
// and one cut after a block's length as whatever came before it. And the reader
// is reset when the reversal is done, refused or not. It takes two buffers of
// the frame's block size from pools of its own, up to 4 MiB each or 8 MiB for
// the legacy format, and gives them back only when a frame reads to its end,
// so until it was reset a frame that failed to read cost those megabytes every
// time.
func (t lz4Transform) Reverse(dst, src []byte) ([]byte, error) {
	if err := lz4Whole(src); err != nil {
		return dst, err
	}
	// The released reader consumes one frame. Walk and reset between frames so
	// that concatenated input retains the same bounded decoding contract.
	zr := lz4.NewReader(nil)
	defer zr.Reset(nil)
	out := bytes.NewBuffer(dst)
	var total int64
	for len(src) > 0 {
		length, err := lz4FirstFrame(src)
		if err != nil {
			return dst, err
		}
		zr.Reset(bytes.NewReader(src[:length]))
		n, err := out.ReadFrom(io.LimitReader(zr, int64(t.limit)-total+1))
		zr.Reset(nil)
		total += n
		if err != nil {
			return dst, corrupt("the LZ4 frame could not be read", err)
		}
		if total > int64(t.limit) {
			return dst, codec.ErrTooLarge
		}
		src = src[length:]
	}
	return out.Bytes(), nil
}

// Name identifies the transform.
func (lz4Transform) Name() string { return "lz4" }

// lz4Whole reports, as corrupt data, a value that is not whole LZ4 frames: one
// that is empty, or stops inside a frame's header, a block or its checksum, or
// before the end mark that closes a frame. It reads headers and block lengths
// only, and walks what the reader underneath will read: frames in sequence,
// skippable frames among them, and a legacy frame, which has no end mark, left
// to the reader from where it begins.
//
// Like that reader, it takes a frame header to be the flags, the block size,
// the content size if the flags say there is one, and the header checksum; a
// dictionary identifier is not read, by it or by the reader.
func lz4Whole(src []byte) error {
	if len(src) == 0 {
		return corrupt("the LZ4 value stops before its frame does", nil)
	}
	for len(src) > 0 {
		n, err := lz4FirstFrame(src)
		if err != nil {
			return err
		}
		src = src[n:]
	}
	return nil
}

// lz4FirstFrame bounds one frame without trusting any decompressed-size claim.
func lz4FirstFrame(src []byte) (int, error) {
	const frameMagic = 0x184d2204
	const legacyMagic = 0x184c2102
	const skippableMagic = 0x184d2a50 >> 8
	cut := corrupt("the LZ4 value stops before its frame does", nil)
	if len(src) < 4 {
		return 0, cut
	}
	switch magic := binary.LittleEndian.Uint32(src); {
	case magic == legacyMagic:
		return len(src), nil
	case magic>>8 == skippableMagic:
		if len(src) < 8 {
			return 0, cut
		}
		n := binary.LittleEndian.Uint32(src[4:8])
		if int64(n) > int64(len(src)-8) {
			return 0, cut
		}
		return 8 + int(n), nil
	case magic == frameMagic:
		if len(src) < 7 {
			return 0, cut
		}
		flags := src[4]
		i := 7
		if flags&0x08 != 0 {
			i += 8
		}
		for {
			if len(src)-i < 4 {
				return 0, cut
			}
			length := binary.LittleEndian.Uint32(src[i:])
			i += 4
			if length == 0 {
				break
			}
			n := int64(length & 0x7fffffff)
			if flags&0x10 != 0 {
				n += 4
			}
			if n > int64(len(src)-i) {
				return 0, cut
			}
			i += int(n)
		}
		if flags&0x04 != 0 {
			i += 4
		}
		if i > len(src) {
			return 0, cut
		}
		return i, nil
	default:
		return 0, corrupt("the value is not an LZ4 frame", nil)
	}
}
