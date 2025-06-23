package compress

import (
	"encoding/binary"
	"errors"
	"slices"

	"github.com/klauspost/compress/zstd"

	"github.com/iqhive/iqkvs/codec"
)

// zstdTransform compresses with zstd.
type zstdTransform struct {
	encoder *zstd.Encoder
	decoder *zstd.Decoder
	limit   int
}

// Zstd returns a transform that compresses with zstd.
//
// The encoder and the decoder are built once and shared by every call, because
// both are safe for concurrent use through EncodeAll and DecodeAll and building
// one per value would cost more than the compression saves.
//
// The decoder is given the caller's limit as its memory bound as well, so a
// value that lies about its size is refused by the library on the way through
// rather than only by the check below: the header's claim and what the stream
// actually produces are two different numbers, and a bomb is free to state the
// first honestly and exceed it. A limit below [zstdLeastRoom] is given as that
// instead, for the reason it gives, and the transform holds what the decoder
// produces to the limit itself.
func Zstd(opts ...Option) (codec.Transform, error) {
	o := optionsFrom(opts)
	limit := o.limit()

	level := zstd.SpeedDefault
	if o.Level != 0 {
		level = zstd.EncoderLevelFromZstd(o.Level)
	}
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(level), zstd.WithEncoderConcurrency(1), zstd.WithZeroFrames(true))
	if err != nil {
		return nil, invalid("the zstd encoder refused this configuration: " + err.Error())
	}
	decoder, err := zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxMemory(uint64(max(limit, zstdLeastRoom))),
	)
	if err != nil {
		return nil, invalid("the zstd decoder refused this configuration: " + err.Error())
	}
	return zstdTransform{encoder: encoder, decoder: decoder, limit: limit}, nil
}

// Apply appends the compressed form of src to dst.
//
// A value larger than the limit is refused with codec.ErrTooLarge, because
// Reverse would refuse it on every read: a store would hold a value nobody can
// read back.
func (t zstdTransform) Apply(dst, src []byte) ([]byte, error) {
	if err := codec.CheckDecodedSize(len(src), t.limit); err != nil {
		return dst, err
	}
	return t.encoder.EncodeAll(src, dst), nil
}

// zstdLeastRoom is the least the decoder is allowed, whatever the limit.
//
// The decoder takes its memory bound as the largest window it accepts, and it
// makes a frame in a single segment a window of its stated size or 1 KiB,
// whichever is more. The encoder writes a value of 1 KiB or less in a frame
// that is not a single segment, with a window of the next power of two past
// the value's size and no less than 1 KiB. So a value of 1 KiB has a window of
// 2 KiB, and under a limit below that the decoder refused values within it,
// and under a limit below 1 KiB every value. The transform holds the frames to
// the limit whatever the decoder is allowed: a frame's stated size before the
// decoder reads it, and what the frames produce after.
const zstdLeastRoom = 2 << 10

// Reverse appends the decompressed form of src to dst.
//
// The size the frame claims is checked before anything is allocated, which is
// the bomb limit the design asks for: a value claiming to expand to
// several gigabytes is refused rather than believed. A frame that claims
// nothing is still bounded, by the decoder's own memory limit.
//
// A claim under the limit is checked as well, against what the frame's blocks
// could produce, because the decoder makes room for the whole of a frame's
// claim before it decodes the first block: thirteen bytes claiming a gigabyte
// were allocated a gigabyte before this check. [zstdOverclaims] says how.
//
// A value of several frames is read one frame at a time, each frame the walk in
// [zstdNextFrame] finds, and the rest of the value in one call from where the
// walk stops. Given the frames together, the decoder made room for each frame
// that states its size and did not fit by allocating a buffer of what it held
// plus that size and sixteen bytes, no more, and copying into it, so that m
// frames of C bytes each allocated about C·m²/2: a hundred frames of eighteen
// bytes, each stating and producing 128 KiB, allocated 662 MB. Here the room
// for a frame's stated size is made with slices.Grow, which grows the buffer by
// a factor, and the decoder is given that room as an empty slice. Given a
// buffer that held bytes, the decoder added their number to the frame's stated
// size and held the sum to its limit, so that a value within the limit, read
// into a dst that held bytes already, could be refused as corrupt. A frame that
// states no size is given the buffer itself, and the decoder grows it as the
// frame produces; it counts only what that frame produces against its limit.
//
// The limit is held to what the frames produce between them. A value whose
// first frame header cannot be read is corrupt; past that header, the checks
// are made in this order, and the first one a value fails decides its error:
//
//  1. A value that begins with a frame stating more than the limit is refused
//     with codec.ErrTooLarge, before its blocks are looked at.
//  2. A value with a frame that states more than its blocks could produce is
//     refused as corrupt, whatever size that frame states.
//  3. Then each frame in turn. A frame that states more than is left of the
//     limit is refused with codec.ErrTooLarge, before room is made for it. The
//     decoder accepts a window no larger than the limit, or 2 KiB where the
//     limit is less, or 512 MiB, whichever is smaller, and refuses a frame
//     with a larger window before it reads a block, which Reverse returns as
//     corrupt, whatever the frame would produce; a frame in a single segment
//     has its stated size, or 1 KiB if that is more, as its window. Room for a
//     frame's stated size is made
//     before the decoder reads the frame's header, so a frame that states its
//     size and whose header the decoder refuses, for its window, for a reserved
//     bit or for naming a dictionary other than zero, since it has none, has
//     had room made for that size, which the second check holds to what its
//     blocks could produce. A frame that states no size and produces more than
//     the limit by itself is refused with codec.ErrTooLarge, which the decoder
//     stops as it reads, at the limit or 2 KiB, whichever is more. A frame
//     that states a size, within what is left of the
//     limit, and produces more than that size is refused as corrupt. After each
//     frame, a value whose frames have produced more than the limit between
//     them is refused with codec.ErrTooLarge.
//
// Before the transform read a value a frame at a time, it gave the decoder the
// frames together, and each value the third check refuses with
// codec.ErrTooLarge was refused by the decoder and returned as corrupt.
func (t zstdTransform) Reverse(dst, src []byte) ([]byte, error) {
	var header zstd.Header
	if err := header.Decode(src); err != nil {
		return dst, corrupt("the value is not a zstd frame", err)
	}
	if header.HasFCS {
		if header.FrameContentSize > uint64(t.limit) { //nolint:gosec // the limit is positive; see New
			return dst, codec.ErrTooLarge
		}
		if err := codec.CheckDecodedSize(int(header.FrameContentSize), t.limit); err != nil { //nolint:gosec // no larger than the limit, an int, checked above
			return dst, err
		}
	}
	if zstdOverclaims(src) {
		return dst, corrupt("a zstd frame claims more content than its blocks can hold", nil)
	}

	out := dst
	for rest := src; len(rest) > 0; {
		f := zstdNextFrame(rest)
		frame := rest
		if f.end > 0 {
			frame = rest[:f.end]
		}
		rest = rest[len(frame):]
		var err error
		switch {
		case f.known:
			if f.claim > uint64(t.limit-(len(out)-len(dst))) { //nolint:gosec // the total is held to the limit below, so this is not negative
				return dst, codec.ErrTooLarge
			}
			// The claim is no more than the limit, an int, and no more than
			// the frame's blocks could produce, which zstdOverclaims has
			// checked, so adding the decoder's sixteen does not overflow.
			out = slices.Grow(out, int(f.claim)+zstdOverAlloc) //nolint:gosec // see above
			var got []byte
			if got, err = t.decoder.DecodeAll(frame, out[len(out):]); err == nil {
				out = zstdAppendRead(out, got)
			}
		default:
			out, err = t.decoder.DecodeAll(frame, out)
		}
		if err != nil {
			if !f.known && errors.Is(err, zstd.ErrDecoderSizeExceeded) {
				// The decoder's limit is the transform's, and a frame
				// that states no size meets it only by producing more.
				return dst, codec.ErrTooLarge
			}
			return dst, corrupt("the zstd frame could not be read", err)
		}
		if len(out)-len(dst) > t.limit {
			return dst, codec.ErrTooLarge
		}
	}
	return out, nil
}

// Name identifies the transform.
func (zstdTransform) Name() string { return "zstd" }

// zstdOverAlloc is what the decoder adds to the room it makes for a frame's
// stated size when it makes that room itself (compressedBlockOverAlloc in
// klauspost/compress). Room made here for a frame that states its size adds
// the same. The decoder is given that room as an empty slice, and a frame it
// begins with an empty slice it decodes straight into that slice, a compressed
// block included; there it uses copies that may write up to fifteen bytes past
// a match's end only where the room left is at least this much more than what
// is left of the frame (useSafeDecodeSync), and bounds-exact copies otherwise.
const zstdOverAlloc = 16

// zstdAppendRead returns out with got after it, where got is what the decoder
// read when it was given out's room as an empty slice. A frame that states its
// size is read into that room, since the room holds the size and the decoder
// refuses a frame that produces more, and then out is only lengthened; should
// the decoder have read into a buffer of its own, got is copied.
func zstdAppendRead(out, got []byte) []byte {
	if len(got) > 0 && cap(out) > len(out) && &got[0] == &out[:len(out)+1][len(out)] {
		return out[:len(out)+len(got)]
	}
	return append(out, got...)
}

// zstdMostPerBlock is the most one zstd block decompresses to: a block's
// maximum size is the smaller of the window and 128 KiB (RFC 8878, section
// 3.1.1.2.4), and the decoder underneath refuses a block over it.
const zstdMostPerBlock = 128 << 10

// zstdOverclaims reports whether a frame in src states a content size that its
// blocks could not produce, which is a frame the decoder would make room for in
// full and then fail on. It asks [zstdNextFrame] of each frame in turn, and
// stops where the walk does.
func zstdOverclaims(src []byte) bool {
	for len(src) > 0 {
		f := zstdNextFrame(src)
		if f.over {
			return true
		}
		if f.end == 0 {
			return false
		}
		src = src[f.end:]
	}
	return false
}

// zstdFrameFound is what [zstdNextFrame] finds of the frame at the start of a
// value.
type zstdFrameFound struct {
	// end is where the frame ends, with the skippable frames before it, or 0
	// where the walk stops before its end.
	end int
	// claim is the content size the frame states, when known is set.
	claim uint64
	known bool
	// over is whether the frame states more than its blocks could produce,
	// or than the blocks before where the walk stopped could.
	over bool
}

// zstdNextFrame walks the frame at the start of src, after any skippable
// frames before it, the way the decoder's DecodeAll does, and stops where the
// decoder would stop with an error.
//
// It adds up what the frame's blocks could produce, reading only their
// three-byte headers: a raw or run-length block produces the size its header
// states, and a compressed block at most the frame's maximum block size, the
// smaller of its window and zstdMostPerBlock, computed as the decoder computes
// it. A frame that claims more than that sum can only fail to decode, because
// the decoder refuses a frame whose output differs from its claim, so refusing
// it first refuses nothing that would have been read. Where the walk stops
// early, at a block that is cut short, of the reserved type, or larger than the
// maximum block size, all of which the decoder refuses, the frame is held to
// the blocks before it, which is all it could have produced. The walk also
// stops, with nothing over, at a value that ends before a frame's header or
// its checksum does, or at bytes that are not a frame.
func zstdNextFrame(src []byte) zstdFrameFound {
	const (
		frameMagic     = "\x28\xb5\x2f\xfd"
		skippableMagic = "\x2a\x4d\x18" // after a first byte of 0x50 to 0x5f
	)
	start := 0
	for {
		rest := src[start:]
		if len(rest) < 4 {
			return zstdFrameFound{}
		}
		if string(rest[1:4]) != skippableMagic || rest[0]&0xf0 != 0x50 {
			break
		}
		if len(rest) < 8 {
			return zstdFrameFound{}
		}
		n := binary.LittleEndian.Uint32(rest[4:8])
		if int64(n) > int64(len(rest)-8) {
			return zstdFrameFound{}
		}
		start += 8 + int(n)
	}
	src = src[start:]
	if string(src[:4]) != frameMagic || len(src) < 5 {
		return zstdFrameFound{}
	}

	// The frame header: RFC 8878, section 3.1.1.1.
	fhd := src[4]
	i := 5
	if fhd&(1<<5) == 0 { // not single-segment, so a window descriptor
		i++
	}
	i += [4]int{0, 1, 2, 4}[fhd&3] // the dictionary identifier
	fcsSize := [4]int{0, 2, 4, 8}[fhd>>6]
	if fcsSize == 0 && fhd&(1<<5) != 0 {
		fcsSize = 1
	}
	if len(src) < i+fcsSize {
		return zstdFrameFound{}
	}
	window := uint64(0)
	if fhd&(1<<5) == 0 {
		// the portable API contract: a power of two from the exponent, plus
		// eighths of it from the mantissa.
		wd := src[5]
		base := uint64(1) << (10 + wd>>3)
		window = base + base/8*uint64(wd&7)
	}
	f := zstdFrameFound{known: fcsSize > 0}
	switch fcsSize {
	case 1:
		f.claim = uint64(src[i])
	case 2:
		f.claim = uint64(binary.LittleEndian.Uint16(src[i:])) + 256
	case 4:
		f.claim = uint64(binary.LittleEndian.Uint32(src[i:]))
	case 8:
		f.claim = binary.LittleEndian.Uint64(src[i:])
	}
	i += fcsSize
	if fhd&(1<<5) != 0 {
		// A single-segment frame's window is its content size, and no
		// smaller than the decoder's minimum of 1 KiB.
		window = max(f.claim, 1<<10)
	}
	blockMax := min(window, zstdMostPerBlock)

	// The blocks: RFC 8878, section 3.1.1.2.
	var most uint64
	complete := false
	for len(src)-i >= 3 {
		header := uint32(src[i]) | uint32(src[i+1])<<8 | uint32(src[i+2])<<16
		last, kind, size := header&1 != 0, (header>>1)&3, header>>3
		i += 3
		if kind == 3 || uint64(size) > blockMax {
			// The reserved type, or a block larger than the frame
			// allows: the decoder refuses either.
			f.over = f.known && f.claim > most
			return f
		}
		content := int(size)
		if kind == 1 { // run-length: one byte, repeated
			content = 1
		}
		if len(src)-i < content {
			f.over = f.known && f.claim > most
			return f
		}
		i += content
		switch kind {
		case 2:
			// compressed
			most += blockMax
		default:
			most += uint64(size)
		}
		if last {
			complete = true
			break
		}
	}
	if f.known && f.claim > most {
		f.over = true
		return f
	}
	if !complete {
		return f
	}
	if fhd&(1<<2) != 0 { // a content checksum
		i += 4
	}
	if i > len(src) {
		return f
	}
	f.end = start + i
	return f
}
