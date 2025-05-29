// Package compress carries stored values through a compressor.
//
// A value transformer in this library is a [codec.Transform], which turns bytes
// into other bytes, and [codec.Chain] puts one in front of any codec. This
// package is three of them, zstd, snappy and LZ4, and nothing else: which
// values are worth compressing, and at what level, is a caller's decision that
// depends on their data.
//
// # What compression costs a store
//
// The backend can no longer read what it holds. A typed store built on a
// chained codec therefore loses counters, value comparison, borrowed reads and
// images, which the codec contract records and the descriptor says: a caller reads the
// store rather than reasoning about the codec they passed. Nothing here is an
// identity codec, however small a value is or however little a transform
// changes it.
//
// # The bomb limit
//
// A compressed value names the size it expands to, and a decompressor that
// believes it will allocate whatever it is told to. Every transform here
// refuses a claimed size over its limit before allocating anything, through
// [codec.CheckDecodedSize], and refuses a value that expands past the limit
// while it is being read. The default is [codec.MaxDecodedSize]; a caller who
// knows their values are smaller says so with [WithMaxDecoded] and gets a
// tighter refusal.
//
// This is the reason a compressing store is not simply a faster store: a value
// written by something else, or damaged, arrives as an instruction to allocate,
// and the only safe answer is a number the caller chose.
//
// The limit holds on the way in as well. Apply refuses a value larger than the
// limit with codec.ErrTooLarge, as Reverse would on every read of it, so that a
// store never holds a value its own reader refuses; before, such a value was
// written and then refused each time it was read. Every value within the limit
// is read back, whatever the limit.
//
// The limit is not the only check. Snappy and zstd make room for the whole of a
// value's claimed size before they decompress a byte, so a claim under the
// limit is held as well to what the bytes after it could produce: sixty-four
// bytes for every three of standard Snappy, and at most 128 KiB for each zstd
// block. A value that claims more is corrupt and is refused before anything is
// allocated for it; before this check, six bytes of snappy or thirteen of zstd
// could claim, and be allocated, most of a gigabyte.
//
// A zstd value of several frames is read one frame at a time. The decoder,
// given the frames together, made room for each frame that states its size and
// did not fit by copying what it held into a new buffer only that much and
// sixteen bytes larger, so that a hundred honest frames of eighteen bytes each,
// stating 128 KiB, were allocated 662 MB; the room for each is now grown by a
// factor, and given to the decoder as an empty slice, since the decoder, given
// a dst that held bytes, counted them with the frame's stated size against the
// limit and refused as corrupt a value within it. The limit is held to what the
// frames produce between them. Three shapes are refused with codec.ErrTooLarge
// that the transform, giving the decoder the frames together, returned as
// corrupt: a frame after the first, or behind a skippable frame, that states
// more than is left of the limit and no more than its blocks could produce; a
// frame that states no size, whose window the decoder accepts, and that
// produces more than the limit by itself; and frames the decoder reads, one at
// a time, whose total passes the limit. The decoder accepts a window no larger
// than the limit, or 2 KiB where the limit is less, or 512 MiB, whichever is
// smaller, and refuses a frame with a larger window before it reads a block,
// which the transform returns as corrupt, whatever the frame would produce; a
// frame in a single segment has its stated size, or 1 KiB if that is more, as
// its window. The 2 KiB is the largest window the encoder gives a value of 1
// KiB or less, and without it a limit below 2 KiB refused values within it. A frame that states
// a size within what is left of the limit and produces more than that size is
// corrupt. A value with more than one of these faults gets the error of the
// check the transform makes first: after holding the first frame's stated size
// to the limit, it holds the frames' stated sizes to their blocks, and only
// then reads the frames in turn, holding each one's stated size to what is
// left of the limit before the decoder reads its header, so that a later frame
// with too wide a window that states more than is left is too large rather
// than corrupt.
//
// LZ4's reader acts on no content size a frame states, but it takes two
// buffers of the block size a frame states from pools of its own before it
// reads a block, up to 4 MiB each or 8 MiB for the legacy format, however
// little the frame holds. They are returned after every reversal, refused or
// not, so that the next reversal can take them from the pools rather than
// allocate them, as it must when the collector has emptied the pools; before,
// a frame that failed to read kept them, and cost them again the next time. A
// value that is empty, or stops inside a frame or before a frame's end mark, is
// refused as corrupt before the reader sees it, since the reader took a stream
// that stopped between blocks as finished and read a truncated value back,
// without an error, as empty or as whatever came before the cut. A frame in
// the legacy format is the exception: it has no end mark, so it is left to the
// reader, and one cut after a block's length or between blocks still reads
// back, without an error, as whatever came before the cut.
package compress
