package compress_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"maps"
	"math/rand/v2"
	"runtime"
	"runtime/metrics"
	"slices"
	"testing"

	strictsnappy "github.com/golang/snappy"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/codec/compress"
)

// claimBound is the most a reversal refused for its claim may allocate: what a
// reversal costs whatever its input, the error and the transform's own small
// state. It was a few hundred bytes when this was written, and about a
// kilobyte more under the race detector; 16 KiB is several times that and a
// sixty-fourth of a megabyte, the smallest claim refused below apart from the
// sixty-five-byte boundary case.
const claimBound = 16 << 10

// reverseBound is the most one reversal of an input of n bytes may allocate,
// refused or not, with the limit at its default: outputBound, and for LZ4
// lz4Pooled.
func reverseBound(name string, n int) uint64 {
	if name == "lz4" {
		return outputBound(name, n) + lz4Pooled
	}
	return outputBound(name, n)
}

// outputBound is what one reversal of an input of n bytes may allocate for
// the output it produces, with the limit at its default.
//
// A compressed value may legitimately expand, so the per-byte term is the
// most each format can produce from a byte of input, times what the transform
// allocates for each byte it produces. Snappy produces at most sixty-four bytes
// from three, into room made once for the claimed size, or twice under the race
// detector, whose build of slices.Grow allocates a temporary as large as the
// room it returns. A zstd block produces
// at most 128 KiB and the smallest block that can, a run-length block, is four
// bytes; an LZ4 match grows by 255 for each byte that extends it. Both of those
// write into a buffer that grows as it fills, which when this was written
// allocated 5.6 times what it ended up holding for eight megabytes of zstd
// with no size stated, and 4.5 times for LZ4, so their terms are multiplied by
// eight.
func outputBound(name string, n int) uint64 {
	u := uint64(n)
	switch name {
	case "snappy":
		if compressRaceDetector {
			return 2*22*u + claimBound
		}
		return 22*u + claimBound
	case "zstd":
		return 8*32768*u + claimBound
	default: // lz4
		return 8*255*u + claimBound
	}
}

// lz4Pooled is what LZ4's reader may allocate for its block buffers in one
// reversal: two buffers of each block size a frame can state, 64 KiB, 256 KiB,
// 1 MiB and 4 MiB, and two of the legacy format's 8 MiB.
//
// The reader takes the two buffers of a frame's block size from pools of its
// own before it reads a block, and the transform gives them back after every
// reversal, but a pool keeps what it is given only until the collector empties
// it, and a fuzzing process collects as it allocates. A reversal that finds the
// pools empty allocates the buffers, however few bytes it was given: 16 MiB
// for the ten bytes of a legacy frame cut inside its first block, the magic
// number, a block length of sixteen and two of the block's bytes.
// When this was written a frame whose block size an earlier frame of the same
// value used took that frame's buffers back, so that two hundred frames of
// 4 MiB blocks allocated one pair, and the bound allows one pair of each size;
// TestLZ4FromEmptyPoolsIsHeldToTheBound measures a value that takes all five.
// A collection during a reversal, or a move to another processor, can have a
// later frame allocate again, since a pool keeps part of what it is given for
// the processor that gave it; so FuzzCompressBomb measures a reversal over the
// bound a second time, after the first has given its buffers back, before it
// fails.
const lz4Pooled = 2 * (64<<10 + 256<<10 + 1<<20 + 4<<20 + 8<<20)

// allocatedBy reports the bytes f allocates, exactly: runtime.ReadMemStats
// flushes every processor's allocation cache before it reads.
func allocatedBy(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// snappyClaiming is a snappy header claiming size, followed by carried.
func snappyClaiming(size uint64, carried []byte) []byte {
	return append(binary.AppendUvarint(nil, size), carried...)
}

// zstdFrame is a zstd frame header with a 1 MiB window and a content size
// stated in an eight-byte field, followed by blocks.
func zstdFrame(claim uint64, blocks ...[]byte) []byte {
	b := []byte{0x28, 0xb5, 0x2f, 0xfd, 0xc0, 0x50}
	b = binary.LittleEndian.AppendUint64(b, claim)
	for _, block := range blocks {
		b = append(b, block...)
	}
	return b
}

// zstdWindowed is a zstd frame header with a 128 KiB window and a content size
// stated in four bytes, followed by blocks: a frame that a limit of 200 KiB
// does not refuse for its window before it reads a block.
func zstdWindowed(claim uint32, blocks ...[]byte) []byte {
	b := binary.LittleEndian.AppendUint32([]byte{0x28, 0xb5, 0x2f, 0xfd, 0x80, 0x38}, claim)
	return append(b, bytes.Join(blocks, nil)...)
}

// zstdNoSize is a zstd frame header with a 128 KiB window and no content size,
// followed by blocks.
func zstdNoSize(blocks ...[]byte) []byte {
	return append([]byte{0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x38}, bytes.Join(blocks, nil)...)
}

// zstdBlock is one block: its three-byte header and content.
func zstdBlock(last bool, kind, size int, content []byte) []byte {
	h := uint32(size)<<3 | uint32(kind)<<1
	if last {
		h |= 1
	}
	return append([]byte{byte(h), byte(h >> 8), byte(h >> 16)}, content...)
}

// TestAClaimTheBytesCannotHoldIsRefusedBeforeItIsMade is the defect the
// msgpack fuzz finding sent this package looking for. Snappy and zstd state
// the size a value expands to, the libraries underneath make room for all of
// it before decompressing a byte, and the only check was the limit, a gigabyte
// by default: six bytes of snappy or thirteen of zstd were allocated a
// gigabyte. A claim the bytes that follow cannot produce is now refused first.
func TestAClaimTheBytesCannotHoldIsRefusedBeforeItIsMade(t *testing.T) {
	const gigabyte = 1<<30 - 1 // under the default limit
	honest, err := zstd.NewWriter(nil, zstd.WithZeroFrames(true))
	if err != nil {
		t.Fatal(err)
	}
	emptyFrame := honest.EncodeAll(nil, nil)
	skippable := []byte{0x50, 0x2a, 0x4d, 0x18, 2, 0, 0, 0, 'h', 'i'}
	rle := zstdBlock(true, 1, 128<<10, []byte{'x'})

	cases := []struct {
		transform string
		name      string
		src       []byte
	}{
		{"snappy", "a gigabyte and nothing", snappyClaiming(gigabyte, nil)},
		{"snappy", "a gigabyte and one byte", snappyClaiming(gigabyte, []byte{0})},
		{"snappy", "a megabyte and a literal", snappyClaiming(1<<20, []byte{0x00, 'a'})},
		{"snappy", "one more than three bytes can make", snappyClaiming(65, []byte{0x02 | 63<<2, 1, 0})},
		{"zstd", "a gigabyte and no blocks", zstdFrame(gigabyte)},
		{"zstd", "a gigabyte and an empty block", zstdFrame(gigabyte, zstdBlock(true, 0, 0, nil))},
		{"zstd", "a megabyte and one run-length block", zstdFrame(1<<20, rle)},
		{"zstd", "a megabyte and one compressed block", zstdFrame(1<<20, zstdBlock(true, 2, 2, []byte{0, 0}))},
		{"zstd", "a megabyte and a reserved block", zstdFrame(1<<20, zstdBlock(true, 3, 0, nil))},
		{"zstd", "a megabyte and a cut block", zstdFrame(1<<20, zstdBlock(true, 0, 100, []byte{1, 2}))},
		{"zstd", "a megabyte and a raw block larger than a block can be", zstdFrame(1<<20, zstdBlock(false, 0, 2<<20-1, nil))},
		{"zstd", "what a run-length block larger than a block can be says", zstdFrame(2<<20-1, zstdBlock(true, 1, 2<<20-1, []byte{'x'}))},
		{"zstd", "after an honest frame", append(append([]byte{}, emptyFrame...), zstdFrame(gigabyte, zstdBlock(true, 0, 0, nil))...)},
		{"zstd", "after a skippable frame", append(append([]byte{}, skippable...), zstdFrame(gigabyte, zstdBlock(true, 0, 0, nil))...)},
	}

	byName := map[string]transform{}
	for _, tr := range transforms() {
		byName[tr.name] = tr
	}
	for _, c := range cases {
		t.Run(c.transform+" "+c.name, func(t *testing.T) {
			built, err := byName[c.transform].build()
			if err != nil {
				t.Fatal(err)
			}
			var got []byte
			grew := allocatedBy(func() { got, err = built.Reverse(nil, c.src) })
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("%d bytes were reversed into %d with err=%v", len(c.src), len(got), err)
			}
			if grew > claimBound {
				t.Errorf("refusing %d bytes allocated %d, over %d", len(c.src), grew, claimBound)
			}
		})
	}
}

// TestTheClaimChecksRefuseNothingTheLibrariesRead is the other side. Each
// check refuses only what cannot decode: a snappy value the strict decoder
// reads, and a zstd value the zstd decoder reads, must still be read. The
// values are honest encodings of several shapes and sizes, joined and wrapped
// the ways the formats allow, and single-byte corruptions of them, whose
// verdict the libraries decide and the checks must agree with where the
// library reads the result.
//
// A zstd value is also read a frame at a time, from where the transform's own
// walk finds each frame to end, rather than whole by the decoder, so for zstd
// the verdicts must agree both ways: a value the decoder refuses when given it
// whole must be refused too. The values for that include the frames of every
// short value joined, the same frames with a skippable frame between each two,
// and the joined frames followed by one to four bytes that are not a frame.
//
// The libraries are asked with a limit of 64 MiB, and the zstd transform is
// built with the same limit, so that for zstd the two verdicts are reached
// under one limit: the zstd decoder's limit is its window limit too, and a
// corruption can state a window as well as a size. A corruption can make a
// value state gigabytes, and neither library holds a claim to its input: the
// strict snappy decoder makes room for a claim of up to 4 GiB, and a zstd
// decoder with no limit given has one of 64 GiB. Without the limit, this
// test's resident peak was 1.1 to 1.2 GB in three runs, and 1.7 to 3.7 GB in
// three under the race detector. With it, the peak was 0.25 to 0.38 GB in six
// runs, and 1.0 to 1.65 GB in six under the race detector, so that under the
// race detector the two ranges nearly meet. The values are taken in the order
// of their names, so that each run makes the same corruptions; the six runs
// with the limit read the same number of values each, and still the highest
// peak was 1.5 times the lowest, and 1.6 times under the race detector.
func TestTheClaimChecksRefuseNothingTheLibrariesRead(t *testing.T) {
	const libraryLimit = 64 << 20
	sn, err := compress.Snappy()
	if err != nil {
		t.Fatal(err)
	}
	zs, err := compress.Zstd(compress.WithMaxDecoded(libraryLimit))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(libraryLimit))
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()

	byName := values()
	encodings := make([][]byte, 0, len(byName)+2)
	for _, name := range slices.Sorted(maps.Keys(byName)) {
		encodings = append(encodings, byName[name])
	}
	encodings = append(encodings, bytes.Repeat([]byte{0}, 300<<10), bytes.Repeat([]byte("abc"), 50000))

	snappies := make([][]byte, 0, len(encodings)+1)
	zstds := make([][]byte, 0, 7*len(encodings)+2)
	for _, v := range encodings {
		s, _ := sn.Apply(nil, v)
		snappies = append(snappies, s)
		for _, level := range []zstd.EncoderLevel{zstd.SpeedFastest, zstd.SpeedBestCompression} {
			for _, opt := range [][]zstd.EOption{
				{zstd.WithEncoderLevel(level)},
				{zstd.WithEncoderLevel(level), zstd.WithEncoderCRC(false), zstd.WithSingleSegment(true)},
				{zstd.WithEncoderLevel(level), zstd.WithWindowSize(1 << 10)},
			} {
				enc, err := zstd.NewWriter(nil, append(opt, zstd.WithZeroFrames(true))...)
				if err != nil {
					t.Fatal(err)
				}
				zstds = append(zstds, enc.EncodeAll(v, nil))
			}
		}
		// A frame that states no size: the streaming writer's.
		var streamed bytes.Buffer
		w, err := zstd.NewWriter(&streamed, zstd.WithZeroFrames(true))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(v); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		zstds = append(zstds, streamed.Bytes())
	}
	// The densest standard snappy there is: one literal byte, then copies of
	// sixty-four bytes from three, which is the ratio the check is set at.
	dense := make([]byte, 0, 2+3*1000)
	dense = append(dense, 0x00, 'a')
	for range 1000 {
		dense = append(dense, 0x02|63<<2, 1, 0)
	}
	snappies = append(snappies, snappyClaiming(1+64*1000, dense))

	// Frames joined, and behind a skippable frame; and the seven frames of
	// each short value, the values() ones, which come first, joined, with a
	// skippable frame between each two, and with bytes after them.
	short := zstds[:7*len(byName)]
	joined := bytes.Join(short, nil)
	zstds = append(zstds,
		append(append([]byte{}, zstds[0]...), zstds[len(zstds)-1]...),
		append([]byte{0x5f, 0x2a, 0x4d, 0x18, 1, 0, 0, 0, 9}, zstds[1]...),
		joined,
		bytes.Join(short, []byte{0x5f, 0x2a, 0x4d, 0x18, 1, 0, 0, 0, 9}),
		append(bytes.Clone(joined), 1),
		append(bytes.Clone(joined), 1, 2),
		append(bytes.Clone(joined), 1, 2, 3),
		append(bytes.Clone(joined), 1, 2, 3, 4))

	rng := rand.New(rand.NewPCG(1, 2))
	mutate := func(b []byte) []byte {
		m := append([]byte{}, b...)
		m[rng.IntN(len(m))] ^= byte(1 + rng.IntN(255))
		return m
	}

	read := map[string]int{}
	check := func(name string, src []byte, library func([]byte) ([]byte, error), built codec.Transform) {
		t.Helper()
		want, lerr := library(src)
		if lerr != nil {
			if built == zs {
				if got, err := built.Reverse(nil, src); err == nil {
					t.Errorf("%s: %d bytes the library refuses were read as %d: %v", name, len(src), len(got), lerr)
				}
			}
			return
		}
		read[name]++
		got, err := built.Reverse(nil, src)
		if err != nil {
			t.Errorf("%s: %d bytes the library reads were refused: %v", name, len(src), err)
			return
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s: %d bytes came back as %d, not the library's %d", name, len(src), len(got), len(want))
		}
	}
	strict := func(src []byte) ([]byte, error) {
		if n, err := snappy.DecodedLen(src); err != nil || n > libraryLimit {
			return nil, errors.New("the value states more than the library is asked to make room for")
		}
		return strictsnappy.Decode(nil, src)
	}
	unchecked := func(src []byte) ([]byte, error) { return plain.DecodeAll(src, nil) }

	for _, s := range snappies {
		check("snappy", s, strict, sn)
		for range 200 {
			check("snappy corrupted", mutate(s), strict, sn)
		}
	}
	for _, z := range zstds {
		check("zstd", z, unchecked, zs)
		for range 200 {
			check("zstd corrupted", mutate(z), unchecked, zs)
		}
	}

	// The corruptions are only a test where the library reads some of them.
	for _, name := range []string{"snappy", "snappy corrupted", "zstd", "zstd corrupted"} {
		if read[name] == 0 {
			t.Errorf("the library read none of the %s values, so they tested nothing", name)
		}
	}
	t.Logf("values the libraries read: %v", read)
}

// TestAZstdValueOfManyFramesIsHeldToTheBound is a value whose every claim is
// honest and whose reversal still cost the square of its length. The decoder
// reads the frames of a value in turn into one buffer, and for a frame that
// states its size and does not fit, it allocated a buffer of what it held plus
// that size and sixteen bytes, no more, and copied what it held into it, so
// that m frames each stating C bytes allocated about C·m²/2. A hundred frames
// of eighteen bytes, each one run-length block stating and producing 128 KiB,
// allocated 662 MB against a bound of 472 MB, and four hundred allocated
// 10.5 GB. The values are those frames joined; the encoder's own frames of
// 128 KiB of zeros, seventeen bytes each, joined as any writer that appends
// frames joins them; and the encoder's frames behind a frame of 4 MiB that
// states no size, which the decoder grows into as it fills rather than making
// room for in one step.
func TestAZstdValueOfManyFramesIsHeldToTheBound(t *testing.T) {
	const size = 128 << 10
	zs, err := compress.Zstd()
	if err != nil {
		t.Fatal(err)
	}
	enc, err := zstd.NewWriter(nil, zstd.WithZeroFrames(true))
	if err != nil {
		t.Fatal(err)
	}
	written := enc.EncodeAll(make([]byte, size), nil)
	var streamed bytes.Buffer
	sw, err := zstd.NewWriter(&streamed, zstd.WithZeroFrames(true))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sw.Write(make([]byte, 4<<20)); err != nil {
		t.Fatal(err)
	}
	if err := sw.Close(); err != nil {
		t.Fatal(err)
	}
	var h zstd.Header
	if err := h.Decode(streamed.Bytes()); err != nil || h.HasFCS {
		t.Fatalf("the streamed frame is not one that states no size: HasFCS=%v, err=%v", h.HasFCS, err)
	}
	rle := zstdFrame(size, zstdBlock(true, 1, size, []byte{'x'}))

	for _, m := range []int{100, 400} {
		for _, c := range []struct {
			name string
			src  []byte
			out  int  // how many bytes the value holds
			of   byte // the one byte they all are
		}{
			{"run-length frames", bytes.Repeat(rle, m), m * size, 'x'},
			{"the encoder's frames", bytes.Repeat(written, m), m * size, 0},
			{"the encoder's frames behind one stating no size", append(bytes.Clone(streamed.Bytes()), bytes.Repeat(written, m)...), 4<<20 + m*size, 0},
		} {
			var got []byte
			grew := allocatedBy(func() { got, err = zs.Reverse(nil, c.src) })
			if err != nil || len(got) != c.out || len(bytes.Trim(got, string(c.of))) != 0 {
				t.Errorf("%d %s: %d bytes came back as %d, not %d of %q, err=%v", m, c.name, len(c.src), len(got), c.out, c.of, err)
			}
			if bound := reverseBound("zstd", len(c.src)); grew > bound {
				t.Errorf("%d %s: reversing %d bytes allocated %d, over the bound of %d", m, c.name, len(c.src), grew, bound)
			}
		}
	}
}

// TestAZstdValueIsHeldToTheLimitAcrossItsFrames holds the frames of one value
// to the limit together, now that the transform reads them one at a time and
// the decoder sees only one. The frames built here by hand have a window of 128
// KiB, which the decoder accepts under this limit, except where a case says
// otherwise; the encoder's empty frame and its frame of one byte have a window
// of 1 KiB, which it accepts as well. Each of
// these is refused as too large: a frame after the first that states more than
// is left of the limit, and no more than its blocks produce, before room is
// made for it; two frames each within the limit whose total passes it, whether
// or not the second states its size; and a frame that states no size and passes
// the limit by itself, alone or after another frame. Each of the first six
// cases was refused as corrupt before: the decoder refused them all when it was
// given the frames together, and it still refused the third shape when it was
// given one frame at a time. Two more pin that a frame stating more than is
// left is refused as too large before the decoder reads it: one that produces
// more than it states, and one with a window of 256 KiB, which the decoder
// refuses under this limit.
//
// The rest are corrupt, and pin where the too-large refusals stop. The decoder
// refuses a frame with a window of 256 KiB before it reads a block, whether it
// states no size and would produce more than the limit or states a size within
// what is left. A frame that states more than is left and more than its blocks
// could produce is refused for its blocks, which the transform checks first. A
// frame that states a size within what is left and produces more is corrupt,
// even where the decoder stops it for the limit rather than for its size.
func TestAZstdValueIsHeldToTheLimitAcrossItsFrames(t *testing.T) {
	const limit = 200 << 10
	zs, err := compress.Zstd(compress.WithMaxDecoded(limit))
	if err != nil {
		t.Fatal(err)
	}
	enc, err := zstd.NewWriter(nil, zstd.WithZeroFrames(true))
	if err != nil {
		t.Fatal(err)
	}
	rle := zstdBlock(true, 1, 128<<10, []byte{'x'})
	half := zstdWindowed(128<<10, rle)
	if got, err := zs.Reverse(nil, half); err != nil || len(got) != 128<<10 {
		t.Fatalf("one frame of 128 KiB under the limit: %d bytes, err=%v", len(got), err)
	}
	// A frame stating a megabyte that its eight blocks produce, after an
	// empty frame: the first frame states nothing past the limit, and the
	// second is refused before a megabyte is made room for.
	eight := make([][]byte, 0, 8)
	for i := range 8 {
		eight = append(eight, zstdBlock(i == 7, 1, 128<<10, []byte{'x'}))
	}
	megabyte := append(enc.EncodeAll(nil, nil), zstdWindowed(1<<20, eight...)...)
	// Frames that state no size: one of 128 KiB, and one of 256 KiB, which
	// passes the limit by itself.
	noSize := zstdNoSize(rle)
	noSizeTwice := zstdNoSize(zstdBlock(false, 1, 128<<10, []byte{'x'}), rle)
	oneByte := enc.EncodeAll([]byte{'x'}, nil)
	// Frames with a window of 256 KiB, one that states no size and one that
	// states its size in four bytes.
	wideNoSize := append([]byte{0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x40}, bytes.Join([][]byte{
		zstdBlock(false, 1, 128<<10, []byte{'x'}), zstdBlock(false, 1, 128<<10, []byte{'x'}), rle,
	}, nil)...)
	wideStating := func(claim uint32, blocks ...[]byte) []byte {
		b := binary.LittleEndian.AppendUint32([]byte{0x28, 0xb5, 0x2f, 0xfd, 0x80, 0x40}, claim)
		return append(b, bytes.Join(blocks, nil)...)
	}
	// After half, what is left of the limit is 72 KiB.
	left := uint32(limit - 128<<10)

	for _, c := range []struct {
		name  string
		src   []byte
		bound uint64
	}{
		{"a frame stating a megabyte after an empty one", megabyte, claimBound},
		{"two frames each stating 128 KiB", append(bytes.Clone(half), half...), 2 * outputBound("zstd", len(half))},
		{"a frame stating 128 KiB and one stating nothing", append(bytes.Clone(half), noSize...), 2 * outputBound("zstd", len(half))},
		{"one frame stating nothing that produces 256 KiB", noSizeTwice, outputBound("zstd", len(noSizeTwice))},
		{"an empty frame, then one stating nothing that produces 256 KiB", append(enc.EncodeAll(nil, nil), noSizeTwice...), outputBound("zstd", len(noSizeTwice))},
		{"a frame of one byte, then one stating nothing that produces 256 KiB", append(bytes.Clone(oneByte), noSizeTwice...), outputBound("zstd", len(noSizeTwice))},
		{"a frame of 128 KiB, then one stating 100 KiB that produces 128 KiB", append(bytes.Clone(half), zstdWindowed(100<<10, rle)...), 2 * outputBound("zstd", len(half))},
		{"a frame of 128 KiB, then one with a window of 256 KiB stating 100 KiB that produces it", append(bytes.Clone(half), wideStating(100<<10, zstdBlock(true, 1, 100<<10, []byte{'x'}))...), 2 * outputBound("zstd", len(half))},
	} {
		var got []byte
		grew := allocatedBy(func() { got, err = zs.Reverse(nil, c.src) })
		if !errors.Is(err, codec.ErrTooLarge) {
			t.Errorf("%s: %d bytes under a limit of %d came back as %d, err=%v", c.name, len(c.src), limit, len(got), err)
		}
		if grew > c.bound {
			t.Errorf("%s: refusing %d bytes allocated %d, over %d", c.name, len(c.src), grew, c.bound)
		}
	}

	for _, c := range []struct {
		name string
		src  []byte
	}{
		{"a frame with a window of 256 KiB stating nothing that produces 384 KiB", wideNoSize},
		{"a frame of 128 KiB, then one with a window of 256 KiB stating 64 KiB that produces it", append(bytes.Clone(half), wideStating(64<<10, zstdBlock(true, 1, 64<<10, []byte{'x'}))...)},
		{"a frame of 128 KiB, then one stating 128 KiB whose block produces one byte", append(bytes.Clone(half), zstdWindowed(128<<10, zstdBlock(true, 1, 1, []byte{'x'}))...)},
		// The decoder stops this one for the limit, which it checks first:
		// it states 128 KiB and has blocks of 100 KiB and 128 KiB.
		{"a frame stating 128 KiB that produces 228 KiB", zstdWindowed(128<<10, zstdBlock(false, 1, 100<<10, []byte{'x'}), rle)},
		{"a frame of 128 KiB, then one stating what is left that produces 128 KiB", append(bytes.Clone(half), zstdWindowed(left, rle)...)},
	} {
		var got []byte
		grew := allocatedBy(func() { got, err = zs.Reverse(nil, c.src) })
		if !errors.Is(err, iqkvs.ErrCorrupt) {
			t.Errorf("%s: %d bytes under a limit of %d came back as %d, err=%v", c.name, len(c.src), limit, len(got), err)
		}
		if bound := outputBound("zstd", len(c.src)); grew > bound {
			t.Errorf("%s: refusing %d bytes allocated %d, over %d", c.name, len(c.src), grew, bound)
		}
	}
}

// TestAZstdValueIsReadAfterWhatDstHolds reverses values within the limit into
// a dst that already holds bytes. The limit is on what a reversal produces, but
// the decoder, given a buffer that holds bytes, adds their number to a frame's
// stated size and holds the sum to its own limit, which is the transform's: a
// frame stating and producing 128 KiB under a limit of 200 KiB, reversed into a
// dst of 80 KiB, was refused as corrupt. A frame that states no size was read,
// as the decoder counts only what such a frame produces; it is here so that it
// stays read. Two frames of 128 KiB, which pass the limit together, reversed
// into the same dst, are refused as too large, where they were refused as
// corrupt, and dst comes back as it was given.
func TestAZstdValueIsReadAfterWhatDstHolds(t *testing.T) {
	const limit = 200 << 10
	zs, err := compress.Zstd(compress.WithMaxDecoded(limit))
	if err != nil {
		t.Fatal(err)
	}
	enc, err := zstd.NewWriter(nil, zstd.WithZeroFrames(true))
	if err != nil {
		t.Fatal(err)
	}
	rle := zstdBlock(true, 1, 128<<10, []byte{'x'})
	half := zstdWindowed(128<<10, rle)
	held := bytes.Repeat([]byte{'p'}, 80<<10)

	for _, c := range []struct {
		name string
		src  []byte
	}{
		{"a frame stating 128 KiB", half},
		{"an empty frame, then one stating 128 KiB", append(enc.EncodeAll(nil, nil), half...)},
		{"a frame stating nothing that produces 128 KiB", zstdNoSize(rle)},
		{"two frames stating 64 KiB", bytes.Repeat(zstdWindowed(64<<10, zstdBlock(true, 1, 64<<10, []byte{'x'})), 2)},
	} {
		// A dst with no room after what it holds, and one with room for
		// all of the value.
		for _, room := range []int{0, 1 << 20} {
			dst := append(make([]byte, 0, len(held)+room), held...)
			got, err := zs.Reverse(dst, c.src)
			if err != nil || len(got) != len(held)+128<<10 || !bytes.Equal(got[:len(held)], held) || len(bytes.Trim(got[len(held):], "x")) != 0 {
				t.Errorf("%s, into %d bytes with room for %d more: %d bytes came back as %d, err=%v", c.name, len(held), room, len(c.src), len(got), err)
			}
		}
	}

	dst := bytes.Clone(held)
	got, err := zs.Reverse(dst, append(bytes.Clone(half), half...))
	if !errors.Is(err, codec.ErrTooLarge) || len(got) != len(held) || !bytes.Equal(got, held) {
		t.Errorf("two frames stating 128 KiB each, into %d bytes: %d bytes came back, err=%v", len(held), len(got), err)
	}
}

// TestSnappyReadsStandardSnappyOnly pins what bounding snappy's claim costs.
// S2, which the library underneath also reads, adds a copy that repeats the
// previous offset and can describe sixteen megabytes in five bytes, so no
// ratio would bound a claim. Apply never writes one, and Reverse now refuses
// one as corrupt.
func TestSnappyReadsStandardSnappyOnly(t *testing.T) {
	// "ab", a copy of four from two back, and a repeat of that copy: ten bytes.
	s2 := snappyClaiming(10, []byte{0x04, 'a', 'b', 0x01, 0x02, 0x01, 0x00})
	if got, err := snappy.Decode(nil, s2); err != nil || string(got) != "ababababab" {
		t.Fatalf("the S2 block is not what this test says it is: %q, %v", got, err)
	}
	sn, err := compress.Snappy()
	if err != nil {
		t.Fatal(err)
	}
	if got, err := sn.Reverse(nil, s2); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("an S2 repeat was read as %q with err=%v", got, err)
	}
}

// overBound reports whether f allocates more than bound, and how much.
//
// It measures twice because the exact measurement is expensive.
// runtime/metrics costs a fraction of a microsecond but counts a small
// allocation when its span is refilled, so its figure may include another
// call's allocations; a call it puts over the bound is run again under
// runtime.ReadMemStats, which is exact and stops the world, and that figure
// decides.
func overBound(bound uint64, f func()) (uint64, bool) {
	allocs := []metrics.Sample{{Name: "/gc/heap/allocs:bytes"}}
	metrics.Read(allocs)
	before := allocs[0].Value.Uint64()
	f()
	metrics.Read(allocs)
	if allocs[0].Value.Uint64()-before <= bound {
		return 0, false
	}
	grew := allocatedBy(f)
	return grew, grew > bound
}
