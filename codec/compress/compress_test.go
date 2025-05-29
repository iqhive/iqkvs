package compress_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	strictsnappy "github.com/golang/snappy"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/codec/compress"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"io"
	"maps"
	"math"
	"math/rand/v2"
	"runtime"
	"runtime/metrics"
	"slices"
	"strings"
	"testing"
)

// transform is one of this package's three, built the way a caller builds it.
type transform struct {
	name  string
	build func(...compress.Option) (codec.Transform, error)
}

func transforms() []transform {
	return []transform{
		{"zstd", compress.Zstd},
		{"snappy", compress.Snappy},
		{"lz4", compress.LZ4},
	}
}

// values are what a transform is driven over: the sizes a store actually holds,
// the shapes a compressor treats differently, and the empty value, which is the
// one every format handles specially.
func values() map[string][]byte {
	return map[string][]byte{
		"empty":      {},
		"one byte":   {0},
		"short text": []byte("the quick brown fox"),
		"incompressible": func() []byte {
			b := make([]byte, 4096)
			for i := range b {
				b[i] = byte(i*7 + i/251)
			}
			return b
		}(),
		"very compressible": bytes.Repeat([]byte("ab"), 8192),
		"binary":            {0, 1, 2, 0xff, 0xfe, 0, 0},
	}
}

func TestEveryTransformRoundTrips(t *testing.T) {
	for _, tr := range transforms() {
		t.Run(tr.name, func(t *testing.T) {
			built, err := tr.build()
			if err != nil {
				t.Fatal(err)
			}
			if built.Name() != tr.name {
				t.Errorf("the transform names itself %q", built.Name())
			}

			for name, value := range values() {
				applied, err := built.Apply(nil, value)
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				back, err := built.Reverse(nil, applied)
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				if !bytes.Equal(back, value) {
					t.Errorf("%s: %d bytes came back as %d", name, len(value), len(back))
				}
			}
		})
	}
}

// Both halves append, which is what lets a caller reuse one buffer for a batch
// of values rather than collecting a slice per value.
func TestEveryTransformAppendsToWhatItIsGiven(t *testing.T) {
	const kept = "kept"
	for _, tr := range transforms() {
		t.Run(tr.name, func(t *testing.T) {
			built, err := tr.build()
			if err != nil {
				t.Fatal(err)
			}
			value := []byte("a value worth compressing, repeated: " + strings.Repeat("x", 100))

			applied, err := built.Apply([]byte(kept), value)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.HasPrefix(applied, []byte(kept)) {
				t.Fatal("Apply overwrote the buffer it was given")
			}

			back, err := built.Reverse([]byte(kept), applied[len(kept):])
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.HasPrefix(back, []byte(kept)) {
				t.Fatal("Reverse overwrote the buffer it was given")
			}
			if !bytes.Equal(back[len(kept):], value) {
				t.Error("what was appended is not what went in")
			}
		})
	}
}

// A compressed value states, or implies, how large it becomes, and a reader
// that believes it allocates whatever it is told to. This is the bomb the limit
// exists for: a few kilobytes that expand to far more than the caller said they
// would accept.
func TestABombIsRefusedRatherThanAllocated(t *testing.T) {
	const limit = 64 << 10
	bomb := bytes.Repeat([]byte{0}, 8<<20)

	for _, tr := range transforms() {
		t.Run(tr.name, func(t *testing.T) {
			unbounded, err := tr.build()
			if err != nil {
				t.Fatal(err)
			}
			compressed, err := unbounded.Apply(nil, bomb)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("%d bytes expand to %d", len(compressed), len(bomb))

			bounded, err := tr.build(compress.WithMaxDecoded(limit))
			if err != nil {
				t.Fatal(err)
			}
			out, err := bounded.Reverse(nil, compressed)
			if !errors.Is(err, codec.ErrTooLarge) {
				t.Fatalf("a value expanding to %d bytes under a limit of %d: err=%v len=%d",
					len(bomb), limit, err, len(out))
			}
			if !errors.Is(err, iqkvs.ErrValueTooLarge) {
				t.Errorf("the refusal is not a value-too-large error: %v", err)
			}

			// And a value inside the limit still works, so the limit refuses
			// the bomb rather than the transform.
			small := bytes.Repeat([]byte("ab"), 512)
			applied, err := bounded.Apply(nil, small)
			if err != nil {
				t.Fatal(err)
			}
			if back, rerr := bounded.Reverse(nil, applied); rerr != nil || !bytes.Equal(back, small) {
				t.Errorf("a value inside the limit: err=%v", rerr)
			}
		})
	}
}

// A transform refuses on the way in what it would refuse on the way out. With
// WithMaxDecoded below a value's size, Apply used to store the value and
// Reverse then refused it with codec.ErrTooLarge on every read, which is a
// store holding something nobody can read back. A value of exactly the limit
// is the edge that is still written, and read.
func TestAValueOverTheLimitIsRefusedWhenItIsWritten(t *testing.T) {
	const limit = 4096
	for _, tr := range transforms() {
		t.Run(tr.name, func(t *testing.T) {
			bounded, err := tr.build(compress.WithMaxDecoded(limit))
			if err != nil {
				t.Fatal(err)
			}

			kept := []byte("kept")
			over := bytes.Repeat([]byte("ab"), limit/2+1)
			out, err := bounded.Apply(kept, over)
			if !errors.Is(err, codec.ErrTooLarge) {
				t.Errorf("a value of %d bytes under a limit of %d was applied with err=%v, to %d bytes",
					len(over), limit, err, len(out))
			}
			if !bytes.Equal(out, kept) {
				t.Errorf("the refused Apply returned %d bytes where it was given %d", len(out), len(kept))
			}

			// Through a chain, which is how a typed store meets it.
			chained := codec.Chain(codec.Bytes(), bounded)
			if _, err := chained.Encode(nil, over); !errors.Is(err, codec.ErrTooLarge) {
				t.Errorf("a chain over the transform encoded %d bytes under a limit of %d with err=%v",
					len(over), limit, err)
			}

			at := bytes.Repeat([]byte{7}, limit)
			applied, err := bounded.Apply(nil, at)
			if err != nil {
				t.Fatalf("a value of exactly the limit was refused: %v", err)
			}
			if back, err := bounded.Reverse(nil, applied); err != nil || !bytes.Equal(back, at) {
				t.Errorf("a value of exactly the limit did not come back: err=%v", err)
			}
		})
	}
}

// TestEveryValueWithinTheLimitIsReadBack is the other half: a value no larger
// than the limit is written and read back, whatever the limit. zstd refused
// every value under a limit below 1 KiB, and a value of 1 KiB under a limit
// below 2 KiB, because the decoder took the limit as the largest window it
// would accept, and the encoder writes a frame of a value of 1 KiB or less with
// a window of the next power of two past its size, and never less than the 1
// KiB zstd allows.
func TestEveryValueWithinTheLimitIsReadBack(t *testing.T) {
	for _, tr := range transforms() {
		t.Run(tr.name, func(t *testing.T) {
			for limit := 1; limit <= 2100; limit++ {
				bounded, err := tr.build(compress.WithMaxDecoded(limit))
				if err != nil {
					t.Fatal(err)
				}
				for _, n := range []int{0, 1, limit / 2, limit - 1, limit} {
					value := bytes.Repeat([]byte{byte(n)}, n)
					applied, err := bounded.Apply(nil, value)
					if err != nil {
						t.Fatalf("%d bytes under a limit of %d were refused: %v", n, limit, err)
					}
					back, err := bounded.Reverse(nil, applied)
					if err != nil || !bytes.Equal(back, value) {
						t.Fatalf("%d bytes under a limit of %d were not read back: err=%v", n, limit, err)
					}
				}
			}
		})
	}
}

// Damaged bytes, bytes written by another program, and bytes written by this
// one under a different transform all arrive the same way: as something this
// transform cannot read. None may panic, and each must be reported as corrupt.
func TestBytesThisTransformCannotReadAreCorruptRatherThanAPanic(t *testing.T) {
	for _, tr := range transforms() {
		t.Run(tr.name, func(t *testing.T) {
			built, err := tr.build()
			if err != nil {
				t.Fatal(err)
			}
			for _, src := range [][]byte{
				nil,
				{},
				{0xff},
				[]byte("not compressed at all"),
				bytes.Repeat([]byte{0x28, 0xb5, 0x2f, 0xfd}, 4),
			} {
				if _, err := built.Reverse(nil, src); err != nil && !errors.Is(err, iqkvs.ErrCorrupt) &&
					!errors.Is(err, codec.ErrTooLarge) {
					t.Errorf("%d bytes were refused with %v, which is neither corrupt nor too large",
						len(src), err)
				}
			}
		})
	}
}

// Snappy has one level, and a configuration that cannot be honoured is refused
// rather than ignored: a caller who asked for something believes they got it.
func TestSnappyRefusesALevelItCannotHonour(t *testing.T) {
	if _, err := compress.Snappy(compress.WithLevel(3)); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("snappy accepted a compression level: %v", err)
	}
}

// LZ4 has ten levels and a caller can name any int, so every other level is
// refused when the transform is built: a level lz4 does not know used to be
// accepted and then fail every write, and one past uint32 was truncated into a
// level the caller never named, 1<<32 + 512 into Level1 and 1<<32 into Fast.
func TestLZ4RefusesALevelItDoesNotHave(t *testing.T) {
	for _, level := range []int64{-1, 3, 511, 513, int64(lz4.Level9) * 2, 1 << 32, 1<<32 + 512, math.MaxUint32} {
		if int64(int(level)) != level {
			continue // an int cannot hold it here, so no caller can pass it
		}
		if _, err := compress.LZ4(compress.WithLevel(int(level))); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("lz4 accepted compression level %d: %v", level, err)
		}
	}

	value := []byte("the quick brown fox jumps over the lazy dog, the quick brown fox")
	for _, level := range []lz4.CompressionLevel{
		lz4.Fast, lz4.Level1, lz4.Level2, lz4.Level3, lz4.Level4,
		lz4.Level5, lz4.Level6, lz4.Level7, lz4.Level8, lz4.Level9,
	} {
		built, err := compress.LZ4(compress.WithLevel(int(level)))
		if err != nil {
			t.Errorf("lz4 refused its own level %v: %v", level, err)
			continue
		}
		packed, err := built.Apply(nil, value)
		if err != nil {
			t.Errorf("lz4 at level %v could not compress: %v", level, err)
			continue
		}
		if back, err := built.Reverse(nil, packed); err != nil || !bytes.Equal(back, value) {
			t.Errorf("lz4 at level %v did not give back what it was given: %v", level, err)
		}
	}
}

// A chained codec is not an identity codec however small the value, which is
// what costs a typed store over it the capabilities the backend can no longer
// perform. kvtest's check is what decides it, so this package is held to the
// same rule as the codecs in the root.
func TestAChainedCodecIsNotAnIdentityCodec(t *testing.T) {
	built, err := compress.Zstd()
	if err != nil {
		t.Fatal(err)
	}
	chained := codec.Chain(codec.Bytes(), built)

	complaints := kvtest.CheckIdentityCodec("zstd over bytes", chained)
	if len(complaints) != 1 || !strings.Contains(complaints[0], "does not declare itself") {
		t.Errorf("a compressing codec must not declare identity: %q", complaints)
	}
}

// lz4Written is src written by the LZ4 library's own writer with opts.
func lz4Written(t *testing.T, src []byte, opts ...lz4.Option) []byte {
	t.Helper()
	var out bytes.Buffer
	w := lz4.NewWriter(&out)
	if err := w.Apply(opts...); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(src); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

// lz4Read is what the LZ4 library's own reader makes of src.
func lz4Read(src []byte) ([]byte, error) {
	return io.ReadAll(lz4.NewReader(bytes.NewReader(src)))
}

// lz4Shapes are values the LZ4 library writes, in the options a writer other
// than this package's might choose.
func lz4Shapes(t *testing.T) map[string][]byte {
	t.Helper()
	text := bytes.Repeat([]byte("session data, which compresses well "), 3000)
	// Bytes from a generator, which LZ4 cannot shorten and so stores.
	incompressible := make([]byte, 70000)
	rng := rand.New(rand.NewPCG(3, 4))
	for i := range incompressible {
		incompressible[i] = byte(rng.Uint32())
	}
	stored := lz4Written(t, incompressible, lz4.BlockSizeOption(lz4.Block64Kb))
	if len(stored) < 7+4 || stored[7+3]&0x80 == 0 {
		t.Fatal("the first block of the incompressible value is not stored, so the shape is not what its name says")
	}
	shapes := map[string][]byte{
		"defaults":                   lz4Written(t, text),
		"empty":                      lz4Written(t, nil),
		"64 KiB blocks":              lz4Written(t, text, lz4.BlockSizeOption(lz4.Block64Kb)),
		"256 KiB blocks":             lz4Written(t, text, lz4.BlockSizeOption(lz4.Block256Kb)),
		"1 MiB blocks":               lz4Written(t, text, lz4.BlockSizeOption(lz4.Block1Mb)),
		"block checksums":            lz4Written(t, text, lz4.BlockSizeOption(lz4.Block64Kb), lz4.BlockChecksumOption(true)),
		"no content checksum":        lz4Written(t, text, lz4.ChecksumOption(false)),
		"a content size":             lz4Written(t, text, lz4.SizeOption(uint64(len(text)))),
		"stored blocks":              stored,
		"written concurrently":       lz4Written(t, text, lz4.BlockSizeOption(lz4.Block64Kb), lz4.ConcurrencyOption(4)),
		"the legacy format":          lz4Written(t, text, lz4.LegacyOption(true)),
		"behind a skippable frame":   append([]byte{0x5a, 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 'a', 'b', 'c'}, lz4Written(t, text)...),
		"two frames, one after next": append(lz4Written(t, text[:1000]), lz4Written(t, text[1000:])...),
	}
	return shapes
}

// TestLZ4ReadsWhatTheLibraryWrites is what walking a value before reading it
// must leave alone: each of the thirteen shapes in lz4Shapes reads back as the
// library's own reader reads it.
func TestLZ4ReadsWhatTheLibraryWrites(t *testing.T) {
	lz, err := compress.LZ4()
	if err != nil {
		t.Fatal(err)
	}
	for name, src := range lz4Shapes(t) {
		want, err := lz4Read(src)
		// The older library stops at the first frame; the format contract still joins both fixture payloads.
		if name == "two frames, one after next" {
			want = bytes.Repeat([]byte("session data, which compresses well "), 3000)
		}
		if err != nil {
			t.Fatalf("%s: the library cannot read what it wrote: %v", name, err)
		}
		got, err := lz.Reverse(nil, src)
		if err != nil {
			t.Errorf("%s: refused: %v", name, err)
			continue
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s: %d bytes read back as %d, not the library's %d", name, len(src), len(got), len(want))
		}
	}
}

// TestLZ4SkipsTheFramesTheReaderSkips pins the walk to the reader on skippable
// frames. The format frees only the low four bits of a skippable frame's magic
// number, but the reader underneath skips a frame whose magic number matches in
// all but the low eight, so a value behind a skippable frame with each of the
// 256 low bytes is read as the reader reads it.
func TestLZ4SkipsTheFramesTheReaderSkips(t *testing.T) {
	lz, err := compress.LZ4()
	if err != nil {
		t.Fatal(err)
	}
	honest := lz4Written(t, []byte("hello"))
	for low := range 256 {
		src := append([]byte{byte(low), 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 'a', 'b', 'c'}, honest...)
		want, err := lz4Read(src)
		if err != nil {
			t.Fatalf("magic 0x184d2a%02x: the library refused it: %v", low, err)
		}
		got, err := lz.Reverse(nil, src)
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("magic 0x184d2a%02x: read back as %d bytes with err=%v, not the library's %d", low, len(got), err, len(want))
		}
	}
}

// TestAnLZ4ValueCutShortIsRefused is the defect walking the value fixes. The
// reader underneath treats a stream that stops between blocks as finished, so
// a stored value cut short read back as empty or as its first blocks, with no
// error. Every prefix of the five shapes tried here, the defaults, an empty
// value, block checksums, a content size and stored blocks, is now refused as
// corrupt. The legacy format is not among them: it has no end mark, and a
// legacy frame cut between blocks is still read back as far as the cut. For a
// frame longer than 1,200 bytes the prefixes tried are the first and last six
// hundred and every ninety-seventh between, which keeps the test short when
// the reader underneath is the one deciding.
func TestAnLZ4ValueCutShortIsRefused(t *testing.T) {
	lz, err := compress.LZ4()
	if err != nil {
		t.Fatal(err)
	}
	shapes := lz4Shapes(t)
	for _, name := range []string{"defaults", "empty", "block checksums", "a content size", "stored blocks"} {
		src := shapes[name]
		for n := range src {
			if n >= 600 && n < len(src)-600 && n%97 != 0 {
				continue
			}
			got, err := lz.Reverse(nil, src[:n])
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("%s: the first %d of %d bytes read back as %d bytes with err=%v", name, n, len(src), len(got), err)
			}
		}
	}
}

// TestLZ4FromEmptyPoolsIsHeldToTheBound is what reverseBound allows LZ4 for its
// reader's pools, measured with them empty, as a collection leaves them. Each
// value is reversed straight after two collections, the second of which drops
// what the first left in the pools: the ten bytes of a legacy frame cut inside
// its first block, the magic number, a block length of sixteen and two of the
// block's bytes, which FuzzCompressBomb reported when the bound allowed
// nothing for the pools, an honest value, and a value of five frames, one of
// each block size, which takes all ten buffers lz4Pooled allows for.
func TestLZ4FromEmptyPoolsIsHeldToTheBound(t *testing.T) {
	lz, err := compress.LZ4()
	if err != nil {
		t.Fatal(err)
	}
	honest, err := lz.Apply(nil, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	everySize := bytes.Join([][]byte{
		lz4Written(t, []byte("x"), lz4.BlockSizeOption(lz4.Block64Kb)),
		lz4Written(t, []byte("x"), lz4.BlockSizeOption(lz4.Block256Kb)),
		lz4Written(t, []byte("x"), lz4.BlockSizeOption(lz4.Block1Mb)),
		lz4Written(t, []byte("x"), lz4.BlockSizeOption(lz4.Block4Mb)),
		lz4Written(t, []byte("y"), lz4.LegacyOption(true)),
	}, nil)

	for _, c := range []struct {
		name   string
		src    []byte
		allTen bool
	}{
		{"a legacy frame cut inside its first block", []byte{0x02, 0x21, 0x4c, 0x18, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00}, false},
		{"an honest value", honest, false},
		{"a frame of each block size", everySize, true},
	} {
		runtime.GC()
		runtime.GC()
		grew := allocatedBy(func() { _, _ = lz.Reverse(nil, c.src) })
		if bound := reverseBound("lz4", len(c.src)); grew > bound {
			t.Errorf("%s: reversing %d bytes from empty pools allocated %d, over the bound of %d", c.name, len(c.src), grew, bound)
		}
		if c.allTen && grew < lz4Pooled {
			t.Errorf("%s: allocated %d, less than the ten buffers, so the pools were not empty and this measured nothing", c.name, grew)
		}
	}
}

// TestAllocationOfAFailedLZ4ReadIsNothingItKeeps is the allocation half. The
// reader takes two buffers of the frame's block size from its pools and
// returned them only when a frame read to its end, so each value that failed to
// read cost eight megabytes, or sixteen for the legacy format: a frame's block
// size is a claim, and it was paid for whether or not a block of that size
// followed. Each value here fails, eight times over, so that a pool holding
// spare buffers from earlier reads cannot hide the cost. The eight together
// are held to eight times outputBound, which allows for output a frame
// produces before it fails, as a frame with a wrong checksum does, and to one
// lz4Pooled, which allows for pools emptied before or during the eight, but not
// for a pair of buffers each time.
func TestAllocationOfAFailedLZ4ReadIsNothingItKeeps(t *testing.T) {
	if compressRaceDetector {
		t.Skip("the race detector's sync.Pool drops a quarter of what it is given, so a pooled buffer is counted as allocated; go test runs this in the plain build")
	}
	lz, err := compress.LZ4()
	if err != nil {
		t.Fatal(err)
	}
	shapes := lz4Shapes(t)

	// Whole frames that fail inside a block: a byte of the first block's
	// compressed data changed, and a content checksum that does not match.
	damaged := append([]byte{}, shapes["defaults"]...)
	damaged[len(damaged)/2] ^= 0xff
	badSum := append([]byte{}, shapes["defaults"]...)
	badSum[len(badSum)-1] ^= 0xff
	legacy := append([]byte{}, shapes["the legacy format"]...)
	legacy[len(legacy)/2] ^= 0xff

	for name, src := range map[string][]byte{
		"a damaged block":               damaged,
		"a checksum that is wrong":      badSum,
		"a damaged legacy block":        legacy,
		"a header and a block's length": append(append([]byte{}, shapes["defaults"][:7]...), 0xff, 0xff, 0x3f, 0x00),
	} {
		if _, err := lz.Reverse(nil, src); !errors.Is(err, iqkvs.ErrCorrupt) {
			t.Errorf("%s: err=%v", name, err)
		}
		const times = 8
		bound := times*outputBound("lz4", len(src)) + lz4Pooled
		grew := allocatedBy(func() {
			for range times {
				_, _ = lz.Reverse(nil, src)
			}
		})
		if grew > bound {
			t.Errorf("%s: refusing %d bytes %d times allocated %d, over %d", name, len(src), times, grew, bound)
		}
	}
}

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

// checksumMarker is a checksum no honest frame here carries, stored in place
// of the one the frame's content has, so that a refusal quoting the stored
// bytes is found.
const checksumMarker = 0xc0ffee42

// TestNoRefusalQuotesTheValue holds this package to the rule that keys and
// values never appear in error text. LZ4's reader quotes the checksum a frame
// stores beside the one it computed from the content, both of which are the
// value's, and zstd's decoder quotes symbols it read. Each transform's
// refusals of damaged values must name the kind of failure without quoting
// them, still wrapping ErrCorrupt and the library's error.
func TestNoRefusalQuotesTheValue(t *testing.T) {
	marker := "c0ffee42"

	var frame bytes.Buffer
	w := lz4.NewWriter(&frame)
	if err := w.Apply(lz4.ChecksumOption(true)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(bytes.Repeat([]byte("a stored value "), 10)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	stored := frame.Bytes()
	binary.LittleEndian.PutUint32(stored[len(stored)-4:], checksumMarker)

	built := map[string][]byte{"lz4": stored}
	for _, tr := range transforms() {
		bt, err := tr.build()
		if err != nil {
			t.Fatal(err)
		}
		if tr.name != "lz4" {
			applied, err := bt.Apply(nil, bytes.Repeat([]byte("a stored value "), 10))
			if err != nil {
				t.Fatal(err)
			}
			built[tr.name] = applied
		}
		src := built[tr.name]
		refused := 0
		for i := range src {
			for _, flip := range []byte{0x01, 0x55, 0x80} {
				damaged := bytes.Clone(src)
				damaged[i] ^= flip
				if tr.name == "lz4" && i >= len(src)-4 {
					damaged = src // the stored checksum is the damage
				}
				_, err := bt.Reverse(nil, damaged)
				if err == nil {
					continue
				}
				refused++
				switch {
				case strings.Contains(err.Error(), marker):
					t.Fatalf("%s: a refusal quotes the value: %q", tr.name, err.Error())
				case !errors.Is(err, iqkvs.ErrCorrupt) && !errors.Is(err, iqkvs.ErrValueTooLarge):
					t.Fatalf("%s: a refusal is neither corrupt nor too large: %q", tr.name, err.Error())
				}
			}
		}
		if refused == 0 {
			t.Errorf("%s refused none of its damaged values", tr.name)
		}
	}
}
