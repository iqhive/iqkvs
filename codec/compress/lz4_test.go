package compress_test

import (
	"bytes"
	"errors"
	"io"
	"math/rand/v2"
	"runtime"
	"testing"

	"github.com/pierrec/lz4/v4"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec/compress"
)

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
