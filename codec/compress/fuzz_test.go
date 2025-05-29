package compress_test

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	strictsnappy "github.com/golang/snappy"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/codec/compress"
)

// FuzzCompressRoundTrip is the round-trip target the validation requirements asks of every
// codec, asked of a transform: whatever a transform writes, it reads back
// byte for byte.
//
// Each input goes through each transform twice: at the default limit, and
// under a limit the fuzzer chooses, where a value over the limit must be
// refused when it is written rather than stored and refused on every read.
func FuzzCompressRoundTrip(f *testing.F) {
	f.Add([]byte(nil), uint16(0))
	f.Add([]byte{0}, uint16(1))
	f.Add([]byte("the quick brown fox"), uint16(4))
	f.Add(bytes.Repeat([]byte("ab"), 4096), uint16(4096))

	f.Fuzz(func(t *testing.T, src []byte, limit uint16) {
		for _, tr := range transforms() {
			bounded, err := tr.build(compress.WithMaxDecoded(int(limit) + 1))
			if err != nil {
				t.Fatalf("%s: %v", tr.name, err)
			}
			applied, err := bounded.Apply(nil, src)
			switch {
			case len(src) > int(limit)+1:
				if !errors.Is(err, codec.ErrTooLarge) {
					t.Fatalf("%s: %d bytes under a limit of %d were applied with err=%v", tr.name, len(src), int(limit)+1, err)
				}
			case err != nil:
				t.Fatalf("%s: %d bytes under a limit of %d were refused: %v", tr.name, len(src), int(limit)+1, err)
			default:
				if _, err := bounded.Reverse(nil, applied); err != nil {
					t.Fatalf("%s: this transform refused its own output under a limit of %d: %v", tr.name, int(limit)+1, err)
				}
			}

			built, err := tr.build()
			if err != nil {
				t.Fatalf("%s: %v", tr.name, err)
			}

			prefix := []byte("prefix")
			applied, err = built.Apply(append([]byte(nil), prefix...), src)
			if err != nil {
				t.Fatalf("%s: applying failed: %v", tr.name, err)
			}
			if !bytes.HasPrefix(applied, prefix) {
				t.Fatalf("%s: the caller's bytes were overwritten", tr.name)
			}

			got, err := built.Reverse(nil, applied[len(prefix):])
			if err != nil {
				t.Fatalf("%s: this transform refused its own output: %v", tr.name, err)
			}
			if !bytes.Equal(got, src) {
				t.Fatalf("%s: %d bytes came back as %d", tr.name, len(src), len(got))
			}
		}
	})
}

// FuzzCompressBomb is the bomb target. Every input is reversed under a limit
// far below what a compressed value can claim to expand to, so the property is
// the one the limit exists for: a transform either produces no more than it was
// allowed to, or refuses, and never allocates its way to the answer.
//
// Every input is also reversed at the default limit and held to reverseBound,
// because the limit is not the only claim a value makes. Snappy and zstd state
// the size a value expands to, and under a limit of a gigabyte a claim of just
// under it was allocated whole before a byte was decompressed; a limit of four
// kilobytes, which is all this target used to try, hid that. A reversal over
// the bound fails the target with the input that did it.
//
// And a refusal on those grounds is held to the library's own verdict: where a
// transform refuses a value for claiming more than its bytes can hold, the
// library underneath, asked with a limit of a megabyte so that the test does
// not allocate what the transform refused to, must fail to read it too.
//
// And zstd reads a value a frame at a time, from where its own walk finds each
// frame to end, so a value it reads into a megabyte or less must be read into
// the same bytes by a decoder built as the transform builds its own and given
// the value whole. That decoder is given a buffer with room for all of it, so
// that it does not allocate for each frame as it did when the transform gave
// it the whole value. The other direction, that a value the decoder reads
// whole is not refused, is TestTheClaimChecksRefuseNothingTheLibrariesRead's:
// here it would have the decoder read every value the transform refuses,
// with no size to make room for.
func FuzzCompressBomb(f *testing.F) {
	const limit = 4096

	// A genuine bomb rather than a hoped-for one: a megabyte of zeroes, which
	// every one of these formats stores in a few hundred bytes and which is two
	// hundred and fifty times the limit when reversed.
	for _, tr := range transforms() {
		built, err := tr.build()
		if err != nil {
			f.Fatalf("%s: %v", tr.name, err)
		}
		bomb, err := built.Apply(nil, make([]byte, 1<<20))
		if err != nil {
			f.Fatalf("%s: %v", tr.name, err)
		}
		f.Add(bomb)
	}
	f.Add([]byte(nil))
	f.Add([]byte("this was never compressed"))
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0x0f})                               // a snappy header claiming a lot
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0x03, 0x00, 0x01})                   // a snappy header claiming a gigabyte, and a literal
	f.Add(zstdFrame(1<<30-1, zstdBlock(true, 0, 0, nil)))                     // a zstd frame claiming a gigabyte, and no content
	f.Add(zstdFrame(1<<20, zstdBlock(true, 1, 128<<10, []byte{'x'})))         // a megabyte, and one run-length block of 128 KiB
	f.Add([]byte{0x02, 0x21, 0x4c, 0x18, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00}) // an LZ4 legacy frame cut inside its first block

	strict, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(1<<20))
	if err != nil {
		f.Fatal(err)
	}
	whole, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(codec.MaxDecodedSize))
	if err != nil {
		f.Fatal(err)
	}

	f.Fuzz(func(t *testing.T, src []byte) {
		for _, tr := range transforms() {
			built, err := tr.build(compress.WithMaxDecoded(limit))
			if err != nil {
				t.Fatalf("%s: %v", tr.name, err)
			}

			got, err := built.Reverse(nil, src)
			switch {
			case err == nil:
				if len(got) > limit {
					t.Fatalf("%s: %d bytes reversed into %d, past a limit of %d",
						tr.name, len(src), len(got), limit)
				}
			case errors.Is(err, codec.ErrTooLarge), errors.Is(err, iqkvs.ErrCorrupt):
			default:
				t.Fatalf("%s: a failure that is neither corrupt data nor too large: %v", tr.name, err)
			}

			unlimited, err := tr.build()
			if err != nil {
				t.Fatalf("%s: %v", tr.name, err)
			}
			bound := reverseBound(tr.name, len(src))
			if grew, over := overBound(bound, func() { got, err = unlimited.Reverse(nil, src) }); over {
				t.Fatalf("%s: reversing %d bytes allocated %d, over the bound of %d", tr.name, len(src), grew, bound)
			}
			if tr.name == "zstd" && err == nil && len(got) <= 1<<20 {
				want, werr := whole.DecodeAll(src, make([]byte, 0, len(got)+16))
				if werr != nil || !bytes.Equal(got, want) {
					t.Fatalf("zstd: %d bytes were read as %d, and by the decoder given them whole as %d, err=%v", len(src), len(got), len(want), werr)
				}
			}
			if err == nil || !strings.Contains(err.Error(), "claims") {
				continue
			}
			switch tr.name {
			case "snappy":
				if size, derr := snappy.DecodedLen(src); derr == nil && size <= 1<<20 {
					if _, derr := strictsnappy.Decode(nil, src); derr == nil {
						t.Fatalf("snappy: %d bytes the library reads were refused: %v", len(src), err)
					}
				}
			case "zstd":
				if _, derr := strict.DecodeAll(src, nil); derr == nil {
					t.Fatalf("zstd: %d bytes the library reads were refused: %v", len(src), err)
				}
			}
		}
	})
}
