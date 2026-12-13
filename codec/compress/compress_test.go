package compress_test

import (
	"bytes"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/pierrec/lz4/v4"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/codec/compress"
	"github.com/iqhive/iqkvs/kvtest"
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

// The largest limit there is means no limit, and one byte more than it does not
// exist. LZ4 asked for that byte, the count wrapped, and every value read back
// empty without an error.
func TestTheLargestLimitReadsValuesBack(t *testing.T) {
	for _, tr := range transforms() {
		t.Run(tr.name, func(t *testing.T) {
			for _, limit := range []int{math.MaxInt, math.MaxInt - 1} {
				built, err := tr.build(compress.WithMaxDecoded(limit))
				if err != nil {
					t.Fatal(err)
				}
				for name, value := range values() {
					applied, err := built.Apply(nil, value)
					if err != nil {
						t.Fatalf("%s: %v", name, err)
					}
					back, err := built.Reverse([]byte("kept"), applied)
					if err != nil {
						t.Fatalf("%s: %v", name, err)
					}
					if want := append([]byte("kept"), value...); !bytes.Equal(back, want) {
						t.Errorf("limit %d, %s: %d bytes came back as %d", limit, name, len(want), len(back))
					}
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
