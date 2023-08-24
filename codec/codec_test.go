package codec_test

import (
	"bytes"
	"errors"
	"math"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
)

// roundTrip is the property every codec must have: what goes in comes out.
func roundTrip[T comparable](t *testing.T, name string, c iqkvs.Codec[T], values []T) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		for _, v := range values {
			encoded, err := c.Encode(nil, v)
			if err != nil {
				t.Fatalf("encoding %v: %v", v, err)
			}
			got, err := c.Decode(encoded)
			if err != nil {
				t.Fatalf("decoding %v: %v", v, err)
			}
			if got != v {
				t.Errorf("round trip changed %v into %v", v, got)
			}
		}
	})
}

func TestRoundTrips(t *testing.T) {
	roundTrip(t, "String", codec.String(), []string{"", "a", "hello", "\x00\xff"})
	roundTrip(t, "Int64", codec.Int64(), []int64{0, 1, -1, math.MaxInt64, math.MinInt64})
	roundTrip(t, "Bool", codec.Bool(), []bool{true, false})
	roundTrip(t, "BinaryUint64", codec.BinaryUint64(), []uint64{0, 1, math.MaxUint64})
	roundTrip(t, "BinaryInt64", codec.BinaryInt64(), []int64{0, -1, math.MaxInt64, math.MinInt64})
	roundTrip(t, "Float64", codec.Float64(), []float64{0, 1, -1, 0.1, math.MaxFloat64, math.SmallestNonzeroFloat64})
	roundTrip(t, "JSON", codec.JSON[int](), []int{0, 42, -7})
}

func TestBytesRoundTrip(t *testing.T) {
	c := codec.Bytes()
	for _, v := range [][]byte{nil, {}, []byte("hello"), {0, 255}} {
		encoded, err := c.Encode(nil, v)
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.Decode(encoded)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, v) {
			t.Errorf("round trip changed %q into %q", v, got)
		}
	}
}

// A codec must not retain the buffer it is handed: the caller may reuse it, and
// a store may have lent memory it still owns.
func TestBytesDecodeCopies(t *testing.T) {
	c := codec.Bytes()
	src := []byte("original")

	got, err := c.Decode(src)
	if err != nil {
		t.Fatal(err)
	}
	copy(src, "MUTATED!")
	if string(got) != "original" {
		t.Errorf("the decoded value became %q when its source was reused", got)
	}
}

// The appending interface exists so that a hot loop with a buffer pool need not
// allocate. If encoding into a large-enough buffer allocates, it does not.
func TestEncodingIntoASufficientBufferDoesNotAllocate(t *testing.T) {
	cases := map[string]func(dst []byte) ([]byte, error){
		"String": func(dst []byte) ([]byte, error) { return codec.String().Encode(dst, "a value") },
		"Int64":  func(dst []byte) ([]byte, error) { return codec.Int64().Encode(dst, 1234567) },
		"Bool":   func(dst []byte) ([]byte, error) { return codec.Bool().Encode(dst, true) },
		"Binary": func(dst []byte) ([]byte, error) { return codec.BinaryUint64().Encode(dst, 42) },
		"Bytes":  func(dst []byte) ([]byte, error) { return codec.Bytes().Encode(dst, []byte("a value")) },
	}
	for name, encode := range cases {
		encode := encode
		{
			t.Run(name, func(t *testing.T) {
				buf := make([]byte, 0, 128)
				if n := testing.AllocsPerRun(100, func() {
					var err error
					sink, err = encode(buf[:0])
					if err != nil {
						t.Fatal(err)
					}
				}); n != 0 {
					t.Errorf("encoding into a sufficient buffer allocated %.1f times", n)
				}
			})
		}
	}
}

var sink []byte

// Stored bytes may be corrupt, from an older version, or not written by this
// program at all. No codec may panic on any of it, and every failure must be
// recognisable as corrupt data.
func TestDecodingGarbageFailsCleanly(t *testing.T) {
	garbage := [][]byte{
		nil,
		{},
		[]byte("not a number"), []byte("\x00\xff\xfe"),
		[]byte("999999999999999999999999999"), bytes.Repeat([]byte("x"), 1000),
	}

	decoders := map[string]func([]byte) error{
		"Int64":        func(b []byte) error { _, err := codec.Int64().Decode(b); return err },
		"Bool":         func(b []byte) error { _, err := codec.Bool().Decode(b); return err },
		"BinaryUint64": func(b []byte) error { _, err := codec.BinaryUint64().Decode(b); return err },
		"Float64":      func(b []byte) error { _, err := codec.Float64().Decode(b); return err },
		"JSON":         func(b []byte) error { _, err := codec.JSON[map[string]int]().Decode(b); return err },
	}

	for name, decode := range decoders {
		decode := decode
		{
			t.Run(name, func(t *testing.T) {
				for _, g := range garbage {
					err := decode(g)
					if err == nil {
						continue // a valid encoding of something is fine
					}
					if !errors.Is(err, iqkvs.ErrCorrupt) {
						t.Errorf("decoding %q failed with %v, which does not wrap ErrCorrupt", g, err)
					}
				}
			})
		}
	}
}

// The counter encoding is decimal text on purpose: a value stored through this
// codec can be incremented atomically by the backend and read back through it.
func TestInt64UsesThePortableCounterEncoding(t *testing.T) {
	encoded, err := codec.Int64().Encode(nil, 42)
	if err != nil {
		t.Fatal(err)
	}
	if string(encoded) != "42" {
		t.Errorf("42 encoded as %q; the portable counter encoding is decimal text", encoded)
	}
}

// Whether a codec changes the bytes decides whether a typed store keeps the
// backend's own operations on them.
func TestIdentityIsDeclaredHonestly(t *testing.T) {
	identity := map[string]any{"Bytes": codec.Bytes(), "String": codec.String()}
	for name, c := range identity {
		ic, ok := c.(interface{ Identity() bool })
		if !ok || !ic.Identity() {
			t.Errorf("%s does not declare itself an identity codec", name)
		}
	}

	transforming := map[string]any{"Int64": codec.Int64(), "JSON": codec.JSON[int]()}
	for name, c := range transforming {
		if ic, ok := c.(interface{ Identity() bool }); ok && ic.Identity() {
			t.Errorf("%s declares itself an identity codec but changes the bytes", name)
		}
	}
}

func TestFloatRefusesNaNAndInfinity(t *testing.T) {
	c := codec.Float64()
	for _, v := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := c.Encode(nil, v); err == nil {
			t.Errorf("%v was accepted", v)
		}
	}
}

// A value claiming to expand to an arbitrary size must be refused rather than
// believed, or a decoder allocates whatever it is told to.
func FuzzCodecsNeverPanic(f *testing.F) {
	for _, seed := range [][]byte{nil, {}, []byte("0"), []byte("{}"), []byte("\xff\xfe"), bytes.Repeat([]byte("9"), 40)} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		// Every decoder, on arbitrary bytes. None may panic, and any error must
		// be recognisable as corrupt data.
		decoders := []func([]byte) error{
			func(b []byte) error { _, err := codec.Bytes().Decode(b); return err },
			func(b []byte) error { _, err := codec.String().Decode(b); return err },
			func(b []byte) error { _, err := codec.Int64().Decode(b); return err },
			func(b []byte) error { _, err := codec.Bool().Decode(b); return err },
			func(b []byte) error { _, err := codec.BinaryUint64().Decode(b); return err },
			func(b []byte) error { _, err := codec.BinaryInt64().Decode(b); return err },
			func(b []byte) error { _, err := codec.Float64().Decode(b); return err },
			func(b []byte) error { _, err := codec.JSON[map[string]any]().Decode(b); return err },
		}
		for i, decode := range decoders {
			err := decode(data)
			if err != nil && !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Fatalf("decoder %d failed with %v, which does not wrap ErrCorrupt", i, err)
			}
		}
	})
}

func FuzzInt64RoundTrip(f *testing.F) {
	f.Add(int64(0))
	f.Add(int64(math.MaxInt64))
	f.Add(int64(math.MinInt64))
	f.Fuzz(func(t *testing.T, v int64) {
		c := codec.Int64()
		encoded, err := c.Encode(nil, v)
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.Decode(encoded)
		if err != nil {
			t.Fatal(err)
		}
		if got != v {
			t.Fatalf("round trip changed %d into %d", v, got)
		}
	})
}
