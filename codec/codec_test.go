package codec_test

import (
	"bytes"
	"errors"
	"math"
	"runtime/metrics"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/kvtest"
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
	roundTrip(t, "Gob", codec.Gob[string](), []string{"", "value"})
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
		"Gob":          func(b []byte) error { _, err := codec.Gob[string]().Decode(b); return err },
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
	// The declaration is held to the property rather than taken at its word.
	// This test used to ask four codecs what they declared and believe each
	// answer, which decided nothing: what declaring identity buys is every
	// capability a transformation would invalidate, so a codec that declares it
	// wrongly keeps the backend's counters, its value comparison, its borrowed
	// reads and its images over bytes it no longer holds, which is the precise
	// failure the codec contract exists to prevent.
	kvtest.AssertIdentityCodec(t, "Bytes", codec.Bytes())
	kvtest.AssertIdentityCodec(t, "String", codec.String())

	transforming := map[string]any{"Int64": codec.Int64(), "JSON": codec.JSON[int]()}
	for name, c := range transforming {
		if ic, ok := c.(interface{ Identity() bool }); ok && ic.Identity() {
			t.Errorf("%s declares itself an identity codec but changes the bytes", name)
		}
	}
}

// Without a version, changing an encoding silently misreads every value written
// before the change, and the failure looks like wrong data rather than an error.
func TestEnvelopeRejectsAnUnacceptedVersion(t *testing.T) {
	v1 := codec.Envelope(codec.String(), 1, nil)
	v2 := codec.Envelope(codec.String(), 2, nil)

	encoded, err := v1.Encode(nil, "written by version one")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v1.Decode(encoded); err != nil {
		t.Fatalf("a value could not be read by the version that wrote it: %v", err)
	}

	_, err = v2.Decode(encoded)
	if !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Fatalf("a version-one value was read by version two: %v", err)
	}

	// A program that accepts several versions says so explicitly.
	tolerant := codec.Envelope(codec.String(), 2, func(v uint16) bool { return v <= 2 })
	got, err := tolerant.Decode(encoded)
	if err != nil || got != "written by version one" {
		t.Errorf("a tolerant decoder read %q, %v", got, err)
	}
}

// Data with no envelope usually means the envelope was added after the data was
// written, which needs a migration rather than a version bump. The message says
// so.
func TestEnvelopeDistinguishesUnversionedData(t *testing.T) {
	c := codec.Envelope(codec.String(), 1, nil)
	_, err := c.Decode([]byte("written before versioning existed"))
	if err == nil {
		t.Fatal("unversioned data was accepted")
	}
	if !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("err = %v", err)
	}
}

func TestTextCodec(t *testing.T) {
	c := codec.Text[time.Time, *time.Time]()
	original := time.Date(2000, time.March, 1, 12, 0, 0, 0, time.UTC)

	encoded, err := c.Encode(nil, original)
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.Decode(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equal(original) {
		t.Errorf("round trip gave %v, want %v", got, original)
	}
	if _, err := c.Decode([]byte("not a time")); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("invalid text gave %v", err)
	}
}

func TestFromMarshaler(t *testing.T) {
	c := codec.FromMarshaler("decimal",
		func(v int) ([]byte, error) { return []byte(strconv.Itoa(v)), nil },
		func(b []byte, v *int) error {
			n, err := strconv.Atoi(string(b))
			*v = n
			return err
		})

	encoded, err := c.Encode(nil, 42)
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.Decode(encoded)
	if err != nil || got != 42 {
		t.Errorf("round trip gave %v, %v", got, err)
	}
	if _, err := c.Decode([]byte("x")); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("invalid input gave %v", err)
	}
}

// A store is read by more than the program that wrote it, and these have no
// agreed textual form across languages.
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
func TestDecodedSizeIsBounded(t *testing.T) {
	if err := codec.CheckDecodedSize(1024, 0); err != nil {
		t.Errorf("a reasonable size was refused: %v", err)
	}
	// One byte past the limit rather than a huge literal, because a literal
	// large enough to look absurd on a 64-bit build does not fit in an int on
	// a 32-bit one and the test then fails to compile there.
	if err := codec.CheckDecodedSize(codec.MaxDecodedSize+1, 0); !errors.Is(err, iqkvs.ErrValueTooLarge) {
		t.Errorf("an absurd size returned %v", err)
	}
	if err := codec.CheckDecodedSize(-1, 0); err == nil {
		t.Error("a negative size was accepted")
	}
	if err := codec.CheckDecodedSize(2048, 1024); err == nil {
		t.Error("a size past an explicit limit was accepted")
	}
}

// FuzzCodecsNeverPanic runs every decoder here on arbitrary bytes. None may
// panic, any error must be recognisable as corrupt data, and every decode is
// held to decodeBound, so that a decoder allocating for a length its input does
// not carry is a finding with the input that did it, rather than a worker that
// dies of it minutes later, which is how the msgpack module's fuzz target first
// showed one.
//
// Gob is held to the bound like the rest, now that its Decode holds a stream's
// message lengths and the counts inside a message to the bytes after them. It
// is decoded as a []string; as a gobValue, whose struct, slice, map, pointer
// and interface fields reach every arm of the walk, and whose interface field
// can hold any of the types gob_test.go registers; and as a gobSkips, which
// has none of gobValue's fields but Name and none of gobWide's but Name and
// After, and an unexported field named x, so that gob skips the others and a
// stream's field x, and the walk has to read them as gob skips them. What the walk leaves to the caller, the size
// of the Go values gob makes for the things a stream counts, stays under the
// bound for these types, because none of them is large: a string is a
// sixteen-byte header against the input's byte an element, and the largest
// registered type, gobValue itself, is 72 bytes. A type with larger elements
// would break the bound without a defect, which
// TestAGobValueCostsTheSizeOfTheTypeItIsReadInto shows.
func FuzzCodecsNeverPanic(f *testing.F) {
	for _, seed := range [][]byte{
		nil,
		{},
		[]byte("0"),
		[]byte("{}"),
		[]byte("\xff\xfe"),
		bytes.Repeat([]byte("9"), 40),
		{0xfc, 0x3f, 0xff, 0xff, 0xff}, // a gob message of about a gigabyte, with nothing after it
		gobInnerClaimed,                // a gob map count of ten million inside a message that fits
		// An honest JSON object of a hundred maps, whose decode allocates
		// enough to show that the bound is measured.
		[]byte(`{"":[` + strings.Repeat(`{"":0},`, 99) + `{"":0}]}`),
	} {
		f.Add(seed)
	}
	// Honest gob values whose interface values hold structs, slices and maps
	// of them, arrays, and interface values inside those, for the gobValue
	// and gobSkips decoders to begin from.
	for _, v := range []gobValue{
		{Name: "n", Items: []int{1}, Flags: map[string]bool{"a": true}, Any: []gobFoo{{Items: []any{nil, 1}, X: gobBar{Y: gobBaz{N: 1}}}}},
		{Any: map[string]any{"a": []any{nil, [2]gobBaz{}, []gobOther{{Tag: "x", More: map[string]int{"m": 1}}}}}},
	} {
		src, err := codec.Gob[gobValue]().Encode(nil, v)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(src)
	}
	// Honest gobWide values, whose Extra field gobSkips has no field for, and
	// streams that name a field x, which gobSkips has an unexported one for.
	for _, extra := range []any{7, gobBaz{N: 1}, []gobOther{{Tag: "t", More: []any{nil}}}} {
		src, err := codec.Gob[gobWide]().Encode(nil, gobWide{Name: "n", Extra: extra, After: []int{1}})
		if err != nil {
			f.Fatal(err)
		}
		f.Add(src)
	}
	f.Add(gobSkipStream('x', []byte{0x03, 'i', 'n', 't', 0x04, 0x03, 0x00, 0x0a, 0x00}))
	f.Add(gobSkipStream('x', []byte{0x00, 0x00, 0x00}))
	f.Fuzz(func(t *testing.T, data []byte) {
		bound := decodeBound(len(data))
		for _, d := range []struct {
			name   string
			decode func([]byte) error
		}{
			{"Bytes", func(b []byte) error { _, err := codec.Bytes().Decode(b); return err }},
			{"String", func(b []byte) error { _, err := codec.String().Decode(b); return err }},
			{"Int64", func(b []byte) error { _, err := codec.Int64().Decode(b); return err }},
			{"Bool", func(b []byte) error { _, err := codec.Bool().Decode(b); return err }},
			{"BinaryUint64", func(b []byte) error { _, err := codec.BinaryUint64().Decode(b); return err }},
			{"BinaryInt64", func(b []byte) error { _, err := codec.BinaryInt64().Decode(b); return err }},
			{"Float64", func(b []byte) error { _, err := codec.Float64().Decode(b); return err }},
			{"JSON", func(b []byte) error { _, err := codec.JSON[map[string]any]().Decode(b); return err }},
			{"Gob", func(b []byte) error { _, err := codec.Gob[[]string]().Decode(b); return err }},
			{"Gob as a gobValue", func(b []byte) error { _, err := codec.Gob[gobValue]().Decode(b); return err }},
			{"Gob as a gobSkips", func(b []byte) error { _, err := codec.Gob[gobSkips]().Decode(b); return err }},
			{"Envelope", func(b []byte) error { _, err := codec.Envelope(codec.String(), 1, nil).Decode(b); return err }},
		} {
			d := d
			{
				var err error
				if grew, over := overBound(bound, func() { err = d.decode(data) }); over {
					t.Fatalf("decoding %d bytes as %s allocated %d bytes, over the bound of %d", len(data), d.name, grew, bound)
				}
				if err != nil && !errors.Is(err, iqkvs.ErrCorrupt) {
					t.Fatalf("%s failed with %v, which does not wrap ErrCorrupt", d.name, err)
				}
			}
		}
	})
}

// decodeBound is the most one decode of an input of n bytes may allocate.
//
// It is the bound the msgpack, CBOR and protocol buffer modules' fuzz targets
// use: 256 bytes for each byte of input, for what honest values cost, and 16
// KiB whatever the input. TestTheBoundHoldsForHonestJSON holds JSON shapes
// built to cost a lot per byte to it, and the worst of them, maps of one pair
// nested five thousand deep, cost 85 bytes a byte when this was written. An
// honest Gob decode of a few dozen bytes allocated about 7 KiB, most of it a
// new decoder's tables, where a message length gob believed allocated ten
// megabytes.
func decodeBound(n int) uint64 { return 256*uint64(n) + 16<<10 }

// overBound reports whether f allocates more than bound, and how much.
//
// It measures twice because the exact measurement is expensive. runtime/metrics
// costs a fraction of a microsecond but counts a small allocation when its
// span is refilled, so its figure may include another call's allocations; a
// call it puts over the bound is run again under runtime.ReadMemStats, which
// is exact and stops the world, and that figure decides. The second call is
// also the one measured when the first filled a type cache.
func overBound(bound uint64, f func()) (uint64, bool) {
	allocs := []metrics.Sample{{Name: "/gc/heap/allocs:bytes"}}
	metrics.Read(allocs)
	before := allocs[0].Value.Uint64()
	f()
	metrics.Read(allocs)
	if allocs[0].Value.Uint64()-before <= bound {
		return 0, false
	}
	grew := allocated(f)
	return grew, grew > bound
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

// TestJSONReplacesBytesThatAreNotText pins the one place a codec in this
// repository changes a value without reporting it, which JSON's documentation
// now states rather than leaving for a caller to discover.
//
// It is the standard library's behaviour and not this package's, so the test is
// here to notice if it ever changes, and to be the thing a reader is pointed at
// when they ask whether the claim is still true.
func TestJSONReplacesBytesThatAreNotText(t *testing.T) {
	c := codec.JSON[string]()
	const want = "\xff\xfe"

	encoded, err := c.Encode(nil, want)
	if err != nil {
		t.Fatalf("encoding a string that is not valid UTF-8: %v", err)
	}
	got, err := c.Decode(encoded)
	if err != nil {
		t.Fatalf("decoding: %v", err)
	}
	if got == want {
		t.Fatal("the string survived, so the documentation on JSON is now wrong and should be removed")
	}
	if got != "��" {
		t.Errorf("the string came back as %q, which is neither the value nor the replacement the documentation describes", got)
	}
}

// TestTheBoundHoldsForHonestJSON is the other side of decodeBound for the JSON
// decoder the fuzz target holds to it: a bound an honest value breaks would
// make the target report values that are not a defect. The shapes are built to
// cost a lot of heap per byte of input, many small containers and deep
// nesting, and are decoded as the fuzz target decodes them.
func TestTheBoundHoldsForHonestJSON(t *testing.T) {
	many := func(elem string) string {
		return `{"":[` + strings.TrimSuffix(strings.Repeat(elem+",", 4000), ",") + `]}`
	}
	shapes := map[string]string{
		"many maps of one pair":     many(`{"":0}`),
		"many empty maps":           many(`{}`),
		"many arrays of one":        many(`[0]`),
		"many empty arrays":         many(`[]`),
		"many one-byte strings":     many(`"a"`),
		"many one-digit numbers":    many(`0`),
		"many nulls":                many(`null`),
		"maps of one pair nested":   strings.Repeat(`{"":`, 5000) + `0` + strings.Repeat(`}`, 5000),
		"arrays nested in one pair": `{"":` + strings.Repeat(`[`, 5000) + strings.Repeat(`]`, 5000) + `}`,
	}
	c := codec.JSON[map[string]any]()
	for name, shape := range shapes {
		src := []byte(shape)
		if _, err := c.Decode(src); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		grew := allocated(func() { _, _ = c.Decode(src) })
		if bound := decodeBound(len(src)); grew > bound {
			t.Errorf("%s: %d honest bytes allocated %d, over the bound of %d", name, len(src), grew, bound)
		}
		if testing.Verbose() {
			t.Logf("%s: %d bytes allocated %d, %.0f a byte", name, len(src), grew, float64(grew)/float64(len(src)))
		}
	}
}
