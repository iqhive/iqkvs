package cbor_test

import (
	"bytes"
	"errors"
	"maps"
	"reflect"
	"runtime"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec/cbor"
	"github.com/iqhive/iqkvs/memory"
)

// record is the kind of value a caller stores: exported fields, a nested type,
// a map and a slice, with the tags the encoding actually reads.
type record struct {
	User    string            `cbor:"user"`
	Hits    int64             `cbor:"hits"`
	Tags    []string          `cbor:"tags"`
	Meta    map[string]string `cbor:"meta"`
	Enabled bool              `cbor:"enabled"`
	Raw     []byte            `cbor:"raw"`
}

func values() map[string]record {
	return map[string]record{
		"zero":    {},
		"typical": {User: "ada", Hits: 3, Tags: []string{"a", "b"}, Meta: map[string]string{"k": "v"}, Enabled: true},
		"unicode": {User: "日本語 \u0000 emoji 🙂", Tags: []string{""}},
		"binary":  {Raw: []byte{0, 1, 0xff, 0xfe}},
		"negative": {Hits: -1 << 62, Meta: map[string]string{
			"": "", "a": "\x00", "z": "long enough to leave the one-byte header behind",
		}},
	}
}

func TestValuesRoundTrip(t *testing.T) {
	c := cbor.Codec[record]()
	for name, want := range values() {
		t.Run(name, func(t *testing.T) {
			encoded, err := c.Encode(nil, want)
			if err != nil {
				t.Fatal(err)
			}
			got, err := c.Decode(encoded)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("the value came back as %+v", got)
			}
		})
	}
}

func TestEncodingAppendsToTheCallersBuffer(t *testing.T) {
	c := cbor.Codec[record]()
	prefix := []byte("keep me")
	encoded, err := c.Encode(append([]byte(nil), prefix...), record{User: "ada"})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(encoded, prefix) {
		t.Fatalf("the caller's bytes were overwritten: %q", encoded)
	}
	got, err := c.Decode(encoded[len(prefix):])
	if err != nil {
		t.Fatal(err)
	}
	if got.User != "ada" {
		t.Errorf("the value after the prefix decoded as %+v", got)
	}
}

// TestAllocationOfAnEncodingDoesNotGrowWithTheValue holds this module to the
// reason it encodes into the caller's buffer rather than marshalling into a
// fresh one. What the library's entry point costs per call
// is a fixed handful of bytes; what it must not cost is the value.
func TestAllocationOfAnEncodingDoesNotGrowWithTheValue(t *testing.T) {
	const grown = 4096

	if cborRaceDetector {
		t.Skip("under the race detector the bytes charged to an operation are the detector's bookkeeping " +
			"as much as the program's; make gates runs this in a plain build")
	}

	c := cbor.Codec[record]()
	v := record{User: "ada", Hits: 3, Tags: []string{"a", "b"}, Meta: map[string]string{"k": "v"}}
	buf := make([]byte, 0, 4*grown)
	encode := func() {
		var err error
		if buf, err = c.Encode(buf[:0], v); err != nil {
			t.Fatal(err)
		}
	}

	encode()
	small := allocatedBytes(200, encode)

	v.Raw = bytes.Repeat([]byte("x"), grown)
	encode()
	large := allocatedBytes(200, encode)

	if large-small > grown/4 {
		t.Errorf("a value %d bytes larger cost %.0f more bytes per encode, %.0f against %.0f: the encoding is not going into the caller's buffer",
			grown, large-small, large, small)
	}
	t.Logf("bytes allocated per encode: %.0f for the small value, %.0f for the one %d bytes larger", small, large, grown)
}

// allocatedBytes reports the heap bytes one call of f allocates, averaged over
// runs of it.
//
// Bytes rather than a count of allocations, because the question is whether the
// encoding lands in the caller's buffer and a count does not answer it: an
// encoder that marshals into a fresh slice and copies may allocate the same
// number of times and a value's worth more bytes each time. A count is also a
// figure the race detector's instrumentation moves by one, which is a flake
// where this is a difference of thousands.
func allocatedBytes(runs int, f func()) float64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for range runs {
		f()
	}
	runtime.ReadMemStats(&after)
	return float64(after.TotalAlloc-before.TotalAlloc) / float64(runs)
}

func TestTheEncodingIsCanonical(t *testing.T) {
	c := cbor.Codec[map[string]int]()

	// Two maps with the same contents built in different orders. Go randomises
	// map iteration, so an encoder that walked the map would disagree with
	// itself over enough runs; a canonical one never does.
	first := map[string]int{"a": 1, "bb": 2, "c": 3, "dddd": 4, "e": 5, "f": 6, "g": 7, "h": 8}
	second := map[string]int{}
	maps.Copy(second, first)

	want, err := c.Encode(nil, first)
	if err != nil {
		t.Fatal(err)
	}
	for range 50 {
		got, err := c.Encode(nil, second)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("two encodings of one value differ:\n%x\n%x", want, got)
		}
	}
}

func TestDecodingRefusesWhatItCannotReadUnambiguously(t *testing.T) {
	c := cbor.Codec[map[string]int]()

	// An encoding of {"a": 1, "a": 2}, written by hand because no encoder here
	// will produce one: a map of two pairs with the same key.
	duplicate := []byte{0xa2, 0x61, 'a', 0x01, 0x61, 'a', 0x02}
	if _, err := c.Decode(duplicate); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("duplicate map keys decoded with err=%v", err)
	}

	for name, src := range map[string][]byte{
		"empty":                       {},
		"truncated":                   {0xa2, 0x61, 'a'},
		"text":                        []byte("this was never CBOR"),
		"a float where a map belongs": {0xfb, 0x40, 0x9, 0x21, 0xfb, 0x54, 0x44, 0x2d, 0x18},
		"deeply nested": func() []byte {
			b := make([]byte, 0, 1024)
			for range 1024 {
				b = append(b, 0x81) // an array of one, a thousand times over
			}
			return append(b, 0x01)
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := c.Decode(src); !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("decoded with err=%v", err)
			}
		})
	}
}

// TestALargeCollectionRoundTrips is a value this package wrote and refused.
// The decoder read at most 131,072 elements in an array and as many pairs in a
// map, the library's defaults, and the encoder wrote any number, so a slice or
// a map one larger was stored and then refused on every read. The library
// holds every count to the bytes after it before it decodes a byte, so the
// defaults bounded nothing the input did not.
func TestALargeCollectionRoundTrips(t *testing.T) {
	const n = 131_073
	slice := make([]int, n)
	src, err := cbor.Codec[[]int]().Encode(nil, slice)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := cbor.Codec[[]int]().Decode(src); err != nil || len(got) != n {
		t.Errorf("a slice of %d came back as %d with err=%v", n, len(got), err)
	}

	m := make(map[int]bool, n)
	for i := range n {
		m[i] = true
	}
	src, err = cbor.Codec[map[int]bool]().Encode(nil, m)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := cbor.Codec[map[int]bool]().Decode(src); err != nil || len(got) != n {
		t.Errorf("a map of %d came back as %d with err=%v", n, len(got), err)
	}
}

// tree is a type that contains itself, so its type sets no limit on how deep
// a value of it nests.
type tree struct {
	Kids []tree `cbor:"kids"`
}

// TestEncodingRefusesAValueNestedPastTheLimit is the write side of the depth
// the decoder reads, 32 levels. The encoder has no limit, so a value nested
// deeper was stored and then refused on every read; Encode now refuses it as
// an invalid argument and leaves the caller's buffer alone. A value at the
// limit is written and read.
func TestEncodingRefusesAValueNestedPastTheLimit(t *testing.T) {
	arrays := func(n int) any {
		var v any = 1
		for range n {
			v = []any{v}
		}
		return v
	}
	// Each level of a tree is a map holding an array: two levels.
	trees := func(n int) tree {
		v := tree{}
		for range n {
			v = tree{Kids: []tree{v}}
		}
		return v
	}

	kept := []byte("kept")
	for name, try := range map[string]func(dst []byte, over bool) ([]byte, error){
		"an any": func(dst []byte, over bool) ([]byte, error) {
			n := 32
			if over {
				n++
			}
			return cbor.Codec[any]().Encode(dst, arrays(n))
		},
		"a type that contains itself": func(dst []byte, over bool) ([]byte, error) {
			n := 15
			if over {
				n++
			}
			return cbor.Codec[tree]().Encode(dst, trees(n))
		},
	} {
		out, err := try(append([]byte(nil), kept...), true)
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s nested past the limit was written with err=%v", name, err)
		}
		if !bytes.Equal(out, kept) {
			t.Errorf("%s: the refused Encode returned %d bytes where it was given %d", name, len(out), len(kept))
		}

		src, err := try(nil, false)
		if err != nil {
			t.Errorf("%s nested to the limit was refused: %v", name, err)
			continue
		}
		if _, err := cbor.Codec[any]().Decode(src); err != nil {
			t.Errorf("%s nested to the limit was written and then refused: %v", name, err)
		}
	}
}

// keyed is a struct used as a map key, which is written as a map.
type keyed struct{ A, B int }

// TestAKeyTheDecoderRefusesIsRefusedWhenItIsWritten is the write side of two
// refusals. In a map whose key type is an interface, an array or a struct key
// reads back as a slice or a map, which no Go map can hold, and two keys that
// encode alike, as int(1) and uint(1) do, read back as a duplicate, which the
// decoder refuses. Encode wrote both and Decode refused them on every read;
// Encode now refuses them as an invalid argument, and leaves the caller's
// buffer alone, wherever the map is. The same types with keys the decoder
// reads back are written.
func TestAKeyTheDecoderRefusesIsRefusedWhenItIsWritten(t *testing.T) {
	type holder struct {
		M     map[any]int `cbor:"m"`
		Extra any         `cbor:"extra"`
	}
	kept := []byte("kept")
	for name, try := range map[string]func(dst []byte, readable bool) ([]byte, error){
		"an array key": func(dst []byte, readable bool) ([]byte, error) {
			if readable {
				return cbor.Codec[map[any]int]().Encode(dst, map[any]int{"k": 1, 2: 2})
			}
			return cbor.Codec[map[any]int]().Encode(dst, map[any]int{[2]int{1, 2}: 1})
		},
		"two keys written alike": func(dst []byte, readable bool) ([]byte, error) {
			if readable {
				return cbor.Codec[map[any]int]().Encode(dst, map[any]int{1: 1, -1: 2})
			}
			return cbor.Codec[map[any]int]().Encode(dst, map[any]int{int(1): 1, uint(1): 2})
		},
		"a struct key in a field": func(dst []byte, readable bool) ([]byte, error) {
			if readable {
				return cbor.Codec[holder]().Encode(dst, holder{M: map[any]int{3: 3}})
			}
			return cbor.Codec[holder]().Encode(dst, holder{M: map[any]int{keyed{1, 2}: 1}})
		},
		"keys written alike in an interface": func(dst []byte, readable bool) ([]byte, error) {
			if readable {
				return cbor.Codec[any]().Encode(dst, []any{map[any]int{float32(1.5): 1}})
			}
			return cbor.Codec[any]().Encode(dst, []any{map[any]int{float32(1.5): 1, float64(1.5): 2}})
		},
	} {
		out, err := try(append([]byte(nil), kept...), false)
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s was written with err=%v", name, err)
		}
		if !bytes.Equal(out, kept) {
			t.Errorf("%s: the refused Encode returned %d bytes where it was given %d", name, len(out), len(kept))
		}
		if _, err := try(nil, true); err != nil {
			t.Errorf("%s, with keys the decoder reads back, was refused: %v", name, err)
		}
	}
}

// TestUnknownFieldsAreNotAnError is the other half of the refusal above: a
// value written by a later version of a program is a value this one reads.
func TestUnknownFieldsAreNotAnError(t *testing.T) {
	type later struct {
		User  string `cbor:"user"`
		Hits  int64  `cbor:"hits"`
		Added string `cbor:"added"`
	}
	encoded, err := cbor.Codec[later]().Encode(nil, later{User: "ada", Hits: 3, Added: "a field this program never had"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := cbor.Codec[record]().Decode(encoded)
	if err != nil {
		t.Fatalf("a value with one extra field: %v", err)
	}
	if got.User != "ada" || got.Hits != 3 {
		t.Errorf("the fields this program knows came back as %+v", got)
	}
}

func TestEncodingRefusesAValueItCannotRepresent(t *testing.T) {
	// A channel has no encoding. The caller gets their buffer back untouched,
	// because a prefix of an abandoned encoding is worse than nothing.
	prefix := []byte("keep me")
	got, err := cbor.Codec[chan int]().Encode(prefix, make(chan int))
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("encoding a channel gave err=%v", err)
	}
	if !bytes.Equal(got, prefix) {
		t.Errorf("the caller's buffer came back as %q", got)
	}
}

// TestThisIsNotAnIdentityCodec is the claim the codec contract attaches consequences to,
// so it is tested rather than assumed: a store typed over this loses the
// capabilities that read the bytes.
func TestThisIsNotAnIdentityCodec(t *testing.T) {
	if _, ok := any(cbor.Codec[[]byte]()).(iqkvs.IdentityCodec); ok {
		t.Fatal("this codec claims to pass bytes through unchanged")
	}

	store := memory.NewReadMostly(memory.Config{})
	defer func() {
		if err := iqkvs.Close(store); err != nil {
			t.Error(err)
		}
	}()

	under := store.Descriptor().Capabilities
	typed := iqkvs.Typed(store, cbor.Codec[record]()).Descriptor().Capabilities
	for _, c := range []struct {
		name string
		cap  iqkvs.Capability
	}{
		{"counters", iqkvs.CapCounter},
		{"value compare-and-swap", iqkvs.CapValueCAS},
		{"borrowed reads", iqkvs.CapView},
		{"images", iqkvs.CapImage},
	} {
		if under.Has(c.cap) && typed.Has(c.cap) {
			t.Errorf("a store typed over this still claims %s", c.name)
		}
	}
}

// TestAStringThatIsNotTextRoundTrips pins the decision the package
// documentation explains: a Go string may hold bytes that a CBOR text string
// may not, and this package reads back what it wrote rather than refusing it.
//
// The other half of the decision is in the encoding, and is checked here too: a
// []byte field becomes a byte string, which carries the same bytes and is valid
// CBOR, so a caller storing bytes has somewhere to put them.
func TestAStringThatIsNotTextRoundTrips(t *testing.T) {
	c := cbor.Codec[record]()
	want := record{User: "\xff\xfe not text at all \xd8", Raw: []byte{0xff, 0xfe}}

	encoded, err := c.Encode(nil, want)
	if err != nil {
		t.Fatalf("encoding refused the value: %v", err)
	}
	got, err := c.Decode(encoded)
	if err != nil {
		t.Fatalf("this package refused its own encoding: %v", err)
	}
	if got.User != want.User {
		t.Errorf("the string came back as %q", got.User)
	}
	if !bytes.Equal(got.Raw, want.Raw) {
		t.Errorf("the byte field came back as %x", got.Raw)
	}
}
