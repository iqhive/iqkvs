package msgpack_test

import (
	"bytes"
	"errors"
	"maps"
	"math"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	vmsgpack "github.com/vmihailenco/msgpack/v5"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec/msgpack"
	"github.com/iqhive/iqkvs/memory"
)

// record is the kind of value a caller stores: exported fields, a nested type,
// a map and a slice.
type record struct {
	User    string            `msgpack:"user"`
	Hits    int64             `msgpack:"hits"`
	Ratio   float64           `msgpack:"ratio"`
	Tags    []string          `msgpack:"tags"`
	Meta    map[string]string `msgpack:"meta"`
	Enabled bool              `msgpack:"enabled"`
	Raw     []byte            `msgpack:"raw"`
}

func values() map[string]record {
	return map[string]record{
		"zero":    {},
		"typical": {User: "ada", Hits: 3, Ratio: 0.5, Tags: []string{"a", "b"}, Meta: map[string]string{"k": "v"}, Enabled: true},
		"unicode": {User: "日本語 \u0000 emoji 🙂", Tags: []string{""}},
		"binary":  {Raw: []byte{0, 1, 0xff, 0xfe}},
		"extremes": {
			Hits:  math.MinInt64,
			Ratio: math.Inf(-1),
			Meta:  map[string]string{"": "", "a": "\x00"},
			Raw:   bytes.Repeat([]byte{0xff}, 70000), // past the 16-bit length
		},
		"long string": {User: string(bytes.Repeat([]byte("x"), 40000))}, // past the 8-bit length
	}
}

func TestValuesRoundTrip(t *testing.T) {
	c := msgpack.Codec[record]()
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

// TestEveryEncodingThisPackageProducesPassesItsOwnCheck is the half of the
// check that a refusal test cannot reach: a guard that refuses a hostile value
// is worth nothing if it also refuses an honest one.
func TestEveryEncodingThisPackageProducesPassesItsOwnCheck(t *testing.T) {
	// Values chosen for the type codes they reach rather than for realism:
	// every integer width, both floats, nil, both booleans, the three string
	// and binary lengths, and containers at each length width.
	var deep any = 1
	for range 40 {
		deep = []any{deep}
	}
	for name, v := range map[string]any{
		"nil":             nil,
		"true":            true,
		"false":           false,
		"fixint":          7,
		"negative fixint": -7,
		"int8":            int8(math.MinInt8),
		"int16":           int16(math.MinInt16),
		"int32":           int32(math.MinInt32),
		"int64":           int64(math.MinInt64),
		"uint64":          uint64(math.MaxUint64),
		"float32":         float32(0.5),
		"float64":         math.MaxFloat64,
		"empty string":    "",
		"str8":            string(bytes.Repeat([]byte("x"), 200)),
		"str16":           string(bytes.Repeat([]byte("x"), 400)),
		"str32":           string(bytes.Repeat([]byte("x"), 70000)),
		"bin8":            bytes.Repeat([]byte{1}, 200),
		"bin32":           bytes.Repeat([]byte{1}, 70000),
		"empty array":     []int{},
		"fixarray":        []int{1, 2, 3},
		"array16":         make([]int, 400),
		"array32":         make([]int, 70000),
		"empty map":       map[string]int{},
		"fixmap":          map[string]int{"a": 1},
		"map16":           bigMap(400),
		"map32":           bigMap(70000),
		"nested":          map[string]any{"a": []any{1, "two", map[string]any{"b": nil}}},
		"deep":            deep,
	} {
		t.Run(name, func(t *testing.T) {
			encoded, err := msgpack.Codec[any]().Encode(nil, v)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := msgpack.Codec[any]().Decode(encoded); err != nil {
				t.Errorf("this package refused its own encoding of %d bytes: %v", len(encoded), err)
			}
		})
	}
}

func bigMap(n int) map[string]int {
	m := make(map[string]int, n)
	for i := range n {
		m[strconv.Itoa(i)] = i
	}
	return m
}

func TestEncodingAppendsToTheCallersBuffer(t *testing.T) {
	c := msgpack.Codec[record]()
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
// reason it encodes into the caller's buffer. What the encoder
// costs per call is a fixed handful of bytes; what it must not cost is the
// value.
func TestAllocationOfAnEncodingDoesNotGrowWithTheValue(t *testing.T) {
	const grown = 4096

	if msgpackRaceDetector {
		t.Skip("under the race detector the bytes charged to an operation are the detector's bookkeeping " +
			"as much as the program's; make gates runs this in a plain build")
	}

	c := msgpack.Codec[record]()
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

// TestTheEncodingIsStableForWhatTheLibrarySorts pins the promise the package
// documentation makes and no more: the three map types the encoder sorts are
// stable, and a caller who needs that of every map wants CBOR instead.
func TestTheEncodingIsStableForWhatTheLibrarySorts(t *testing.T) {
	c := msgpack.Codec[map[string]string]()
	first := map[string]string{"a": "1", "bb": "2", "c": "3", "dddd": "4", "e": "5", "f": "6", "g": "7", "h": "8"}
	second := map[string]string{}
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

// TestAValueMayNotAnnounceMoreThanItCarries is the defect this package's check
// exists for. The library underneath allocates for an announced length before
// it has read anything: five bytes asking for twenty million elements cost
// three hundred megabytes. Refusing the claim costs nothing.
func TestAValueMayNotAnnounceMoreThanItCarries(t *testing.T) {
	bombs := map[string][]byte{
		"an array of twenty million":  {0xdd, 0x01, 0x31, 0x2d, 0x00},
		"an array of four billion":    {0xdd, 0xff, 0xff, 0xff, 0xff},
		"a map of four billion pairs": {0xdf, 0xff, 0xff, 0xff, 0xff},
		"a string of four billion":    {0xdb, 0xff, 0xff, 0xff, 0xff},
		"binary of four billion":      {0xc6, 0xff, 0xff, 0xff, 0xff},
		"an array of sixty thousand":  {0xdc, 0xff, 0xff},
		"a nested pair of claims":     {0x91, 0xdd, 0xff, 0xff, 0xff, 0xff},
	}

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for name, src := range bombs {
		var v []any
		if _, err := msgpack.Codec[[]any]().Decode(src); !errors.Is(err, iqkvs.ErrCorrupt) {
			t.Errorf("%s decoded with err=%v", name, err)
		}
		_ = v
	}
	runtime.ReadMemStats(&after)

	// A megabyte is far above what refusing seven short values costs and far
	// below what believing any one of them would.
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 1<<20 {
		t.Errorf("refusing %d hostile values allocated %d bytes", len(bombs), grew)
	}
}

func TestDecodingRefusesWhatItCannotRead(t *testing.T) {
	deep := make([]byte, 0, msgpack.MaxNesting+2)
	for range msgpack.MaxNesting + 1 {
		deep = append(deep, 0x91) // an array of one, once past the limit
	}
	deep = append(deep, 0x01)

	for name, src := range map[string][]byte{
		"empty":                    {},
		"a truncated length":       {0xdd, 0x00},
		"the reserved byte":        {0xc1},
		"an element short":         {0x92, 0x01},
		"trailing bytes":           {0x01, 0x02},
		"a truncated string":       {0xa5, 'a', 'b'},
		"too deeply nested":        deep,
		"a map missing its value":  {0x81, 0xa1, 'a'},
		"text that was never this": []byte("{\"json\": true}"),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := msgpack.Codec[any]().Decode(src); !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("decoded with err=%v", err)
			}
		})
	}
}

// tree is a type that contains itself, so its type sets no limit on how deep
// a value of it nests.
type tree struct {
	Kids []tree `msgpack:"kids"`
}

// TestEncodingRefusesAValueNestedPastTheLimit is the write side of the depth
// refusal. Decode refuses a value nested more than MaxNesting deep, and Encode
// wrote one, so a value this package stored was refused on every read. Encode
// now refuses it as an invalid argument, and leaves the caller's buffer alone.
// The values are an any nesting arrays and a type that contains itself, whose
// types do not bound their depth; a value exactly at the limit is written and
// read.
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
			n := msgpack.MaxNesting
			if over {
				n++
			}
			return msgpack.Codec[any]().Encode(dst, arrays(n))
		},
		"a type that contains itself": func(dst []byte, over bool) ([]byte, error) {
			n := msgpack.MaxNesting/2 - 1
			if over {
				n++
			}
			return msgpack.Codec[tree]().Encode(dst, trees(n))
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
		if _, err := msgpack.Codec[any]().Decode(src); err != nil {
			t.Errorf("%s nested to the limit was written and then refused: %v", name, err)
		}
	}
}

// TestNestingToTheLimitIsAccepted is the other side of the depth refusal: the
// limit is where reading stops, not one short of it.
func TestNestingToTheLimitIsAccepted(t *testing.T) {
	src := make([]byte, 0, msgpack.MaxNesting+1)
	for range msgpack.MaxNesting {
		src = append(src, 0x91)
	}
	src = append(src, 0x01)
	if _, err := msgpack.Codec[any]().Decode(src); err != nil {
		t.Errorf("a value nested exactly %d deep: %v", msgpack.MaxNesting, err)
	}
}

func TestEncodingRefusesAValueItCannotRepresent(t *testing.T) {
	prefix := []byte("keep me")
	got, err := msgpack.Codec[chan int]().Encode(prefix, make(chan int))
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("encoding a channel gave err=%v", err)
	}
	if !bytes.Equal(got, prefix) {
		t.Errorf("the caller's buffer came back as %q", got)
	}
}

// TestThisIsNotAnIdentityCodec is the claim the codec contract attaches consequences to,
// so it is tested rather than assumed.
func TestThisIsNotAnIdentityCodec(t *testing.T) {
	if _, ok := any(msgpack.Codec[[]byte]()).(iqkvs.IdentityCodec); ok {
		t.Fatal("this codec claims to pass bytes through unchanged")
	}

	store := memory.NewReadMostly(memory.Config{})
	defer func() {
		if err := iqkvs.Close(store); err != nil {
			t.Error(err)
		}
	}()

	under := store.Descriptor().Capabilities
	typed := iqkvs.Typed(store, msgpack.Codec[record]()).Descriptor().Capabilities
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

// TestAStringThatIsNotUTF8RoundTrips records where this encoding sits on the
// question the three modules answer differently. MessagePack's string type is
// nominally UTF-8 and nothing here enforces it, so a Go string holding any
// bytes is written and read back unchanged.
func TestAStringThatIsNotUTF8RoundTrips(t *testing.T) {
	c := msgpack.Codec[record]()
	want := record{User: "\xff\xfe not text at all", Raw: []byte{0xff}}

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
}

// TestTimestampsAreReadWhereverTheyAre is what refusing a value inside an
// extension's payload must leave alone. A timestamp is an extension, and the
// library reads its payload as bytes, which this package allows anywhere. The
// timestamp chosen has a payload beginning 0x85, which is a map of five pairs
// to anything that starts a value there.
func TestTimestampsAreReadWhereverTheyAre(t *testing.T) {
	at := time.Unix(1_700_000_000, 0x85<<22)
	type stamped struct {
		At     time.Time            `msgpack:"at"`
		ByName map[string]time.Time `msgpack:"by_name"`
		Any    []any                `msgpack:"any"`
		Loose  map[string]any       `msgpack:"loose"`
	}
	want := stamped{
		At:     at,
		ByName: map[string]time.Time{"a": at, "b": at.Add(time.Second)},
		Any:    []any{at, "between", at},
		Loose:  map[string]any{"at": at},
	}

	c := msgpack.Codec[stamped]()
	encoded, err := c.Encode(nil, want)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(encoded, []byte{0xd7, 0xff, 0x85}) {
		t.Fatalf("the timestamp was not written with the payload this test is about: %x", encoded)
	}
	got, err := c.Decode(encoded)
	if err != nil {
		t.Fatalf("this package refused its own encoding: %v", err)
	}
	if !got.At.Equal(want.At) || !got.ByName["a"].Equal(at) || !got.ByName["b"].Equal(at.Add(time.Second)) {
		t.Errorf("the timestamps came back as %v and %v", got.At, got.ByName)
	}
	if len(got.Any) != 3 || !got.Any[0].(time.Time).Equal(at) || got.Any[1] != "between" || !got.Any[2].(time.Time).Equal(at) {
		t.Errorf("the timestamps in a slice came back as %v", got.Any)
	}
	if got, ok := got.Loose["at"].(time.Time); !ok || !got.Equal(at) {
		t.Errorf("the timestamp in a map came back as %v", got)
	}
}

// TestAnEmptyExtensionPayloadIsNotRefused is the edge of the refusal. Where an
// empty payload begins is where the next value does, so that position is not
// refused, and the value after an empty extension is read.
func TestAnEmptyExtensionPayloadIsNotRefused(t *testing.T) {
	src := []byte{0x92, 0xc7, 0x00, 0x05, 0x01} // an empty extension of type 5, then 1
	got, err := msgpack.Codec[[]vmsgpack.RawMessage]().Decode(src)
	if err != nil {
		t.Fatalf("an array holding an empty extension and a number was refused: %v", err)
	}
	if len(got) != 2 || !bytes.Equal(got[0], src[1:4]) || !bytes.Equal(got[1], src[4:]) {
		t.Errorf("the elements came back as %x", got)
	}
}

// TestAMapInsideAnExtensionIsRefused pins what the refusal costs. The library
// reads a map out of an extension's payload when a map is what it expected, and
// this package does not let it, because nothing inside a payload is checked. A
// map wrapped that way is refused even when it is well formed, which is the
// price of reading a payload as the format says it is.
func TestAMapInsideAnExtensionIsRefused(t *testing.T) {
	wrapped := []byte{0xc7, 0x03, 0x01, 0x81, 0xa0, 0xc0} // an extension of type 1 holding {"": nil}
	_, err := msgpack.Codec[map[string]any]().Decode(wrapped)
	if !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Fatalf("a map read out of an extension's payload gave err=%v", err)
	}
	if !strings.Contains(err.Error(), "extension's payload") {
		t.Errorf("the refusal does not say why: %v", err)
	}

	// The same map after a dozen timestamps, which is more extensions than
	// the reader keeps without allocating, so the refusal is not only for a
	// value with a few.
	type later struct {
		Times []time.Time    `msgpack:"times"`
		Map   map[string]any `msgpack:"map"`
	}
	times := make([]time.Time, 12)
	for i := range times {
		times[i] = time.Unix(1_700_000_000+int64(i), 1)
	}
	src, err := msgpack.Codec[later]().Encode(nil, later{Times: times, Map: map[string]any{"": nil}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := msgpack.Codec[later]().Decode(src); err != nil {
		t.Fatalf("a dozen timestamps and a map were refused: %v", err)
	}
	plain := []byte{0x81, 0xa0, 0xc0}
	at := bytes.Index(src, plain)
	if at < 0 {
		t.Fatalf("the map is not where this test expects it: %x", src)
	}
	src = append(append(src[:at:at], wrapped...), src[at+len(plain):]...)
	if _, err := msgpack.Codec[later]().Decode(src); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("a map read out of an extension's payload after a dozen timestamps gave err=%v", err)
	}
}

// viaDecoder is an extension type whose registered decoder reads its payload
// as MessagePack through the library's decoder.
type viaDecoder struct{ S string }

// viaBytes is an extension type that takes its payload as bytes.
type viaBytes struct{ B []byte }

func (v *viaBytes) MarshalMsgpack() ([]byte, error) { return append([]byte(nil), v.B...), nil }
func (v *viaBytes) UnmarshalMsgpack(b []byte) error {
	v.B = append([]byte(nil), b...)
	return nil
}

// TestARegisteredExtensionReadsItsPayloadAsBytesOnly pins what the package
// documentation says of extensions a program registers. One that takes its
// payload as bytes is read as before. One whose decoder starts reading the
// payload as MessagePack through the decoder it is given is refused, because
// that payload was not checked either, unless the extension is a fixext1 whose
// byte is a fixint, which TestAFixext1PayloadThatIsAFixintIsRead covers.
func TestARegisteredExtensionReadsItsPayloadAsBytesOnly(t *testing.T) {
	const decoderID, bytesID = 77, 78
	vmsgpack.RegisterExtDecoder(decoderID, (*viaDecoder)(nil), func(d *vmsgpack.Decoder, v reflect.Value, _ int) error {
		s, err := d.DecodeString()
		if err != nil {
			return err
		}
		v.Interface().(*viaDecoder).S = s
		return nil
	})
	vmsgpack.RegisterExt(bytesID, (*viaBytes)(nil))
	t.Cleanup(func() {
		vmsgpack.UnregisterExt(decoderID)
		vmsgpack.UnregisterExt(bytesID)
	})

	type holder struct {
		X viaDecoder `msgpack:"x"`
	}
	// {"x": an extension of type 77 whose payload is the string "hi"}
	src := []byte{0x81, 0xa1, 'x', 0xc7, 0x03, decoderID, 0xa2, 'h', 'i'}
	if got, err := msgpack.Codec[holder]().Decode(src); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("an extension decoded through the decoder came back as %+v with err=%v", got, err)
	}

	type bytesHolder struct {
		X *viaBytes `msgpack:"x"`
	}
	want := bytesHolder{X: &viaBytes{B: []byte{0xa2, 'h', 'i'}}}
	encoded, err := msgpack.Codec[bytesHolder]().Encode(nil, want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := msgpack.Codec[bytesHolder]().Decode(encoded)
	if err != nil || got.X == nil || !bytes.Equal(got.X.B, want.X.B) {
		t.Errorf("an extension taking its payload as bytes came back as %+v with err=%v", got, err)
	}
}

// named is an element whose strings the library interns: the encoder writes
// the second and later appearances of a string of three bytes or more as a
// reference to the first, a fixext of type -128 holding the first's index, in
// one byte up to 255 and in two past that.
//
// Any is left out when it is nil, because the library reads a nil in an
// interface field tagged intern back as the empty string, which the package
// documentation records, and the round trip here is of whole values.
type named struct {
	Name string `msgpack:"name,intern"`
	Any  any    `msgpack:"any,omitempty,intern"`
}

// TestEveryRepeatedInternedStringRoundTrips is the promise a codec makes,
// held at every index the encoder writes a reference with. The library reads a
// one-byte index with ReadByte, at the first byte of the payload, which is the
// reader the refusal of a value begun inside a payload is on, and an index from
// 128 to 223 is not a fixint; those values were refused as corrupt though this
// package wrote them. A two-byte index is read with Read, as bytes. The last
// string repeats once at the end, in both fields, and the value is read back
// whole.
func TestEveryRepeatedInternedStringRoundTrips(t *testing.T) {
	const distinct = 300
	name := func(i int) string { return "name-" + strconv.Itoa(i) }
	// Each name once, which interns it at its position, and then the one
	// under test twice, in both fields.
	first := make([]named, 0, distinct+1)
	for i := range distinct {
		first = append(first, named{Name: name(i)})
	}
	c := msgpack.Codec[[]named]()

	for i := range distinct {
		v := append(append([]named(nil), first...), named{Name: name(i), Any: name(i)})
		src, err := c.Encode(nil, v)
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.Decode(src)
		switch {
		case err != nil:
			t.Errorf("a repeat of the interned string at index %d was refused: %v", i, err)
		case !reflect.DeepEqual(got, v):
			t.Errorf("a value repeating the interned string at index %d came back as a different value", i)
		}
	}
}

// TestAnInternedStringsIndexIsNotAMapsLength is what reading every interned
// string's index costs the refusal, and why it is safe. The reader hands over
// the byte of a fixext1 of type -128 whatever it is, and where the library
// expects a map it reads that byte as a map's header. A fixmap's pairs are the
// values after it, which the check walked, so that is read; a map16's or a
// map32's length is the bytes after it, which the check walked as something
// else, and reading them is refused. TestADecodeAllocatesNoMoreThanItsInputPaysFor
// holds the same values to what they may allocate.
func TestAnInternedStringsIndexIsNotAMapsLength(t *testing.T) {
	c := msgpack.Codec[[]map[string]string]()
	for name, src := range map[string][]byte{
		// [the interned-string extension holding a map16's code, uint16 0xffff]
		"a map16": {0x92, 0xd4, 0x80, 0xde, 0xcd, 0xff, 0xff},
		// [the interned-string extension holding a map32's code, uint32 1<<20]
		"a map32": {0x92, 0xd4, 0x80, 0xdf, 0xce, 0x00, 0x10, 0x00, 0x00},
	} {
		got, err := c.Decode(src)
		if !errors.Is(err, iqkvs.ErrCorrupt) || !strings.Contains(err.Error(), "inside an extension's payload") {
			t.Errorf("%s read out of an interned string's index came back as %d maps with err=%v", name, len(got), err)
		}
	}

	// [the interned-string extension holding a fixmap's code, "k", "v"]: the
	// map is {"k": "v"}, read from the values after the extension, and the
	// array then has no third element.
	src := []byte{0x93, 0xd4, 0x80, 0x81, 0xa1, 'k', 0xa1, 'v'}
	if _, err := c.Decode(src); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("a fixmap read out of an interned string's index gave err=%v", err)
	}
}

// TestAMapWithKeysThatAreNotStringsIsReadIntoAnInterface is a value this
// package wrote and refused. The library reads a map it finds where it expects
// an interface as a map[string]any, reading every key as a string, so a map
// with any other key, held in an any, in a []any or in an interface field, was
// written and then refused on every read. Such a map is now read as a
// map[any]any, with a key that is text read as a string, as the library reads
// one into a map[string]any; a map whose keys are all text is read as before.
func TestAMapWithKeysThatAreNotStringsIsReadIntoAnInterface(t *testing.T) {
	type holder struct {
		Extra any `msgpack:"extra"`
	}
	c := msgpack.Codec[any]()
	for name, v := range map[string]any{
		"a map of ints":                       map[int]string{1: "a", 2: "b"},
		"a map of mixed keys":                 map[any]any{1: "one", "two": 2, true: nil},
		"a map of ints in a slice":            []any{map[int]int{1: 2}},
		"a map of ints in a map":              map[string]any{"inner": map[uint64]bool{7: true}},
		"a map of ints in an interface field": holder{Extra: map[int8]string{-1: "x"}},
	} {
		src, err := c.Encode(nil, v)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if _, err := c.Decode(src); err != nil {
			t.Errorf("%s: this package refused its own encoding: %v", name, err)
		}
	}

	// {1: "one", "two": 2, the bytes "three": 3}: a key of bytes is read as
	// a string, as the library reads one into a map[string]any, since a Go
	// map cannot hold a []byte key.
	src := []byte{0x83, 0x01, 0xa3, 'o', 'n', 'e', 0xa3, 't', 'w', 'o', 0x02, 0xc4, 0x05, 't', 'h', 'r', 'e', 'e', 0x03}
	got, err := c.Decode(src)
	m, ok := got.(map[any]any)
	if err != nil || !ok || len(m) != 3 || m[int8(1)] != "one" || m["two"] != int8(2) || m["three"] != int8(3) {
		t.Errorf("a map of mixed keys came back as a %T of %d with err=%v", got, len(m), err)
	}

	// A map whose keys are all text is still a map[string]any.
	src, err = c.Encode(nil, map[string]int{"a": 1})
	if err != nil {
		t.Fatal(err)
	}
	switch got, err := c.Decode(src); {
	case err != nil:
		t.Error(err)
	default:
		if _, ok := got.(map[string]any); !ok {
			t.Errorf("a map of strings came back as a %T", got)
		}
	}
}

// TestAMapKeyNoGoMapCanHoldIsCorruptRatherThanAPanic holds decoding to its
// promise never to panic. Where a map's key type is an interface, the library
// reads an array key as a []any and a map key as a map, and a Go map cannot
// hold either: it panicked, from inside reflect, for five bytes of input. Such
// a value is refused as corrupt. TestAKeyNoGoMapCanHoldIsRefusedWhenItIsWritten
// is the write side.
func TestAMapKeyNoGoMapCanHoldIsCorruptRatherThanAPanic(t *testing.T) {
	for name, src := range map[string][]byte{
		"an array key": {0x81, 0x92, 0x01, 0x02, 0x01},      // {[1, 2]: 1}
		"a map key":    {0x81, 0x81, 0xa1, 'k', 0x01, 0x01}, // {{"k": 1}: 1}
	} {
		for _, d := range []struct {
			name   string
			decode func([]byte) error
		}{
			{"map[any]int", func(b []byte) error { _, err := msgpack.Codec[map[any]int]().Decode(b); return err }},
			{"any", func(b []byte) error { _, err := msgpack.Codec[any]().Decode(b); return err }},
			{"[]any", func(b []byte) error {
				_, err := msgpack.Codec[[]any]().Decode(append([]byte{0x91}, b...))
				return err
			}},
		} {
			if err := d.decode(src); !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("%s read as %s gave err=%v", name, d.name, err)
			}
		}
	}
}

// keyed is a struct used as a map key, which is written as a map.
type keyed struct{ A, B int }

// TestAKeyNoGoMapCanHoldIsRefusedWhenItIsWritten is the write side of the
// refusal above. An array or a struct key in a map whose key type is an
// interface is written as a MessagePack array or map, which reads back as a
// slice or a map, so Encode wrote a value Decode refused on every read. Encode
// now refuses it as an invalid argument, and leaves the caller's buffer alone,
// wherever the map is: the type itself, a field, or an interface holding it. A
// value of the same types with keys a Go map can hold is written and read.
func TestAKeyNoGoMapCanHoldIsRefusedWhenItIsWritten(t *testing.T) {
	type holder struct {
		M     map[any]int `msgpack:"m"`
		Extra any         `msgpack:"extra"`
	}
	kept := []byte("kept")
	for name, try := range map[string]func(dst []byte, holdable bool) ([]byte, error){
		"a map[any]int": func(dst []byte, holdable bool) ([]byte, error) {
			if holdable {
				return msgpack.Codec[map[any]int]().Encode(dst, map[any]int{"k": 1, 2: 2})
			}
			return msgpack.Codec[map[any]int]().Encode(dst, map[any]int{[2]int{1, 2}: 1})
		},
		"a field": func(dst []byte, holdable bool) ([]byte, error) {
			if holdable {
				return msgpack.Codec[holder]().Encode(dst, holder{M: map[any]int{3: 3}})
			}
			return msgpack.Codec[holder]().Encode(dst, holder{M: map[any]int{keyed{1, 2}: 1}})
		},
		"an interface": func(dst []byte, holdable bool) ([]byte, error) {
			if holdable {
				return msgpack.Codec[any]().Encode(dst, map[any]int{true: 1})
			}
			return msgpack.Codec[any]().Encode(dst, []any{map[any]int{keyed{1, 2}: 1}})
		},
		"an interface field": func(dst []byte, holdable bool) ([]byte, error) {
			if holdable {
				return msgpack.Codec[holder]().Encode(dst, holder{Extra: map[int]int{1: 1}})
			}
			return msgpack.Codec[holder]().Encode(dst, holder{Extra: map[any]int{[1]string{"x"}: 1}})
		},
	} {
		out, err := try(append([]byte(nil), kept...), false)
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s holding a key no Go map can hold was written with err=%v", name, err)
		}
		if !bytes.Equal(out, kept) {
			t.Errorf("%s: the refused Encode returned %d bytes where it was given %d", name, len(out), len(kept))
		}
		if _, err := try(nil, true); err != nil {
			t.Errorf("%s with keys a Go map can hold was refused: %v", name, err)
		}
	}
}

// viaDecoderInt is an extension type whose registered decoder reads its
// payload as a MessagePack integer through the library's decoder.
type viaDecoderInt struct{ N int64 }

// TestAFixext1PayloadThatIsAFixintIsRead is the exception to the refusal, and
// its edges. The payload of a fixext1, the one-byte fixext, is read through
// the decoder when its byte is a fixint, since that is a whole value with
// nothing after it. A fixext1 whose byte begins a longer value is refused, and
// so is a longer fixext whose first byte is a fixint, because what the decoder
// reads after that byte is inside the payload. An ext8, ext16 or ext32 whose
// payload is one fixint byte is refused as well: the library writes every
// one-byte payload as a fixext1, and the exception is no wider than what it
// writes. Where the library expects a map it reads a fixext1's byte as a
// map's header, which a fixint is not, and it refuses it itself.
//
// Each refusal is checked for the reason it gives, because a decoder that
// began a value in the payload would fail as well, on the bytes it read there,
// and wrap that as corrupt data too.
func TestAFixext1PayloadThatIsAFixintIsRead(t *testing.T) {
	const intID = 79
	vmsgpack.RegisterExtDecoder(intID, (*viaDecoderInt)(nil), func(d *vmsgpack.Decoder, v reflect.Value, _ int) error {
		n, err := d.DecodeInt64()
		if err != nil {
			return err
		}
		v.Interface().(*viaDecoderInt).N = n
		return nil
	})
	t.Cleanup(func() { vmsgpack.UnregisterExt(intID) })

	type holder struct {
		X viaDecoderInt `msgpack:"x"`
	}
	c := msgpack.Codec[holder]()
	fixints := []byte{0x00, 0x2a, 0x7f, 0xe0, 0xff}
	for _, b := range fixints {
		// {"x": a fixext1}, whose value is its byte as an int8
		src := []byte{0x81, 0xa1, 'x', 0xd4, intID, b}
		if got, err := c.Decode(src); err != nil || got.X.N != int64(int8(b)) {
			t.Errorf("a fixext1 holding %#02x read through the decoder came back as %+v with err=%v", b, got, err)
		}
	}
	refused := map[string][]byte{
		// {"x": a fixext1}, whose byte is a uint8's code, and nothing after it
		"a fixext1 whose byte begins a uint8": {0x81, 0xa1, 'x', 0xd4, intID, 0xcc},
		// likewise a map16's code
		"a fixext1 whose byte begins a map16": {0x81, 0xa1, 'x', 0xd4, intID, 0xde},
		"a fixext2 beginning a fixint":        {0x81, 0xa1, 'x', 0xd5, intID, 0x2a, 0x00},
		"a fixext4 beginning a fixint":        {0x81, 0xa1, 'x', 0xd6, intID, 0x2a, 0, 0, 0},
	}
	for _, b := range fixints {
		hex := "0x" + strconv.FormatUint(uint64(b), 16)
		refused["an ext8 of length one holding "+hex] = []byte{0x81, 0xa1, 'x', 0xc7, 0x01, intID, b}
		refused["an ext16 of length one holding "+hex] = []byte{0x81, 0xa1, 'x', 0xc8, 0x00, 0x01, intID, b}
		refused["an ext32 of length one holding "+hex] = []byte{0x81, 0xa1, 'x', 0xc9, 0x00, 0x00, 0x00, 0x01, intID, b}
	}
	for name, src := range refused {
		got, err := c.Decode(src)
		if !errors.Is(err, iqkvs.ErrCorrupt) || !strings.Contains(err.Error(), "inside an extension's payload") {
			t.Errorf("%s came back as %+v with err=%v", name, got, err)
		}
	}
	for _, b := range []byte{0x00, 0x7f, 0xe0, 0xff} {
		src := []byte{0x81, 0xa1, 'k', 0xd4, 0x01, b} // {"k": a one-byte extension of type 1}
		if got, err := msgpack.Codec[map[string]map[string]string]().Decode(src); !errors.Is(err, iqkvs.ErrCorrupt) {
			t.Errorf("a map read out of the one-byte payload %#02x came back as %v with err=%v", b, got, err)
		}
	}
}
