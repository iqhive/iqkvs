package msgpack_test

import (
	"errors"
	"maps"
	"runtime"
	"strings"
	"testing"
	"time"

	vmsgpack "github.com/vmihailenco/msgpack/v5"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec/msgpack"
)

// decodeBound is the most one decode of an input of n bytes may allocate.
//
// The per-byte term is what honest values cost. A decoded value is bigger than
// its encoding: a map of one pair is three bytes of MessagePack and a Go map of
// a few hundred bytes. TestTheBoundHoldsForHonestValues holds shapes built to
// cost a lot per byte to this bound, and the worst of them, maps of one pair
// nested as deep as this package reads and decoded into an any, cost 167 bytes
// for each byte of input when it was written. 256 is that with room.
//
// The constant is what a decode costs whatever its input: the value, the
// decoder and reader when their pools are empty, as they are for every decode
// the tests and the fuzz target's confirming run measure, and the error when
// there is one. When this was written the costliest decode in
// TestADecodeAllocatesNoMoreThanItsInputPaysFor allocated 3,352 bytes, or 3,504
// under the race detector. 16 KiB is several times that and a quarter of what
// believing the largest 16-bit string length costs, so the bound tests the
// claim rather than the constant.
//
// It does not cover the first decode of a type, which also fills the library's
// type caches, and the first decode of a struct of a string, a map of slices
// and a slice of times cost 22,864 bytes. A collection does not empty those
// caches, so the tests decode once before they measure, and the fuzz target's
// confirming run is the second decode of its input.
func decodeBound(n int) uint64 { return 256*uint64(n) + 16<<10 }

// decoder is one of the types a decode test reads its inputs as.
type decoder struct {
	name   string
	decode func([]byte) error
}

func decoderOf[T any](name string) decoder {
	return decoder{name, func(b []byte) error { _, err := msgpack.Codec[T]().Decode(b); return err }}
}

// decoders are the types the allocation tests read every input as.
//
// The first four are the types the fuzz target began with, and it reads
// map[string]any and map[any]any as well. The rest are there because the library reads a map
// differently from anything else: where it expects a map and finds an
// extension, it skips the extension's header and reads a map out of the
// payload, so a type with a map in it reaches bytes that a type without one
// never does. Each map type here reaches a different allocation in the
// library once it is there: a map sized by a count, a slice sized by one, a
// string or byte slice read through a buffer, a time read out of an extension,
// and a map inside a map or a slice. The last is a map whose key type is an
// interface, whose keys the library reads as anything at all, and where a map
// held in a key or a value is read by this package's own map decoder.
func decoders() []decoder {
	return []decoder{
		decoderOf[record]("record"),
		decoderOf[any]("any"),
		decoderOf[[]byte]("[]byte"),
		decoderOf[[]int64]("[]int64"),
		decoderOf[map[string]string]("map[string]string"),
		decoderOf[map[string]any]("map[string]any"),
		decoderOf[map[string][]byte]("map[string][]byte"),
		decoderOf[map[string][]int64]("map[string][]int64"),
		decoderOf[map[string][]any]("map[string][]any"),
		decoderOf[map[string][]string]("map[string][]string"),
		decoderOf[map[string]time.Time]("map[string]time.Time"),
		decoderOf[[]map[string]string]("[]map[string]string"),
		decoderOf[map[string]map[string]string]("map[string]map[string]string"),
		decoderOf[map[any]any]("map[any]any"),
	}
}

// allocatedBy reports the bytes f allocates, exactly: runtime.ReadMemStats
// flushes every processor's allocation cache before it reads, so a small
// allocation is counted when it happens rather than when its span is.
func allocatedBy(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// emptyPools runs the two collections that empty a sync.Pool: the first moves
// what a pool holds to its victim cache and the second drops it. The library
// keeps its decoders in a sync.Pool, and a decoder keeps the buffer it last
// read a string or an extension into, so without this a decode measured after
// one that grew that buffer reads into it and allocates nothing for the length
// it believed: a believed 16-bit length is paid for by the first decode that
// meets it, and not by a decode that reuses that decoder.
func emptyPools() {
	runtime.GC()
	runtime.GC()
}

// headers are one of each MessagePack header that announces a length, each
// announcing more than follows it, which in these inputs is nothing.
//
// The 8- and 16-bit headers, fixstr, fixarray and fixmap claim the most they
// can state, and each fixext states the size its code fixes, its type being the
// timestamp's, like the other extensions'. The 32-bit headers claim less than
// they can state, as much as a test can afford to have believed: array32 and
// map32 claim 1,048,576 elements, past the million at which the library caps a
// typed map such as a map[string]string, or a []string (a map[string]any, an
// any holding a map, and a slice of anything else it makes at the length it is
// told); bin32 claims a mebibyte, which the library allocates whole for a byte
// slice; and str32 and ext32 claim 64 MiB, which it allocates whole for a
// string read into a byte slice, and which is sixty-four times the mebibyte by
// which it grows the buffer it reads a string or an extension into.
func headers() map[string][]byte {
	return map[string][]byte{
		"array16":  {0xdc, 0xff, 0xff},
		"array32":  {0xdd, 0x00, 0x10, 0x00, 0x00},
		"map16":    {0xde, 0xff, 0xff},
		"map32":    {0xdf, 0x00, 0x10, 0x00, 0x00},
		"str8":     {0xd9, 0xff},
		"str16":    {0xda, 0xff, 0xff},
		"str32":    {0xdb, 0x04, 0x00, 0x00, 0x00},
		"bin8":     {0xc4, 0xff},
		"bin16":    {0xc5, 0xff, 0xff},
		"bin32":    {0xc6, 0x00, 0x10, 0x00, 0x00},
		"ext8":     {0xc7, 0xff, 0xff},                   // type -1, the timestamp
		"ext16":    {0xc8, 0xff, 0xff, 0xff},             // likewise
		"ext32":    {0xc9, 0x04, 0x00, 0x00, 0x00, 0xff}, // likewise
		"fixext1":  {0xd4, 0xff},                         // a byte and a type, and only the type follows
		"fixext2":  {0xd5, 0xff},                         // likewise, two bytes
		"fixext4":  {0xd6, 0xff},                         // likewise, four
		"fixext8":  {0xd7, 0xff},                         // likewise, eight
		"fixext16": {0xd8, 0xff},                         // likewise, sixteen
		"fixstr":   {0xbf},                               // thirty-one bytes
		"fixarray": {0x9f},                               // fifteen values
		"fixmap":   {0x8f},                               // fifteen pairs
	}
}

// ext wraps payload in an extension of type 1 with an 8-bit length, which is
// enough for every payload built here. ext16 and ext32 do the same with a 16-
// and a 32-bit length, because the check records an extension's payload by its
// header, and each width is a header of its own.
func ext(payload []byte) []byte { return extOf(0xc7, 1)(payload) }

var (
	ext16 = extOf(0xc8, 2)
	ext32 = extOf(0xc9, 4)
)

// extOf returns a function that wraps a payload in the extension header code
// with a length of width bytes and type 1.
func extOf(code byte, width int) func([]byte) []byte {
	return func(payload []byte) []byte {
		out := []byte{code}
		for i := width - 1; i >= 0; i-- {
			out = append(out, byte(len(payload)>>(8*i)))
		}
		return append(append(out, 0x01), payload...)
	}
}

// pairOf is a map of one pair, the empty string to v.
func pairOf(v []byte) []byte { return append([]byte{0x81, 0xa0}, v...) }

// contexts place a header where a decoder will reach it: alone, as an element
// of an array or a map, and inside an extension's payload, which the check
// underneath this package reads as bytes and the library reads as a map when a
// map is what it expected. The payloads are an ext8's, an ext16's and an
// ext32's; a fixext's payload has the size its code fixes, so fixextWrapped
// builds those.
func contexts() map[string]func([]byte) []byte {
	return map[string]func([]byte) []byte{
		"alone":                     func(h []byte) []byte { return h },
		"in an array":               func(h []byte) []byte { return append([]byte{0x91}, h...) },
		"in a map":                  func(h []byte) []byte { return append([]byte{0x81, 0xa1, 'k'}, h...) },
		"as an extension's payload": ext,
		"as an ext16's payload":     ext16,
		"as an ext32's payload":     ext32,
		"in a map in an extension's payload": func(h []byte) []byte {
			return ext(pairOf(h))
		},
		"in a map in an ext16's payload": func(h []byte) []byte {
			return ext16(pairOf(h))
		},
		"in a map in an ext32's payload": func(h []byte) []byte {
			return ext32(pairOf(h))
		},
		"in a map in an extension's payload in an array": func(h []byte) []byte {
			return append([]byte{0x91}, ext(pairOf(h))...)
		},
		"in a map in an extension's payload in a map": func(h []byte) []byte {
			return append([]byte{0x81, 0xa1, 'k'}, ext(pairOf(h))...)
		},
		"in a map in an extension's payload in a map in an extension's payload": func(h []byte) []byte {
			return ext(pairOf(ext(pairOf(h))))
		},
	}
}

// fixextWrapped are five claims read out of a fixext's payload, one for each
// of the five sizes, three fixext1s whose byte is a fixint, and three
// interned-string indexes whose byte is a map's header. A fixext's payload has
// the size its code fixes, so a claim either fits in it, padded, or begins in
// it and takes its length from the values after it, which the check walked as
// something else. A fixext1 whose byte is a fixint is a payload the check
// leaves the decoder free to read, and the library, where it expects a map,
// refuses that byte as a map's header. An interned string's index is the other:
// the reader hands it over whatever it is, and where the library expects a map
// it reads a fixmap's pairs from the values after it and a map16's or a
// map32's length from the bytes after it, which the reader refuses.
func fixextWrapped() map[string][]byte {
	return map[string][]byte{
		// [fixext1 holding a map16's code, uint16 0xffff]: the map's length is the uint16's code and first byte
		"map16 in a fixext1's payload": {0x92, 0xd4, 0x01, 0xde, 0xcd, 0xff, 0xff},
		// [fixext2 holding a map16's code and a length byte, -1]
		"map16 in a fixext2's payload": {0x92, 0xd5, 0x01, 0xde, 0xff, 0xff},
		// [fixext4 holding {"": a str32's code and a length byte}, 0, 0, 0]
		"str32 in a map in a fixext4's payload": {0x94, 0xd6, 0x01, 0x81, 0xa0, 0xdb, 0x04, 0x00, 0x00, 0x00},
		// fixext8 holding {"": a str32 of 64 MiB} and a byte of padding
		"str32 in a map in a fixext8's payload": {0xd7, 0x01, 0x81, 0xa0, 0xdb, 0x04, 0x00, 0x00, 0x00, 0x00},
		// fixext16 holding {"": a str32 of 64 MiB} and padding
		"str32 in a map in a fixext16's payload": {0xd8, 0x01, 0x81, 0xa0, 0xdb, 0x04, 0x00, 0x00, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0},
		// [fixext1 holding 5, nil]
		"a positive fixint in a fixext1's payload": {0x92, 0xd4, 0x01, 0x05, 0xc0},
		// {"k": fixext1 holding -1}
		"a negative fixint in a fixext1's payload": {0x81, 0xa1, 'k', 0xd4, 0x01, 0xff},
		// [a reference to the first interned string, which there is none of, nil]
		"an interned string's index in a fixext1's payload": {0x92, 0xd4, 0x80, 0x00, 0xc0},
		// [a reference to interned string 222, a map16's code, uint16 0xffff]: read as a map, its length is 0xcdff
		"a map16's code as an interned string's index": {0x92, 0xd4, 0x80, 0xde, 0xcd, 0xff, 0xff},
		// [a reference to interned string 223, a map32's code, uint32 1<<20]: read as a map, its length is 0xce001000
		"a map32's code as an interned string's index": {0x92, 0xd4, 0x80, 0xdf, 0xce, 0x00, 0x10, 0x00, 0x00},
		// [a reference to interned string 143, a fixmap's code of fifteen pairs, nil]
		"a fixmap's code as an interned string's index": {0x92, 0xd4, 0x80, 0x8f, 0xc0},
	}
}

// shortPayloads are claims that begin in an ext8's, an ext16's or an ext32's
// payload of one or two bytes and take the rest of their length from the
// values after it, which the check walked as something else: a map32's code
// alone, and a map16's code with the first byte of its length. contexts() puts
// one- and two-byte headers in these extensions too, but those claim at most
// fifteen pairs or elements or 255 bytes, which the bound pays for, so none of
// them fails when such a payload goes unrecorded; these claims do.
func shortPayloads() map[string][]byte {
	inputs := map[string][]byte{}
	for name, wrap := range map[string]func([]byte) []byte{"ext8": ext, "ext16": ext16, "ext32": ext32} {
		// {"k": a map32's code, 0: 15, -1: -1}: the map's length is 0x000fffff
		inputs["map32 in a one-byte "+name+" payload"] = append(append([]byte{0x83, 0xa1, 'k'}, wrap([]byte{0xdf})...), 0x00, 0x0f, 0xff, 0xff)
		// {"k": a map16's code and 0xff, -1: -1}: the map's length is 0xffff
		inputs["map16 in a two-byte "+name+" payload"] = append(append([]byte{0x82, 0xa1, 'k'}, wrap([]byte{0xde, 0xff})...), 0xff, 0xff)
	}
	return inputs
}

// Allocation checks must have deterministic inputs independent of a fuzz corpus.
func allocationInputs() map[string][]byte {
	return map[string][]byte{
		"short payload 1": []byte("\x97\xc000\xc0\xd70\x81\xa0\xc6\xc2000000"),
		"short payload 2": []byte("\x97\xc000\xc0\xd70\x81\xa0\xc6\xc2090000"),
		"short payload 3": []byte("\x97\xc0\xff0\xc0\xd70\x81\xa0\xc6\xc2000000"),
		"short payload 4": []byte("\x97\xc000\xc0\xd70\xdf000000000"),
	}
}

// TestADecodeAllocatesNoMoreThanItsInputPaysFor bounds adversarial lengths,
// including lengths hidden in extension payloads or interned strings. A short
// payload must not trigger allocations unrelated to the bytes available.
//
// The twenty-one headers in headers() are held to decodeBound in the twelve
// places contexts() puts them, read as each of the fourteen types in decoders,
// and so are the five claims, three fixint payloads and three interned-string
// indexes in fixextWrapped(), the
// six claims in shortPayloads() and the four standalone short payloads.
// Each decode is measured with the library's pools emptied, so that the decode
// before it, which pays for the type caches, has not also paid for the claim.
func TestADecodeAllocatesNoMoreThanItsInputPaysFor(t *testing.T) {
	inputs := allocationInputs()
	maps.Copy(inputs, fixextWrapped())
	maps.Copy(inputs, shortPayloads())
	for hname, h := range headers() {
		for cname, place := range contexts() {
			inputs[hname+" "+cname] = place(h)
		}
	}

	for name, src := range inputs {
		for _, d := range decoders() {
			// Once to fill the library's type caches, which are paid for
			// once per type rather than per decode, and once measured, from
			// empty pools.
			_ = d.decode(src)
			emptyPools()
			var err error
			grew := allocatedBy(func() { err = d.decode(src) })
			if err != nil && !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("%s as %s: a failure that is not corrupt data: %v", name, d.name, err)
			}
			if bound := decodeBound(len(src)); grew > bound {
				t.Errorf("%s as %s: %d bytes allocated %d, over the bound of %d", name, d.name, len(src), grew, bound)
			}
		}
	}
}

// TestTheBoundHoldsForHonestValues is the other side of decodeBound: a bound
// that an honest value breaks would make the fuzz target report values this
// package wrote. The values are the round-trip values, and shapes built to cost
// a lot of heap per byte of input, which are many small containers. Each is
// measured from empty pools, as the fuzz target's confirming decode is.
func TestTheBoundHoldsForHonestValues(t *testing.T) {
	smallMaps := make([]any, 4000)
	for i := range smallMaps {
		smallMaps[i] = map[string]any{"": nil}
	}
	emptyMaps := make([]any, 4000)
	for i := range emptyMaps {
		emptyMaps[i] = map[string]any{}
	}
	oneElement := make([]any, 4000)
	for i := range oneElement {
		oneElement[i] = []any{nil}
	}
	shortStrings := make([]any, 4000)
	for i := range shortStrings {
		shortStrings[i] = "a"
	}
	var chain any
	for range msgpack.MaxNesting - 1 {
		chain = map[string]any{"": chain}
	}
	chains := make([]any, 100)
	for i := range chains {
		chains[i] = chain
	}
	times := make([]any, 1000)
	for i := range times {
		times[i] = time.Unix(int64(i)<<20, int64(i)*1000)
	}
	honest := map[string]any{
		"many maps of one pair":                      smallMaps,
		"many empty maps":                            emptyMaps,
		"many arrays of one":                         oneElement,
		"many one-byte strings":                      shortStrings,
		"many times":                                 times,
		"maps of one pair nested as deep as is read": chains,
		"a map of a thousand keys":                   bigMap(1000),
	}
	for name, v := range values() {
		honest["record "+name] = v
	}

	for name, v := range honest {
		src, err := msgpack.Codec[any]().Encode(nil, v)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range decoders() {
			_ = d.decode(src)
			emptyPools()
			grew := allocatedBy(func() { _ = d.decode(src) })
			if bound := decodeBound(len(src)); grew > bound {
				t.Errorf("%s as %s: %d honest bytes allocated %d, over the bound of %d", name, d.name, len(src), grew, bound)
			}
			if testing.Verbose() && grew > uint64(len(src))*64 {
				t.Logf("%s as %s: %d bytes allocated %d, %.0f a byte", name, d.name, len(src), grew, float64(grew)/float64(len(src)))
			}
		}
	}
}

// TestALargeElementCostsTwiceItsSizeForEachElement pins what the package
// documentation says the check leaves to the caller: it holds an array's
// announced length to the bytes left, a byte an element, and not to the size
// of the Go elements the library makes, which it allocates before it reads the
// first, twice over for a slice it reads by reflection and once for a []string
// or an any. An array of 16,384 nils is 16,387 bytes. Read as a slice of a
// 1 KiB element it costs twice 16 MiB; read as a []any, whose elements are 16
// bytes, twice 256 KiB; and read as a []string or an any, once 256 KiB. Each
// is held to the copies the documentation counts and less than half of one
// more. The figures are logged, the first for the documentation's example.
// None of the types the fuzz target reads has an element this large, so this
// is the only place the cost is measured.
func TestALargeElementCostsTwiceItsSizeForEachElement(t *testing.T) {
	const n, size = 16_384, 1024
	src := append([]byte{0xdc, n >> 8, n & 0xff}, strings.Repeat("\xc0", n)...)
	type kibStruct struct{ A [size]byte }
	for _, c := range []struct {
		d            decoder
		elem, copies uint64
	}{
		{decoderOf[[][size]byte]("[][1024]byte"), size, 2},
		{decoderOf[[]kibStruct]("a slice of a 1 KiB struct"), size, 2},
		{decoderOf[[]any]("[]any"), 16, 2},
		{decoderOf[[]string]("[]string"), 16, 1},
		{decoderOf[any]("any"), 16, 1},
	} {
		_ = c.d.decode(src)
		emptyPools()
		var err error
		grew := allocatedBy(func() { err = c.d.decode(src) })
		if err != nil {
			t.Fatalf("%s: %v", c.d.name, err)
		}
		least := c.copies * n * c.elem
		if grew < least || grew >= least+n*c.elem/2 {
			t.Errorf("%d nils read as %s allocated %d, not %d times the %d bytes of elements, as the documentation says", n, c.d.name, grew, c.copies, n*c.elem)
		}
		t.Logf("%d bytes read as %s allocated %d", len(src), c.d.name, grew)
	}
}

// takesBytes is a type that decodes itself from the bytes of its value, which
// the library hands it by recording what it reads while skipping the value.
type takesBytes struct{ B []byte }

func (v *takesBytes) UnmarshalMsgpack(b []byte) error {
	v.B = append(v.B[:0], b...)
	return nil
}

// TestAllocationAfterAFailedDecodeIsWhatItWasBefore holds a failed decode to
// what it leaves behind for the decodes after it.
//
// The library reads a RawMessage, and a type with an UnmarshalMsgpack method,
// by recording every byte it reads while it skips the value. It stops
// recording when the skip succeeds, and not when it fails, and nothing that
// returns a decoder to its pool or resets one stops it either. A decoder whose
// skip failed and that went back to the pool would append every byte of every
// later decode that got it to one buffer, which grows until two collections
// empty the pool or a later RawMessage or Unmarshaler read through that
// decoder succeeds.
//
// Both values here are refused because the decoder reads one more value than
// the check walked: where it expects a map and finds an empty extension, it
// skips the extension and reads the value after it as the map, and the value
// that should have been the record's last is not there when it gets to it.
// GOMAXPROCS is one so that the pool hands the same decoder back, which is
// what makes a leak show as a thousand honest decodes costing more after the
// failure than before it. It is named for make gates, which runs the
// allocation tests in the plain build: the race detector's sync.Pool drops a
// quarter of what it is given, so there the leaked decoder is lost within a
// few decodes and the test would pass with the defect back.
func TestAllocationAfterAFailedDecodeIsWhatItWasBefore(t *testing.T) {
	if msgpackRaceDetector {
		t.Skip("the race detector's sync.Pool drops a quarter of what it is given, so a decoder left in the pool " +
			"does not stay there to be measured; make gates runs this in the plain build")
	}
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))

	type raw struct {
		M map[string]any      `msgpack:"m"`
		R vmsgpack.RawMessage `msgpack:"r"`
	}
	type unmarshaled struct {
		M map[string]any `msgpack:"m"`
		R *takesBytes    `msgpack:"r"`
	}
	// {"m": an empty extension of type 1, {}: "r"}: the decoder reads {} as m
	// and "r" as the next key, and then there is nothing to record.
	failing := []byte{0x82, 0xa1, 'm', 0xc7, 0x00, 0x01, 0x80, 0xa1, 'r'}

	honest, err := msgpack.Codec[map[string]string]().Encode(nil, map[string]string{"k": strings.Repeat("v", 4000)})
	if err != nil {
		t.Fatal(err)
	}
	c := msgpack.Codec[map[string]string]()
	thousand := func() uint64 {
		return allocatedBy(func() {
			for range 1000 {
				if _, err := c.Decode(honest); err != nil {
					t.Fatal(err)
				}
			}
		})
	}

	for _, d := range []decoder{decoderOf[raw]("a RawMessage"), decoderOf[unmarshaled]("an Unmarshaler")} {
		emptyPools()
		_ = thousand()
		before := thousand()
		if err := d.decode(failing); !errors.Is(err, iqkvs.ErrCorrupt) {
			t.Fatalf("the value that fails inside %s gave err=%v", d.name, err)
		}
		if after := thousand(); after > 2*before {
			t.Errorf("a thousand honest decodes allocated %d before a decode failed inside %s and %d after it",
				before, d.name, after)
		}
	}
}

// prefilled is a type no other test decodes, with an element large enough
// that keeping a few hundred of them shows.
type prefilled struct{ B [4096]byte }

// TestADecodeKeepsNothingForTheTypeItReads holds Decode to leaving nothing
// behind once it returns: no goroutine and no memory kept for the types it
// reads.
//
// The library's UsePreallocateValues does not make room for a declared length.
// It makes the decoder take each new map key and value, pointer target and
// extension value from a channel of 256 that a goroutine, started on the first
// use of a type and never stopped, keeps full. Decode called it before Reset,
// which clears it, so it never took effect; set after Reset, the first decode
// of a map[string]prefilled allocated about a megabyte, kept it after a
// collection, and left a goroutine running, while each later decode allocated
// what it did without it. The call is gone, and this is what fails if it comes
// back in effect.
func TestADecodeKeepsNothingForTheTypeItReads(t *testing.T) {
	c := msgpack.Codec[map[string]prefilled]()
	src, err := c.Encode(nil, map[string]prefilled{"k": {}})
	if err != nil {
		t.Fatal(err)
	}

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	goroutines := runtime.NumGoroutine()
	if _, err := c.Decode(src); err != nil {
		t.Fatal(err)
	}
	if now := runtime.NumGoroutine(); now > goroutines {
		t.Errorf("a decode left %d goroutines running that were not before it", now-goroutines)
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	if msgpackRaceDetector {
		return // the detector's own bookkeeping is in the heap figure
	}
	if kept := int64(after.HeapAlloc) - int64(before.HeapAlloc); kept > 256<<10 {
		t.Errorf("a decode of %d bytes left %d bytes of heap behind it", len(src), kept)
	}
}
