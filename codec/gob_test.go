package codec_test

import (
	"bytes"
	"encoding/gob"
	"errors"
	"math"
	"math/rand"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/internal/goutil"
)

// gobRegistered registers, once, the concrete types the gob tests put in an
// interface value, which gob requires before it decodes one. It is a package
// variable rather than an init so that the linter's no-init rule holds.
//
// Every type here is small, because FuzzCodecsNeverPanic decodes gobValue,
// whose Any field can name any of them, and holds each decode to decodeBound.
var _ = func() bool {
	gob.Register(gobValue{})
	gob.Register([]gobValue(nil))
	gob.Register([]int(nil))
	gob.Register(map[string]int(nil))
	gob.Register([]any(nil))
	gob.Register(map[string]any(nil))
	gob.Register([]gobFoo(nil))
	gob.Register(map[string]gobFoo(nil))
	gob.Register(gobBar{})
	gob.Register(gobBaz{})
	gob.Register([2]gobBaz{})
	gob.Register(gobOther{})
	gob.Register([]gobOther(nil))
	gob.RegisterName("gobShapeA", gobFooMap(nil))
	gob.RegisterName("gobShapeB", gobFooList(nil))
	gob.RegisterName("gobKeyA", gobHashable{})
	gob.RegisterName("gobKeyB", gobUnhashable{})
	gob.RegisterName("gobChain", gobChain{})
	return true
}()

// The types below are held in interface values, some inside others, in the
// shapes a reviewer found Decode refusing although gob's encoder wrote them.
type (
	gobFoo struct {
		Items []any
		X     any
	}
	gobBar   struct{ Y any }
	gobBaz   struct{ N int }
	gobOther struct {
		Tag  string
		More any
	}
	gobFooMap  map[string]gobFoo
	gobFooList []gobFoo
)

// gobValue has what makes a gob stream more than one message: a struct, a
// slice and a map, each with a type definition of its own, and an interface,
// whose value's type gob reads from another message when the message it is
// decoding ends where that type is to be read.
type gobValue struct {
	Name  string
	Items []int
	Flags map[string]bool
	Any   any
	Ptr   *int
}

// gobSplit returns the bodies of the messages in an honest gob stream.
func gobSplit(t *testing.T, src []byte) [][]byte {
	t.Helper()
	var bodies [][]byte
	for i := 0; i < len(src); {
		n, width := 0, 1
		switch {
		case src[i] < 0x80:
			n = int(src[i])
		default:
			width += -int(int8(src[i]))
			for _, c := range src[i+1 : i+width] {
				n = n<<8 | int(c)
			}
		}
		if i+width+n > len(src) {
			t.Fatalf("an encoding this package wrote does not split into messages: %x", src)
		}
		bodies = append(bodies, src[i+width:i+width+n])
		i += width + n
	}
	return bodies
}

// gobMessage prefixes body with its length as gob reads one: a byte below 0x80,
// or 0xfe and two bytes, which is enough for every body here.
func gobMessage(body []byte) []byte {
	if len(body) < 0x80 {
		return append([]byte{byte(len(body))}, body...)
	}
	return append([]byte{0xfe, byte(len(body) >> 8), byte(len(body))}, body...)
}

// gobClaim is a message length of 0x3fffffff, about a gigabyte, with none of
// the message after it.
var gobClaim = []byte{0xfc, 0x3f, 0xff, 0xff, 0xff}

// gobClaimOfWidth is a message length written in width bytes after the byte
// that counts them, the most that width can state or 0x3fffffff, whichever is
// less, with none of the message after it. gob reads a length of up to eight
// bytes, and refuses one past 0x1ffffffff before allocating for it.
func gobClaimOfWidth(width int) []byte {
	n := uint64(0x3fffffff)
	if width < 4 {
		n = 1<<(8*width) - 1
	}
	claim := []byte{byte(0x100 - width)}
	for i := width - 1; i >= 0; i-- {
		claim = append(claim, byte(n>>(8*i)))
	}
	return claim
}

// TestAGobMessageMayNotStateMoreThanFollowsIt holds the message lengths of a
// gob stream to the bytes after them. Before Decode walked them, gob allocated
// a stated length, up to ten megabytes at a time, before it found the bytes
// missing, so five bytes cost ten megabytes to refuse. Each value here is
// refused as corrupt, and its decode is held to decodeBound.
func TestAGobMessageMayNotStateMoreThanFollowsIt(t *testing.T) {
	strs, err := codec.Gob[[]string]().Encode(nil, []string{"a", "bb"})
	if err != nil {
		t.Fatal(err)
	}
	strMsgs := gobSplit(t, strs)
	held, err := codec.Gob[gobValue]().Encode(nil, gobValue{Any: "s"})
	if err != nil {
		t.Fatal(err)
	}
	heldMsgs := gobSplit(t, held)
	value := heldMsgs[len(heldMsgs)-1]
	name := bytes.Index(value, []byte("string"))
	if name < 0 {
		t.Fatalf("the interface's type name is not where this test expects it: %x", value)
	}
	// Every message but the value's, then the value's cut after the
	// interface's type name, then the claim, which gob reads for the type.
	cut := make([]byte, 0, len(held)+len(gobClaim))
	for _, body := range heldMsgs[:len(heldMsgs)-1] {
		cut = append(cut, gobMessage(body)...)
	}
	cut = append(cut, gobMessage(value[:name+len("string")])...)
	cut = append(cut, gobClaim...)

	type claim struct {
		name   string
		src    []byte
		decode func([]byte) error
	}
	claims := []claim{
		{"a first message", gobClaim, decodeAs[[]string]},
		{"the value's message after a type definition", append(gobMessage(strMsgs[0]), append(gobClaim, strMsgs[1]...)...), decodeAs[[]string]},
		{"a message gob reads for an interface value's type", cut, decodeAs[gobValue]},
		{"a message after the value's, which gob does not read", append(bytes.Clone(strs), gobClaim...), decodeAs[[]string]},
	}
	for width := 2; width <= 8; width++ {
		claims = append(claims, claim{"a first message whose length is " + strconv.Itoa(width) + " bytes wide", gobClaimOfWidth(width), decodeAs[[]string]})
	}
	for _, c := range claims {
		c := c
		{
			_ = c.decode(c.src) // fills gob's type caches, which are paid for once
			var err error
			grew := allocated(func() { err = c.decode(c.src) })
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("%s stating more than follows it gave err=%v", c.name, err)
			}
			if bound := decodeBound(len(c.src)); grew > bound {
				t.Errorf("%s stating more than follows it: %d bytes allocated %d, over the bound of %d", c.name, len(c.src), grew, bound)
			}
		}
	}
}

// gobInner is a value whose counts are all inside its one value message: a
// map's count, a slice's length, a string's length and a byte slice's, none
// stated as a message length, so that gobMessages passes them and only the
// walk of the value refuses them.
type gobInner struct {
	Flags map[string]bool
	Items []int32
	Name  string
	Raw   []byte
}

// gobInnerClaimed is the reviewer's 23-byte input: a map[string]bool's value
// message cut to a count of ten million, with no pair after it. The
// type-definition message (bytes 0 to 14) and the value message (15 to 22)
// each state exactly the bytes that follow, so gobMessages passes it; the
// count 0xfd 98 96 80 that ends the value message is what checkGob refuses. It
// is kept as bytes because it is the shape the reviewer measured allocating
// 447 MB.
var gobInnerClaimed = []byte{
	0x0e, 0xff, 0x81, 0x04, 0x01, 0x02, 0xff, 0x82, 0x00, 0x01, 0x0c, 0x01, 0x02, 0x00, 0x00,
	0x07, 0xff, 0x82, 0x00, 0xfd, 0x98, 0x96, 0x80,
}

// gobVarintWidth is the width of the gob unsigned integer at b: one byte below
// 0x80, or one plus the count the byte negated names.
func gobVarintWidth(t *testing.T, b []byte) int {
	t.Helper()
	if len(b) == 0 {
		t.Fatal("no gob integer here")
	}
	if b[0] < 0x80 {
		return 1
	}
	return 1 + (0x100 - int(b[0]))
}

// withInnerCount encodes v, replaces the count of the one inner value that
// begins skip gob integers into the value message with 0x3fffffff, about a
// billion, and returns the stream. skip is how many integers precede the
// count: two for a singleton (the type id and the zero singleton delta), and
// for a struct also two (the type id and the first field's number, so that
// when the field is a slice or a map its count is the third integer).
func withInnerCount(t *testing.T, v any, skip int) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		t.Fatal(err)
	}
	bodies := gobSplit(t, buf.Bytes())
	value := bodies[len(bodies)-1]
	i := 0

	for remaining := skip; remaining > 0; remaining-- {

		i += gobVarintWidth(t, value[i:])

	}

	countWidth := gobVarintWidth(t, value[i:])
	claimed := append(bytes.Clone(value[:i]), append([]byte{0xfc, 0x3f, 0xff, 0xff, 0xff}, value[i+countWidth:]...)...)
	var out []byte
	for _, b := range bodies[:len(bodies)-1] {
		out = append(out, gobMessage(b)...)
	}
	return append(out, gobMessage(claimed)...)
}

// TestAGobValueMayNotStateAnInnerCountLargerThanFollowsIt holds the counts
// inside a value message to the bytes after them, which gobMessages does not
// reach. checkGob holds every count and length; two of them are what gob
// allocates for before it reads what is counted, and so amplify: a slice's
// length, up to ten megabytes, and a map's count, which cost 447 MB out of
// twenty-three bytes for a map[string]bool and 1.2 GB for a map with a large
// key type when this was written. gob bounds a string's and a byte slice's
// length by the message buffer itself, so those do not amplify, and they are
// here to show checkGob refuses them as gob does rather than disagreeing.
// Each constructed value states a count of about a billion where one element
// follows; the reviewer's input states ten million with none after it. Each is
// refused as corrupt, and its decode is held to decodeBound.
func TestAGobValueMayNotStateAnInnerCountLargerThanFollowsIt(t *testing.T) {
	for _, c := range []struct {
		name   string
		src    []byte
		decode func([]byte) error
	}{
		{"the reviewer's map count", gobInnerClaimed, decodeAs[map[string]bool]},
		// A top-level value's count is the third integer of its message, after
		// the type id and the singleton's zero delta.
		{"a map count", withInnerCount(t, map[string]bool{"k": true}, 2), decodeAs[map[string]bool]},
		{"a map count with a large key type", withInnerCount(t, map[[64]byte]bool{{}: true}, 2), decodeAs[map[[64]byte]bool]},
		{"a slice length", withInnerCount(t, []int32{7}, 2), decodeAs[[]int32]},
		{"a byte slice length", withInnerCount(t, []byte{7}, 2), decodeAs[[]byte]},
		{"a string length", withInnerCount(t, "x", 2), decodeAs[string]},
		// A struct field's count is the third integer, after the type id and
		// the field's number; gobInner's first field is a map.
		{"a map count in a struct field", withInnerCount(t, gobInner{Flags: map[string]bool{"k": true}}, 2), decodeAs[gobInner]},
	} {
		c := c
		{
			_ = c.decode(c.src) // fills gob's type caches, which are paid for once
			var err error
			grew := allocated(func() { err = c.decode(c.src) })
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("%s stating more than follows it gave err=%v", c.name, err)
			}
			if bound := decodeBound(len(c.src)); grew > bound {
				t.Errorf("%s: %d bytes allocated %d, over the bound of %d", c.name, len(c.src), grew, bound)
			}
		}
	}
}

// TestGobReadsWhatItWrote is the other side of the walk: a value read into
// every shape the walk follows differently must come back as it was written.
// The shapes reach each arm of the walk: a struct, a slice, a map and a byte
// slice; an interface value holding a basic value, a struct, a slice, a map,
// an array and a nil; a struct held inside an interface value, and structs in
// a slice, a map and an array held inside one, whose Go types the walk gets
// from gob; interface values nested inside those, nil and not, including the
// ones that define their type partway through the value that holds them,
// which gob's encoder splits so that the byte count before that value covers
// only its first part; and a message over 64 KiB. The five shapes the
// reviewers sent are ones Decode refused before the walk learned the Go type
// of every interface value it decodes whose type has a struct in it.
func TestGobReadsWhatItWrote(t *testing.T) {
	c := codec.Gob[gobValue]()
	n := 42
	for i, want := range []gobValue{
		{},
		{Name: "n", Items: []int{1, 2, 3}, Flags: map[string]bool{"a": true, "b": false}, Any: "s"},
		{Items: make([]int, 300), Any: int64(-1)},
		{Name: string(bytes.Repeat([]byte("x"), 70_000)), Any: []byte{0}}, // a message over 64 KiB
		{Any: gobValue{Name: "inner", Items: []int{9}, Flags: map[string]bool{"z": true}}},
		{Any: []gobValue{{Name: "a"}, {Items: []int{1, 2}, Ptr: &n}}},
		{Any: []int{4, 5, 6}},
		{Any: map[string]int{"m": 7}},
		{Any: nil, Ptr: &n},
		{Any: [2]gobBaz{{N: 1}, {N: 2}}},
		// The code reviewer's three: a nil interface in a struct in a slice
		// or a map held in an interface, and three interfaces, each held in
		// the one before and defining its type there.
		{Any: []gobFoo{{Items: []any{nil, 1}}}},
		{Any: map[string]gobFoo{"k": {Items: []any{nil}}}},
		{Any: []gobFoo{{X: gobBar{Y: gobBaz{N: 1}}}}},
		// The other reviewer's two: interfaces in structs in slices held in
		// interfaces, three and four deep, each defining its type there.
		{Any: []gobValue{{Any: []gobOther{{Tag: "t", More: map[string]int{"a": 1}}}}}},
		{Any: gobOther{Tag: "p", More: []gobOther{{More: gobOther{More: []any{1, "two"}}}}}},
		// A slice of interfaces in a map held in an interface, holding a nil,
		// a struct and a slice of structs.
		{Any: map[string]any{"a": []any{nil, gobBaz{N: 3}, []gobOther{{Tag: "x"}}}}},
	} {
		src, err := c.Encode(nil, want)
		if err != nil {
			t.Fatal(err)
		}
		// A failure names the shape by its place in the list and the type
		// its interface held, not by the value.
		got, err := c.Decode(src)
		if err != nil {
			t.Errorf("shape %d, holding a %T: this package refused its own encoding of %d bytes: %v", i, want.Any, len(src), err)
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("shape %d, holding a %T: a value of %d bytes did not come back as it was written", i, want.Any, len(src))
		}
	}
}

// gobSized is an interface a registered type implements, for the test below.
type gobSized interface{ Size() int }

// Size makes a gobBaz a gobSized.
func (b gobBaz) Size() int { return b.N }

// TestGobOverAnInterfaceTypeReadsWhatItWrote is Gob over a type that is itself
// an interface. Encode handed gob the value inside the interface, which gob
// writes as that concrete type and reads back only into that type, so Decode
// refused every value but nil, which gob would not write at all: gob says a
// local interface type can only be decoded from a remote interface type. The
// value is now written as an interface value, naming its registered type,
// which is what gob reads into one.
func TestGobOverAnInterfaceTypeReadsWhatItWrote(t *testing.T) {
	anything := codec.Gob[any]()
	for i, want := range []any{
		nil,
		1,
		"s",
		[]int{1, 2},
		map[string]int{"m": 7},
		gobBaz{N: 3},
		[]any{1, "two", nil, gobBaz{N: 4}},
		map[string]any{"a": []any{gobOther{Tag: "x"}}},
	} {
		src, err := anything.Encode(nil, want)
		if err != nil {
			t.Errorf("value %d, a %T: %v", i, want, err)
			continue
		}
		got, err := anything.Decode(src)
		if err != nil {
			t.Errorf("value %d, a %T: this package refused its own encoding of %d bytes: %v", i, want, len(src), err)
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("value %d, a %T: it came back as a %T that is not the value written", i, want, got)
		}
	}

	sized := codec.Gob[gobSized]()
	src, err := sized.Encode(nil, gobBaz{N: 5})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := sized.Decode(src); err != nil || got == nil || got.Size() != 5 {
		t.Errorf("a gobBaz held as a gobSized came back as a %T with err=%v", got, err)
	}

	// A concrete type is written as it was: the bytes do not depend on
	// whether the value went through the interface path.
	direct, err := codec.Gob[gobBaz]().Encode(nil, gobBaz{N: 5})
	if err != nil {
		t.Fatal(err)
	}
	var viaGob bytes.Buffer
	if err := gob.NewEncoder(&viaGob).Encode(gobBaz{N: 5}); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(direct, viaGob.Bytes()) {
		t.Error("Gob over a concrete type no longer writes what gob writes for it")
	}
}

// gobRandomAny is a value for gobValue's Any field, drawn from the types
// registered above and nested up to depth interface values deep: nils, basic
// values, structs, and slices, maps and arrays of them, with interface values
// inside those.
func gobRandomAny(r *rand.Rand, depth int) any {
	if depth <= 0 {
		return []any{nil, r.Intn(100), "s"}[r.Intn(3)]
	}
	switch r.Intn(12) {
	case 0:
		return nil
	case 1:
		return r.Intn(1000)
	case 2:
		return gobRandomValue(r, depth-1)
	case 3:
		s := make([]gobValue, r.Intn(3))
		for i := range s {
			s[i] = gobRandomValue(r, depth-1)
		}
		return s
	case 4:
		s := make([]any, r.Intn(4))
		for i := range s {
			s[i] = gobRandomAny(r, depth-1)
		}
		return s
	case 5:
		m := map[string]any{}
		{
			count := r.Intn(3)
			for i := 0; i < count; i++ {

				m[strconv.Itoa(i)] = gobRandomAny(r, depth-1)

			}
		}
		return m
	case 6:
		s := make([]gobFoo, r.Intn(3))
		for i := range s {
			items := make([]any, r.Intn(3))
			for j := range items {
				items[j] = gobRandomAny(r, depth-1)
			}
			s[i] = gobFoo{Items: items, X: gobRandomAny(r, depth-1)}
		}
		return s
	case 7:
		m := map[string]gobFoo{}
		{
			count2 := r.Intn(3)
			for i := 0; i < count2; i++ {

				m[strconv.Itoa(i)] = gobFoo{X: gobRandomAny(r, depth-1)}

			}
		}
		return m
	case 8:
		return gobBar{Y: gobRandomAny(r, depth-1)}
	case 9:
		return [2]gobBaz{{N: r.Intn(9)}, {N: r.Intn(9)}}
	case 10:
		s := make([]gobOther, r.Intn(3))
		for i := range s {
			s[i] = gobOther{Tag: "t", More: gobRandomAny(r, depth-1)}
		}
		return s
	default:
		return gobOther{Tag: "o", More: gobRandomAny(r, depth-1)}
	}
}

func gobRandomValue(r *rand.Rand, depth int) gobValue {
	v := gobValue{Any: gobRandomAny(r, depth)}
	if r.Intn(2) == 0 {
		v.Name, v.Items = "n", []int{r.Intn(5)}
	}
	if r.Intn(3) == 0 {
		v.Flags = map[string]bool{"f": true}
	}
	return v
}

// TestGobReadsRandomValuesItWrote is TestGobReadsWhatItWrote over values drawn
// at random, with a fixed seed, from the registered types: each must be read by
// Decode exactly as gob reads it. When the walk did not know the Go type of a
// slice, map or array held in an interface value, it refused about a fifth of
// these.
func TestGobReadsRandomValuesItWrote(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	c := codec.Gob[gobValue]()

	count3 := 2000
	for i := 0; i < count3; i++ {

		src, err := c.Encode(nil, gobRandomValue(r, 6))
		if err != nil {
			t.Fatal(err)
		}
		var want gobValue
		if err := gob.NewDecoder(bytes.NewReader(src)).Decode(&want); err != nil {
			t.Fatalf("value %d: gob does not read what it wrote: %v", i, err)
		}
		got, err := c.Decode(src)
		if err != nil {
			t.Errorf("value %d: this package refused its own encoding of %d bytes: %v", i, len(src), err)
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("value %d: a value of %d bytes was not read as gob reads it", i, len(src))
		}

	}

}

// gobWide and gobNarrow are one struct as a writer and a reader see it: the
// reader has no field named Extra, so gob skips that field's value, and the
// walk reads an interface value there as gob skips one, by its byte count.
type (
	gobWide struct {
		Name  string
		Extra any
		After []int
	}
	gobNarrow struct {
		Name  string
		After []int
	}
)

// TestGobSkipsWhatTheReaderHasNoFieldFor reads a value whose writer had a field
// the reader does not, holding an interface value, and needs the walk to read
// that value as gob skips it, by its byte count, for the field after it to be
// read. gob cannot skip a value whose byte count covers only its first part,
// which its encoder writes when the value defines a type partway through, and
// refuses it; so does Decode, as corrupt.
func TestGobSkipsWhatTheReaderHasNoFieldFor(t *testing.T) {
	for _, c := range []struct {
		extra any
		read  bool
	}{
		{nil, true},
		{7, true},
		{gobBaz{N: 1}, true},
		{[]gobOther{{Tag: "t", More: []any{nil}}}, false},
	} {
		src, err := codec.Gob[gobWide]().Encode(nil, gobWide{Name: "n", Extra: c.extra, After: []int{1, 2}})
		if err != nil {
			t.Fatal(err)
		}
		var v gobNarrow
		if gerr := gob.NewDecoder(bytes.NewReader(src)).Decode(&v); (gerr == nil) != c.read {
			t.Fatalf("gob skipping a %T gave err=%v, which this test does not expect", c.extra, gerr)
		}
		got, err := codec.Gob[gobNarrow]().Decode(src)
		if !c.read {
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("skipping a %T that gob cannot skip gave err=%v", c.extra, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("skipping a %T: %v", c.extra, err)
		}
		if want := (gobNarrow{Name: "n", After: []int{1, 2}}); !reflect.DeepEqual(got, want) {
			t.Errorf("skipping a %T: the fields after it did not come back as they were written", c.extra)
		}
	}
}

// gobSkips is a reader that gob skips fields of the streams gobWide and
// gobValue write for: it has none of gobValue's fields but Name and none of
// gobWide's but Name and After, and an unexported field named x, so that gob
// skips a stream's field x too.
type gobSkips struct {
	Name  string
	x     any //nolint:unused // named for a stream's field x, which gob skips
	After []int
}

// gobSkipStream is gob's encoding of struct{ X any; After []int }, with the
// field X named name, and then a value whose field X is the interface value
// iface and whose field After states 1,048,575 ints, none of which follow.
// gob skips an interface value by its byte count, and reads a type sequence
// after the name even when the name is empty; a walk that decoded iface
// instead would read the stream out of step with gob, and take After's count
// for something else.
func gobSkipStream(name byte, iface []byte) []byte {
	// Type 64, a struct named W, of two fields: name, of type 8, an
	// interface, and After, of type 65. Each field of gob's type definitions
	// is written as its number less the one before's.
	def := gobAppendInt(nil, -64)
	def = append(def, 3, 1, 1, 1, 'W', 1) // StructT; its CommonType: Name, Id
	def = gobAppendInt(def, 64)
	def = append(def, 0, 1, 2) // CommonType's end; Field, of two fieldTypes
	def = append(def, 1, 1, name, 1)
	def = gobAppendInt(def, 8)
	def = append(def, 0, 1, 5, 'A', 'f', 't', 'e', 'r', 1)
	def = gobAppendInt(def, 65)
	def = append(def, 0, 0, 0) // the fieldType's end, StructT's and the wireType's
	// Type 65, a slice named []int of type 2, an int.
	slice := gobAppendInt(nil, -65)
	slice = append(slice, 2, 1, 1, 5, '[', ']', 'i', 'n', 't', 1) // SliceT; its CommonType
	slice = gobAppendInt(slice, 65)
	slice = append(slice, 0, 1) // CommonType's end; Elem
	slice = gobAppendInt(slice, 2)
	slice = append(slice, 0, 0) // SliceT's end, and the wireType's
	// A value of type 64: field 0, iface; field 1, the count.
	value := gobAppendInt(nil, 64)
	value = append(value, 1)
	value = append(value, iface...)
	value = append(value, 1, 0xfd, 0x0f, 0xff, 0xff)
	return append(append(gobMessage(def), gobMessage(slice)...), gobMessage(value)...)
}

// TestGobSkipsAFieldAsGobSkipsIt holds the walk to reading a field gob skips as
// gob skips it, which gob does when the reader's struct has no exported field
// of the field's name: none of that name, or an unexported one. Each stream
// here puts, where gob skips an interface value, bytes a walk that decoded the
// value would read differently from gob, and then a slice length of a million
// with nothing after it, which gob would allocate eight megabytes for before
// finding it out. Each is refused as corrupt, and its decode is held to
// decodeBound. One of the two interface values names int, and its byte count
// covers a zero after the int, which a decoding walk would take for the
// struct's end; the other has an empty name, after which gob still reads a
// type id and a byte count, and a decoding walk would read neither.
func TestGobSkipsAFieldAsGobSkipsIt(t *testing.T) {
	partial := []byte{0x03, 'i', 'n', 't', 0x04, 0x03, 0x00, 0x0a, 0x00}
	empty := []byte{0x00, 0x00, 0x00}
	for _, c := range []struct {
		name string
		src  []byte
	}{
		{"an int, in a field the reader has none of that name for", gobSkipStream('X', partial)},
		{"an empty name, in a field the reader has none of that name for", gobSkipStream('X', empty)},
		{"an int, in a field the reader has an unexported one for", gobSkipStream('x', partial)},
		{"an empty name, in a field the reader has an unexported one for", gobSkipStream('x', empty)},
	} {
		c := c
		{
			if err := gobReads[gobSkips](c.src); err == nil {
				t.Fatalf("%s: gob read the stream, so refusing it is not what gob does", c.name)
			}
			_ = decodeAs[gobSkips](c.src) // fills gob's type caches, which are paid for once
			var err error
			grew := allocated(func() { err = decodeAs[gobSkips](c.src) })
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("%s gave err=%v", c.name, err)
			}
			if bound := decodeBound(len(c.src)); grew > bound {
				t.Errorf("%s: %d bytes allocated %d, over the bound of %d", c.name, len(c.src), grew, bound)
			}
		}
	}
}

// gobChain is a value nested one level for each link.
type gobChain struct {
	V    int
	Next *gobChain
}

// TestGobRefusesAValueNestedPastItsDepth pins the refusal of a value gob writes
// and reads that Decode makes on purpose: a value nested more than 10,000
// levels deep, which Gob's documentation states and the reason for which
// gobMaxDepth gives. Ten thousand links read; ten thousand and one are refused
// as corrupt, with an error that says why, although gob reads them.
func TestGobRefusesAValueNestedPastItsDepth(t *testing.T) {
	// gob's encoder writes the stream, since Encode refuses to write one
	// nested past the depth; TestGobRefusesToWriteAValueNestedPastItsDepth
	// holds it to that.
	chain := func(n int) []byte {
		var c *gobChain

		count4 := n
		for i := 0; i < count4; i++ {

			c = &gobChain{V: i, Next: c}

		}

		var src bytes.Buffer
		if err := gob.NewEncoder(&src).Encode(*c); err != nil {
			t.Fatal(err)
		}
		return src.Bytes()
	}
	if _, err := codec.Gob[gobChain]().Decode(chain(10_000)); err != nil {
		t.Errorf("a value 10,000 levels deep was refused: %v", err)
	}
	deep := chain(10_001)
	_, err := codec.Gob[gobChain]().Decode(deep)
	if !errors.Is(err, iqkvs.ErrCorrupt) || !strings.Contains(err.Error(), "10,000 levels") {
		t.Errorf("a value 10,001 levels deep gave err=%v", err)
	}
	var v gobChain
	if err := gob.NewDecoder(bytes.NewReader(deep)).Decode(&v); err != nil {
		t.Errorf("gob no longer reads a value 10,001 levels deep, so the documentation's reason is wrong: %v", err)
	}
}

// TestGobRefusesToWriteAValueNestedPastItsDepth is the write side of the
// depth Decode reads to. Encode wrote a value nested more than 10,000 levels
// deep, which Decode then refused on every read, and the documentation said
// so; it now refuses to write one, as an invalid argument, and leaves the
// caller's buffer as it was. A value nested exactly that deep is written and
// read, and so is one nested as deep in slices, which count two levels a link.
func TestGobRefusesToWriteAValueNestedPastItsDepth(t *testing.T) {
	link := func(n int) gobChain {
		var c *gobChain

		count5 := n
		for i := 0; i < count5; i++ {

			c = &gobChain{V: i, Next: c}

		}

		return *c
	}
	c := codec.Gob[gobChain]()

	kept := []byte("kept")
	out, err := c.Encode(kept, link(10_001))
	if !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), "10,000 levels") {
		t.Errorf("a value 10,001 levels deep was written with err=%v", err)
	}
	if !bytes.Equal(out, kept) {
		t.Errorf("the refused Encode returned %d bytes where it was given %d", len(out), len(kept))
	}

	src, err := c.Encode(nil, link(10_000))
	if err != nil {
		t.Fatalf("a value 10,000 levels deep was refused: %v", err)
	}
	if got, err := c.Decode(src); err != nil || !reflect.DeepEqual(got, link(10_000)) {
		t.Errorf("a value 10,000 levels deep did not come back: err=%v", err)
	}

	type nest struct{ In []nest }
	deep := nest{}

	for remaining2 := 4_999; remaining2 > 0; remaining2-- {

		deep = nest{In: []nest{deep}}

	}

	nested := codec.Gob[nest]()
	switch src, err := nested.Encode(nil, deep); {
	case err != nil:
		t.Errorf("a value 9,999 levels deep in slices and structs was refused: %v", err)
	default:
		if _, err := nested.Decode(src); err != nil {
			t.Errorf("a value 9,999 levels deep in slices and structs did not come back: %v", err)
		}
	}
	if _, err := nested.Encode(nil, nest{In: []nest{deep}}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a value 10,001 levels deep in slices and structs was written with err=%v", err)
	}
}

// gobAppendUint and gobAppendInt append x as gob writes an unsigned and a
// signed integer.
func gobAppendUint(b []byte, x uint64) []byte {
	if x < 0x80 {
		return append(b, byte(x))
	}
	n := 0
	for y := x; y > 0; y >>= 8 {
		n++
	}
	b = append(b, byte(0x100-n))
	for i := n - 1; i >= 0; i-- {
		b = append(b, byte(x>>(8*i)))
	}
	return b
}

func gobAppendInt(b []byte, x int64) []byte {
	if x < 0 {
		return gobAppendUint(b, uint64(^x)<<1|1)
	}
	return gobAppendUint(b, uint64(x)<<1)
}

// gobChain's kin link a value to the next through a slice, a map and an array
// rather than a pointer.
type (
	gobChainSlice struct{ Next []gobChainSlice }
	gobChainMap   struct{ Next map[string]gobChainMap }
	gobChainArray struct{ Next [1]*gobChainArray }
)

// gobTypeChain appends to src the messages defining n struct types, with ids
// from first, each but the last with one field, named Next, of the type after
// it, or, when via is "slice", "map" or "array", of a slice, a map from
// string, or an array of one, of the type after it, defined between the two.
// Read into a gobChain or its kin for via, each struct type is read into the
// same Go struct, so gob compiles a decoder for each, one inside another,
// before it reads a value of the first.
func gobTypeChain(src []byte, first int64, n int, via string) []byte {
	step := int64(1)
	if via != "" {
		step = 2
	}

	count6 := int64(n)
	for i := int64(0); i < count6; i++ {

		id := first + i*step
		body := gobAppendInt(nil, -id)
		body = append(body, 3) // the wireType's StructT, its field 2
		if i < int64(n)-1 {
			// StructT's field 1, Field: one fieldType, whose Name is "Next"
			// and whose Id is the type after this one.
			body = append(body, 2, 1, 1, 4, 'N', 'e', 'x', 't', 1)
			body = gobAppendInt(body, id+1)
			body = append(body, 0) // the fieldType's terminator
		}
		body = append(body, 0, 0) // StructT's terminator, and the wireType's
		src = append(src, gobMessage(body)...)
		if via == "" || i == int64(n)-1 {
			continue
		}
		// The type between, id+1, of the next struct type, id+2. Each field
		// is written as its number less the one before's, and CommonType,
		// each type's field 0, is left out.
		body = gobAppendInt(nil, -(id + 1))
		switch via {
		case "slice": // the wireType's SliceT, field 1: Elem, field 1
			body = append(body, 2, 2)
			body = gobAppendInt(body, id+2)
		case "map": // MapT, field 3: Key, field 1, string; Elem, field 2
			body = append(body, 4, 2)
			body = gobAppendInt(body, 6)
			body = append(body, 1)
			body = gobAppendInt(body, id+2)
		default: // ArrayT, field 0: Elem, field 1; Len, field 2, one
			body = append(body, 1, 2)
			body = gobAppendInt(body, id+2)
			body = append(body, 1)
			body = gobAppendInt(body, 1)
		}
		body = append(body, 0, 0) // the kind's terminator, and the wireType's
		src = append(src, gobMessage(body)...)

	}

	return src
}

// gobChainValue is a stream of a chain of n struct types, from id 64, linked
// as via says, and a value of the first: its terminator alone.
func gobChainValue(n int, via string) []byte {
	return append(gobTypeChain(nil, 64, n, via), gobMessage(append(gobAppendInt(nil, 64), 0))...)
}

// gobChainInInterface is a stream of a gobBar whose interface field holds a
// value named gobChain of the first of a chain of n struct types: gobBar's
// own type definition, taken from its encoding, then the chain's, then the
// value. gob compiles the chain's decoders when it reads the interface value,
// and one for gobBar before that.
func gobChainInInterface(t *testing.T, n int) []byte {
	t.Helper()
	honest, err := codec.Gob[gobBar]().Encode(nil, gobBar{})
	if err != nil {
		t.Fatal(err)
	}
	msgs := gobSplit(t, honest)
	var src []byte
	for _, body := range msgs[:len(msgs)-1] {
		src = append(src, gobMessage(body)...)
	}
	// gobBar's value was its type id and a terminator; its field Y, the
	// first, now holds the interface value.
	value := msgs[len(msgs)-1]
	id := value[:len(value)-1]
	const first = 1 << 20 // far past the ids gob gives this program's types, which count up from 64
	src = gobTypeChain(src, first, n, "")
	body := append(bytes.Clone(id), 1, byte(len("gobChain")))
	body = append(body, "gobChain"...)
	body = gobAppendInt(body, first)
	body = append(body, 1, 0, 0) // the value's byte count, its terminator, and gobBar's
	return append(src, gobMessage(body)...)
}

// gobReads reports gob's own verdict on b read into a T.
func gobReads[T any](b []byte) error {
	var v T
	return gob.NewDecoder(bytes.NewReader(b)).Decode(&v)
}

// TestGobRefusesStructTypesChainedPastItsLimit pins the refusal of a stream
// whose struct types would have gob compile decoders for more than 10,000
// pairs of a struct type the stream defines and a Go struct type gob reads it
// into, which Gob's documentation states and the reason for which
// gobMaxDecoders gives.
// gob compiles the decoder for a struct type by recursion into each field's,
// through pointers, slices, maps and arrays, with no limit of its own, before
// it reads the value, so a stream of struct types chained one inside another
// takes its stack as deep as the chain is long whatever the value holds. The
// count is of the stream's pairs: those for the value, and those for each
// interface value in it, which gob compiles when it reads that value and
// keeps for the rest of the stream. A stream at the limit is read; one past it
// is refused as corrupt, within decodeBound, with an error that says why,
// although gob reads it.
func TestGobRefusesStructTypesChainedPastItsLimit(t *testing.T) {
	for _, c := range []struct {
		name          string
		atLimit, past []byte
		decode, gob   func([]byte) error
	}{
		{
			"chains of 10,000 and 10,001 struct types linked by pointers",
			gobChainValue(10_000, ""), gobChainValue(10_001, ""),
			decodeAs[gobChain], gobReads[gobChain],
		},
		{
			"chains of 10,000 and 10,001 struct types linked by slices",
			gobChainValue(10_000, "slice"), gobChainValue(10_001, "slice"),
			decodeAs[gobChainSlice], gobReads[gobChainSlice],
		},
		{
			"chains of 10,000 and 10,001 struct types linked by maps",
			gobChainValue(10_000, "map"), gobChainValue(10_001, "map"),
			decodeAs[gobChainMap], gobReads[gobChainMap],
		},
		{
			"chains of 10,000 and 10,001 struct types linked by arrays",
			gobChainValue(10_000, "array"), gobChainValue(10_001, "array"),
			decodeAs[gobChainArray], gobReads[gobChainArray],
		},
		{
			"a gobBar and chains of 9,999 and 10,000 struct types for its interface value",
			gobChainInInterface(t, 9_999), gobChainInInterface(t, 10_000),
			decodeAs[gobBar], gobReads[gobBar],
		},
	} {
		c := c
		{
			if err := c.decode(c.atLimit); err != nil {
				t.Errorf("%s: the first was refused: %v", c.name, err)
			}
			var err error
			grew := allocated(func() { err = c.decode(c.past) })
			if !errors.Is(err, iqkvs.ErrCorrupt) || !strings.Contains(err.Error(), "10,000 decoders") {
				t.Errorf("%s: the second gave err=%v", c.name, err)
			}
			if bound := decodeBound(len(c.past)); grew > bound {
				t.Errorf("%s: the second, %d bytes, allocated %d, over the bound of %d", c.name, len(c.past), grew, bound)
			}
			if err := c.gob(c.past); err != nil {
				t.Errorf("%s: gob no longer reads the second, so the documentation's reason is wrong: %v", c.name, err)
			}
		}
	}
}

// TestGobRefusesAnInterfaceValueItCannotType holds the walk's question to gob,
// which type a name is registered for, to what gob answers. An honest map held
// in an interface value is renamed to the name of a registered slice, and to a
// name nothing is registered under. gob refuses both, and so does Decode,
// within decodeBound, before gob is given them.
func TestGobRefusesAnInterfaceValueItCannotType(t *testing.T) {
	src, err := codec.Gob[gobValue]().Encode(nil, gobValue{Any: gobFooMap{"k": {X: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(src, []byte("gobShapeA")) {
		t.Fatalf("the interface's type name is not where this test expects it: %x", src)
	}
	for _, name := range []string{"gobShapeB", "gobShapeZ"} {
		renamed := bytes.ReplaceAll(src, []byte("gobShapeA"), []byte(name))
		var v gobValue
		if err := gob.NewDecoder(bytes.NewReader(renamed)).Decode(&v); err == nil {
			t.Fatalf("gob read a map named %s, so refusing it is not what gob does", name)
		}
		_ = decodeAs[gobValue](renamed) // fills gob's type caches, which are paid for once
		var err error
		grew := allocated(func() { err = decodeAs[gobValue](renamed) })
		if !errors.Is(err, iqkvs.ErrCorrupt) {
			t.Errorf("a map named %s gave err=%v", name, err)
		}
		if bound := decodeBound(len(renamed)); grew > bound {
			t.Errorf("a map named %s: %d bytes allocated %d, over the bound of %d", name, len(renamed), grew, bound)
		}
	}
}

// The types gob panics on. gobFlat is what a writer sent, and gobEmbeds what a
// reader holds, with X promoted through a pointer the reader leaves nil. A map
// key named gobKeyA is gobHashable, and renamed gobKeyB it is gobUnhashable,
// which gob decodes and then cannot put in the map.
type (
	gobFlat   struct{ X, Y int }
	gobInnerX struct{ X int }
	gobEmbeds struct {
		*gobInnerX
		Y int
	}
	gobHashable   struct{}
	gobUnhashable struct{ S []int }
)

// TestGobDoesNotPanicWhereGobDoes holds Decode to the package's promise that no
// codec here panics on any input, on two streams gob's decoder panics on: a
// field the reader's type promotes through a nil embedded pointer, which a
// writer with a flat struct sends honestly, and a map key whose registered
// type cannot be hashed. Each is refused as corrupt.
func TestGobDoesNotPanicWhereGobDoes(t *testing.T) {
	flat, err := codec.Gob[gobFlat]().Encode(nil, gobFlat{X: 1, Y: 2})
	if err != nil {
		t.Fatal(err)
	}
	keyed, err := codec.Gob[map[any]bool]().Encode(nil, map[any]bool{gobHashable{}: true})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(keyed, []byte("gobKeyA")) {
		t.Fatalf("the key's type name is not where this test expects it: %x", keyed)
	}
	unhashable := bytes.ReplaceAll(keyed, []byte("gobKeyA"), []byte("gobKeyB"))

	for _, c := range []struct {
		name   string
		decode func() error
	}{
		{"a field promoted through a nil embedded pointer", func() error { return decodeAs[gobEmbeds](flat) }},
		{"a map key that cannot be hashed", func() error { return decodeAs[map[any]bool](unhashable) }},
	} {
		if err := c.decode(); !errors.Is(err, iqkvs.ErrCorrupt) {
			t.Errorf("%s gave err=%v", c.name, err)
		}
	}
}

// gobPointsAtItself is a Go type with no base type: following its pointers
// never ends. gobCycleX is a reader with two fields of that type.
type (
	gobPointsAtItself *gobPointsAtItself
	gobCycleX         struct{ X, Y gobPointsAtItself }
)

// TestGobRefusesAFieldThatPointsAtItself reads gobFlat's encoding into a
// gobCycleX, whose fields X and Y gob refuses to decode into. The walk follows
// each field's Go type to count the pairs gob would compile decoders for, and
// must stop at a type with no base type rather than follow it. Decode returns
// gob's refusal as corrupt.
func TestGobRefusesAFieldThatPointsAtItself(t *testing.T) {
	flat, err := codec.Gob[gobFlat]().Encode(nil, gobFlat{X: 1, Y: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := gobReads[gobCycleX](flat); err == nil {
		t.Fatal("gob read a field that points at itself, so refusing it is not what gob does")
	}
	if err := decodeAs[gobCycleX](flat); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("a field that points at itself gave err=%v", err)
	}
}

// gobSmall and gobLarge are an element as a writer sends it and as a reader
// holds it: gob matches fields by name, so a zero gobSmall, a struct's
// terminator alone, is read as a gobLarge of 64 KiB.
type (
	gobSmall struct{ Y int }
	gobLarge struct{ A [1 << 16]byte }
)

// TestAGobValueCostsTheSizeOfTheTypeItIsReadInto pins what Gob's documentation
// says the walk leaves to the caller: it holds a slice's length to the bytes
// after it, a byte an element, and not to the size of the Go elements gob
// makes. Two hundred elements of 64 KiB are read from a few hundred bytes and
// cost at least 200 times 64 KiB. The figure is logged for the documentation's
// example.
func TestAGobValueCostsTheSizeOfTheTypeItIsReadInto(t *testing.T) {
	src, err := codec.Gob[[]gobSmall]().Encode(nil, make([]gobSmall, 200))
	if err != nil {
		t.Fatal(err)
	}
	_ = decodeAs[[]gobLarge](src) // fills gob's type caches, which are paid for once
	var got []gobLarge
	grew := allocated(func() { got, err = codec.Gob[[]gobLarge]().Decode(src) })
	if err != nil || len(got) != 200 {
		t.Fatalf("got %d elements, err=%v", len(got), err)
	}
	if least := uint64(200 << 16); grew < least {
		t.Errorf("%d bytes allocated %d, less than the %d the documentation says they cost", len(src), grew, least)
	}
	t.Logf("%d bytes read into 200 elements of 64 KiB allocated %d", len(src), grew)
}

func decodeAs[T any](b []byte) error { _, err := codec.Gob[T]().Decode(b); return err }

// allocated reports the bytes f allocates, exactly: runtime.ReadMemStats
// flushes every processor's allocation cache before it reads.
func allocated(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// gobInterfaceChain is a stream of a []any, type 65, with n interface values,
// each named name, and the types they have: one chain of n slice types, from
// 1000, each but the last of the next, and n more, from 1000+2^17, each a
// slice of the chain's type at the same place, whose types the values have in
// turn. The last of the chain is a slice of ints, or, with a struct, a slice
// of a struct type with no fields, 100.
func gobInterfaceChain(n int, name string, withStruct bool) []byte {
	const structID, chain, heads = 100, 1000, 1000 + 1<<17
	var src []byte
	// A message defining the type id as a slice of elem, or with elem 0 as a
	// struct with no fields. Each field is written as its number less the
	// field before's, and CommonType, each type's field 0, is left out.
	define := func(id, elem int64) {
		body := gobAppendInt(nil, -id)
		switch elem {
		case 0:
			body = append(body, 3, 0, 0) // StructT, the wireType's field 2, with no Field
		default:
			body = append(body, 2, 2) // SliceT, field 1: Elem, field 1
			body = gobAppendInt(body, elem)
			body = append(body, 0, 0) // SliceT's terminator, and the wireType's
		}
		src = append(append(src, gobAppendUint(nil, uint64(len(body)))...), body...)
	}
	define(65, 8) // []any: the interface type is 8
	last := int64(2)
	if withStruct {
		define(structID, 0)
		last = structID
	}

	count7 := int64(n)
	for i := int64(0); i < count7; i++ {

		elem := chain + i + 1
		if i == int64(n)-1 {
			elem = last
		}
		define(chain+i, elem)

	}

	count8 := int64(n)
	for i := int64(0); i <

		// The value: its type, the zero field number of a value that is not a
		// struct, the count, then each interface value: its name, its type, its
		// byte count, and a slice of no elements after the zero field number.
		count8; i++ {

		define(heads+i, chain+i)

	}

	value := gobAppendInt(nil, 65)
	value = append(value, 0)
	value = gobAppendUint(value, uint64(n))

	count9 := int64(n)
	for i := int64(0); i < count9; i++ {

		value = gobAppendUint(value, uint64(len(name)))
		value = append(value, name...)
		value = gobAppendInt(value, heads+i)
		value = append(value, 2, 0, 0)

	}

	return append(append(src, gobAppendUint(nil, uint64(len(value)))...), value...)
}

// TestGobLooksAtEachTypeOnceForItsInterfaceValues holds the walk to time
// linear in the stream. For each interface value it decodes it asks whether a
// struct is part of the value's type, and it kept the answer only for that
// type, so a stream whose values have the types of one chain of slice types in
// turn had it follow the rest of the chain from each: the square of the chain.
// Twenty thousand values, in 640 KB with no struct in the chain and no name
// registered, and in 1 MB with a struct at the chain's end and a name
// registered for a slice of structs, which any earlier decode of one leaves in
// the walk's cache, took 6.7 seconds each before gob was shown the stream,
// which gob refuses in under twenty milliseconds. Each stream is decoded up to
// three times, and so is gob's reading of it, until the least time of each is
// within the bound, so that a pause on a loaded machine is not taken for the
// walk. Gob refuses both streams, and the test holds Decode to standing for
// gob's own error, so that the walk is known to have read them to the end.
// standsFor reports whether err wraps an error whose text is want's, which is
// how a refusal that does not quote gob's error still stands for it.
func standsFor(err, want error) bool {
	if err == nil {
		return false
	}
	if err.Error() == want.Error() {
		return true
	}
	switch e := err.(type) { //nolint:errorlint // walks the tree errors.Is walks, comparing text rather than identity
	case interface{ Unwrap() []error }:
		for _, inner := range e.Unwrap() {
			if standsFor(inner, want) {
				return true
			}
		}
	case interface{ Unwrap() error }:
		return standsFor(e.Unwrap(), want)
	}
	return false
}

func TestGobLooksAtEachTypeOnceForItsInterfaceValues(t *testing.T) {
	const n = 20_000
	honest, err := codec.Gob[[]any]().Encode(nil, []any{[]gobFoo{{}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := codec.Gob[[]any]().Decode(honest); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		src  []byte
	}{
		{"no struct", gobInterfaceChain(n, "a", false)},
		{"a struct", gobInterfaceChain(n, goutil.TypeFor[[]gobFoo]().String(), true)},
	} {
		walk, alone := time.Duration(math.MaxInt64), time.Duration(math.MaxInt64)

		for remaining3 := 3; remaining3 > 0; remaining3-- {

			start := time.Now()
			_, err := codec.Gob[[]any]().Decode(c.src)
			walk = min(walk, time.Since(start))
			start = time.Now()
			gerr := gobReads[[]any](c.src)
			alone = min(alone, time.Since(start))
			if err == nil || gerr == nil || !standsFor(err, gerr) {
				t.Fatalf("%s: Decode's error is not gob's: %v, gob's %v", c.name, err, gerr)
			}
			if walk <= 10*alone {
				break
			}

		}

		if walk > 10*alone {
			t.Errorf("%s: %d bytes took %v to decode, and gob alone %v", c.name, len(c.src), walk, alone)
		}
		t.Logf("%s: %d bytes took %v to decode, and gob alone %v", c.name, len(c.src), walk, alone)
	}
}
