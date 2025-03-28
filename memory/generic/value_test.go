package generic

import (
	"reflect"
	"testing"
	// unsafe appears here as a type to describe and as Sizeof, which is what a
	// test file may use it for. Nothing here reinterprets memory.

	"unsafe"
)

// The types the pointer walk is examined with. They are declared here rather
// than inline so that the field paths in the expectations name something a
// reader can find.
type (
	pair   struct{ X, Y int64 }
	named  struct{ Name string }
	nested struct{ Inner named }
	mixed  struct {
		Count int
		Name  string
		Hops  []string
	}
	recursive struct {
		Value int
		Next  *recursive
	}
)

// A type the collector never looks at must be reported as one, because the
// whole reason to prefer such a value type is that a table full of them is
// walked past rather than walked.
func TestPointerFreeTypesAreReportedAsFree(t *testing.T) {
	for _, d := range []TypeDescriptor{
		DescribeType[int](),
		DescribeType[uint8](),
		DescribeType[float64](),
		DescribeType[complex128](),
		DescribeType[bool](),
		DescribeType[uintptr](),
		DescribeType[[8]byte](),
		DescribeType[pair](),
		DescribeType[struct{}](),
		DescribeType[[0]string](),
	} {
		if !d.PointerFree || d.Pointers != 0 {
			t.Errorf("%s was reported with %d pointers, and the collector traces none of it",
				d.Type, d.Pointers)
		}
		if d.FirstPointer != "" {
			t.Errorf("%s named %q as a pointer-bearing field, and it has none",
				d.Type, d.FirstPointer)
		}
	}
}

// Every kind that costs the collector something must cost what it actually
// costs. A count that were merely "not zero" would not tell a caller how mark
// time scales, which is the only reason the number is reported.
func TestEachKindCostsTheWordsItHas(t *testing.T) {
	cases := []struct {
		got  TypeDescriptor
		want int
		why  string
	}{
		{DescribeType[string](), 1, "a string is a data pointer and a length"},
		{DescribeType[[]byte](), 1, "a slice is a data pointer, a length and a capacity"},
		{DescribeType[[]route](), 1, "a slice costs one whatever its elements cost"},
		{DescribeType[map[string]int](), 1, "a map is one pointer to its header"},
		{DescribeType[chan int](), 1, "a channel is one pointer"},
		{DescribeType[func()](), 1, "a func value is one pointer to its closure"},
		{DescribeType[*pair](), 1, "a pointer is one pointer"},
		{DescribeType[unsafe.Pointer](), 1, "an unsafe pointer is still traced"},
		{DescribeType[any](), 2, "an interface is a type word and a data word, and both are traced"},
		{DescribeType[error](), 2, "a named interface costs the same as any other"},
	}
	for _, c := range cases {
		if c.got.Pointers != c.want {
			t.Errorf("%s: %d pointers, want %d, because %s", c.got.Type, c.got.Pointers, c.want, c.why)
		}
		if c.got.PointerFree {
			t.Errorf("%s was called pointer-free", c.got.Type)
		}
	}
}

// The property that makes the walk trustworthy on a type nobody wrote a
// number down for: a struct costs exactly what its fields cost, and an array
// exactly its length times its element. Asserted by counting the structure
// rather than by comparing against a constant, because a constant is only ever
// as right as whoever typed it.
func TestAggregatesCostTheSumOfTheirParts(t *testing.T) {
	for _, typ := range []reflect.Type{
		reflect.TypeFor[pair](),
		reflect.TypeFor[named](),
		reflect.TypeFor[nested](),
		reflect.TypeFor[mixed](),
		reflect.TypeFor[recursive](),
		reflect.TypeFor[route](),
		reflect.TypeFor[struct {
			A named
			B mixed
			C [3]string
			D any
		}](),
	} {
		var sum int
		fieldType := typ
		for fieldIndex, fieldCount := 0, fieldType.NumField(); fieldIndex < fieldCount; fieldIndex++ {
			f := fieldType.Field(fieldIndex)
			sum += describe(f.Type).Pointers
		}

		if got := describe(typ).Pointers; got != sum {
			t.Errorf("%s costs %d, and its fields cost %d between them", typ, got, sum)
		}
	}

	for _, n := range []int{0, 1, 3, 17} {
		arr := reflect.ArrayOf(n, reflect.TypeFor[named]())
		want := n * describe(reflect.TypeFor[named]()).Pointers
		if got := describe(arr).Pointers; got != want {
			t.Errorf("%s costs %d, want %d: an array is its length times its element",
				arr, got, want)
		}
	}
}

// One pointer field added to a type adds exactly one traced pointer per entry.
// That is the sentence the package documentation makes, and it is the one a
// caller decides a value layout on.
func TestAddingAPointerFieldAddsExactlyOne(t *testing.T) {
	before := DescribeType[pair]()
	after := DescribeType[struct {
		X, Y int64
		Also *int
	}]()
	if after.Pointers != before.Pointers+1 {
		t.Errorf("adding one pointer field took the count from %d to %d",
			before.Pointers, after.Pointers)
	}
}

// The count is useless on its own if the caller cannot find the field. The
// path is the actionable half of the report.
func TestFirstPointerNamesTheFieldToChange(t *testing.T) {
	cases := []struct {
		got  TypeDescriptor
		want string
	}{
		{DescribeType[named](), "named.Name"},
		{DescribeType[nested](), "nested.Inner.Name"},
		{DescribeType[mixed](), "mixed.Name"},
		{DescribeType[route](), "route.Name"},
		{DescribeType[[2]named](), "[2]generic.named[0].Name"},
		{DescribeType[string](), "string"},
	}
	for _, c := range cases {
		if c.got.FirstPointer != c.want {
			t.Errorf("%s named %q as its first pointer, want %q",
				c.got.Type, c.got.FirstPointer, c.want)
		}
	}
}

// A self-referential type must be described rather than recursed into for
// ever. The pointer is counted; what it points at is a different entry's
// problem.
func TestSelfReferentialTypeTerminates(t *testing.T) {
	d := DescribeType[recursive]()
	if d.Pointers != 1 {
		t.Errorf("a node with one self-pointer costs %d", d.Pointers)
	}
}

// The size reported is the type's own, which is what a shard copies per entry.
// It excludes whatever the type points at, and says so.
func TestSizeIsTheTypesOwn(t *testing.T) {
	if got, want := DescribeType[pair]().Size, int(unsafe.Sizeof(pair{})); got != want {
		t.Errorf("pair is reported as %d bytes, and is %d", got, want)
	}
	if got, want := DescribeType[[]byte]().Size, int(unsafe.Sizeof([]byte(nil))); got != want {
		t.Errorf("a slice header is reported as %d bytes, and is %d", got, want)
	}
}

// route is the pointer-bearing example the tests share.
type route struct {
	Name string
	Hops []string
}
