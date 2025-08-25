package generic

import (
	"reflect"
	"strconv"

	"github.com/iqhive/iqkvs/internal/goutil"
)

// TypeDescriptor reports what one type costs the garbage collector.
//
// It is the honest answer for the type it was given rather than for the type
// the caller hoped they had: a pointer-free layout is only invisible to the
// collector if the types stored in it are too, and one string field in an
// otherwise numeric struct reintroduces the whole per-entry cost.
type TypeDescriptor struct {
	// Type is the type's name, as the reflect package prints it.
	Type string

	// Size is the type's own size in bytes, excluding anything it points at.
	// A slice is three words here however long it is.
	Size int

	// Pointers is how many pointer-sized words of this type the collector
	// traces, per value.
	//
	// It is counted from the type's structure rather than measured, because Go
	// exposes no way to ask at run time. A string, slice, map, channel,
	// function and pointer each contribute one; an interface contributes two,
	// because both of its words are pointers and both are traced; an array
	// contributes its element's count times its length; a struct contributes
	// the sum of its fields. Everything numeric contributes nothing, uintptr
	// included, which is what makes it a uintptr rather than a pointer.
	Pointers int

	// PointerFree reports that the collector traces nothing for this type, so
	// that a table full of them is walked past rather than walked.
	PointerFree bool

	// FirstPointer is the path to the first pointer-bearing field, such as
	// "Route.Endpoint.Host", so that a caller who expected a pointer-free type
	// is told which field is not. It is the type's own name when the type is
	// itself a pointer-bearing one such as a string, and empty when there is
	// nothing to name.
	FirstPointer string
}

// String describes the type in one line, for a descriptor or a test failure.
//
// It builds a string every time it is called, which is why nothing on a read
// or write path calls it: the store builds its own description once, at
// construction.
func (d TypeDescriptor) String() string {
	if d.PointerFree {
		return d.Type + " (" + strconv.Itoa(d.Size) + " bytes, pointer-free)"
	}
	s := d.Type + " (" + strconv.Itoa(d.Size) + " bytes, " + pointerCount(d.Pointers)
	if d.FirstPointer != "" {
		s += ", first at " + d.FirstPointer
	}
	return s + ")"
}

// pointerCount renders a count of pointers, so that a description does not say
// "1 pointers".
func pointerCount(n int) string {
	if n == 1 {
		return "1 pointer"
	}
	return strconv.Itoa(n) + " pointers"
}

// DescribeType reports what T costs the garbage collector, per value.
//
// It is exported so that a caller can find out before they construct a store,
// and so that a test can assert the property rather than a number somebody
// wrote down. It walks the type with reflection every time it is called, which
// is why the store calls it exactly once per constructor and keeps the answer.
func DescribeType[T any]() TypeDescriptor {
	return describe(reflect.TypeFor[T]())
}

// describe walks a type once.
func describe(t reflect.Type) TypeDescriptor {
	n, where := countPointers(t, typeName(t))
	return TypeDescriptor{
		Type:         t.String(),
		Size:         int(t.Size()),
		Pointers:     n,
		PointerFree:  n == 0,
		FirstPointer: where,
	}
}

// typeName is the root of a field path: the declared name where there is one,
// and the full type expression otherwise, so that the path names something the
// reader can find.
func typeName(t reflect.Type) string {
	if name := t.Name(); name != "" {
		return name
	}
	return t.String()
}

// countPointers returns how many pointer words the collector traces for a type,
// and the path to the first field that contributes one.
//
// Only structs and arrays are descended into. Every other pointer-bearing kind
// contributes its own word and stops, which is also why a self-referential type
// such as a linked-list node terminates here: the pointer is counted, the type
// it points at is not walked.
func countPointers(t reflect.Type, path string) (int, string) {
	switch t.Kind() {
	case reflect.Bool,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Uintptr, reflect.Float32, reflect.Float64,
		reflect.Complex64, reflect.Complex128:
		return 0, ""

	case reflect.String, reflect.Slice, reflect.Map, reflect.Chan,
		reflect.Func, reflect.Pointer, reflect.UnsafePointer:
		return 1, path

	case reflect.Interface:
		// Both words of an interface are pointers and the collector traces
		// both: the one naming the dynamic type and the one holding the value.
		return 2, path

	case reflect.Array:
		if t.Len() == 0 {
			return 0, ""
		}
		n, where := countPointers(t.Elem(), path+"[0]")
		return n * t.Len(), where

	case reflect.Struct:
		total, first := 0, ""
		for f := range goutil.Fields(t) {
			n, where := countPointers(f.Type, path+"."+f.Name)
			total += n
			if first == "" && n > 0 {
				first = where
			}
		}
		return total, first

	default:
		// reflect.Invalid, and whatever a future release adds. Claiming zero
		// for a kind nobody has taught this function about would be the one
		// wrong answer, so it claims one: an unknown kind is assumed to cost
		// something rather than assumed to be free.
		return 1, path
	}
}
