package cbor

import (
	"reflect"
	"sync"

	"github.com/fxamacker/cbor/v2"

	"github.com/iqhive/iqkvs/internal/goutil"
)

// shallow reports whether no value of type t can be written nested deeper
// than maxNesting, so that Encode need not walk what it wrote to find out.
//
// A value nested deeper is refused by Decode, so Encode refuses to write one
// rather than store a value it would refuse on every read. For most types the
// type itself bounds the depth, and the answer is worked out once per type and
// kept. Where it does not, Encode asks the decoding mode whether the encoding
// is well formed, which is the walk Decode makes before it decodes.
func shallow(t reflect.Type) bool {
	if known, ok := shallowTypes.Load(t); ok {
		return known.(bool) //nolint:forcetypeassert // only bools are stored
	}
	d, bounded := nestingOf(t, map[reflect.Type]bool{})
	answer := bounded && d <= maxNesting
	shallowTypes.Store(t, answer)
	return answer
}

// concrete reports whether no value of type t can hold an interface, and so
// no map whose key type is an interface, so that Encode need not decode what it
// wrote to find out whether Decode would read it back.
//
// In a map whose key type is an interface, an array or a struct key reads back
// as a slice or a map, which no Go map can hold, and two keys the encoder
// writes alike, as int(1) and uint(1), read back as one key twice, which the
// decoder refuses. A value holding either was written and then refused on
// every read. A type that holds an interface somewhere, as any and
// map[string]any do, may hold such a map; Encode decodes what it wrote of one
// and refuses a value Decode would refuse. A type that holds none pays nothing.
// A type that writes itself, through Marshaler, is read back by its own reader,
// and what it holds is not looked into.
func concrete(t reflect.Type) bool {
	if known, ok := concreteTypes.Load(t); ok {
		return known.(bool) //nolint:forcetypeassert // only bools are stored
	}
	answer := !holdsInterface(t, map[reflect.Type]bool{})
	concreteTypes.Store(t, answer)
	return answer
}

// shallowTypes and concreteTypes hold what shallow and concrete have worked
// out for each type.
//
//nolint:gochecknoglobals // caches of pure functions of a type, shared because the answer is the same for every caller
var shallowTypes, concreteTypes sync.Map

// holdsInterface reports whether a value of type t can hold an interface in
// what the library writes of it. seen holds the types being looked into, so
// that a type that contains itself is looked into once.
func holdsInterface(t reflect.Type, seen map[reflect.Type]bool) bool {
	if writesItself(t) || seen[t] {
		return false
	}
	seen[t] = true
	switch t.Kind() {
	case reflect.Interface:
		return true
	case reflect.Pointer, reflect.Slice, reflect.Array:
		return holdsInterface(t.Elem(), seen)
	case reflect.Map:
		return holdsInterface(t.Key(), seen) || holdsInterface(t.Elem(), seen)
	case reflect.Struct:
		for f := range goutil.Fields(t) {
			if (f.IsExported() || f.Anonymous) && holdsInterface(f.Type, seen) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// writesItself reports whether the library writes a value of type t through
// the type's own MarshalCBOR rather than by its kind.
func writesItself(t reflect.Type) bool {
	return t.Implements(marshaler) || (t.Kind() != reflect.Pointer && reflect.PointerTo(t).Implements(marshaler))
}

// marshaler is the interface through which a type writes its own CBOR, which
// may nest as deeply as it likes.
//
//nolint:gochecknoglobals // the reflect type of an interface, computed once and never written
var marshaler = reflect.TypeFor[cbor.Marshaler]()

// nestingOf returns the most levels a value of type t can be written as, one
// inside another, and whether there is such a most.
//
// It counts no fewer than the library writes and may count more: a struct is
// a map, a slice or an array is an array, a map is a map, each one level more
// than what it holds, and every exported field of a struct counts, though the
// library leaves some out and flattens an embedded one into its parent. A tag
// is a level too, and the one type the library tags here, big.Int, is a
// struct, which counts the one level of the tag it is written as. A type that
// writes itself through Marshaler, which includes RawMessage and RawTag, an
// interface, which may hold anything and includes a Tag's content, and a type
// that contains itself have no most. Everything else is a scalar, a string, or
// bytes, as the library writes a time and a type with MarshalBinary.
//
// seen holds the types being counted, which is how a type that contains itself
// is found.
func nestingOf(t reflect.Type, seen map[reflect.Type]bool) (int, bool) {
	if writesItself(t) || seen[t] {
		return 0, false
	}
	seen[t] = true
	defer delete(seen, t)

	switch t.Kind() {
	case reflect.Interface:
		return 0, false
	case reflect.Pointer:
		return nestingOf(t.Elem(), seen)
	case reflect.Slice, reflect.Array:
		d, ok := nestingOf(t.Elem(), seen)
		return d + 1, ok
	case reflect.Map:
		k, kok := nestingOf(t.Key(), seen)
		v, vok := nestingOf(t.Elem(), seen)
		return max(k, v) + 1, kok && vok
	case reflect.Struct:
		deepest := 0
		for f := range goutil.Fields(t) {
			if !f.IsExported() && !f.Anonymous {
				continue
			}
			d, ok := nestingOf(f.Type, seen)
			if !ok {
				return 0, false
			}
			deepest = max(deepest, d)
		}
		return deepest + 1, true
	default:
		return 0, true
	}
}
