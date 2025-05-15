package msgpack

import (
	"reflect"
	"sync"

	"github.com/vmihailenco/msgpack/v5"

	"github.com/iqhive/iqkvs/internal/goutil"
)

// shallow reports whether no value of type t can be written nested deeper
// than [MaxNesting], so that Encode need not walk what it wrote to find out.
//
// A value nested deeper is refused by Decode, so Encode refuses to write one
// rather than store a value it would refuse on every read. For most types the
// type itself bounds the depth, and the answer is worked out once per type and
// kept. Where it does not, Encode walks the encoding with [check], which is
// what Decode would do with it.
func shallow(t reflect.Type) bool {
	if known, ok := shallowTypes.Load(t); ok {
		return known.(bool) //nolint:forcetypeassert // only bools are stored
	}
	d, bounded := nestingOf(t, map[reflect.Type]bool{})
	answer := bounded && d <= MaxNesting
	shallowTypes.Store(t, answer)
	return answer
}

// concrete reports whether no value of type t can hold an interface, and so
// no map whose key type is an interface, so that Encode need not decode what it
// wrote to find out whether Decode would read it back.
//
// Where the decoder reads into an interface it makes a map key it finds as a
// slice or a map a []any or a map, and no Go map can hold either, so a value
// holding an array or a struct key in a map whose key type is an interface,
// in a field or anywhere an interface holds one, was written and then refused
// on every read. A type that holds an interface somewhere, as any and
// map[string]any do, may hold such a map; Encode decodes what it wrote of one
// and refuses a value Decode would refuse. A type that holds none pays nothing.
// A type that writes itself, through CustomEncoder or Marshaler, is read back
// by its own reader, and what it holds is not looked into.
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
// the type's own method, CustomEncoder or Marshaler, rather than by its kind.
func writesItself(t reflect.Type) bool {
	if t.Implements(customEncoder) || t.Implements(marshaler) {
		return true
	}
	p := reflect.PointerTo(t)
	return t.Kind() != reflect.Pointer && (p.Implements(customEncoder) || p.Implements(marshaler))
}

// The two interfaces through which a type writes its own MessagePack, which
// may nest as deeply as it likes.
//
//nolint:gochecknoglobals // reflect types of two interfaces, computed once and never written
var (
	customEncoder = reflect.TypeFor[msgpack.CustomEncoder]()
	marshaler     = reflect.TypeFor[msgpack.Marshaler]()
)

// nestingOf returns the most containers a value of type t can be written as,
// one inside another, and whether there is such a most.
//
// It counts no fewer than the library writes and may count more: a struct is
// a map, a slice or an array is an array, a map is a map, each one level more
// than what it holds, and every exported field of a struct counts, though the
// library leaves some out and flattens an embedded one into its parent. A type
// that writes itself, through CustomEncoder or Marshaler, an interface, which
// may hold anything, and a type that contains itself have no most. Everything
// else is a scalar, a string, or bytes, as the library writes a type with
// MarshalBinary or MarshalText and a registered extension.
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
