package kvtest

import (
	"reflect"
	"strings"

	"github.com/iqhive/iqkvs"
)

// describeDescriptorDifference returns the first field on which two descriptors
// disagree, or the empty string when they are the same.
//
// Comparing field by field rather than as wholes is what the sixth item asks
// for, and it is also what makes a failure readable: "the descriptor changed"
// sends a reader to a diff of two long structures, and "Limits.MaxValueBytes
// changed from 0 to 65536" sends them to the line that did it.
func describeDescriptorDifference(a, b iqkvs.Descriptor) string {
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	t := va.Type()
	var out []string
	for i := range t.NumField() {
		field := t.Field(i)
		if !field.IsExported() {
			continue
		}
		if reflect.DeepEqual(va.Field(i).Interface(), vb.Field(i).Interface()) {
			continue
		}
		out = append(out, field.Name+" changed")
	}
	return strings.Join(out, ", ")
}

// descriptorFieldExists reports whether a dotted path names a field of
// [iqkvs.Descriptor].
//
// The mapping document says which descriptor field a row's support level is
// visible in, and a row naming a field that does not follow is a row nobody can
// check. Reflection answers the question exactly, so the rule is about the
// descriptor rather than about a list of names somebody kept up to date. A
// segment may name an entry of a map, as "Support[scan]" does, and the entry's
// key is then checked to be a capability this library has.
func descriptorFieldExists(path string) bool {
	if strings.TrimSpace(path) == "" {
		return false
	}
	t := reflect.TypeFor[iqkvs.Descriptor]()
	for segment := range strings.SplitSeq(path, ".") {
		name, key, indexed := strings.Cut(strings.TrimSpace(segment), "[")
		if t.Kind() != reflect.Struct {
			return false
		}
		field, ok := t.FieldByName(strings.TrimSpace(name))
		if !ok {
			return false
		}
		t = field.Type
		if !indexed {
			continue
		}
		key = strings.TrimSuffix(strings.TrimSpace(key), "]")
		switch t.Kind() {
		case reflect.Map:
			if t.Key() == reflect.TypeFor[iqkvs.Capability]() {
				if _, known := capabilityByName(key); !known {
					return false
				}
			}
			t = t.Elem()
		case reflect.Slice, reflect.Array:
			t = t.Elem()
		default:
			return false
		}
	}
	return true
}

// byteCodec is the identity codec the Typed nesting is built on.
//
// Item 4 asks for conformance under Typed, and a typed store is a store of
// values rather than of bytes, so the only nesting that can be held to the
// portable contract is one whose value type is the bytes themselves. A codec
// that changes nothing also drops nothing from the descriptor, so what the
// nesting exercises is the typed layer rather than the capability-dropping
// rules, which have their own suite.
type byteCodec struct{}

// Encode appends the value to dst unchanged.
func (byteCodec) Encode(dst, v []byte) ([]byte, error) { return append(dst, v...), nil }

// Decode returns a copy, because a codec must not retain the bytes it is given
// and the store may still own them.
func (byteCodec) Decode(src []byte) ([]byte, error) {
	out := make([]byte, len(src))
	copy(out, src)
	return out, nil
}

// Identity reports that this codec passes bytes through unchanged.
func (byteCodec) Identity() bool { return true }

// transformingBytes is a codec over bytes that changes them and can be undone,
// which is what makes a second typed nesting possible at all.
//
// The rules the codec contract states are about a codec that transforms, and every driver
// reached the typed nesting through the identity codec above, where the drop
// set is empty and none of those rules is exercised. A reversible transform
// over bytes gives a typed store that is still an iqkvs.Store, so the portable
// suite runs over it and the rules are decided in front of Redis, memcached and
// etcd rather than in front of a map in the same package as the rule.
//
// The transform is its own inverse and adds no length, which keeps it out of
// the way of the limits the suite checks: what is being decided here is what
// the wrapper drops, not what a particular encoding costs.
type transformingBytes struct{}

// Encode appends the value with every byte inverted.
func (transformingBytes) Encode(dst, v []byte) ([]byte, error) {
	for _, b := range v {
		dst = append(dst, ^b)
	}
	return dst, nil
}

// Decode returns the value with every byte inverted again, in a slice of its
// own, because a codec must not retain what it is given.
func (transformingBytes) Decode(src []byte) ([]byte, error) {
	out := make([]byte, len(src))
	for i, b := range src {
		out[i] = ^b
	}
	return out, nil
}

// typedBytes presents a typed store of byte slices as an ordinary store.
//
// A typed store of bytes is an ordinary store in its own right: at []byte its
// methods have the portable shapes and its descriptor agrees with them, which
// the core's own tests check with nothing in between. The descriptor is still
// rebuilt here to drop whatever the typed method set does not implement, and
// TestTheTypedNestingDropsNothing shows that the rebuild drops nothing, so it
// is a belt and not the fix. It was the fix once, and while it was, every
// driver's item 4 passed over a typed store advertising fourteen capabilities
// it had no method for. A rebuild that starts dropping something again is that
// defect back, and fails the test rather than passing quietly.
type typedBytes struct {
	*iqkvs.TypedStore[[]byte]
	desc iqkvs.Descriptor
}

// TypedBytes wraps a store in the typed layer and presents it as a store.
//
// It is exported for the same reason [Nestings] is: a driver's own table
// against a container needs the typed nesting, and building it here means
// every driver runs the same one, over the same identity codec.
func TypedBytes(inner iqkvs.Store) iqkvs.Store { return newTypedBytes(inner) }

// TypedTransforming wraps a store in the typed layer over a codec that changes
// the bytes, and presents it as a store.
//
// It is the nesting where the codec contract's rules apply at all: through an identity
// codec the typed wrapper drops nothing, so a driver passing that nesting has
// had none of them decided against it. The transform is reversible and adds no
// length, so what a run over this decides is what the wrapper drops rather than
// what a particular encoding costs.
func TypedTransforming(inner iqkvs.Store) iqkvs.Store {
	return iqkvs.Typed(inner, transformingBytes{})
}

// newTypedBytes wraps a store in the typed layer and presents it as a store.
func newTypedBytes(inner iqkvs.Store) iqkvs.Store {
	t := typedBytes{TypedStore: iqkvs.Typed(inner, byteCodec{})}
	t.desc = iqkvs.RebuildDescriptor(t.TypedStore, iqkvs.Rebuild{
		Wrapper: "typed-bytes",
		Drop:    typedBytesDrop(t.TypedStore),
	})
	return t
}

// typedBytesDrop is what the nesting's rebuild removes: whatever the typed
// descriptor advertises that the typed method set does not implement. It is
// computed from the method set rather than listed by hand, so that a method
// added to or removed from the typed store is seen here without anybody
// editing this, and it is a function of its own so that a test can hold it to
// zero.
func typedBytesDrop(typed *iqkvs.TypedStore[[]byte]) iqkvs.Capability {
	implied := iqkvs.FeatureSetOf(typedBytes{TypedStore: typed}).Capabilities()
	return typed.Descriptor().Capabilities & methodSetCapabilities() &^ implied
}

// Descriptor returns the rebuilt description of the typed surface.
func (t typedBytes) Descriptor() iqkvs.Descriptor { return t.desc }

// methodSetCapabilities is the set of capabilities a method set can imply, and
// therefore the only bits a wrapper may decide by looking at one.
//
// The core keeps the same set unexported, and the two must agree: a bit the
// core adds to it and this does not would be dropped from a descriptor here
// although the method behind it is still forwarded. The conformance suite's
// consistency check catches that on the first run, which is why duplicating the
// list is safe rather than merely convenient.
func methodSetCapabilities() iqkvs.Capability {
	return iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapBatch | iqkvs.CapAtomicBatch |
		iqkvs.CapConditional | iqkvs.CapVersion | iqkvs.CapValueCAS | iqkvs.CapCounter |
		iqkvs.CapSwap | iqkvs.CapScan | iqkvs.CapWatch | iqkvs.CapLen | iqkvs.CapBytes |
		iqkvs.CapClear | iqkvs.CapFlush | iqkvs.CapTxn | iqkvs.CapView | iqkvs.CapImage |
		iqkvs.CapPrefixDelete | iqkvs.CapPrefixLen
}
