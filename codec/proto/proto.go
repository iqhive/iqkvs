package proto

import (
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/iqhive/iqkvs"
)

// Codec returns a codec that encodes values of the generated message type T.
//
// It panics if T is the [proto.Message] interface rather than a generated type,
// for the reason the package documentation gives.
func Codec[T proto.Message]() iqkvs.Codec[T] {
	var zero T
	if any(zero) == nil {
		panic("iqkvs/codec/proto: Codec requires a generated message type, such as *pb.Session, rather than the proto.Message interface")
	}
	return codecOf[T]{}
}

// codecOf encodes one message type.
type codecOf[T proto.Message] struct{}

// Encode appends the encoding of v to dst.
//
// Marshalling is deterministic, so this package's output for one message is the
// same bytes every time within a build. That is a convenience for tests and
// diffs rather than a property to compare on, which the package documentation
// explains.
//
// A message nested deeper than the library reads is refused, as an invalid
// argument, rather than stored and refused on every read; [nesting] says how
// it is found.
func (codecOf[T]) Encode(dst []byte, v T) ([]byte, error) {
	encoded, err := proto.MarshalOptions{Deterministic: true}.MarshalAppend(dst, v)
	if err != nil {
		// MarshalAppend may have written a partial message, so the caller gets
		// back what they passed rather than a prefix of something unusable.
		return dst, fmt.Errorf("%w: proto: %w", iqkvs.ErrInvalidArgument, err)
	}
	// Each level below the first takes at least two bytes, a tag and a
	// length, so a shorter encoding cannot nest past the limit.
	if len(encoded)-len(dst) >= 2*protowire.DefaultRecursionLimit &&
		nesting(v.ProtoReflect(), protowire.DefaultRecursionLimit) > protowire.DefaultRecursionLimit {
		return dst, fmt.Errorf("%w: proto: the message nests more than %d levels deep, which this package does not read",
			iqkvs.ErrInvalidArgument, protowire.DefaultRecursionLimit)
	}
	return encoded, nil
}

// nesting returns how many levels deep m nests, counted as the library counts
// them when it reads a message, or a number past limit once it has found one:
// the message is a level and each message it holds is one more. The pinned
// runtime does not count the synthetic map-entry wrapper as another level.
//
// The library reads messages nested at most protowire.DefaultRecursionLimit
// deep (without charging map-entry wrappers), and writes them nested as deep as they are, so a deeper message was
// stored and then refused on every read. Fields a program set as unknown bytes
// are written as they are and not counted here.
//
// The count is exact up to limit, and past it is only some number past it, so
// that a message nested far deeper is not walked to its bottom: each level
// down is given one less, and a level given none is already past it.
func nesting(m protoreflect.Message, limit int) int {
	if limit <= 0 {
		return 1
	}
	deepest := 0
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsMap():
			holdsMessages := fd.MapValue().Message() != nil
			v.Map().Range(func(_ protoreflect.MapKey, entry protoreflect.Value) bool {
				d := 0
				if holdsMessages {
					d = nesting(entry.Message(), limit-1)
				}
				deepest = max(deepest, d)
				return deepest < limit
			})
		case fd.Message() == nil:
		case fd.IsList():
			list := v.List()
			for i := range list.Len() {
				deepest = max(deepest, nesting(list.Get(i).Message(), limit-1))
				if deepest >= limit {
					break
				}
			}
		default:
			deepest = max(deepest, nesting(v.Message(), limit-1))
		}
		return deepest < limit
	})
	return deepest + 1
}

// Decode parses the encoding of a message of type T into a new message.
func (codecOf[T]) Decode(src []byte) (T, error) {
	var zero T

	// A new message of the same type as T, which is how a generated type is
	// allocated without naming it: the descriptor a typed nil carries is the
	// type's, not the value's.
	v, ok := zero.ProtoReflect().New().Interface().(T)
	if !ok {
		// Unreachable for a generated type, which is the only thing Codec
		// accepts. Reported rather than ignored because the alternative is
		// returning a nil message that reads as an empty one.
		return zero, fmt.Errorf("%w: proto: %T does not allocate as itself",
			iqkvs.ErrInvalidArgument, zero)
	}

	if err := proto.Unmarshal(src, v); err != nil {
		return zero, fmt.Errorf("%w: proto: the stored value is not readable as %s: %w",
			iqkvs.ErrCorrupt, v.ProtoReflect().Descriptor().FullName(), err)
	}
	return v, nil
}
