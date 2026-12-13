package cbor

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"strconv"

	"github.com/fxamacker/cbor/v2"

	"github.com/iqhive/iqkvs"
)

// The encoding and decoding modes are built once and shared. Both are safe for
// concurrent use, and building one per value would cost more than the encoding
// does. They are built from constants, so the library refuses them only if this
// package asks for something contradictory, which is a fault in this package
// that its first test finds rather than a condition a caller can reach.
//
//nolint:gochecknoglobals // built once from constants and never written; see above
var (
	encoding = must(encodingOptions().UserBufferEncMode())
	decoding = must(cbor.DecOptions{
		// A value out of a store was written by somebody else, so what the
		// decoder refuses matters as much as what it accepts. Duplicate map
		// keys are ambiguous, and the alternative to refusing them is picking
		// one silently.
		DupMapKey: cbor.DupMapKeyEnforcedAPF,
		// A text string whose bytes are not valid UTF-8 is read rather than
		// refused, because this package can write one: a Go string may hold
		// any bytes and the encoder underneath writes the bytes it is given.
		// Refusing here would mean refusing to read a value this package
		// itself wrote, which is the one thing a codec may not do. The package
		// documentation says what that costs.
		UTF8: cbor.UTF8DecodeInvalid,
		// The depth the decoder reads, which is the library's default, and
		// which Encode holds what it writes to.
		MaxNestedLevels: maxNesting,
		// As many elements and pairs as the library allows. Its defaults,
		// 131,072 of each, refused a slice or a map this package had written,
		// and bounded nothing the input does not: the library holds every
		// count to the bytes after it, at least one an element, before it
		// decodes anything.
		MaxArrayElements: maxElements,
		MaxMapPairs:      maxElements,
	}.DecMode())
)

// encodingOptions is the canonical form with a time written whole.
//
// The library's canonical options write a time as whole seconds, which dropped
// the rest without an error. Of its other forms only RFC 3339 text holds every
// nanosecond, and only in UTC are two times that are the same instant written
// alike. Values stored before this hold whole seconds, and the decoder reads
// both. The text is not tagged as a time, as the seconds were not.
func encodingOptions() cbor.EncOptions {
	o := cbor.CanonicalEncOptions()
	o.Time = cbor.TimeRFC3339NanoUTC
	return o
}

// maxNesting is the most levels of arrays, maps and tags, one inside another,
// that the decoder reads and so that Encode writes.
const maxNesting = 32

// maxElements is the most elements in one array, and pairs in one map, the
// decoder reads, which is the most the library allows.
const maxElements = math.MaxInt32

// must returns v, or panics if the library refused a constant configuration.
func must[T any](v T, err error) T {
	if err != nil {
		panic("iqkvs/codec/cbor: " + err.Error())
	}
	return v
}

// Codec returns a codec that encodes values of type T as CBOR.
//
// It takes no options. A caller who needs the library's own configuration
// builds their modes and passes them to [codec.FromMarshaler]; what this
// returns is the one encoding this module is willing to promise the properties
// of, which the package documentation states.
//
// A value nested more than 32 levels deep is refused by Encode, as it would be
// by Decode on every read, and so is one holding a map whose key type is an
// interface with a key the decoder refuses: an array or a struct, or two keys
// written alike. A time whose year in UTC is outside 0 to 9999 is refused too,
// unless it is held in an interface.
func Codec[T any]() iqkvs.Codec[T] {
	t := reflect.TypeFor[T]()
	return codecOf[T]{shallow: shallow(t), concrete: concrete(t), timed: timed(t)}
}

// codecOf encodes one value type as CBOR.
type codecOf[T any] struct {
	// shallow is set when no value of T can nest past maxNesting, which
	// spares Encode asking whether what it wrote is well formed, and
	// concrete when no value of T can hold an interface, which spares it
	// decoding what it wrote. The zero value does both. timed is set when a
	// value of T can hold a time, which the decoder may not read back.
	shallow, concrete, timed bool
}

// Encode appends the CBOR encoding of v to dst.
//
// The encoding is written into the caller's buffer rather than into a fresh one
// that is then copied, because a codec that allocates the whole encoding per
// call makes the buffer reuse a caller arranges pointless. Two small
// allocations remain, the buffer header the library's entry point takes and the
// interface box the value goes into, and neither grows with the value, which is
// what TestAllocationOfAnEncodingDoesNotGrowWithTheValue checks.
//
// The encoder writes values the decoder refuses. Where T holds an interface
// somewhere, what was written is decoded, and a value Decode refuses is
// refused here, as an invalid argument, rather than stored and refused on
// every read: [concrete] says why. Otherwise the encoder writes a value nested
// as deep as it is, and the decoder reads only maxNesting levels, so where T
// does not bound how deep a value nests, as a type that contains itself does
// not, an encoding longer than maxNesting bytes is walked as Decode walks one
// before it decodes it, and one that walk refuses is refused here. So is one
// longer than maxElements bytes, the least that could hold a collection larger
// than the decoder reads, whatever T is. And where T holds a time, what was
// written is decoded if it may hold one the decoder does not read, which
// [mayHoldUnreadableTime] says.
func (c codecOf[T]) Encode(dst []byte, v T) ([]byte, error) {
	buf := bytes.NewBuffer(dst)
	if err := encoding.MarshalToBuffer(v, buf); err != nil {
		// The buffer may hold a partial encoding, so the caller gets back what
		// they passed rather than a prefix of something unusable.
		return dst, quietly(iqkvs.ErrInvalidArgument, "cbor: the value cannot be written as CBOR: "+unwritable(err), err)
	}
	out := buf.Bytes()
	n := len(out) - len(dst)
	var err error
	switch {
	case !c.concrete, c.timed && mayHoldUnreadableTime(out[len(dst):]):
		_, err = decode[T](out[len(dst):])
	case (!c.shallow && n > maxNesting) || n > maxElements:
		err = decoding.Wellformed(out[len(dst):])
	}
	if err != nil {
		return dst, fmt.Errorf("%w: cbor: the value %s, which this package does not read back",
			iqkvs.ErrInvalidArgument, refusal(err))
	}
	return out, nil
}

// decode reads src as a value of type T, and returns what the library
// returns.
func decode[T any](src []byte) (T, error) {
	var v T
	err := decoding.Unmarshal(src, &v)
	return v, err
}

// quiet is a failure whose text names its kind and quotes nothing of the value,
// and which unwraps to that kind and to the error it stands for.
//
// Keys and values never appear in error text, and the library quotes what it
// refuses: a key it found twice, the text a time did not parse from, and what
// a method it hands the value to said. So a refusal that comes from the
// library is one of these, with the library's error as its cause rather than
// in its text; errors.Is and errors.As see the cause as they saw it before,
// and a caller who reaches for its text has chosen to.
type quiet struct {
	text  string
	wraps [2]error
}

func (e *quiet) Error() string   { return e.text }
func (e *quiet) Unwrap() []error { return e.wraps[:] }

// quietly returns a failure of the kind given, which its text begins with as
// %w: %s would put it, standing for cause without quoting it.
func quietly(kind error, what string, cause error) error {
	return &quiet{text: kind.Error() + ": " + what, wraps: [2]error{kind, cause}}
}

// unwritable says what the library's encoder refused a value for, naming the
// kind of failure and nothing of the value.
func unwritable(err error) string {
	var (
		unsupported *cbor.UnsupportedTypeError
		value       *cbor.UnsupportedValueError
		method      *cbor.MarshalerError
	)
	switch {
	case errors.As(err, &unsupported):
		return "a " + unsupported.Type.String() + " has no encoding in it"
	case errors.As(err, &value):
		return "it holds a value that has no encoding in it"
	case errors.As(err, &method):
		return "a method the value has for writing itself failed"
	default:
		return "the library refused it"
	}
}

// refusal says, of a value, what the library's decoder refused it for, as a
// phrase that names the kind of failure and nothing of the value.
func refusal(err error) string {
	var (
		dup      *cbor.DupMapKeyError
		keyType  *cbor.InvalidMapKeyTypeError
		depth    *cbor.MaxNestedLevelError
		elements *cbor.MaxArrayElementsError
		pairs    *cbor.MaxMapPairsError
		syntax   *cbor.SyntaxError
		extra    *cbor.ExtraneousDataError
		mismatch *cbor.UnmarshalTypeError
	)
	switch {
	case errors.As(err, &dup):
		return "has a map holding two keys that read back alike"
	case errors.As(err, &keyType):
		return "has a map whose key type is an interface holding a key no Go map can hold, such as an array or a struct"
	case errors.As(err, &depth):
		return "nests more than " + strconv.Itoa(maxNesting) + " levels deep"
	case errors.As(err, &elements), errors.As(err, &pairs):
		return "holds more elements in one array or map than " + strconv.Itoa(maxElements)
	case errors.As(err, &syntax), errors.As(err, &extra), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, io.EOF):
		return "is not well-formed CBOR"
	case errors.As(err, &mismatch):
		return "holds a value its Go type does not read"
	default:
		return "was refused by the library, or by a method the value has for reading itself"
	}
}

// Decode parses the CBOR encoding of a value of type T.
func (codecOf[T]) Decode(src []byte) (T, error) {
	v, err := decode[T](src)
	if err != nil {
		var zero T
		return zero, quietly(iqkvs.ErrCorrupt, "cbor: the stored value is not readable as CBOR: it "+refusal(err), err)
	}
	return v, nil
}
