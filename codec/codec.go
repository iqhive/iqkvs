// Package codec provides the standard-library value encodings.
//
// Each is an [iqkvs.Codec] over a Go type, for use with [iqkvs.Typed]. They
// encode by appending to a caller-supplied buffer, so a hot loop with a buffer
// pool need not allocate per operation.
//
// Anything needing a third-party encoder, such as msgpack, protocol buffers or
// compression, is a separate module, so that a program using only these
// acquires no dependency.
//
// # Decoding is defensive
//
// Stored bytes may be corrupt, may have been written by an older version of the
// program, or may not have been written by this program at all. No codec here
// panics on any input, and every decode failure wraps [iqkvs.ErrCorrupt] so a
// caller can tell "this value is unreadable" from "this store is broken". The
// fuzz targets in this package exist to keep that true.
package codec

import (
	"bytes"
	"encoding"
	"encoding/binary"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"sync"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/goutil"
)

// corrupt wraps a decoding failure so that callers can recognise unreadable
// data without knowing which codec produced it. err is this package's own, and
// its text is kept; a library's error goes through [quietly] instead.
func corrupt(what string, err error) error {
	if err == nil {
		return fmt.Errorf("%w: %s", iqkvs.ErrCorrupt, what)
	}
	return fmt.Errorf("%w: %s: %w", iqkvs.ErrCorrupt, what, err)
}

// quiet is a failure whose text names its kind and quotes nothing of the value,
// and which unwraps to that kind and to the error it stands for.
//
// Keys and values never appear in error text, and the libraries and methods a
// codec hands a value to quote what they refused: encoding/json a time or a
// number it could not read, time the text it could not parse, a MarshalJSON,
// MarshalText or GobDecode method whatever its author put in its error. So a
// codec here returns their error as the cause of one of these rather than in
// its text. errors.Is and errors.As see the cause as they saw it before, and a
// caller who reaches for its text has chosen to.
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

// jsonRefusal names what encoding/json refused a value for, without quoting
// any of it: an UnmarshalTypeError's Value can hold the number it could not
// read, and a MarshalerError the text of the method's own error.
func jsonRefusal(err error) string {
	var (
		syntax      *json.SyntaxError
		mismatch    *json.UnmarshalTypeError
		unsupported *json.UnsupportedTypeError
		unwritable  *json.UnsupportedValueError
		method      *json.MarshalerError
	)
	switch {
	case errors.As(err, &syntax):
		return "it is not well-formed JSON"
	case errors.As(err, &mismatch):
		return "it holds a value its Go type does not read"
	case errors.As(err, &unsupported):
		return "a " + unsupported.Type.String() + " cannot be written as JSON"
	case errors.As(err, &unwritable):
		return "it holds a value JSON cannot represent, such as NaN, an infinity or a cycle"
	case errors.As(err, &method):
		return "the method " + method.Type.String() + " has for writing itself failed"
	default:
		return "the value's own method, or the library, refused it"
	}
}

// bytesCodec passes bytes through unchanged.
type bytesCodec struct{}

// Bytes returns a codec that stores byte slices as they are.
//
// It is the identity codec: a typed store built on it keeps every capability
// its inner store had, because nothing about the stored bytes has changed.
func Bytes() iqkvs.Codec[[]byte] { return bytesCodec{} }

// Encode appends v to dst.
func (bytesCodec) Encode(dst, v []byte) ([]byte, error) { return append(dst, v...), nil }

// Decode returns a copy of src.
//
// A copy, not src itself: a codec must not retain the buffer it is given, and
// returning it would hand the caller memory the store may still own.
func (bytesCodec) Decode(src []byte) ([]byte, error) {
	if src == nil {
		return nil, nil
	}
	return bytes.Clone(src), nil
}

// Identity reports that this codec changes nothing.
func (bytesCodec) Identity() bool { return true }

// stringCodec stores strings.
type stringCodec struct{}

// String returns a codec that stores strings as their bytes.
//
// Like [Bytes] it changes nothing, so a typed store built on it keeps every
// capability its inner store had. A counter, for instance, still works: the
// portable counter encoding is decimal text, which is exactly what this stores.
func String() iqkvs.Codec[string] { return stringCodec{} }

// Encode appends v to dst.
func (stringCodec) Encode(dst []byte, v string) ([]byte, error) { return append(dst, v...), nil }

// Decode returns src as a string.
func (stringCodec) Decode(src []byte) (string, error) { return string(src), nil }

// Identity reports that this codec changes nothing.
func (stringCodec) Identity() bool { return true }

// int64Codec stores integers as decimal text.
type int64Codec struct{}

// Int64 returns a codec that stores integers in the portable counter encoding.
//
// Decimal text rather than eight binary bytes, deliberately. It is what the
// counter operations read and write, so a value stored through this codec can
// be incremented atomically by the backend and read back through this codec
// afterwards. A binary encoding would be smaller and would break that.
func Int64() iqkvs.Codec[int64] { return int64Codec{} }

// Encode appends v to dst as decimal text.
func (int64Codec) Encode(dst []byte, v int64) ([]byte, error) {
	return strconv.AppendInt(dst, v, 10), nil
}

// Decode parses decimal text.
func (int64Codec) Decode(src []byte) (int64, error) {
	v, err := strconv.ParseInt(string(src), 10, 64)
	if err != nil {
		return 0, corrupt("not a decimal integer", nil)
	}
	return v, nil
}

// Identity reports that this codec changes what is stored.
//
// It stores a value in a form the backend understands, but it is not a
// pass-through: the bytes differ from what a caller handed over.
func (int64Codec) Identity() bool { return false }

// boolCodec stores booleans as a single byte.
type boolCodec struct{}

// Bool returns a codec that stores booleans as "1" or "0".
func Bool() iqkvs.Codec[bool] { return boolCodec{} }

// Encode appends v to dst.
func (boolCodec) Encode(dst []byte, v bool) ([]byte, error) {
	if v {
		return append(dst, '1'), nil
	}
	return append(dst, '0'), nil
}

// Decode parses a stored boolean.
func (boolCodec) Decode(src []byte) (bool, error) {
	switch string(src) {
	case "1", "true":
		return true, nil
	case "0", "false":
		return false, nil
	default:
		return false, corrupt("not a boolean", nil)
	}
}

// binaryCodec stores fixed-width integers in big-endian order.
type binaryCodec[T ~uint64 | ~int64] struct{}

// BinaryUint64 returns a codec that stores unsigned integers as eight
// big-endian bytes.
//
// Big-endian because it sorts the same way as the numbers it encodes, which
// matters on any store with ordered keys or ordered values, and because it is
// what every wire format in this area already uses.
func BinaryUint64() iqkvs.Codec[uint64] { return binaryCodec[uint64]{} }

// BinaryInt64 returns a codec that stores signed integers as eight big-endian
// bytes.
//
// Note that this is not the portable counter encoding: a value stored this way
// cannot be incremented by a backend that expects decimal text. Use [Int64]
// unless a specific backend requires the binary form.
func BinaryInt64() iqkvs.Codec[int64] { return binaryCodec[int64]{} }

// Encode appends v to dst as eight big-endian bytes.
func (binaryCodec[T]) Encode(dst []byte, v T) ([]byte, error) {
	return binary.BigEndian.AppendUint64(dst, uint64(v)), nil
}

// Decode reads eight big-endian bytes.
func (binaryCodec[T]) Decode(src []byte) (T, error) {
	if len(src) != 8 {
		return 0, corrupt("expected 8 bytes, got "+strconv.Itoa(len(src)), nil)
	}
	return T(binary.BigEndian.Uint64(src)), nil
}

// jsonCodec stores values as JSON.
type jsonCodec[T any] struct{}

// JSON returns a codec that stores values as JSON.
//
// JSON replaces invalid UTF-8 in strings with U+FFFD, so a successful
// round trip can change a Go string that contains arbitrary bytes.
// Use a []byte field when those bytes must be preserved: JSON carries
// it as base64.
func JSON[T any]() iqkvs.Codec[T] { return jsonCodec[T]{} }

// Encode appends the JSON encoding of v to dst.
func (jsonCodec[T]) Encode(dst []byte, v T) ([]byte, error) {
	// Encoded into a fresh slice and appended, because the standard encoder has
	// no append form. The allocation is JSON's, not this interface's.
	b, err := json.Marshal(v)
	if err != nil {
		return dst, quietly(iqkvs.ErrInvalidArgument, "json: "+jsonRefusal(err), err)
	}
	return append(dst, b...), nil
}

// Decode parses JSON.
func (jsonCodec[T]) Decode(src []byte) (T, error) {
	var v T
	if err := json.Unmarshal(src, &v); err != nil {
		return v, quietly(iqkvs.ErrCorrupt, "invalid JSON: "+jsonRefusal(err), err)
	}
	return v, nil
}

// gobCodec stores values using the standard library's binary encoding.
type gobCodec[T any] struct{}

// Gob returns a codec that stores values as gob.
//
// It handles Go types JSON cannot express, and it is only readable by Go. A
// store whose values may be read by anything else wants JSON or one of the
// interchange codecs in the separate modules.
//
// T may be an interface type, such as any. A value is then written as an
// interface value naming the type it holds, which gob requires to have been
// registered with [gob.Register], as it does for an interface value anywhere
// else in a value.
//
// The documentation of [encoding/gob] says it is not hardened against
// adversarial input, and its decoder allocates for a message's length, a
// slice's length and a map's count before it has read what they count. Decode
// does not leave that to gob. [gobMessages] holds the length each message in
// the stream states to the bytes that follow it, because gob allocates that
// length, up to ten megabytes at a time, before it reads the message; and
// [checkGob] walks the value as gob would and holds each slice's length and
// each map's count to the bytes after it, because gob allocates for those
// before it reads the elements: twenty-three bytes decoded as a map[string]bool
// cost four hundred and forty-seven megabytes before this walked them. The
// walk holds a string's, a byte slice's and an encoded value's length and an
// array's count as well, which gob bounds itself, so that it reads the stream
// in step with gob.
//
// What the walk holds is how many things a value states, at a byte or two
// apiece, not the size of the Go values gob makes of them. gob matches a
// struct's fields by name, so a stream need not carry the fields an honest
// encoding of the struct would, and each element of a slice or a map, each
// value behind a pointer and each interface value costs at least the size of
// the Go type it is read into, however few bytes it takes in the stream. When
// this was written, 250 bytes read into a slice of 200 elements of 64 KiB
// allocated 31 megabytes. A caller who decodes bytes it does not trust into a
// type with large elements has to bound that itself.
//
// gob recurses, with no limit of its own, over two things a stream controls,
// and a stack grown past Go's limit ends the program. So Decode refuses, as
// [iqkvs.ErrCorrupt], two kinds of stream that gob reads:
//
//   - a value nested more than 10,000 levels deep, counting the structs,
//     arrays, slices, maps and interface values open at once, which Encode
//     refuses to write, as [iqkvs.ErrInvalidArgument], so that it writes
//     nothing Decode refuses; it wrote one before. gob decodes a value by
//     recursion, and its stack grew by 268 megabytes for a value a million
//     levels deep when this was written. Encode walks an encoding of more
//     than 10,000 bytes as Decode would to find one, since a shorter one
//     cannot nest that deep.
//   - a stream whose struct types would have gob compile decoders for more
//     than 10,000 pairs of a struct type the stream defines and a Go struct
//     type gob reads it into. gob compiles the decoder for a struct by
//     recursion into its fields' before it reads the value, so a chain of
//     struct types, each with a field of the next, read into a type recursive
//     through a struct field, such as a linked list's, takes it as deep as the
//     chain is long. Its stack grew by 268 megabytes for a chain of 100,000
//     struct types when this was written. gob also compiles a decoder for each
//     struct type in a field it skips, which it nests no more than 10,000 deep
//     of its own accord, and compiles the value's own struct once more when a
//     field reads it again; neither is counted. A stream read into the type it
//     was written from has no more pairs than the struct types it defines.
//
// Decode also returns ErrCorrupt, rather than panicking, where gob's decoder
// panics, as it does on a stream with a field that the Go type promotes
// through a nil embedded pointer.
func Gob[T any]() iqkvs.Codec[T] { return gobCodec[T]{} }

// Encode appends the gob encoding of v to dst.
//
// Where T is an interface type, v is written as an interface value, naming the
// registered type it holds, because that is what gob reads into an interface.
// Handed v itself, gob writes the value inside it as that value's own type,
// which it reads back only into that type, so every value was refused by
// Decode.
func (gobCodec[T]) Encode(dst []byte, v T) ([]byte, error) {
	var buf bytes.Buffer
	var err error
	switch goutil.TypeFor[T]().Kind() {
	case reflect.Interface:
		err = gob.NewEncoder(&buf).Encode(&v)
	default:
		err = gob.NewEncoder(&buf).Encode(v)
	}
	if err != nil {
		return dst, quietly(iqkvs.ErrInvalidArgument,
			"gob: a "+goutil.TypeFor[T]().String()+" was refused by gob or by a method it has for writing itself", err)
	}
	if buf.Len() > gobMaxDepth {
		if err := gobWritable(buf.Bytes(), goutil.TypeFor[T]()); err != nil {
			return dst, err
		}
	}
	return append(dst, buf.Bytes()...), nil
}

// Decode parses gob, after [gobMessages] has held the stream's message lengths
// to the bytes that follow them and [checkGob] has held the counts and lengths
// inside the messages gob reads to the bytes after them.
func (gobCodec[T]) Decode(src []byte) (T, error) {
	var v T
	if err := gobMessages(src); err != nil {
		return v, err
	}
	if err := checkGob(src, goutil.TypeFor[T]()); err != nil {
		return v, err
	}
	if err := gobDecode(src, &v); err != nil {
		if errors.Is(err, errGobPanic) {
			return v, corrupt("invalid gob", err)
		}
		return v, quietly(iqkvs.ErrCorrupt, "invalid gob: gob, or a method the value has for reading itself, refused it", err)
	}
	return v, nil
}

// textCodec stores values through the standard text interfaces.
type textCodec[T any, P textPointer[T]] struct{}

type textPointer[T any] interface {
	*T
	encoding.TextUnmarshaler
}

// Text returns a codec for a type that marshals itself as text.
//
// It is how a type with its own textual form, such as a time or an address,
// is stored in that form rather than wrapped in JSON.
func Text[T any, P textPointer[T]]() iqkvs.Codec[T] { return textCodec[T, P]{} }

// Encode appends the text form of v to dst.
func (textCodec[T, P]) Encode(dst []byte, v T) ([]byte, error) {
	m, ok := any(v).(encoding.TextMarshaler)
	if !ok {
		// Try the pointer, since MarshalText is commonly on it.
		m, ok = any(&v).(encoding.TextMarshaler)
		if !ok {
			return dst, errors.New("codec: the type does not implement encoding.TextMarshaler")
		}
	}
	b, err := m.MarshalText()
	if err != nil {
		return dst, quietly(iqkvs.ErrInvalidArgument, "the value's MarshalText failed", err)
	}
	return append(dst, b...), nil
}

// Decode parses the text form.
func (textCodec[T, P]) Decode(src []byte) (T, error) {
	var v T
	if err := P(&v).UnmarshalText(src); err != nil {
		return v, quietly(iqkvs.ErrCorrupt, "invalid text encoding: the type's UnmarshalText refused it", err)
	}
	return v, nil
}

// marshalCodec adapts a Marshal and Unmarshal pair.
type marshalCodec[T any] struct {
	marshal   func(T) ([]byte, error)
	unmarshal func([]byte, *T) error
	name      string
}

// FromMarshaler adapts a codec written in the usual Marshal and Unmarshal shape.
//
// The appending interface exists so that encoding need not allocate, and an
// adapted codec cannot offer that, since the function it wraps returns a fresh
// slice. It is here so that the many existing codecs written that way are
// usable at all, not because the two shapes are equivalent.
func FromMarshaler[T any](name string, marshal func(T) ([]byte, error), unmarshal func([]byte, *T) error) iqkvs.Codec[T] {
	return marshalCodec[T]{marshal: marshal, unmarshal: unmarshal, name: name}
}

// Encode appends the marshalled form of v to dst.
func (c marshalCodec[T]) Encode(dst []byte, v T) ([]byte, error) {
	b, err := c.marshal(v)
	if err != nil {
		return dst, quietly(iqkvs.ErrInvalidArgument, "the value could not be written as "+c.name, err)
	}
	return append(dst, b...), nil
}

// Decode unmarshals src.
func (c marshalCodec[T]) Decode(src []byte) (T, error) {
	var v T
	if err := c.unmarshal(src, &v); err != nil {
		return v, quietly(iqkvs.ErrCorrupt, "invalid "+c.name, err)
	}
	return v, nil
}

// envelopeCodec adds a version to whatever it wraps.
type envelopeCodec[T any] struct {
	inner   iqkvs.Codec[T]
	version uint16
	accept  func(uint16) bool
}

// Envelope wraps a codec so that stored values carry a schema version.
//
// Without one, changing how a value is encoded means every stored value written
// before the change is silently misread, and the failure appears as wrong data
// rather than as an error. With one, a value written by an older version is
// recognised as such and can be rejected or migrated deliberately.
//
// The accept function decides which versions this program will read. Passing
// nil accepts only the exact version given, which is the strict and usually
// correct choice.
func Envelope[T any](inner iqkvs.Codec[T], version uint16, accept func(uint16) bool) iqkvs.Codec[T] {
	if accept == nil {
		accept = func(v uint16) bool { return v == version }
	}
	return envelopeCodec[T]{inner: inner, version: version, accept: accept}
}

const envelopeMagic = 0xE7

// Encode appends a versioned envelope around the inner encoding.
//
// When the inner codec refuses v, the caller gets back the buffer it passed,
// without the header this wrote ahead of the refused encoding.
func (c envelopeCodec[T]) Encode(dst []byte, v T) ([]byte, error) {
	out, err := c.inner.Encode(binary.BigEndian.AppendUint16(append(dst, envelopeMagic), c.version), v)
	if err != nil {
		return dst, err
	}
	return out, nil
}

// Decode unwraps a versioned envelope.
func (c envelopeCodec[T]) Decode(src []byte) (T, error) {
	var zero T
	if len(src) < 3 || src[0] != envelopeMagic {
		// Distinguished from a version mismatch on purpose: data with no
		// envelope at all usually means the envelope was added after the data
		// was written, which needs a migration rather than a version bump.
		return zero, corrupt("not an envelope; the value may predate versioning", nil)
	}
	version := binary.BigEndian.Uint16(src[1:3])
	if !c.accept(version) {
		return zero, corrupt("the value's schema version is not one this program accepts", nil)
	}
	return c.inner.Decode(src[3:])
}

// chainCodec applies a byte transformation over a codec.
type chainCodec[T any] struct {
	inner     iqkvs.Codec[T]
	transform Transform
	// scratch holds the intermediate bytes, which are the encoding before the
	// transform on the way out and the reversal before the decode on the way
	// back. It is per chain rather than per call, because that intermediate is
	// the whole cost this wrapper adds and paying it on every call is what
	// candidate (a) of criterion 6 was chosen to avoid.
	scratch *sync.Pool
}

// Transform is a reversible transformation of stored bytes, such as
// compression or encryption.
//
// It is separate from [iqkvs.Codec] because the two answer different questions:
// a codec turns a value into bytes, a transform turns bytes into other bytes.
// Keeping them apart is what lets one compression implementation serve every
// codec rather than each codec growing its own.
type Transform interface {
	// Apply appends the transformed form of src to dst.
	Apply(dst, src []byte) ([]byte, error)
	// Reverse appends the original form of src to dst.
	Reverse(dst, src []byte) ([]byte, error)
	// Name identifies the transform, for error messages.
	Name() string
}

// Chain applies a transform to a codec's output.
//
// The result is not an identity codec however innocuous the transform, so a
// typed store built on it loses counters and value comparison. That is correct:
// the backend can no longer interpret what it holds.
func Chain[T any](inner iqkvs.Codec[T], transform Transform) iqkvs.Codec[T] {
	return chainCodec[T]{
		inner:     inner,
		transform: transform,
		scratch:   &sync.Pool{New: func() any { return new([]byte) }},
	}
}

// Encode encodes then transforms.
//
// The encoding goes into a buffer this chain keeps rather than into a fresh one
// per call. A codec in this library appends to the caller's buffer so that a
// hot loop allocates nothing, which is the whole of why candidate (a) of criterion 6
// was chosen, and a wrapper that allocated an intermediate on every call would
// publish its own allocation behaviour in place of the codec's.
func (c chainCodec[T]) Encode(dst []byte, v T) ([]byte, error) {
	buf := c.scratch.Get().(*[]byte)
	defer c.put(buf)

	encoded, err := c.inner.Encode((*buf)[:0], v)
	*buf = encoded
	if err != nil {
		return dst, err
	}
	// A transform that refuses may have appended part of its output, and the
	// caller gets back the buffer it passed rather than that.
	out, err := c.transform.Apply(dst, encoded)
	if err != nil {
		return dst, err
	}
	return out, nil
}

// Decode reverses the transform then decodes.
//
// The reversal goes into the same kept buffer, which is safe because a codec
// must not retain what it is given: [iqkvs.Codec] says so of Decode's argument,
// and every codec in this package copies what it keeps.
func (c chainCodec[T]) Decode(src []byte) (T, error) {
	var zero T

	buf := c.scratch.Get().(*[]byte)
	defer c.put(buf)

	plain, err := c.transform.Reverse((*buf)[:0], src)
	*buf = plain
	if err != nil {
		return zero, corrupt(c.transform.Name()+" could not be reversed", err)
	}
	return c.inner.Decode(plain)
}

// put returns a buffer to the pool unless it has grown beyond what a pool
// should hold, which is the rule [Options] states for the codec pools as well:
// one enormous value must not leave an enormous buffer in memory for the life
// of the program.
func (c chainCodec[T]) put(buf *[]byte) {
	if cap(*buf) > MaxPooledBuffer {
		return
	}
	*buf = (*buf)[:0]
	c.scratch.Put(buf)
}

// MaxPooledBuffer is the largest intermediate buffer a chain keeps between
// calls.
//
// A pool exists to make the common size free, and a buffer that grew to hold
// one enormous value would otherwise sit in memory for the life of the program
// because one caller once stored a megabyte. Above this the buffer is dropped
// and the next call allocates, which is the cost of the value that caused it
// rather than a cost every later call pays.
const MaxPooledBuffer = 1 << 20

// MaxDecodedSize is the largest value the bounded decoders will produce.
//
// It exists because a compressed or otherwise encoded value can claim to expand
// to an arbitrary size, and a decoder that believes it will allocate whatever
// it is told to. Any transform in this repository that can expand its input
// enforces a limit; this is the default.
const MaxDecodedSize = 1 << 30

// ErrTooLarge reports that a decoded value would exceed the permitted size.
var ErrTooLarge = fmt.Errorf("%w: decoded value exceeds the permitted size", iqkvs.ErrValueTooLarge)

// CheckDecodedSize reports whether a claimed decoded size is acceptable.
//
// Transforms call it before allocating, so that a value claiming to expand to
// several gigabytes is refused rather than believed.
func CheckDecodedSize(size, limit int) error {
	if limit <= 0 {
		limit = MaxDecodedSize
	}
	if size < 0 || size > limit {
		return ErrTooLarge
	}
	return nil
}

// float64Codec stores floating-point numbers in a form that round-trips.
type float64Codec struct{}

// Float64 returns a codec that stores floating-point numbers exactly.
//
// The shortest decimal form that round-trips, so a stored value read back is
// the same value, and so that stored numbers are legible to anything else
// reading the store.
func Float64() iqkvs.Codec[float64] { return float64Codec{} }

// Encode appends v to dst.
func (float64Codec) Encode(dst []byte, v float64) ([]byte, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		// These have no agreed textual form across languages, and a store is
		// read by more than the program that wrote it.
		return dst, errors.New("codec: cannot store NaN or infinity")
	}
	return strconv.AppendFloat(dst, v, 'g', -1, 64), nil
}

// Decode parses a stored number.
func (float64Codec) Decode(src []byte) (float64, error) {
	v, err := strconv.ParseFloat(string(src), 64)
	if err != nil {
		return 0, corrupt("not a number", nil)
	}
	return v, nil
}
