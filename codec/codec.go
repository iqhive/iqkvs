// Package codec provides the standard-library value encodings.
//
// Each is an [iqkvs.Codec] over a Go type. They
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
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"math"
	"strconv"
)

// corrupt wraps a decoding failure so that callers can recognise unreadable
// data without knowing which codec produced it.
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
