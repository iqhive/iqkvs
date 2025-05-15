package msgpack

import (
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"sync"

	"github.com/vmihailenco/msgpack/v5"

	"github.com/iqhive/iqkvs"
)

// Codec returns a codec that encodes values of type T as MessagePack.
//
// Integers are written in their shortest form, and map keys are written in
// order for the map types the library underneath sorts, which are
// map[string]string, map[string]bool and map[string]any. Every other map type
// is written in Go's map iteration order, so two encodings of one such value
// may differ as bytes. The package documentation says what follows from that.
//
// A value nested more than [MaxNesting] deep is refused by Encode, as it would
// be by Decode on every read, and so is one holding a map whose key type is an
// interface with a key no Go map can hold, such as an array or a struct.
func Codec[T any]() iqkvs.Codec[T] {
	t := reflect.TypeFor[T]()
	return codecOf[T]{shallow: shallow(t), concrete: concrete(t)}
}

// codecOf encodes one value type as MessagePack.
type codecOf[T any] struct {
	// shallow is set when no value of T can nest past MaxNesting, which
	// spares Encode walking what it wrote, and concrete when no value of T
	// can hold an interface, which spares it decoding what it wrote. The zero
	// value does both.
	shallow, concrete bool
}

// Encode appends the MessagePack encoding of v to dst.
//
// The encoder writes into the caller's buffer rather than into a fresh one that
// is then copied, because a codec that allocates the whole encoding per call
// makes the buffer reuse a caller arranges pointless.
//
// Where T holds an interface somewhere, what was written is decoded, and a
// value Decode refuses is refused here, as an invalid argument, rather than
// stored and refused on every read: [concrete] says why. Otherwise, where T
// does not bound how deep a value nests, as a type that contains itself does
// not, an encoding longer than MaxNesting bytes is walked as Decode would walk
// it, and one that walk refuses is refused here.
func (c codecOf[T]) Encode(dst []byte, v T) ([]byte, error) {
	out := appenders.Get().(*appender)
	out.dst = dst

	enc := msgpack.GetEncoder()
	enc.Reset(out)
	enc.SetSortMapKeys(true)
	enc.UseCompactInts(true)
	err := enc.Encode(v)
	msgpack.PutEncoder(enc)

	encoded := out.dst
	out.dst = nil
	appenders.Put(out)

	if err != nil {
		// The buffer may hold a partial encoding, so the caller gets back what
		// they passed rather than a prefix of something unusable.
		return dst, quietly(iqkvs.ErrInvalidArgument,
			"msgpack: the library, or a method the value has for writing itself, refused it", err)
	}
	switch {
	case !c.concrete:
		if _, err := c.Decode(encoded[len(dst):]); err != nil {
			return dst, unreadable(err)
		}
	case !c.shallow && len(encoded)-len(dst) > MaxNesting:
		// A value can nest no deeper than it has bytes, so a shorter one is
		// not walked.
		var payloads, indexes [8]int
		if _, _, err := check(encoded[len(dst):], payloads[:0], indexes[:0]); err != nil {
			return dst, unreadable(err)
		}
	}
	return encoded, nil
}

// unreadable is Encode's refusal of a value that Decode, or the check it makes
// first, refused with err.
func unreadable(err error) error {
	switch {
	case errors.Is(err, errTooDeep):
		return fmt.Errorf("%w: msgpack: the value nests more than %d containers deep, "+
			"which this package does not read", iqkvs.ErrInvalidArgument, MaxNesting)
	case errors.Is(err, errUnholdable):
		return fmt.Errorf("%w: msgpack: the value has a map whose key type is an interface holding a key "+
			"no Go map can hold, such as an array or a struct", iqkvs.ErrInvalidArgument)
	default:
		return fmt.Errorf("%w: msgpack: the value is written in a form this package does not read back",
			iqkvs.ErrInvalidArgument)
	}
}

// Decode parses the MessagePack encoding of a value of type T.
//
// The bytes are checked before they are decoded, for the reason the package
// documentation gives: the decoder underneath allocates for a length it is told
// rather than for a length it has read. The decoder then reads them through a
// [source], which holds it to the values the check walked.
func (codecOf[T]) Decode(src []byte) (T, error) {
	var v T

	from := sources.Get().(*source)
	defer from.release()

	payloads, indexes, err := check(src, from.inline[:0], nil)
	if err != nil {
		return v, err
	}
	from.src, from.payloads, from.indexes = src, payloads, indexes

	dec := msgpack.GetDecoder()
	dec.Reset(from)
	dec.SetMapDecoder(interfaceMap)
	err = decodeInto(dec, &v)
	if err == nil {
		// Only a decoder that succeeded goes back to the pool. The library
		// reads a RawMessage, and a type with an UnmarshalMsgpack method, by
		// recording the bytes it reads while it skips the value, and it stops
		// recording only when the skip succeeds: neither Reset nor PutDecoder
		// stops it. A decoder that failed there would append every byte of
		// every later decode that got it to one buffer, which grows until two
		// collections empty the pool or a later RawMessage or Unmarshaler read
		// through that decoder succeeds. The map decoder is taken off first,
		// since the pool is the library's and every user of it shares it.
		dec.SetMapDecoder(nil)
		msgpack.PutDecoder(dec)
	}

	if err != nil {
		var zero T
		switch {
		case errors.Is(err, errPayloadRead):
			return zero, corrupt("the value would be read from inside an extension's payload, " +
				"whose contents this package does not check")
		case errors.Is(err, errLibraryPanic), errors.Is(err, errUnholdableKey):
			return zero, errUnholdable
		}
		return zero, quietly(iqkvs.ErrCorrupt, "msgpack: the stored value is not readable as MessagePack: "+
			"the library, or a method the value has for reading itself, refused it", err)
	}
	return v, nil
}

// errLibraryPanic is what decodeInto returns when the library panics.
var errLibraryPanic = errors.New("msgpack: the library panicked reading the value")

// decodeInto runs the library's decoder into v, and returns a panic in it as
// errLibraryPanic.
//
// The library panics, from inside reflect, where a map's key type is an
// interface and a key reads as a slice or a map, as an array key and a struct
// key do: a Go map cannot hold either. Five bytes did it. A decode is not
// allowed to panic, so the panic is taken as the value being unreadable,
// which it is. Its value is not kept, because it may describe the value, and
// the decoder is not put back in the pool.
func decodeInto(dec *msgpack.Decoder, v any) (err error) {
	defer func() {
		if recover() != nil {
			err = errLibraryPanic
		}
	}()
	return dec.Decode(v)
}

// errUnholdable is what Decode refuses a value with when a map whose key type
// is an interface holds a key no Go map can hold.
var errUnholdable = corrupt("the value has a map key that no Go map can hold where the key type is an interface")

// errUnholdableKey is what interfaceMap refuses a key no Go map can hold with.
var errUnholdableKey = errors.New("msgpack: a map key reads as a value no Go map can hold")

// interfaceMap reads a map where the decoder expects an interface: in an any,
// a []any or a map[string]any, or in a field whose type is an interface.
//
// The library reads such a map as a map[string]any, reading each key as a
// string, so a map with any other key was refused, though this package wrote
// it: a map[int]string, or a map[any]any with a number among its keys, held
// in an any. This reads the map as the library does while every key is text,
// and as a map[any]any from the first that is not, with the keys before it.
// A key is text where the library would read it as a string, which is a
// string, a byte string, read as its bytes, or nil, read as the empty string,
// and a key of those kinds is a string in either map, so that a map reads the
// same whatever order its keys come in. A key that reads as a slice or a map,
// as an array or a struct key does, is refused with errUnholdableKey, since
// no Go map can hold it.
//
// The length has been held to the bytes after it by [check], as every other
// length the decoder acts on has.
func interfaceMap(d *msgpack.Decoder) (any, error) {
	n, err := d.DecodeMapLen()
	if err != nil || n == -1 {
		return nil, err
	}
	named := make(map[string]any, n)
	var keyed map[any]any
	for range n {
		k, err := d.DecodeInterface()
		if err != nil {
			return nil, err
		}
		v, err := d.DecodeInterface()
		if err != nil {
			return nil, err
		}
		s, text := textKey(k)
		if keyed == nil {
			if text {
				named[s] = v
				continue
			}
			keyed = make(map[any]any, n)
			for s, v := range named {
				keyed[s] = v
			}
		}
		switch {
		case text:
			keyed[s] = v
		case !reflect.TypeOf(k).Comparable():
			return nil, errUnholdableKey
		default:
			keyed[k] = v
		}
	}
	if keyed != nil {
		return keyed, nil
	}
	return named, nil
}

// textKey returns k as the string the library reads a map key into a
// map[string]any as, and whether it is one.
func textKey(k any) (string, bool) {
	switch k := k.(type) {
	case string:
		return k, true
	case []byte:
		return string(k), true
	case nil:
		return "", true
	}
	return "", false
}

// source is the reader the decoder is given: the checked bytes, read forward,
// with one refusal.
//
// The library reads a map through an extension. Where it expects a map and
// finds an extension, it skips the extension's header and reads a map starting
// at the first byte of the payload, carrying on past the payload's end if the
// map does, with the length the header gave ignored. [check] reads a payload as
// opaque bytes, which is what the format says it is, so no length inside one
// was ever held to what the input carries, and the library allocates for them
// as it does for any other: a map of a million pairs for a few bytes, a slice of
// a million elements, a buffer grown a megabyte at a time for a string.
//
// So source will not hand over the first byte of an extension payload through
// ReadByte, which is how the library reads every type code and so how it would
// begin reading a value there. Where the library reads a payload as bytes, as
// its timestamp decoder, Skip and an extension registered through RegisterExt
// do, it reads it with Read, which source allows. An empty payload is not
// refused, because where it begins the next value does, and nor is the payload
// of a fixext1, the one-byte fixext, when that byte is a fixint, which is a
// whole value with no length, for the reason [wholeByte] gives.
//
// The index of one of the library's interned strings, a fixext1 of type -128,
// is handed over whatever its byte is, because the library reads it with
// ReadByte and it wrote every one of them. What source refuses instead is a
// Read straight after it: the library's own reads of that byte are followed by
// a type code, read one byte at a time, except where its map reader has taken
// the byte for a map16's or a map32's header and reads the length with Read,
// out of bytes check walked as something else. [interned] gives the whole
// argument. The effect is that the decoder begins a value only where check
// found one or at such a byte, and every length it acts on is one check held
// to the bytes that follow it.
//
// It implements [io.ByteScanner] as well as [io.Reader] because the library
// wraps any other reader in a buffered one, which would read ahead of the
// refusal and make it meaningless.
type source struct {
	src []byte
	i   int
	// payloads are where the extension payloads check recorded begin,
	// ascending. inline holds the first few, so that a value with a handful
	// of extensions, such as a record with a timestamp, costs no allocation.
	payloads []int
	inline   [8]int
	// indexes are where the interned-string indexes check recorded are,
	// ascending, and afterIndex says the last byte handed over was one of
	// them, so that the next read may not be a Read.
	indexes    []int
	afterIndex bool
}

// errPayloadRead is what source reports when the decoder starts a value inside
// an extension's payload.
var errPayloadRead = errors.New("msgpack: a value was read from inside an extension's payload")

// Read copies the next bytes into p, unless the byte before them was an
// interned string's index.
func (s *source) Read(p []byte) (int, error) {
	if s.afterIndex {
		return 0, errPayloadRead
	}
	if s.i >= len(s.src) {
		return 0, io.EOF
	}
	n := copy(p, s.src[s.i:])
	s.i += n
	return n, nil
}

// ReadByte returns the next byte, unless it begins an extension payload check
// recorded.
func (s *source) ReadByte() (byte, error) {
	if s.i >= len(s.src) {
		return 0, io.EOF
	}
	if len(s.payloads) > 0 {
		if _, found := slices.BinarySearch(s.payloads, s.i); found {
			return 0, errPayloadRead
		}
	}
	s.afterIndex = false
	if len(s.indexes) > 0 {
		_, s.afterIndex = slices.BinarySearch(s.indexes, s.i)
	}
	c := s.src[s.i]
	s.i++
	return c, nil
}

// UnreadByte steps back one byte, which the library does after looking at a
// type code it then hands to something else to read. A byte stepped back over
// is read again, so an interned string's index stepped back over is handed
// over again, and what follows it is judged then.
func (s *source) UnreadByte() error {
	if s.i == 0 {
		return errors.New("msgpack: nothing to unread")
	}
	s.i--
	s.afterIndex = false
	return nil
}

// release forgets the value and returns s to the pool. A payloads slice that
// outgrew inline is dropped rather than kept, so that one value with many
// extensions does not leave its offsets in memory, and so is indexes.
func (s *source) release() {
	s.src, s.i, s.payloads, s.indexes, s.afterIndex = nil, 0, nil, nil, false
	sources.Put(s)
}

// appender is the encoder's destination: the caller's buffer, grown in place.
//
// It implements the byte-at-a-time writer the encoder looks for, so the encoder
// does not wrap it in one of its own.
type appender struct{ dst []byte }

func (a *appender) Write(p []byte) (int, error) {
	a.dst = append(a.dst, p...)
	return len(p), nil
}

// WriteByte appends one byte, which the encoder calls for a one-byte header.
func (a *appender) WriteByte(c byte) error {
	a.dst = append(a.dst, c)
	return nil
}

// appenders and sources keep the two small wrappers off the per-call path. The
// encoder and decoder themselves come from the library's own pools.
//
//nolint:gochecknoglobals // pools, which exist to be shared; nothing in them is state a caller can see
var (
	appenders = sync.Pool{New: func() any { return new(appender) }}
	sources   = sync.Pool{New: func() any { return new(source) }}
)

// quiet is a failure whose text names its kind and quotes nothing of the value,
// and which unwraps to that kind and to the error it stands for.
//
// Keys and values never appear in error text, and the library quotes what it
// refuses and what a method it hands the value to said: a big.Int's
// UnmarshalText the text it could not read, an UnmarshalMsgpack whatever its
// author put in its error, often the bytes it was given. So a refusal that
// comes from the library is one of these, with the library's error as its
// cause rather than in its text; errors.Is and errors.As see the cause as they
// saw it before, and a caller who reaches for its text has chosen to.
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

// corrupt reports bytes this package refused to read.
//
// It wraps [iqkvs.ErrCorrupt] because that is what the bytes are from the
// caller's side, whether they were damaged, written by another program, or
// composed to make a decoder do work.
func corrupt(what string) error {
	return fmt.Errorf("%w: msgpack: %s", iqkvs.ErrCorrupt, what)
}
