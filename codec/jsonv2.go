//go:build goexperiment.jsonv2 && go1.27

package codec

import (
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"sync"

	"github.com/iqhive/iqkvs"
)

// JSONv2 returns a codec that encodes values of type T as JSON, using the
// standard library's second JSON implementation.
//
// It exists only where the toolchain offers encoding/json/v2 as an API this
// module may call: the file it is declared in is built under
// goexperiment.jsonv2 && go1.27, which is the newer of the two release families
// this library supports. The older one must build the package untouched, and it
// does by not seeing this function at all. [JSON] is the one that is always
// there, and the only one a program supporting both releases can name.
//
// # How it differs from JSON
//
// The encodings agree for the values most programs store, and disagree in ways
// that matter to a store that already holds values:
//
//   - A duplicate object name is refused rather than resolved by taking the
//     last one, and a string that is not valid UTF-8 is refused rather than
//     rewritten with replacement characters. The second holds in both
//     directions: [JSON] writes such a string with each invalid byte replaced
//     and reads it back changed, and this refuses to write it and refuses to
//     read one that something else wrote. Values [JSON] accepts and this does
//     not are the shape of a migration rather than a swap.
//   - A nil map or slice is written as {} or [] rather than as null, so a value
//     read back from a store has an empty collection where it had a nil one.
//     Code that tells the two apart, which is most code that checks a map for
//     nil before writing to it, sees a different value than [JSON] would give
//     it. This is the difference most likely to change what a program does.
//   - Object names are matched exactly rather than case-insensitively, so a
//     value whose names differ from the Go field names in case alone stops
//     being readable and decodes to the zero value instead.
//
// So a store whose values were written with [JSON] is not automatically
// readable with this. Change the encoding behind [Envelope] and read the old
// version through the old codec, which is what the envelope is for.
//
// # What it costs a store
//
// This is not an identity codec, for the reason every encoding is not: a
// backend cannot add to, compare or lend bytes it no longer understands.
// the codec contract records what a typed store drops.
func JSONv2[T any]() iqkvs.Codec[T] {
	return jsonv2Codec[T]{scratch: &sync.Pool{New: func() any { return new(jsonAppender) }}}
}

// jsonv2Codec encodes one value type as JSON through the v2 implementation.
//
// The pool belongs to the codec rather than to the package, which is how
// [Chain] holds its own scratch buffers: two stores encoding different types
// share nothing, and a codec that is never used costs nothing.
type jsonv2Codec[T any] struct{ scratch *sync.Pool }

// Encode appends the JSON encoding of v to dst.
//
// The v2 implementation offers no append entry point, so the caller's buffer is
// reached through a writer. The encoding still lands there once: the encoder
// the implementation writes through comes from a pool of its own, so what
// crosses the writer is a copy out of a reused buffer rather than a fresh
// allocation of the value's size, which
// TestAllocationOfAJSONv2EncodingDoesNotGrowWithTheValue holds it to.
func (c jsonv2Codec[T]) Encode(dst []byte, v T) ([]byte, error) {
	out := c.scratch.Get().(*jsonAppender)
	out.dst = dst
	err := json.MarshalWrite(out, v)
	encoded := out.dst
	out.dst = nil
	c.scratch.Put(out)

	if err != nil {
		// A failed encoding may have written part of a value, so the caller
		// gets back what they passed rather than a prefix of something
		// unusable.
		return dst, quietly(iqkvs.ErrInvalidArgument, "json: "+jsonv2Refusal(err), err)
	}
	return encoded, nil
}

// Decode parses the JSON encoding of a value of type T.
func (jsonv2Codec[T]) Decode(src []byte) (T, error) {
	var v T
	if err := json.Unmarshal(src, &v); err != nil {
		return v, quietly(iqkvs.ErrCorrupt, "invalid JSON: "+jsonv2Refusal(err), err)
	}
	return v, nil
}

// jsonv2Refusal names what the v2 implementation refused a value for, without
// quoting any of it. Its errors name the place in the value where they
// happened, as a JSON pointer made of the value's own member names, and some
// quote more: a name that appears twice, a time that did not parse.
func jsonv2Refusal(err error) string {
	var (
		syntactic *jsontext.SyntacticError
		semantic  *json.SemanticError
	)
	switch {
	case errors.Is(err, jsontext.ErrDuplicateName):
		return "an object in it names a member twice"
	case errors.As(err, &syntactic):
		return "it is not well-formed JSON, or holds a string that is not valid UTF-8"
	case errors.As(err, &semantic):
		return "it holds a value its Go type does not read or write"
	default:
		return "the value's own method, or the library, refused it"
	}
}

// jsonAppender is the encoder's destination: the caller's buffer, grown in
// place.
type jsonAppender struct{ dst []byte }

func (a *jsonAppender) Write(p []byte) (int, error) {
	a.dst = append(a.dst, p...)
	return len(p), nil
}
