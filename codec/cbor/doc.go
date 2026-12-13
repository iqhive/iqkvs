// Package cbor encodes stored values as CBOR.
//
// CBOR has a data model close to JSON's, so a Go value that round-trips through
// [encoding/json] usually round-trips through this, in fewer bytes and without
// the escaping. It is a module of its own rather than part of the root package
// because the root takes no third-party dependency, in tests or otherwise, and
// that rule has no exception.
//
// # What it costs a store
//
// This is not an identity codec. A typed store over it therefore loses
// counters, value comparison, borrowed reads and images, because the backend
// can no longer read what it holds. the codec contract records why, and the store's
// descriptor says which capabilities went, so a caller reads the store rather
// than reasoning about the codec they passed.
//
// # What the encoding promises
//
// Values are written in the canonical form: map keys in a fixed order, the
// shortest encoding of every integer, and no indefinite-length items. Two
// encodings of one value are therefore equal as bytes, which matters because a
// caller may hash or compare an encoding even though the store no longer can.
//
// A time.Time is written as RFC 3339 text in UTC, with as many fractional
// digits as it needs, so it reads back as the same instant to the nanosecond,
// and one instant is written the same way whatever zone it was given in. The
// zone is not kept: a time reads back in UTC. Encode refuses, as an invalid
// argument, a time whose year in UTC is outside 0 to 9999, which that text
// cannot hold.
//
// Earlier versions of this package wrote a time as an integer, the whole
// seconds since 1970, and dropped the rest. Those values still decode, to the
// second they kept and in the local zone. The two forms of one time differ as
// bytes, so a hash or a comparison of encodings made before the change does not
// match one made after it. A time held in an interface reads back as a string
// where it read back as an integer.
//
// Decoding refuses a value with duplicate map keys, because such a value is
// ambiguous rather than merely unexpected, and accepts a value carrying fields
// this program does not know, because that is what a value written by a later
// version of a program looks like.
//
// # What a value may hold
//
// The library checks that a value is well formed before it decodes any of it,
// and holds every count a value states to the bytes after it, so a hostile
// value cannot make a read cost more than its length pays for. Past that, the
// decoder reads 32 levels of arrays, maps and tags, one inside another, which
// is the library's default and which bounds the stack a read takes, and as
// many elements in one array or pairs in one map as the library allows, a
// little over two billion. Its default of 131,072 refused a slice or a map this
// package had written, and bounded nothing the input does not.
//
// Encode refuses, as an invalid argument, a value nested more than 32 levels
// deep, which the encoder underneath writes and Decode would refuse on every
// read. A type that bounds its own depth, as a struct of strings, numbers,
// times, slices and maps does, is judged once, by its type; a value of one
// that does not, a type that contains itself for instance, is walked after it
// is encoded, as Decode walks it, unless it is too short to nest that deep.
//
// Encode refuses two more values the encoder writes and the decoder could not
// give back, both in a map whose key type is an interface: two keys that are
// written alike, as int(1) and uint(1) are, which decoding refuses as a
// duplicate, and a key that is an array or a struct, which reads back as a
// slice or a map that no Go map can hold. Only a type that holds an interface
// somewhere, as any, map[string]any, a map[any]V or a struct with an
// interface field do, can hold such a map, so Encode decodes what it wrote of
// a value of such a type, once, and refuses it if Decode would; that covers
// its depth too. A type that holds no interface is judged so once, by its
// type, and pays nothing.
//
// # Strings that are not valid UTF-8
//
// A Go string may hold any bytes at all. A CBOR text string may not: the format
// says its contents are UTF-8. The encoder underneath writes the bytes of a
// string as it finds them, and this package does not stop it, so a value built
// from such a string is written as a text string that another CBOR
// implementation is entitled to refuse.
//
// What this package will not do is refuse to read what it wrote, so decoding
// accepts those bytes and gives the string back unchanged. The round trip holds
// for every Go value, which is the promise a store's codec has to keep, and the
// interoperability of that one value is what it costs. Refusing instead would
// mean a second walk over every encoding to find the rare string that is not
// text, which is a cost on every write.
//
// A caller who is storing bytes rather than text should say so in the type: a
// []byte field is written as a CBOR byte string, which carries any bytes and is
// valid. The three encodings differ here and none of them is silent about it:
// the protocol buffer codec refuses such a value when it encodes, JSONv2
// refuses it, and [github.com/iqhive/iqkvs/codec.JSON] replaces the invalid bytes
// with U+FFFD, which is the only one of the four that changes the value without
// saying so.
package cbor
