// Package msgpack encodes stored values as MessagePack.
//
// MessagePack is a compact binary encoding with a data model close to JSON's.
// It is a module of its own rather than part of the root package because the
// root takes no third-party dependency, in tests or otherwise, and that rule
// has no exception.
//
// # What it costs a store
//
// This is not an identity codec. A typed store over it therefore loses
// counters, value comparison, borrowed reads and images, because the backend
// can no longer read what it holds. the codec contract records why, and the store's
// descriptor says which capabilities went, so a caller reads the store rather
// than reasoning about the codec they passed.
//
// # What the encoding does not promise
//
// Two encodings of one value need not be equal as bytes. Struct fields are
// written in a fixed order and so are the keys of a map[string]string,
// map[string]bool or map[string]any, but any other map is written in Go's map
// iteration order, which is deliberately not stable. A caller who wants to
// hash, compare or deduplicate encodings rather than values therefore wants
// CBOR, whose canonical form this package has no equivalent of.
//
// Nothing in the library depends on this: a store holding a transforming
// codec's output already compares versions rather than values, which is what
// the codec contract takes away and why. The property matters only to a caller who
// builds on the bytes themselves.
//
// One value the library reads back as another: a nil in an interface field
// tagged intern comes back as the empty string. A field tagged omitempty as
// well is left out when it is nil, and comes back nil.
//
// # Maps held in an interface
//
// Where the decoder expects an interface, as in an any, a []any, a
// map[string]any or a field whose type is an interface, the library reads a
// map as a map[string]any and each key as a string, so a map with a key of
// any other kind, a map[int]string held in an any for instance, was refused
// though this package wrote it. This package reads such a map itself: as a
// map[string]any while its keys are text, which is what the library read, and
// as a map[any]any from the first key that is not. A key that is a byte
// string, or nil, is read as the library reads it, as a string. A number comes
// back as the library reads one into an interface, by its size rather than as
// the type it was written from, so the key 1 of a map[int]string comes back as
// int8(1), and two keys that are written alike, such as int(1) and uint(1) in a
// map[any]V, come back as one.
//
// One kind of key cannot be read back at all. An array or a struct key in a
// map whose key type is an interface is written as a MessagePack array or map,
// which reads back as a slice or a map, and a Go map cannot hold either. Such a
// value is refused as corrupt; the library panicked on it, from inside reflect,
// and a decode here does not panic. Encode refuses to write one, as an invalid
// argument. Only a type that holds an interface somewhere, as any,
// map[string]any, a map[any]V or a struct with an interface field do, can hold
// such a map, so Encode decodes what it wrote of a value of such a type, once,
// and refuses it if Decode would; a type that holds no interface is judged so
// once, by its type, and pays nothing. A map keyed by arrays or structs wants a
// key type that says so, which is read back.
//
// # Why a stored value is checked before it is decoded
//
// A MessagePack value announces how many elements it contains before the
// elements arrive, and a decoder that believes the announcement allocates for
// it. Five bytes of input can therefore ask for hundreds of megabytes, which is
// the same shape of attack as a compression bomb and needs the same answer: a
// claim is refused before anything is allocated for it.
//
// Every value out of a store is walked once before it reaches the decoder,
// allocating nothing for any length it announces. The walk holds it to three
// rules: every announced element must be payable out of the bytes that remain,
// since an element takes at least one byte; nesting stops at [MaxNesting]; and
// the value must end exactly where the input does. A value that breaks one of
// them is corrupt, which is what a value written by something else, damaged in
// transit, or composed to be expensive all look like from here.
//
// A value nested past MaxNesting is one Encode would write, so Encode refuses
// it, as an invalid argument, rather than store what Decode refuses on every
// read. A type that bounds its own depth, as a struct of strings, numbers,
// times, slices and maps does, is judged once, by its type; a value of one
// that does not, a type that contains itself for instance, is walked after it
// is encoded, as Decode would walk it, unless it is too short to nest that
// deep. A value of a type that holds an interface anywhere is decoded after it
// is encoded, which the next section says why, and that covers its depth too.
//
// What the walk holds is how many elements a value announces, at a byte
// apiece, and not the size of the Go values the library makes of them. Each
// element of a slice or a map costs at least the size of the Go type it is read
// into, however few bytes it takes, and the library makes a slice at the length
// an array announces, up to a million elements for a []string, before it reads
// the first element. A slice it reads by reflection, such as a [][1024]byte, a
// []any or a slice of structs, it makes twice over: once for the elements, and
// once for the slice it appends them to. A []string, and an array read into an
// any, it makes once. When this was written, an array of 16,384 nils, 16,387
// bytes, read as a [][1024]byte allocated 33.6 megabytes, about two kilobytes
// for each byte. A caller who decodes bytes it does not trust into a type with
// large elements has to bound that itself.
//
// The walk reads an extension's payload as bytes, which is what the format
// says a payload is. The library underneath does not always: where it expects
// a map and finds an extension, it reads a map out of the payload, and nothing
// inside a payload was held to the rules above. Seventeen bytes shaped that way
// cost eighty megabytes. So the decoder is not allowed to begin a value inside
// an extension's payload, and a value that asks it to, as a map wrapped in an
// extension does when it is read into a map, is corrupt. A payload an
// extension decoder reads as bytes, such as a timestamp's, is read as before.
//
// One payload the decoder may begin a value in is a fixext1's, the one-byte
// extension, when that byte is a positive or negative fixint, because the byte
// is a whole value, read as a type code or as a number, and nothing that reads
// it goes on inside the payload. An ext8, ext16 or ext32 whose payload is one
// byte is refused like any other; the library writes every one-byte payload as
// a fixext1, so nothing it writes is affected.
//
// The other is the library's interned strings, whatever their index. The
// encoder writes the second and later appearances of a string of three bytes
// or more from a field tagged intern as a reference to the first, until it has
// interned 65,535 strings: an extension of type -128 holding the first's
// index, in one byte for the first 256 strings a value interns and in two after
// that. The decoder reads a one-byte index through the byte reader the refusal
// is on, and an index from 128 to 223 is not a fixint, so a value in which one
// of those strings repeated was refused as corrupt, though this package wrote
// it. The reader now hands over the byte of a fixext1 of type -128 whatever it
// is, and refuses to hand over the bytes after it except one at a time. The
// library reads that byte as a number and then reads the type code of the next
// value, one byte, where the walk found that value. Where it expects a map it
// reads the byte as a map's header instead: a fixmap's pairs are the values
// after it, which the walk found, and a map16's or a map32's length is the bytes
// after it, which it reads all at once and which the reader refuses. So every
// interned string this package writes is read back, and the decoder still
// begins a value only where the walk found one or at a byte that takes no
// length from the bytes after it.
//
// What the walk covers is what the library's own decoding reads. A type with
// its own decoding method, or an extension a program registers with the
// library, reads what it likes. An extension registered with RegisterExtDecoder
// whose decoder starts reading its payload as MessagePack through the decoder
// it is given is refused as the library is, unless the extension is a fixext1
// whose byte is a fixint. One that takes the bytes, as an extension registered
// with RegisterExt does, and decodes them some other way is outside what this
// package checks, and holding that to the input is its author's business. So
// is an extension a program registers under type -128, which replaces the
// library's own reading of its interned strings.
//
// This is a property of this package rather than of the library underneath it,
// and it is the reason to prefer this over calling that library directly on
// bytes that arrived from a store.
package msgpack
