// Package proto encodes stored values as protocol buffers.
//
// A value here is a generated message type, so the encoding is the one the
// message's own schema defines rather than one this package invents. It is a
// module of its own rather than part of the root package because the root takes
// no third-party dependency, in tests or otherwise, and that rule has no
// exception.
//
// # What it costs a store
//
// This is not an identity codec. A typed store over it therefore loses
// counters, value comparison, borrowed reads and images, because the backend
// can no longer read what it holds. the codec contract records why, and the store's
// descriptor says which capabilities went, so a caller reads the store rather
// than reasoning about the codec they passed.
//
// Value comparison deserves the longer answer, because protocol buffers are the
// encoding a reader is most likely to think it survives. It does not: the wire
// format allows a field to be written in more than one way, so two encodings of
// one message need not be equal, and one encoding may decode into a message a
// caller would call different. Deterministic marshalling makes this package's
// own output stable for a given build, which is not the same promise and is not
// enough to compare on. A store that needs to swap on the current value swaps on
// the version instead.
//
// # What a stored value costs to read
//
// The encoding is length-prefixed, and every length is checked against the
// bytes that remain before anything is allocated for it, by the library
// underneath rather than by this package. A stored value is therefore bounded
// by its own size, which is what the store already bounds. That is worth
// stating because it is not true of every binary encoding: the sibling package
// for MessagePack has to check its input itself.
//
// The library reads a message nested at most 10,000 levels deep, counting each
// message and each entry of a map as a level, and writes one nested as deep as
// it is. So Encode refuses a message nested deeper, as an invalid argument,
// rather than store one that Decode refuses on every read. Each level below
// the first takes at least two bytes, so an encoding shorter than 20,000 bytes
// is not looked at again; a longer one is walked, through the message rather
// than its bytes, as far as the limit.
//
// # The type parameter
//
// The type parameter is the generated pointer type, not the interface:
//
//	codec := proto.Codec[*pb.Session]()
//
// [Codec] panics on the interface, because a decode has to allocate a message
// and the interface says nothing about which one, and a codec that failed every
// read at run time would be a worse way to learn the same thing.
package proto
