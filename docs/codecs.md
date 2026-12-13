# Codecs and typed values

A store in this library holds bytes. A codec turns a Go value into those bytes
and back, and `iqkvs.Typed` puts the two together so that a caller works in
their own type rather than in `[]byte`.

What that costs is the subject of this page. A codec that changes the bytes
takes away operations the backend performs on them, and the store says which
ones rather than leaving a caller to find out at the call that fails.

## A typed store

<!-- snippet:example_codec_test.go#typed -->
```go
	ctx := context.Background()

	store := memory.NewReadMostly(memory.Config{})
	defer iqkvs.Close(store) //nolint:errcheck // closing an in-memory store cannot fail

	sessions := iqkvs.Typed(store, codec.JSON[session]())
	if err := sessions.Set(ctx, "u1", session{User: "ada", N: 3}); err != nil {
		log.Print(err)
		return
	}

	got, found, err := sessions.Get(ctx, "u1")
	if err != nil {
		log.Print(err)
		return
	}
	fmt.Println(found, got.User, got.N)
```

The value type is yours; the store underneath is unchanged. Every operation a
typed store offers carries values of that type: a batch read decodes each value,
an enumeration decodes the ones it yields, and a watch decodes what an event
carries. A typed store never hands back the bytes it holds, because a caller who
asked for values of type `T` and received bytes would have to guess whether they
were encoded.

## What a transforming codec costs

The backend can act on the bytes it holds: it can add to a counter, compare a
value it was given against the one it stores, lend a value without copying it,
and save an image of everything. Each of those is an operation on bytes, so a
codec that changes the bytes invalidates it:

| Capability | Kept by an identity codec | Kept by a transforming codec |
| --- | --- | --- |
| Counters (`CapCounter`) | yes | no: adding to an encoding is not adding to the value |
| Value compare-and-swap (`CapValueCAS`) | yes | no: two encodings of one value need not match, and one encoding may match two values |
| Borrowed reads (`CapView`) | yes | no: there is nothing stored to lend, only bytes to decode into something new |
| Images (`CapImage`) | yes | no: an image of encoded bytes restored into a differently typed store decodes into nonsense |
| Version compare-and-swap (`CapVersion`) | yes | yes: a version identifies a state of the key, whatever the value was written as |
| Expiry, batches, enumeration, watches, transactions, sizes, prefix operations | yes | yes |

The descriptor says which, so a caller reads the store rather than reasoning
about the codec they passed:

<!-- snippet:example_codec_test.go#dropped -->
```go
	store := memory.NewReadMostly(memory.Config{})
	defer iqkvs.Close(store) //nolint:errcheck // closing an in-memory store cannot fail

	bytesOnly := iqkvs.Typed(store, codec.Bytes())
	encoded := iqkvs.Typed(store, codec.JSON[session]())

	fmt.Println("counters, identity codec:    ", bytesOnly.Descriptor().Capabilities.Has(iqkvs.CapCounter))
	fmt.Println("counters, transforming codec:", encoded.Descriptor().Capabilities.Has(iqkvs.CapCounter))

	// The method is still there, because a Go method set is fixed, and it
	// refuses rather than doing something that is not an increment.
	_, err := encoded.Increment(context.Background(), "u1", 1, 0)
	fmt.Println("incrementing anyway:         ", errors.Is(err, iqkvs.ErrUnsupported))
```

The methods behind the dropped capabilities still exist, because Go's method
sets are fixed, and they refuse: a typed store over a transforming codec answers
`ErrUnsupported` to `Increment`, to `CompareAndSwapValue`, to `View` and to the
image methods. Its feature set does not offer them, so a caller who asks through
`iqkvs.FeaturesOf` is told before they call.

## Declaring that a codec changes nothing

A codec that passes bytes through unchanged invalidates nothing, and says so by
implementing `iqkvs.IdentityCodec`. `codec.Bytes` and `codec.String` do; every
other codec in the `codec` package does not.

Declaring it is a promise about both directions: `Encode` appends the value
unchanged, and `Decode` accepts every input and returns it unchanged. The second
half matters because a typed store over an identity codec may hand a caller the
stored bytes without decoding them at all, which `View` does. A codec that
leaves bytes alone and rejects some of them, a UTF-8 or schema check, is a
transforming codec that happens to transform nothing: saying `Identity` is false
of it costs only the capabilities above.

`kvtest.AssertIdentityCodec` holds a codec to that promise, so a codec shipped
outside this repository is checked by the same function as the ones inside it.

## Which codec, and where it lives

The root package holds the codecs the standard library can build: `Bytes`,
`String`, `Int64`, `Float64`, `Bool`, `BinaryUint64`, `BinaryInt64`, `JSON`,
`Gob` and `Text`, with `Envelope`, `Chain` and `FromMarshaler` to combine and
adapt them. It holds no others and it never will: the root module requires
nothing, in tests or otherwise, so a codec with a third-party encoder behind it
is a module of its own.

| Module | What it is |
| --- | --- |
| `codec/cbor` | CBOR, written in its canonical form |
| `codec/msgpack` | MessagePack, with every stored value checked before it is decoded |
| `codec/proto` | protocol buffers, for a generated message type |
| `codec/compress` | zstd, snappy and LZ4 as `codec.Transform`, for `codec.Chain` |
| `codec/aead` | AES-GCM and ChaCha20-Poly1305, with rotation by key identifier |

`codec.JSONv2` is the exception that proves the rule. It is in the root because
`encoding/json/v2` is in the standard library, and it is behind a build
constraint because it is in the standard library of only the newer of the two Go
releases this library supports. A program that must build on both names
`codec.JSON`.

### Strings that are not text

A Go string may hold any bytes at all. Most encodings say a string is UTF-8.
The codecs answer that differently, and none of them leaves it to be
discovered:

| Codec | A string that is not valid UTF-8 |
| --- | --- |
| `codec.JSON` | written with each invalid byte replaced by U+FFFD, so the value read back is not the value written |
| `codec.JSONv2` | refused, on the way in and on the way out |
| `codec/proto` | refused when encoding |
| `codec/cbor` | written and read back unchanged, though another CBOR implementation may refuse it |
| `codec/msgpack` | written and read back unchanged |

Where a value is bytes rather than text, say so in the type. A `[]byte` field is
carried as base64 by JSON, as a byte string by CBOR and msgpack and as a `bytes`
field by protocol buffers, and every one of those is exact.

### Times in CBOR

`codec/cbor` writes a `time.Time` as RFC 3339 text in UTC, to the nanosecond. It
reads back as the same instant, in UTC whatever zone it was written from.

The stored form changed. Earlier versions wrote the whole seconds since 1970 as
an integer and dropped the fraction. Those values still decode, to the second
they kept, and a store can hold both forms. The bytes differ, though, so a
hash or a comparison of encodings taken before the change does not match one
taken after it, and a program in another language that reads these values has to
accept the text. A time held in an interface field reads back as a string, where
it used to read back as an integer.

### What an encrypted value is bound to

`codec/aead` authenticates each value's envelope version and the identifier of
the encryption key, and seals the value under that key, so a value that was
changed, or that names a key the ring does not hold, is refused. It does not
bind a value to the store key it was written under, because no codec or
transform is told that key: `Encode` is given a value and `Apply` its bytes. So
anybody who can write to the backend can copy or move a sealed value to another
key, swap two, or put back an older one, and it opens without an error.

An application that needs more puts it in the value: the key the value belongs
under, or a digest of it, compared with the key it was read under after every
read, and a version or a time checked against something the backend's writers
cannot change. The [security model](security.md#what-it-explicitly-does-not-protect)
says what else holds and what does not.

## The value limit

A store publishes the largest value it accepts. A typed store cannot pass that
number on, because what a caller writes is a value and what the store receives
is its encoding, and the difference is the codec's: an envelope adds a fixed
header, a compressor may shrink or grow, and an encoder for an arbitrary type
has no worst case anybody can state. So a typed store over a transforming codec
publishes no value limit and marks its limits as depending on how it was built.
`the codec contract` records why that is the honest answer rather than a computed one.

## What a codec refuses to write

A codec here does not write a value it would refuse to read back. Where a
decoder has a limit its encoder does not, the codec holds a value to it on the
way in, so the refusal is an error from the write, wrapping
`iqkvs.ErrInvalidArgument` or, for a size limit, `codec.ErrTooLarge`, rather
than corrupt data on every read after it:

| Codec | Refused when it is written |
| --- | --- |
| `codec.Gob` | a value nested more than 10,000 levels deep |
| `codec/msgpack` | a value nested more than `msgpack.MaxNesting` containers deep, and an array or struct key in a map whose key type is an interface |
| `codec/cbor` | a value nested more than 32 levels deep, and in a map whose key type is an interface an array or struct key, or two keys that encode alike, such as `int(1)` and `uint(1)`; a `time.Time` field whose year in UTC is outside 0 to 9999 |
| `codec/proto` | a message nested more than 10,000 levels deep, each map entry counting as one |
| `codec/compress`, `codec/aead` | a value larger than the transform's `WithMaxDecoded` |

A codec whose type bounds how deep its values nest and holds no interface, as
a struct of strings, numbers, slices and maps does, costs nothing for this: the
type is judged once, when the codec is made. One over a type that contains
itself looks at what it wrote, and one over a type that holds an interface
somewhere, such as `any` or `map[string]any`, decodes what it wrote, because an
interface may hold a map whose keys the decoder cannot give back.

## When a value fails to decode

Stored bytes may be corrupt, may have been written by an older version of a
program, or may have been written by something else entirely. A decode failure
is reported as corrupt data, wrapping `iqkvs.ErrCorrupt`, and never as a panic.

Where one value of many fails, only that value fails: a batch read marks the
entry, an enumeration yields the error for that entry and carries on, and a
watch delivers the error for that event and keeps the subscription. Where the
failure follows a write that has already happened, as it does when a swap
decodes the value it replaced, the error says the write took effect.

## Versioning an encoding

Changing an encoding without a version silently misreads everything written
before the change. `codec.Envelope` wraps a codec in a versioned envelope and
refuses a version it was not told to accept, which turns that silence into an
error a caller can act on.

<!-- snippet:example_codec_test.go#envelope -->
```go
	ctx := context.Background()

	store := memory.NewReadMostly(memory.Config{})
	defer iqkvs.Close(store) //nolint:errcheck // closing an in-memory store cannot fail

	v1 := iqkvs.Typed(store, codec.Envelope(codec.JSON[session](), 1, nil))
	if err := v1.Set(ctx, "u1", session{User: "ada"}); err != nil {
		log.Print(err)
		return
	}

	// A later version of the program, which accepts only its own encoding.
	v2 := iqkvs.Typed(store, codec.Envelope(codec.JSON[session](), 2, nil))
	_, _, err := v2.Get(ctx, "u1")
	fmt.Println("read of an older encoding:", errors.Is(err, iqkvs.ErrCorrupt))
```

## Generic stores are a different thing

`memory/generic` is a store of Go values with no encoding at all: keys and
values are type parameters and nothing is serialised. It is faster than a typed
store over an in-memory one, and it is not an `iqkvs.Store`: it cannot be
wrapped by the middleware, the namespace or the emulation packages, and nothing
remote can implement it. Use it when the store is in this process and will stay
there; use a typed store when the store is, or may become, something else.
