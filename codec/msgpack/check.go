package msgpack

import "encoding/binary"

// MaxNesting is the deepest a stored value may nest.
//
// Depth costs the decoder stack rather than heap, so the limit exists to stop a
// value that is cheap to write from being expensive to read. Real values are
// nowhere near it: a struct holding a struct holding a map of slices is four.
// Encode refuses a value nested deeper, which Decode would refuse on every
// read.
const MaxNesting = 64

// errTooDeep is what check refuses a value nested past MaxNesting with.
var errTooDeep = corrupt("the value nests deeper than this package reads")

// check walks one MessagePack value and reports whether it is self-consistent.
//
// It reads each byte at most once. What it proves is narrow and is exactly what
// the decoder underneath does not: that no announced length exceeds what the
// remaining input could pay for. It does not prove the value decodes into any
// particular Go type, which is the decoder's business.
//
// An extension's payload is bytes to it, as the format says it is, so nothing
// it proves covers what is inside one. It therefore appends to payloads the
// offset at which each extension's payload begins, in ascending order, and
// returns the result: the decoder's reader refuses to start a value at any of
// them, which is what [source] is for. It leaves out an empty payload, and the
// payload of a fixext1 whose one byte is a positive or negative fixint
// ([wholeByte] says why); an ext8, ext16 or ext32 whose payload is one byte is
// recorded like any other.
//
// The payload of a fixext1 of type -128 whose byte is not a fixint is the
// one-byte index of one of the library's interned strings, and it goes to
// indexes instead, also in ascending order: the reader hands that byte over and
// refuses what would read the bytes after it ([interned] says why).
//
// Apart from the error it returns when it refuses a value, growing payloads and
// indexes is the only allocation it makes.
func check(src []byte, payloads, indexes []int) ([]int, []int, error) {
	// stack holds, for each open container, how many values were still
	// expected in the level above it. want is how many are expected here.
	var stack [MaxNesting]int
	depth, want, i := 0, 1, 0

values:
	for {
		for want == 0 {
			if depth == 0 {
				break values
			}
			depth--
			want = stack[depth] //nolint:gosec // G602: depth is below MaxNesting here; it was raised only after a bounds check and lowered just above
		}
		if i >= len(src) {
			return payloads, indexes, corrupt("the value ends before its last element")
		}
		code := src[i]
		i++
		want--

		// payload is a count of bytes to skip; elements is a count of values
		// that follow and are checked in turn.
		var payload, elements int
		switch {
		case code <= 0x7f, code >= 0xe0: // fixint, either sign
		case code >= 0x80 && code <= 0x8f: // fixmap
			elements = 2 * int(code&0x0f)
		case code >= 0x90 && code <= 0x9f: // fixarray
			elements = int(code & 0x0f)
		case code >= 0xa0 && code <= 0xbf: // fixstr
			payload = int(code & 0x1f)
		default:
			switch code {
			case 0xc0, 0xc2, 0xc3: // nil, false, true
			case 0xc1: // reserved, and no encoder may emit it
				return payloads, indexes, corrupt("the value contains the reserved byte 0xc1")
			case 0xc4, 0xc5, 0xc6, 0xd9, 0xda, 0xdb: // bin and str, 8, 16 and 32-bit lengths
				n, next, err := length(src, i, widthOf(code))
				if err != nil {
					return payloads, indexes, err
				}
				i, payload = next, n
			case 0xc7, 0xc8, 0xc9: // ext, 8, 16 and 32-bit lengths
				n, next, err := length(src, i, widthOf(code))
				if err != nil {
					return payloads, indexes, err
				}
				i, payload = next, n+1 // the length excludes the type byte
				if n > 0 {
					// An empty payload is not recorded: where it begins is
					// where the next value does, which the decoder must be
					// free to read.
					payloads = append(payloads, i+1)
				}
			case 0xca, 0xcb, // float32 and float64
				0xcc, 0xcd, 0xce, 0xcf, // unsigned, 8 to 64-bit
				0xd0, 0xd1, 0xd2, 0xd3: // signed, 8 to 64-bit
				payload = widthFixed(code)
			case 0xd4, 0xd5, 0xd6, 0xd7, 0xd8: // fixext 1, 2, 4, 8, 16
				payload = 1 + 1<<(code-0xd4)
				switch {
				case wholeByte(src, i, code):
				case interned(src, i, code):
					indexes = append(indexes, i+1) // past the type byte
				default:
					payloads = append(payloads, i+1) // likewise
				}
			case 0xdc, 0xdd: // array 16 and 32
				n, next, err := length(src, i, widthOf(code))
				if err != nil {
					return payloads, indexes, err
				}
				i, elements = next, n
			case 0xde, 0xdf: // map 16 and 32
				n, next, err := length(src, i, widthOf(code))
				if err != nil {
					return payloads, indexes, err
				}
				i, elements = next, 2*n
			default:
				return payloads, indexes, corrupt("the value contains a byte no MessagePack type uses")
			}
		}

		if payload > len(src)-i {
			return payloads, indexes, corrupt("the value announces more bytes than it carries")
		}
		i += payload

		if elements > 0 {
			// Each element costs at least one byte, so a container that
			// announces more than the input has left is refused here, before
			// anything has been allocated for it.
			if elements > len(src)-i {
				return payloads, indexes, corrupt("the value announces more elements than it carries")
			}
			if depth == MaxNesting {
				return payloads, indexes, errTooDeep
			}
			stack[depth] = want
			depth++
			want = elements
		}
	}

	if i != len(src) {
		return payloads, indexes, corrupt("the value is followed by bytes that are not part of it")
	}
	return payloads, indexes, nil
}

// wholeByte reports whether the fixext whose code is code and whose type byte
// is at i is a fixext1, the one-byte fixext, whose payload is a positive or
// negative fixint.
//
// Such a payload is not recorded, because nothing that reads it can be led
// anywhere check did not walk. Read as a number it is a number; read as a type
// code it is a whole value, with no length and nothing after it, and the
// library's map reader, which is where the library reads a payload's first
// byte as a type code, refuses it as a map's header. After it, the decoder is
// where check's next value begins. The library's interned strings are the case
// this was for, and [interned] covers the rest of them.
//
// Only a fixext1 is exempt. The library writes every one-byte payload as a
// fixext1, so an ext8, ext16 or ext32 of length one is nothing it wrote, and
// check records its payload.
func wholeByte(src []byte, i int, code byte) bool {
	if code != 0xd4 || len(src)-i < 2 {
		return false
	}
	b := src[i+1]
	return b <= 0x7f || b >= 0xe0
}

// internedStringExt is the extension type the library writes a reference to an
// interned string as: -128, as a byte.
const internedStringExt = 0x80

// interned reports whether the fixext whose code is code and whose type byte is
// at i is a fixext1 of the library's interned-string type, which is how the
// library writes a reference to one of the first 256 strings a value interns:
// it writes the second and later appearances of a string of three bytes or
// more, from a field tagged intern, as the first one's index.
//
// The library reads that index with ReadByte, the reader the refusal of a
// value begun inside a payload is on, and an index from 128 to 223 is not a
// fixint, so [wholeByte] does not cover it: those values were refused, though
// the library wrote them. Its byte is recorded as an index rather than as a
// payload, and [source] hands it over and refuses the one read that could take
// the decoder past what check walked.
//
// What reads the byte is the library's interned-string decoder, which reads it
// as a number, and the next thing that decoder reads is the type code of
// check's next value, one byte. The one other reader of it in the library is
// its map reader, which, where it expects a map and finds an extension, reads
// the byte as a map's header. Of the headers it accepts, nil and a fixmap
// carry no length after them, and a fixmap's pairs are check's next values,
// so the decoder stays where check walked; a map16's and a map32's length is
// the bytes after the index, which check walked as something else, and the
// library reads a length of two or four bytes with Read, which source then
// refuses.
func interned(src []byte, i int, code byte) bool {
	return code == 0xd4 && len(src)-i >= 2 && src[i] == internedStringExt
}

// length reads a big-endian length of width bytes at i.
func length(src []byte, i, width int) (n, next int, err error) {
	if width > len(src)-i {
		return 0, 0, corrupt("the value ends inside a length")
	}
	switch width {
	case 1:
		n = int(src[i])
	case 2:
		n = int(binary.BigEndian.Uint16(src[i:]))
	default:
		n = int(binary.BigEndian.Uint32(src[i:]))
	}
	return n, i + width, nil
}

// widthOf returns the number of bytes the length of a variable-length type
// occupies. The three families each run 8, 16 and 32-bit in code order.
func widthOf(code byte) int {
	switch code {
	case 0xc4, 0xc7, 0xd9:
		return 1
	case 0xc5, 0xc8, 0xda, 0xdc, 0xde:
		return 2
	default: // 0xc6, 0xc9, 0xdb, 0xdd, 0xdf
		return 4
	}
}

// widthFixed returns the payload size of a fixed-width numeric type.
func widthFixed(code byte) int {
	switch code {
	case 0xcc, 0xd0: // uint8, int8
		return 1
	case 0xcd, 0xd1: // uint16, int16
		return 2
	case 0xca, 0xce, 0xd2: // float32, uint32, int32
		return 4
	default: // 0xcb, 0xcf, 0xd3: float64, uint64, int64
		return 8
	}
}
