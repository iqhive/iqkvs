package codec_test

import (
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
)

// gobStamped has a field of each kind of type gob's encoder sends as bytes
// the type's own methods write: a GobEncoder and a BinaryMarshaler. gob's
// encoder does not use a TextMarshaler.
type gobStamped struct {
	At    time.Time
	Addr  netip.Addr
	Value gobValue
}

// Every message of an honest gob stream cut short, and framed again with the
// length it now has so that the stream's framing is still true, must be
// refused as corrupt, and by the walk Decode makes before gob's decoder
// reads anything rather than by the decoder. The framing is what
// [TestAGobMessageMayNotStateMoreThanFollowsIt] holds; this holds what is
// inside it. A message cut short stops in a count, a length, a field number,
// a type id or a type definition, and the walk as a whole must refuse it.
//
// That does not show that the walk refuses at the read where the cut is: a
// read that let a missing number pass would be caught by the next read,
// whenever the walk reads anything more from the message. The slice of
// interfaces is there for a place where it cannot be: a cut in its last
// element's name leaves the walk nothing to read after the name, so the cut
// is refused where the name is read or not at all. The string of zero bytes
// is there for another: a cut inside a string or a byte slice whose remaining
// bytes read as the end of the struct, which only the read of the string's
// length can refuse. The other values' strings begin with a letter, which the
// next field-number read refuses, so they do not test that read.
//
// The shapes cover a struct, a slice, a map, an array, the two kinds of type
// gob's encoder sends as bytes, and interface values holding structs, slices,
// maps and arrays, including ones whose type is defined inside the message
// that holds them.
func TestGobRefusesEveryMessageCutShort(t *testing.T) {
	n := 7
	values := []gobValue{
		{Name: "n", Items: []int{1, 2, 3}, Flags: map[string]bool{"a": true}, Any: "s", Ptr: &n},
		{Any: gobValue{Name: "inner", Items: []int{9}, Flags: map[string]bool{"z": true}}},
		{Any: []gobFoo{{Items: []any{nil, 1}, X: gobBar{Y: gobBaz{N: 1}}}}},
		{Any: map[string]any{"a": []any{nil, gobBaz{N: 3}, []gobOther{{Tag: "x"}}}}},
		{Any: [2]gobBaz{{N: 1}, {N: 2}}},
	}
	for i, v := range values {
		cutEveryMessage(t, "gobValue "+string(rune('a'+i)), v)
	}
	cutEveryMessage(t, "a slice of interfaces", []any{1, gobBaz{N: 3}})
	cutEveryMessage(t, "a string of zero bytes", gobValue{Name: "\x00\x00\x00\x00"})
	cutEveryMessage(t, "gobStamped", gobStamped{
		At:    time.Date(2000, 9, 28, 12, 0, 0, 0, time.UTC),
		Addr:  netip.MustParseAddr("192.0.2.1"),
		Value: values[1],
	})
}

// gobWalkRefusal is what the walk Decode makes before gob's decoder says of a
// count or a length that the stream does not carry.
const gobWalkRefusal = "the stream states more than it carries"

// cutEveryMessage encodes v and requires Decode to refuse, as corrupt, the
// stream with any one of its messages cut to any shorter length.
func cutEveryMessage[T any](t *testing.T, name string, v T) {
	t.Helper()
	c := codec.Gob[T]()
	src, err := c.Encode(nil, v)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if _, err := c.Decode(src); err != nil {
		t.Fatalf("%s: this package refused its own encoding: %v", name, err)
	}
	bodies := gobSplit(t, src)
	for m, body := range bodies {
		for cut := range body {
			stream := make([]byte, 0, len(src))
			for i, b := range bodies {
				if i == m {
					b = b[:cut]
				}
				stream = append(stream, gobMessage(b)...)
			}
			_, err := c.Decode(stream)
			switch {
			case err == nil:
				t.Errorf("%s: message %d of %d cut from %d bytes to %d was decoded", name, m, len(bodies), len(body), cut)
			case !errors.Is(err, iqkvs.ErrCorrupt):
				t.Errorf("%s: message %d of %d cut from %d bytes to %d was refused with %v, which is not ErrCorrupt",
					name, m, len(bodies), len(body), cut, err)
			case !strings.Contains(err.Error(), gobWalkRefusal):
				t.Errorf("%s: message %d of %d cut from %d bytes to %d was refused by gob's decoder and not by the walk "+
					"before it: %v", name, m, len(bodies), len(body), cut, err)
			}
		}
	}
}
