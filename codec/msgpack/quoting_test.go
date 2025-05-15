package msgpack_test

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"testing"

	vmsgpack "github.com/vmihailenco/msgpack/v5"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec/msgpack"
)

// marker is what the refusals below are fed, so that a refusal quoting it is
// found.
const marker = "Zq9MARK7Xv"

// quotes reports whether text holds the marker as it is or as hex.
func quotes(text string) bool {
	return strings.Contains(text, marker) || strings.Contains(text, hex.EncodeToString([]byte(marker)))
}

// quotingMarshaler fails to write itself, quoting the marker.
type quotingMarshaler struct{}

func (quotingMarshaler) MarshalMsgpack() ([]byte, error) {
	return nil, fmt.Errorf("refused %s", marker)
}

// quotingEncoder is the same through the library's other method.
type quotingEncoder struct{}

func (quotingEncoder) EncodeMsgpack(*vmsgpack.Encoder) error { return fmt.Errorf("refused %s", marker) }

// quotingUnmarshaler refuses to read itself, quoting what it was given.
type quotingUnmarshaler struct{}

func (*quotingUnmarshaler) UnmarshalMsgpack(b []byte) error { return fmt.Errorf("refused %q", b) }

// TestNoRefusalQuotesTheValue holds this package to the rule that keys and
// values never appear in error text. The library quotes what it refuses and
// what a method it hands the value to said: a big.Int the text it could not
// read, an UnmarshalMsgpack the bytes it was given, a MarshalMsgpack or an
// EncodeMsgpack its own error. Each refusal reachable here is fed the marker
// and must name the kind of failure without it, still wrapping the error kind
// a caller tells failures apart by, and the error it stands for.
func TestNoRefusalQuotesTheValue(t *testing.T) {
	type number struct {
		N *big.Int `msgpack:"n"`
	}
	type holder struct {
		U quotingUnmarshaler `msgpack:"u"`
	}
	// {"n": the marker}, {"u": the marker}
	textIn := func(field string) []byte {
		return append([]byte{0x81, 0xa1, field[0], 0xa0 | byte(len(marker))}, marker...)
	}

	for _, c := range []struct {
		name string
		kind error
		call func() error
	}{
		{"a big.Int that does not parse", iqkvs.ErrCorrupt, func() error {
			_, err := msgpack.Codec[number]().Decode(textIn("n"))
			return err
		}},
		{"an UnmarshalMsgpack that refuses", iqkvs.ErrCorrupt, func() error {
			_, err := msgpack.Codec[holder]().Decode(textIn("u"))
			return err
		}},
		{"a MarshalMsgpack that fails", iqkvs.ErrInvalidArgument, func() error {
			_, err := msgpack.Codec[quotingMarshaler]().Encode(nil, quotingMarshaler{})
			return err
		}},
		{"an EncodeMsgpack that fails", iqkvs.ErrInvalidArgument, func() error {
			_, err := msgpack.Codec[quotingEncoder]().Encode(nil, quotingEncoder{})
			return err
		}},
		{"the check refusing text", iqkvs.ErrCorrupt, func() error {
			_, err := msgpack.Codec[any]().Decode([]byte(marker))
			return err
		}},
		{"a key no Go map can hold", iqkvs.ErrInvalidArgument, func() error {
			_, err := msgpack.Codec[map[any]int]().Encode(nil, map[any]int{[1]string{marker}: 1})
			return err
		}},
	} {
		err := c.call()
		switch {
		case err == nil:
			t.Errorf("%s: refused nothing", c.name)
		case quotes(err.Error()):
			t.Errorf("%s: the refusal quotes the value: %q", c.name, err.Error())
		case !errors.Is(err, c.kind):
			t.Errorf("%s: the refusal is not %v: %q", c.name, c.kind, err.Error())
		}
	}
}
