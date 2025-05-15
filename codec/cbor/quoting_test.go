package cbor_test

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec/cbor"
)

// marker is what the refusals below are fed, so that a refusal quoting it is
// found.
const marker = "Zq9MARK7Xv"

// quotes reports whether text holds the marker as it is or as hex.
func quotes(text string) bool {
	return strings.Contains(text, marker) || strings.Contains(text, hex.EncodeToString([]byte(marker)))
}

// quotingMarshaler fails to write itself, quoting the marker, and refuses to
// read itself, quoting what it was given.
type quotingMarshaler struct{}

func (quotingMarshaler) MarshalCBOR() ([]byte, error)  { return nil, fmt.Errorf("refused %s", marker) }
func (*quotingMarshaler) UnmarshalCBOR(b []byte) error { return fmt.Errorf("refused %q", b) }

// textOf is the CBOR text string holding the marker.
func textOf() []byte { return append([]byte{0x60 | byte(len(marker))}, marker...) }

// TestNoRefusalQuotesTheValue holds this package to the rule that keys and
// values never appear in error text. The library quotes what it refuses: a
// key it found twice, the text a time did not parse from, and what a method
// it hands the value to said. Each refusal reachable here is fed the marker
// and must name the kind of failure without it, still wrapping the error kind
// a caller tells failures apart by, and the error it stands for.
func TestNoRefusalQuotesTheValue(t *testing.T) {
	// {marker: 1, marker: 2}
	twice := append(append(append([]byte{0xa2}, textOf()...), 0x01), append(textOf(), 0x02)...)

	for _, c := range []struct {
		name string
		kind error
		call func() error
	}{
		{"a key given twice", iqkvs.ErrCorrupt, func() error {
			_, err := cbor.Codec[map[string]int]().Decode(twice)
			return err
		}},
		{"a key given twice into an interface", iqkvs.ErrCorrupt, func() error {
			_, err := cbor.Codec[any]().Decode(twice)
			return err
		}},
		{"a time that does not parse", iqkvs.ErrCorrupt, func() error {
			_, err := cbor.Codec[time.Time]().Decode(textOf())
			return err
		}},
		{"an UnmarshalCBOR that refuses", iqkvs.ErrCorrupt, func() error {
			_, err := cbor.Codec[quotingMarshaler]().Decode(textOf())
			return err
		}},
		{"a MarshalCBOR that fails", iqkvs.ErrInvalidArgument, func() error {
			_, err := cbor.Codec[quotingMarshaler]().Encode(nil, quotingMarshaler{})
			return err
		}},
		{"keys written alike, refused on the way in", iqkvs.ErrInvalidArgument, func() error {
			// A string and a named string of the same text are two Go keys
			// and one CBOR key.
			type label string
			_, err := cbor.Codec[map[any]int]().Encode(nil, map[any]int{marker: 1, label(marker): 2})
			return err
		}},
		{"text that is not CBOR", iqkvs.ErrCorrupt, func() error {
			_, err := cbor.Codec[map[string]int]().Decode([]byte(marker))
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
