package codec_test

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
)

// marker is what the refusals below are fed, as text, as the bytes of a value
// and as a number, so that a refusal quoting any of it is found.
const (
	marker       = "Zq9MARK7Xv"
	markerNumber = "77733311199998888777"
	markerSchema = 51966
)

// quotes reports whether text holds the marker in any form a library prints a
// value in: as it is, as hex, or as the marker number.
func quotes(text string) bool {
	return strings.Contains(text, marker) || strings.Contains(text, hex.EncodeToString([]byte(marker))) ||
		strings.Contains(text, markerNumber) || strings.Contains(text, strconv.Itoa(markerSchema))
}

// quotingJSON writes itself by failing with the marker in its error, as a
// method a value has for writing itself is free to.
type quotingJSON struct{}

func (quotingJSON) MarshalJSON() ([]byte, error) { return nil, fmt.Errorf("refused %s", marker) }

// quotingText is the same for text.
type quotingText struct{}

func (quotingText) MarshalText() ([]byte, error)  { return nil, fmt.Errorf("refused %s", marker) }
func (*quotingText) UnmarshalText(b []byte) error { return fmt.Errorf("refused %s", b) }

// quotingGob writes the marker and refuses, quoting it, to read it back.
type quotingGob struct{ Refuse bool }

func (q quotingGob) GobEncode() ([]byte, error) {
	if q.Refuse {
		return nil, fmt.Errorf("refused %s", marker)
	}
	return []byte(marker), nil
}

func (*quotingGob) GobDecode(b []byte) error { return fmt.Errorf("refused %s", b) }

// TestNoRefusalQuotesTheValue holds every codec in this package to the rule
// that keys and values never appear in error text. The libraries and methods
// the codecs hand a value to quote what they refuse: encoding/json a time or a
// number it cannot read, a method its own error, gob the error of a GobDecode
// given the value's bytes, a Text codec's type the text it failed to parse,
// and an envelope its schema version. Each refusal reachable here is fed the
// marker and must name the kind of failure without it, while still wrapping
// the error kind a caller tells failures apart by, and the error it stands
// for.
func TestNoRefusalQuotesTheValue(t *testing.T) {
	type timed struct{ At time.Time }
	type counted struct{ N int64 }
	errMarker := fmt.Errorf("refused %s", marker)

	for _, c := range []struct {
		name string
		kind error
		call func() error
	}{
		{"JSON reading a time", iqkvs.ErrCorrupt, func() error {
			_, err := codec.JSON[timed]().Decode([]byte(`{"At":"` + marker + `"}`))
			return err
		}},
		{"JSON reading a number too large", iqkvs.ErrCorrupt, func() error {
			_, err := codec.JSON[counted]().Decode([]byte(`{"N":` + markerNumber + `}`))
			return err
		}},
		{"JSON writing a value whose MarshalJSON fails", iqkvs.ErrInvalidArgument, func() error {
			_, err := codec.JSON[quotingJSON]().Encode(nil, quotingJSON{})
			return err
		}},
		{"gob writing a value whose GobEncode fails", iqkvs.ErrInvalidArgument, func() error {
			_, err := codec.Gob[quotingGob]().Encode(nil, quotingGob{Refuse: true})
			return err
		}},
		{"gob reading a value whose GobDecode fails", iqkvs.ErrCorrupt, func() error {
			src, err := codec.Gob[quotingGob]().Encode(nil, quotingGob{})
			if err != nil {
				return err
			}
			_, err = codec.Gob[quotingGob]().Decode(src)
			return err
		}},
		{"Text reading a time", iqkvs.ErrCorrupt, func() error {
			_, err := codec.Text[time.Time]().Decode([]byte(marker))
			return err
		}},
		{"Text reading a value whose UnmarshalText fails", iqkvs.ErrCorrupt, func() error {
			_, err := codec.Text[quotingText]().Decode([]byte(marker))
			return err
		}},
		{"Text writing a value whose MarshalText fails", iqkvs.ErrInvalidArgument, func() error {
			_, err := codec.Text[quotingText]().Encode(nil, quotingText{})
			return err
		}},
		{"an adapted marshaller reading", iqkvs.ErrCorrupt, func() error {
			adapted := codec.FromMarshaler("json", func(v timed) ([]byte, error) { return json.Marshal(v) },
				func(b []byte, v *timed) error { return json.Unmarshal(b, v) })
			_, err := adapted.Decode([]byte(`{"At":"` + marker + `"}`))
			return err
		}},
		{"an adapted marshaller writing", iqkvs.ErrInvalidArgument, func() error {
			_, err := codec.FromMarshaler("failing", func(int) ([]byte, error) { return nil, errMarker },
				func([]byte, *int) error { return nil }).Encode(nil, 1)
			return err
		}},
		{"an envelope reading a schema version it does not accept", iqkvs.ErrCorrupt, func() error {
			src, err := codec.Envelope(codec.String(), markerSchema, nil).Encode(nil, "v")
			if err != nil {
				return err
			}
			_, err = codec.Envelope(codec.String(), 1, nil).Decode(src)
			return err
		}},
		{"Int64 reading text", iqkvs.ErrCorrupt, func() error {
			_, err := codec.Int64().Decode([]byte(marker))
			return err
		}},
		{"Bool reading text", iqkvs.ErrCorrupt, func() error {
			_, err := codec.Bool().Decode([]byte(marker))
			return err
		}},
		{"Float64 reading text", iqkvs.ErrCorrupt, func() error {
			_, err := codec.Float64().Decode([]byte(marker))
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

	// The error a method returned is still the one the refusal stands for.
	_, err := codec.FromMarshaler("failing", func(int) ([]byte, error) { return nil, errMarker },
		func([]byte, *int) error { return nil }).Encode(nil, 1)
	if !errors.Is(err, errMarker) {
		t.Errorf("the refusal of an adapted marshaller does not wrap its error: %v", err)
	}
}
