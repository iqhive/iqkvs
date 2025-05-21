package proto_test

import (
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/iqhive/iqkvs"
	kvproto "github.com/iqhive/iqkvs/codec/proto"
)

// TestNoRefusalQuotesTheValue holds this package to the rule that keys and
// values never appear in error text. The protocol buffer runtime names the
// field or message a refusal is about and nothing of its content, so the
// refusals here pass the runtime's text on; this is what fails if a later
// runtime starts quoting what it refused. Each refusal reachable here is fed
// a marker and must not quote it.
func TestNoRefusalQuotesTheValue(t *testing.T) {
	const marker = "Zq9MARK7Xv"
	quotes := func(text string) bool {
		return strings.Contains(text, marker) || strings.Contains(text, hex.EncodeToString([]byte(marker)))
	}
	// string_value (field 3) holding the marker and a byte that is not UTF-8
	notText := append([]byte{0x1a, byte(len(marker) + 1)}, append([]byte(marker), 0xff)...)

	for _, c := range []struct {
		name string
		kind error
		call func() error
	}{
		{"writing a string that is not UTF-8", iqkvs.ErrInvalidArgument, func() error {
			_, err := kvproto.Codec[*structpb.Value]().Encode(nil, structpb.NewStringValue(marker+"\xff"))
			return err
		}},
		{"reading a string that is not UTF-8", iqkvs.ErrCorrupt, func() error {
			_, err := kvproto.Codec[*structpb.Value]().Decode(notText)
			return err
		}},
		{"reading a field cut short", iqkvs.ErrCorrupt, func() error {
			_, err := kvproto.Codec[*structpb.Value]().Decode(notText[:len(notText)-3])
			return err
		}},
		{"reading text that is not a message", iqkvs.ErrCorrupt, func() error {
			_, err := kvproto.Codec[*timestamppb.Timestamp]().Decode([]byte("\xff" + marker))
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
