package codec_test

import (
	"encoding/json"
	"errors"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"strings"
	"testing"
)

func TestJSONTypeErrorsDoNotEchoInput(t *testing.T) {
	input := "9223372036854775808"
	_, err := codec.JSON[int64]().Decode([]byte(input))
	if err == nil {
		t.Fatal("overflowing integer was accepted")
	}
	if strings.Contains(err.Error(), input) {
		t.Error("decode error exposes the input")
	}
	if !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Error("decode failure lost ErrCorrupt")
	}
	var native *json.UnmarshalTypeError
	if !errors.As(err, &native) {
		t.Error("native JSON error is no longer inspectable")
	}
}

type privateMarshaler struct{}

func (privateMarshaler) MarshalJSON() ([]byte, error) { return nil, errors.New("private-content") }

func TestJSONMethodErrorsDoNotEchoInput(t *testing.T) {
	_, err := codec.JSON[privateMarshaler]().Encode(nil, privateMarshaler{})
	if err == nil {
		t.Fatal("method failure was lost")
	}
	if strings.Contains(err.Error(), "private-content") {
		t.Error("encode error exposes the method's input text")
	}
	var native *json.MarshalerError
	if !errors.As(err, &native) {
		t.Error("native method error is no longer inspectable")
	}
}
