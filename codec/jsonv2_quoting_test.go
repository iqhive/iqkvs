//go:build goexperiment.jsonv2 && go1.27

package codec_test

import (
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
)

// TestNoJSONv2RefusalQuotesTheValue is TestNoRefusalQuotesTheValue for the v2
// implementation, which names where in a value it failed by the value's own
// member names and quotes a name it found twice.
func TestNoJSONv2RefusalQuotesTheValue(t *testing.T) {
	type timed struct{ At time.Time }
	for _, c := range []struct {
		name string
		kind error
		call func() error
	}{
		{"a member name twice", iqkvs.ErrCorrupt, func() error {
			_, err := codec.JSONv2[map[string]int]().Decode([]byte(`{"` + marker + `":1,"` + marker + `":2}`))
			return err
		}},
		{"a time that does not parse", iqkvs.ErrCorrupt, func() error {
			_, err := codec.JSONv2[timed]().Decode([]byte(`{"At":"` + marker + `"}`))
			return err
		}},
		{"a value of the wrong type under a member", iqkvs.ErrCorrupt, func() error {
			_, err := codec.JSONv2[map[string]int]().Decode([]byte(`{"` + marker + `":"x"}`))
			return err
		}},
		{"a value whose MarshalJSON fails", iqkvs.ErrInvalidArgument, func() error {
			_, err := codec.JSONv2[quotingJSON]().Encode(nil, quotingJSON{})
			return err
		}},
		{"a string that is not UTF-8 under a member", iqkvs.ErrInvalidArgument, func() error {
			_, err := codec.JSONv2[map[string]string]().Encode(nil, map[string]string{marker: "\xff"})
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
