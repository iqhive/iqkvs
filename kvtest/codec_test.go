package kvtest

import (
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
)

// The check has to fail a codec that declares identity and is not one, or it is
// a function that says yes. Each of these lies in a different direction, and
// each direction is one a real codec could take: an envelope adds a header, a
// text codec rewrites what it cannot represent, a validating one refuses an
// input, and a careless one writes from the start of the buffer it was given
// rather than appending to it.
func TestTheIdentityCheckRefusesACodecThatIsNotOne(t *testing.T) {
	for _, c := range []struct {
		name  string
		codec iqkvs.Codec[[]byte]
		says  string
	}{
		{"one that adds a header", headerCodec{}, "Encode turned"},
		{"one that rewrites a byte", rewritingCodec{}, "Encode turned"},
		{"one that refuses an input", validatingCodec{}, "Decode refused"},
		{"one that overwrites the caller's buffer", overwritingCodec{}, "overwrote the buffer"},
	} {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				complaints := CheckIdentityCodec(c.name, c.codec)
				if len(complaints) == 0 {
					t.Fatal("the check passed a codec that declares identity and is not one")
				}
				if !strings.Contains(strings.Join(complaints, "\n"), c.says) {
					t.Errorf("the complaints should say %q: %q", c.says, complaints)
				}
			})
		}
	}

	// And a codec that does not declare identity is not held to it, because a
	// codec that transforms nothing and says so is safe: it loses only the
	// capabilities a transformation would have cost it.
	complaints := CheckIdentityCodec("JSON", codec.JSON[[]byte]())
	if len(complaints) != 1 || !strings.Contains(complaints[0], "does not declare itself") {
		t.Errorf("a codec that declares nothing should be reported as such: %q", complaints)
	}
}

// The two codecs in this repository that do declare identity must pass, or the
// check is one nothing can satisfy.
func TestTheIdentityCheckPassesTheCodecsThatAreOne(t *testing.T) {
	AssertIdentityCodec(t, "codec.Bytes", codec.Bytes())
	AssertIdentityCodec(t, "codec.String", codec.String())
}

// headerCodec wraps every value in a byte, as an envelope does.
type headerCodec struct{}

func (headerCodec) Encode(dst, v []byte) ([]byte, error) { return append(append(dst, 1), v...), nil }

func (headerCodec) Decode(src []byte) ([]byte, error) {
	if len(src) == 0 {
		return nil, nil
	}
	return src[1:], nil
}

func (headerCodec) Identity() bool { return true }

// rewritingCodec replaces a byte it cannot represent, as a text encoding does.
type rewritingCodec struct{}

func (rewritingCodec) Encode(dst, v []byte) ([]byte, error) {
	for _, b := range v {
		if b == 0xff {
			b = '?'
		}
		dst = append(dst, b)
	}
	return dst, nil
}

func (rewritingCodec) Decode(src []byte) ([]byte, error) { return append([]byte(nil), src...), nil }

func (rewritingCodec) Identity() bool { return true }

// validatingCodec changes nothing and refuses what it does not like, which is
// the case IdentityCodec's documentation now names: a typed store may skip
// Decode, so the refusal would hold on some paths and not on others.
type validatingCodec struct{}

func (validatingCodec) Encode(dst, v []byte) ([]byte, error) { return append(dst, v...), nil }

func (validatingCodec) Decode(src []byte) ([]byte, error) {
	if len(src) > 0 && src[0] == 0 {
		return nil, iqkvs.ErrCorrupt
	}
	return append([]byte(nil), src...), nil
}

func (validatingCodec) Identity() bool { return true }

// overwritingCodec writes from the start of the buffer it was given, which
// passes a check that only ever hands it a nil one.
type overwritingCodec struct{}

func (overwritingCodec) Encode(_, v []byte) ([]byte, error) { return append([]byte(nil), v...), nil }

func (overwritingCodec) Decode(src []byte) ([]byte, error) { return append([]byte(nil), src...), nil }

func (overwritingCodec) Identity() bool { return true }
