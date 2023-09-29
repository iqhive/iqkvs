package codec_test

import (
	"bytes"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
)

// A failed append must leave the caller's buffer intact; otherwise a
// caller that reuses it can retain part of a rejected value. Cases
// that can emit bytes before failing must exercise that path, including
// gob type definitions, envelope headers and user marshalling methods.
func TestAnEncodingThatFailsLeavesTheBufferAsItWas(t *testing.T) {
	errMarshal := errors.New("the value cannot be marshalled")
	cases := []struct {
		name   string
		encode func(dst []byte) ([]byte, error)
		want   string
		// is is the error the refusal stands for, where its text is not the
		// refusal's: a method's own error may quote the value, and
		// TestNoRefusalQuotesTheValue holds the refusal to not quoting it.
		is error
	}{
		{
			name:   "GobOfAChannel",
			encode: func(dst []byte) ([]byte, error) { return codec.Gob[chan int]().Encode(dst, make(chan int)) },
			want:   "chan",
		},
		{
			name: "GobOfAFieldWhoseGobEncodeFails",
			encode: func(dst []byte) ([]byte, error) {
				return codec.Gob[holdsFailingGob]().Encode(dst, holdsFailingGob{Name: "n", Inner: failingGob{set: true}})
			},
			want: "gob",
			is:   errFailingGob,
		},
		{
			name:   "JSONOfAChannel",
			encode: func(dst []byte) ([]byte, error) { return codec.JSON[chan int]().Encode(dst, make(chan int)) },
			want:   "chan",
		},
		{
			name:   "Float64OfNaN",
			encode: func(dst []byte) ([]byte, error) { return codec.Float64().Encode(dst, math.NaN()) },
			want:   "NaN",
		},
		{
			name: "TextOfATypeThatCannotMarshal",
			encode: func(dst []byte) ([]byte, error) {
				return codec.Text[unmarshalOnly]().Encode(dst, unmarshalOnly{})
			},
			want: "does not implement encoding.TextMarshaler",
		},
		{
			name: "TextWhoseMarshalFails",
			encode: func(dst []byte) ([]byte, error) {
				return codec.Text[failingText]().Encode(dst, failingText{})
			},
			want: "MarshalText",
			is:   errFailingText,
		},
		{
			name: "AMarshalerThatFails",
			encode: func(dst []byte) ([]byte, error) {
				c := codec.FromMarshaler("failing",
					func(int) ([]byte, error) { return []byte("partial"), errMarshal },
					func([]byte, *int) error { return nil })
				return c.Encode(dst, 1)
			},
			want: "failing",
			is:   errMarshal,
		},
		{
			name: "AnEnvelopeOverACodecThatFails",
			encode: func(dst []byte) ([]byte, error) {
				return codec.Envelope(codec.Gob[chan int](), 1, nil).Encode(dst, make(chan int))
			},
			want: "chan",
		},
		{
			name: "AChainOverACodecThatFails",
			encode: func(dst []byte) ([]byte, error) {
				return codec.Chain[int](partialCodec{}, reversed{}).Encode(dst, 1)
			},
			want: errPartialCodec.Error(),
		},
		{
			name: "AChainWhoseTransformFails",
			encode: func(dst []byte) ([]byte, error) {
				return codec.Chain(codec.String(), failingTransform{}).Encode(dst, "v")
			},
			want: errFailingTransform.Error(),
		},
	}
	for _, c := range cases {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				dst := []byte("kept")
				got, err := c.encode(dst)
				if err == nil {
					t.Fatalf("the encoding succeeded with %d bytes", len(got))
				}
				if !strings.Contains(err.Error(), c.want) {
					t.Errorf("the encoding failed with %v, which does not say %q", err, c.want)
				}
				if c.is != nil && !errors.Is(err, c.is) {
					t.Errorf("the encoding failed with %v, which does not wrap %v", err, c.is)
				}
				if string(got) != "kept" {
					t.Errorf("the buffer came back as %q, want the %q it was given", got, "kept")
				}
			})
		}
	}
}

// unmarshalOnly reads itself from text and cannot write itself as text.
type unmarshalOnly struct{ s string }

func (u *unmarshalOnly) UnmarshalText(b []byte) error {
	u.s = string(b)
	return nil
}

// failingText has both text methods and refuses to marshal, with some bytes.
type failingText struct{}

var errFailingText = errors.New("this value refuses to be text")

func (failingText) MarshalText() ([]byte, error) { return []byte("partial"), errFailingText }
func (*failingText) UnmarshalText([]byte) error  { return nil }

// failingGob refuses to be gob, when it is not the zero value, which gob does
// not send at all.
type failingGob struct{ set bool }

var errFailingGob = errors.New("this value refuses to be gob")

func (failingGob) GobEncode() ([]byte, error) { return nil, errFailingGob }
func (*failingGob) GobDecode([]byte) error    { return nil }

// holdsFailingGob is a struct gob has begun to write, types first, by the time
// its field refuses.
type holdsFailingGob struct {
	Name  string
	Inner failingGob
}

// partialCodec encodes part of a value and then refuses it.
type partialCodec struct{}

var errPartialCodec = errors.New("the codec refused part way through")

func (partialCodec) Encode(dst []byte, _ int) ([]byte, error) {
	return append(dst, "partial"...), errPartialCodec
}

func (partialCodec) Decode([]byte) (int, error) { return 0, errPartialCodec }

// failingTransform applies itself to part of what it is given and then
// refuses.
type failingTransform struct{}

var errFailingTransform = errors.New("the transform refused")

func (failingTransform) Apply(dst, _ []byte) ([]byte, error) {
	return append(dst, "partial"...), errFailingTransform
}

func (failingTransform) Reverse(dst, _ []byte) ([]byte, error) { return dst, errFailingTransform }
func (failingTransform) Name() string                          { return "failing" }

// pointerText marshals itself as text through its pointer only, as many types
// with a textual form do.
type pointerText struct{ s string }

func (p *pointerText) MarshalText() ([]byte, error) { return []byte(strings.ToUpper(p.s)), nil }

func (p *pointerText) UnmarshalText(b []byte) error {
	p.s = strings.ToLower(string(b))
	return nil
}

// Text finds MarshalText on the pointer as well as on the value, because a
// type is as likely to declare it there.
func TestTextUsesAMarshalTextDeclaredOnThePointer(t *testing.T) {
	c := codec.Text[pointerText]()
	b, err := c.Encode([]byte("x:"), pointerText{s: "abc"})
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != "x:ABC" {
		t.Errorf("encoded as %q, want %q", b, "x:ABC")
	}
	got, err := c.Decode(b[2:])
	if err != nil {
		t.Fatal(err)
	}
	if got.s != "abc" {
		t.Errorf("decoded as %q", got.s)
	}
}

// reversed is a transform that writes the bytes backwards, and refuses to
// reverse anything that does not begin with the marker it writes.
type reversed struct{}

const reversedMarker = '~'

func (reversed) Apply(dst, src []byte) ([]byte, error) {
	dst = append(dst, reversedMarker)
	items := src

	for position := len(items) - 1; position >= 0; position-- {

		b := items[position]
		{
			dst = append(dst, b)
		}
	}

	return dst, nil
}

func (reversed) Reverse(dst, src []byte) ([]byte, error) {
	if len(src) == 0 || src[0] != reversedMarker {
		return dst, errors.New("no marker")
	}
	items2 := src[1:]

	for position2 := len(items2) - 1; position2 >= 0; position2-- {

		b := items2[position2]
		{
			dst = append(dst, b)
		}
	}

	return dst, nil
}

func (reversed) Name() string { return "reversed" }

// A chain applies its transform after the codec and reverses it before, and a
// value its transform cannot reverse is corrupt, named by the transform. A
// value larger than the buffer a chain keeps between calls goes through the
// same way; [TestAChainDropsABufferLargerThanItKeeps] holds what becomes of
// the buffer.
func TestAChainAppliesItsTransformAndRefusesWhatItCannotReverse(t *testing.T) {
	c := codec.Chain(codec.String(), reversed{})

	for _, v := range []string{"", "abc", strings.Repeat("x", codec.MaxPooledBuffer+1)} {
		b, err := c.Encode([]byte("p:"), v)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.HasPrefix(b, []byte("p:~")) || len(b) != len(v)+3 {
			t.Fatalf("a %d-byte value was encoded as %d bytes, not the transform's output after what the buffer held",
				len(v), len(b))
		}
		got, err := c.Decode(b[2:])
		if err != nil {
			t.Fatal(err)
		}
		if got != v {
			t.Errorf("a %d-byte value came back as %d bytes", len(v), len(got))
		}
	}

	_, err := c.Decode([]byte("no marker here"))
	if !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Fatalf("a value the transform cannot reverse was refused with %v, want ErrCorrupt", err)
	}
	if !strings.Contains(err.Error(), "reversed could not be reversed") {
		t.Errorf("the refusal %q does not name the transform", err)
	}
}

// A chain keeps the buffer its codec encodes into between calls, and drops
// one that grew past MaxPooledBuffer rather than keep it for the life of the
// program. The codec under the chain records the capacity of the buffer it is
// handed, so the call after an oversized value shows whether that value's
// buffer was kept. A dropped buffer is replaced by a new one or by a smaller
// one the chain kept earlier, and neither is larger than MaxPooledBuffer.
func TestAChainDropsABufferLargerThanItKeeps(t *testing.T) {
	inner := &capRecorder{}
	c := codec.Chain[string](inner, reversed{})

	if _, err := c.Encode(nil, strings.Repeat("x", codec.MaxPooledBuffer+1)); err != nil {
		t.Fatal(err)
	}
	if inner.grown <= codec.MaxPooledBuffer {
		t.Fatalf("the oversized value's buffer grew to %d bytes, which a chain may keep", inner.grown)
	}
	if _, err := c.Encode(nil, "small"); err != nil {
		t.Fatal(err)
	}
	if inner.handed > codec.MaxPooledBuffer {
		t.Errorf("the call after an oversized value was handed a kept buffer of capacity %d, more than MaxPooledBuffer",
			inner.handed)
	}
}

// capRecorder is a string codec that records the capacity of the buffer it is
// handed to encode into and the capacity it grew it to.
type capRecorder struct{ handed, grown int }

func (r *capRecorder) Encode(dst []byte, v string) ([]byte, error) {
	r.handed = cap(dst)
	dst = append(dst, v...)
	r.grown = cap(dst)
	return dst, nil
}

func (*capRecorder) Decode(src []byte) (string, error) { return string(src), nil }
