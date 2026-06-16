package codecsbench

import (
	"encoding/json"
	"fmt"
	"strconv"
	"testing"

	mp "github.com/vmihailenco/msgpack/v5"
	pb "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/codec/msgpack"
	kvproto "github.com/iqhive/iqkvs/codec/proto"
	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// payload is the value the JSON and msgpack arms encode. The protocol buffer
// arms encode the generated message with the same one field, because a
// protocol buffer value is a generated type or it is nothing.
type payload struct {
	Text string `json:"text" msgpack:"text"`
}

// benchSizes are the two value sizes the criterion names.
const (
	sizeSmall = 100
	sizeLarge = 10 << 10
)

func benchSizes() []int { return []int{sizeSmall, sizeLarge} }

// textOf returns a value of n bytes containing nothing any of the three
// encodings escapes, quotes or shortens, so that the cells differ by the shape
// of the interface rather than by what the encoder had to do to the characters.
func textOf(n int) string {
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	out := make([]byte, n)
	for i := range out {
		out[i] = alphabet[i%len(alphabet)]
	}
	return string(out)
}

// encoder is one arm of one cell: what it encodes, and how the cell checks
// outside the timed region that it encoded the value it was given.
type encoder struct {
	encode func(dst []byte) ([]byte, error)
	check  func(encoded []byte) error
}

// codecEncoder binds a codec to one value.
func codecEncoder[T any](c iqkvs.Codec[T], v T, same func(a, b T) bool) encoder {
	return encoder{
		encode: func(dst []byte) ([]byte, error) { return c.Encode(dst, v) },
		check: func(encoded []byte) error {
			got, err := c.Decode(encoded)
			if err != nil {
				return err
			}
			if !same(got, v) {
				return fmt.Errorf("the encoding of %d bytes decoded into another value", len(encoded))
			}
			return nil
		},
	}
}

// shape is one of the two candidates of criterion 6, built for a value size.
type shape struct {
	name  string
	build func(size int) encoder
}

// encodingUnderTest is one encoding under both shapes.
type encodingUnderTest struct {
	name   string
	shapes []shape
}

// samePayload compares the values the JSON and msgpack arms encode.
func samePayload(a, b payload) bool { return a == b }

// sameMessage compares the values the protocol buffer arms encode.
func sameMessage(a, b *wrapperspb.StringValue) bool { return pb.Equal(a, b) }

func jsonMarshal(v payload) ([]byte, error)      { return json.Marshal(v) }
func jsonUnmarshal(src []byte, v *payload) error { return json.Unmarshal(src, v) }

func msgpackMarshal(v payload) ([]byte, error)      { return mp.Marshal(v) }
func msgpackUnmarshal(src []byte, v *payload) error { return mp.Unmarshal(src, v) }

func protoMarshal(v *wrapperspb.StringValue) ([]byte, error) { return pb.Marshal(v) }

func protoUnmarshal(src []byte, v **wrapperspb.StringValue) error {
	into := &wrapperspb.StringValue{}
	if err := pb.Unmarshal(src, into); err != nil {
		return err
	}
	*v = into
	return nil
}

// encodings are the three the criterion names, each under both shapes.
func encodings() []encodingUnderTest {
	return []encodingUnderTest{
		{
			name: "json",
			shapes: []shape{
				{"append", func(size int) encoder {
					return codecEncoder(codec.JSON[payload](), payload{Text: textOf(size)}, samePayload)
				}},
				{"marshal", func(size int) encoder {
					return codecEncoder(codec.FromMarshaler("json", jsonMarshal, jsonUnmarshal),
						payload{Text: textOf(size)}, samePayload)
				}},
			},
		},
		{
			name: "msgpack",
			shapes: []shape{
				{"append", func(size int) encoder {
					return codecEncoder(msgpack.Codec[payload](), payload{Text: textOf(size)}, samePayload)
				}},
				{"marshal", func(size int) encoder {
					return codecEncoder(codec.FromMarshaler("msgpack", msgpackMarshal, msgpackUnmarshal),
						payload{Text: textOf(size)}, samePayload)
				}},
			},
		},
		{
			name: "proto",
			shapes: []shape{
				{"append", func(size int) encoder {
					return codecEncoder(kvproto.Codec[*wrapperspb.StringValue](),
						wrapperspb.String(textOf(size)), sameMessage)
				}},
				{"marshal", func(size int) encoder {
					return codecEncoder(codec.FromMarshaler("proto", protoMarshal, protoUnmarshal),
						wrapperspb.String(textOf(size)), sameMessage)
				}},
			},
		},
	}
}

// cell is one sub-benchmark: its name and what it runs. The benchmark builds
// its cells through a function that returns these so that the tests of the
// registered count enumerate exactly what the benchmark runs.
type cell struct {
	name string
	run  func(b *testing.B)
}

// encodeCells builds the cells of codec comparison: every encoding under both shapes at
// both sizes.
func encodeCells() []cell {
	sizes := benchSizes()
	out := make([]cell, 0, len(encodings())*len(sizes)*2)
	for _, e := range encodings() {
		for _, size := range sizes {
			for _, s := range e.shapes {
				name := "encoding=" + e.name + "/size=" + strconv.Itoa(size) + "/shape=" + s.name
				build, at := s.build, size
				out = append(out, cell{
					name: name,
					run:  func(b *testing.B) { runEncode(b, build(at)) },
				})
			}
		}
	}
	return out
}

// BenchmarkCodecEncode is codec comparison: allocations per operation with buffer reuse,
// for the two shapes of criterion 6, over three encodings at two value sizes.
func BenchmarkCodecEncode(b *testing.B) {
	for _, c := range encodeCells() {
		b.Run(c.name, c.run)
	}
}

// runEncode encodes one value into a buffer that is reused between iterations.
//
// The buffer is grown once, before the timed region, to the size the first
// encoding needed, because a cell that spent its first iterations growing a
// buffer would report the growth as the interface's cost. What is left is the
// per-operation allocation of each shape, which is the criterion.
func runEncode(b *testing.B, e encoder) {
	b.Helper()

	var buf []byte
	harness.SetupOnce(b, func() {
		var err error
		if buf, err = e.encode(nil); err != nil {
			b.Fatalf("the arm could not encode its value: %v", err)
		}
		if err = e.check(buf); err != nil {
			b.Fatalf("the arm's own encoding does not decode into its value: %v", err)
		}
		// One more encoding into the buffer, so that the capacity is the one
		// the loop will find rather than the one append happened to leave.
		if buf, err = e.encode(buf[:0]); err != nil {
			b.Fatal(err)
		}
	})

	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	for b.Loop() {
		var err error
		if buf, err = e.encode(buf[:0]); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()

	// A loop the compiler emptied, or an arm that stopped encoding, is a cell
	// reporting a smaller number for the wrong reason.
	if err := e.check(buf); err != nil {
		b.Fatalf("the encoding left by the timed region does not decode into the value: %v", err)
	}
}
