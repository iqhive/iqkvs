package proto_test

import (
	"bytes"
	"errors"
	"runtime"
	"runtime/metrics"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/iqhive/iqkvs"
	kvproto "github.com/iqhive/iqkvs/codec/proto"
)

// FuzzProtoRoundTrip is the round-trip target the validation requirements asks of every codec.
func FuzzProtoRoundTrip(f *testing.F) {
	f.Add("ada", 3.0, true, "tag")
	f.Add("", 0.0, false, "")
	f.Add("日本語 🙂", -1.5, true, "\x00")

	c := kvproto.Codec[*structpb.Struct]()
	f.Fuzz(func(t *testing.T, user string, hits float64, enabled bool, tag string) {
		want, err := structpb.NewStruct(map[string]any{
			"user": user, "hits": hits, "enabled": enabled, tag: []any{user, nil},
		})
		if err != nil {
			t.Skip("the fields are not representable as a struct value")
		}

		prefix := []byte("prefix")
		encoded, err := c.Encode(append([]byte(nil), prefix...), want)
		if err != nil {
			t.Fatalf("encoding failed: %v", err)
		}
		if !bytes.HasPrefix(encoded, prefix) {
			t.Fatalf("the caller's bytes were overwritten")
		}

		got, err := c.Decode(encoded[len(prefix):])
		if err != nil {
			t.Fatalf("this package refused its own encoding: %v", err)
		}
		if !proto.Equal(got, want) {
			t.Fatalf("the value came back as %v, not %v", got, want)
		}
	})
}

// FuzzProtoDecodeNeverPanics is the arbitrary-bytes target. The messages are
// three shapes rather than one, because what a wire type means depends on the
// field it lands in.
//
// Each decode is also held to decodeBound, so that a decode which allocates for
// a length its input does not carry is a finding with its input rather than a
// worker that dies of it minutes later, which is how the msgpack module's
// target reported the same defect there. The library holds a length to the
// bytes after it before it allocates, and no input tried when this was written
// got past that, so this is the tripwire rather than the fix.
func FuzzProtoDecodeNeverPanics(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0x0a, 0x02, 'a', 'b'})
	f.Add([]byte{0x0a, 0xff, 0xff, 0xff, 0xff, 0x07}) // a length no input could pay for
	f.Add([]byte{0x08, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01})
	f.Add([]byte("this was never a message"))

	f.Fuzz(func(t *testing.T, src []byte) {
		bound := decodeBound(len(src))
		for _, d := range []struct {
			name   string
			decode func([]byte) error
		}{
			{"Struct", func(b []byte) error { _, err := kvproto.Codec[*structpb.Struct]().Decode(b); return err }},
			{"StringValue", func(b []byte) error { _, err := kvproto.Codec[*wrapperspb.StringValue]().Decode(b); return err }},
			{"Timestamp", func(b []byte) error { _, err := kvproto.Codec[*timestamppb.Timestamp]().Decode(b); return err }},
		} {
			var err error
			if grew, over := overBound(bound, func() { err = d.decode(src) }); over {
				t.Fatalf("decoding %d bytes as %s allocated %d bytes, over the bound of %d", len(src), d.name, grew, bound)
			}
			if err != nil && !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Fatalf("a decode failure that is not corrupt data: %v", err)
			}
		}
	})
}

// decodeBound is the most one decode of an input of n bytes may allocate.
//
// It is the msgpack module's bound. A decoded message is bigger than its
// encoding, and the costliest shape measured when this was written, a Struct
// holding a list of empty lists, cost 41 bytes for each byte of input, which
// the msgpack module's per-byte term of 256 covers with room. The constant is
// what a decode costs whatever its input, which for the hostile lengths tried
// when this was written was at most a few hundred bytes, and it is a quarter of
// the 64 KiB that believing the largest length that fits in 16 bits costs and
// far below what believing a large 32-bit one does.
func decodeBound(n int) uint64 { return 256*uint64(n) + 16<<10 }

// overBound reports whether f allocates more than bound, and how much.
//
// It measures twice because the exact measurement is expensive. runtime/metrics
// costs a fraction of a microsecond but counts a small allocation when its
// span is refilled, so its figure may include another call's allocations; a
// call it puts over the bound is run again under runtime.ReadMemStats, which
// is exact and stops the world, and that figure decides.
func overBound(bound uint64, f func()) (uint64, bool) {
	allocs := []metrics.Sample{{Name: "/gc/heap/allocs:bytes"}}
	metrics.Read(allocs)
	before := allocs[0].Value.Uint64()
	f()
	metrics.Read(allocs)
	if allocs[0].Value.Uint64()-before <= bound {
		return 0, false
	}
	var a, b runtime.MemStats
	runtime.ReadMemStats(&a)
	f()
	runtime.ReadMemStats(&b)
	grew := b.TotalAlloc - a.TotalAlloc
	return grew, grew > bound
}
