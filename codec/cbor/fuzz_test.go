package cbor_test

import (
	"bytes"
	"errors"
	"reflect"
	"runtime"
	"runtime/metrics"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec/cbor"
)

// FuzzCBORRoundTrip is the round-trip target the validation requirements asks of every codec:
// whatever this package writes, it reads back as the value it was given.
func FuzzCBORRoundTrip(f *testing.F) {
	f.Add("ada", int64(3), true, []byte{1, 2, 3}, "tag")
	f.Add("", int64(0), false, []byte(nil), "")
	f.Add("日本語 🙂", int64(-1<<62), true, []byte{0xff, 0}, "\x00")

	c := cbor.Codec[record]()
	f.Fuzz(func(t *testing.T, user string, hits int64, enabled bool, raw []byte, tag string) {
		want := record{
			User:    user,
			Hits:    hits,
			Enabled: enabled,
			Raw:     raw,
			Tags:    []string{tag},
			Meta:    map[string]string{tag: user},
		}

		// The prefix is part of the property: a codec that ignores the buffer
		// it was handed passes a round trip and fails a caller.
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
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("the value came back as %+v, not %+v", got, want)
		}

		// Two encodings of one value are the same bytes, which is the canonical
		// form this package promises.
		again, err := c.Encode(nil, want)
		if err != nil {
			t.Fatalf("encoding the decoded value failed: %v", err)
		}
		if !bytes.Equal(again, encoded[len(prefix):]) {
			t.Fatalf("two encodings of one value differ")
		}
	})
}

// FuzzCBORDecodeNeverPanics is the arbitrary-bytes target. A stored value may
// have been written by anything, so the only two outcomes allowed are a value
// and an error wrapping ErrCorrupt.
//
// Each decode is also held to decodeBound, so that a decode which allocates for
// a length its input does not carry is a finding with its input rather than a
// worker that dies of it minutes later, which is how the msgpack module's
// target reported the same defect there. The library checks that a value is
// well formed before it decodes, and no input tried when this was written got
// past that, so this is the tripwire rather than the fix.
func FuzzCBORDecodeNeverPanics(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0xa1, 0x61, 'a', 0x01})
	f.Add([]byte{0xbf, 0xff})                   // an indefinite-length map
	f.Add([]byte{0xdb, 0xff, 0xff, 0xff, 0xff}) // a length no input could pay for
	f.Add([]byte("this was never CBOR"))
	f.Add([]byte{0x81, 0x81, 0x9a, 0x00, 0x01, 0x86, 0xa0}) // a nested array claiming a hundred thousand

	f.Fuzz(func(t *testing.T, src []byte) {
		bound := decodeBound(len(src))
		for _, d := range []struct {
			name   string
			decode func([]byte) error
		}{
			{"record", func(b []byte) error { _, err := cbor.Codec[record]().Decode(b); return err }},
			{"any", func(b []byte) error { _, err := cbor.Codec[any]().Decode(b); return err }},
			{"[]byte", func(b []byte) error { _, err := cbor.Codec[[]byte]().Decode(b); return err }},
			{"map[string]int", func(b []byte) error { _, err := cbor.Codec[map[string]int]().Decode(b); return err }},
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
// It is the msgpack module's bound, and for the same reasons. A decoded value
// is bigger than its encoding, and the costliest shape measured when this was
// written, maps of one pair nested thirty deep and decoded into an any, cost
// 165 bytes for each byte of input, so the per-byte term is 256. The constant
// is what a decode costs whatever its input, which for the hostile lengths
// tried when this was written was at most a few hundred bytes, and it is a
// quarter of the 64 KiB that believing the largest 16-bit string length costs
// and far below what believing a large 32-bit one does.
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
