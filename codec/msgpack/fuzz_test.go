package msgpack_test

import (
	"bytes"
	"errors"
	"reflect"
	"runtime/metrics"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec/msgpack"
)

// FuzzMsgpackRoundTrip is the round-trip target the validation requirements asks of every
// codec, and here it is also the other half of the input check: a guard that
// refuses a hostile value is worth nothing if it refuses an honest one, so
// every encoding this package produces is fed back through it.
//
// The second value is a slice of elements whose strings the library interns,
// up to 399 of them, and a repeat of one, which the library writes as a
// reference to the first: a byte-sized index up to 255, which the input check
// once refused from 128 to 223, and two bytes past that.
func FuzzMsgpackRoundTrip(f *testing.F) {
	f.Add("ada", int64(3), true, []byte{1, 2, 3}, "tag", uint16(0), uint16(0))
	f.Add("", int64(0), false, []byte(nil), "", uint16(1), uint16(0))
	f.Add("日本語 🙂", int64(-1<<62), true, []byte{0xff, 0}, "\x00", uint16(300), uint16(222))
	f.Add("", int64(0), false, []byte(nil), "x", uint16(129), uint16(128))

	c := msgpack.Codec[record]()
	interned := msgpack.Codec[[]named]()
	f.Fuzz(func(t *testing.T, user string, hits int64, enabled bool, raw []byte, tag string, distinct, repeat uint16) {
		want := record{
			User:    user,
			Hits:    hits,
			Enabled: enabled,
			Raw:     raw,
			Tags:    []string{tag},
			Meta:    map[string]string{tag: user},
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
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("the value came back as %+v, not %+v", got, want)
		}

		n := int(distinct % 400)
		names := make([]named, 0, n+1)
		for i := range n {
			names = append(names, named{Name: "n" + strconv.Itoa(i) + "-" + tag})
		}
		if n > 0 {
			again := names[int(repeat)%n].Name
			names = append(names, named{Name: again, Any: again})
		}
		encoded, err = interned.Encode(nil, names)
		if err != nil {
			t.Fatalf("encoding %d interned strings failed: %v", n, err)
		}
		back, err := interned.Decode(encoded)
		if err != nil {
			t.Fatalf("this package refused its own encoding of %d interned strings and a repeat of one: %v", n, err)
		}
		if !reflect.DeepEqual(back, names) {
			t.Fatalf("%d interned strings and a repeat of one came back as a different value", n)
		}
	})
}

// FuzzMsgpackDecodeNeverPanics is the arbitrary-bytes target, and the one this
// package's input check is aimed at: a value out of a store announces how much
// it holds, and the announcement is the attack.
//
// Every decode is also measured against decodeBound, and one found to allocate
// past it fails the target with the input that did it. Without that, a decode
// that allocates for a length its input does not carry passes, because it
// neither panics nor returns the wrong error. What the campaign saw of one was
// a worker that died, "fuzzing process hung or terminated unexpectedly",
// minutes after the inputs that started it: each of them grew a pooled buffer
// by a megabyte that the next one inherited, until the worker ran at twenty
// executions a second in gigabytes and died, and the input it saved, the one it
// held then, replayed clean on its own, because one decode of it fits in memory
// and the damage was the sum. A bound on each decode makes the first input over
// it the finding.
//
// The measurement is two-stage because the exact one is expensive.
// runtime/metrics costs a fraction of a microsecond, but it counts a small
// allocation when its span is refilled rather than when it happens, so it can
// charge one decode for another's allocations by up to a span per size class.
// runtime.ReadMemStats is exact and stops the world, about twenty microseconds
// a call when this was written, which around every decode would have made an
// execution about four times as long. So the cheap figure decides whether to
// look, and a decode it puts over the bound is run again under the exact one,
// which decides. The library's pools are emptied before that second decode,
// because the first may have left its decoder in a pool with a buffer grown to
// a length it believed, and the second would read into that buffer and
// allocate nothing for the claim.
//
// What the cheap figure can miss is an overrun smaller than its lag, a few
// spans, and a claim that a buffer an earlier input left in the library's pools
// was already big enough for. The second shows when the input runs while the
// pools hold no buffer that big; TestADecodeAllocatesNoMoreThanItsInputPaysFor
// empties them before every decode it measures.
//
// Nor can the target see state that one decode leaves in the library's pools
// for the decodes after it. The confirming decode starts from empty pools,
// which drops whatever an earlier decode left there, and none of the types it
// reads holds a RawMessage or a type with an UnmarshalMsgpack method, which are
// what the library records bytes for.
// TestAllocationAfterAFailedDecodeIsWhatItWasBefore covers the one such state
// this package knows of, a decoder left recording by a decode that failed.
func FuzzMsgpackDecodeNeverPanics(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0x81, 0xa1, 'a', 0x01})
	f.Add([]byte{0xdd, 0xff, 0xff, 0xff, 0xff}) // an array no input could pay for
	f.Add([]byte{0xdf, 0xff, 0xff, 0xff, 0xff}) // a map, likewise
	f.Add([]byte{0xc1})                         // the reserved byte
	f.Add([]byte("this was never MessagePack"))
	// A map of one pair read out of an extension's payload, its value a string
	// that claims 65,535 bytes, which a buffer in the library's pools can
	// already hold: it comes ahead of the next, which, believed, would leave
	// one there.
	f.Add([]byte{0xc7, 0x05, 0x01, 0x81, 0xa0, 0xda, 0xff, 0xff})
	// The same with a string that claims four gigabytes: the shape the
	// campaign found.
	f.Add([]byte{0xc7, 0x07, 0x01, 0x81, 0xa0, 0xdb, 0xff, 0xff, 0xff, 0xff})
	// The same in an ext16, whose payload the check records under a header of
	// its own.
	f.Add([]byte{0xc8, 0x00, 0x07, 0x01, 0x81, 0xa0, 0xdb, 0xff, 0xff, 0xff, 0xff})
	// record's map field read out of a fixext2's payload: a map16 whose length
	// is the payload's second byte and the code of the key after it.
	f.Add([]byte{0x82, 0xa4, 'm', 'e', 't', 'a', 0xd5, 0x01, 0xde, 0xff, 0xa0, 0xc0})
	// record's map field read out of an interned string's index, which the
	// reader hands over whatever it is: a map16's code, whose length would be
	// the key after it and that key's first byte.
	f.Add([]byte{0x82, 0xa4, 'm', 'e', 't', 'a', 0xd4, 0x80, 0xde, 0xa2, 'k', 'v', 0xc0})

	f.Fuzz(func(t *testing.T, src []byte) {
		allocs := []metrics.Sample{{Name: "/gc/heap/allocs:bytes"}}
		heap := func() uint64 {
			metrics.Read(allocs)
			return allocs[0].Value.Uint64()
		}
		bound := decodeBound(len(src))

		// map[string]any is here, beside the four types the target began with,
		// because a map is where the library reads into an extension's payload,
		// and record's one map field is the only other way in. map[any]any is
		// here because its keys are read as anything, which is where the
		// library panicked on a key no Go map can hold.
		for _, d := range []decoder{
			decoderOf[record]("record"),
			decoderOf[any]("any"),
			decoderOf[[]byte]("[]byte"),
			decoderOf[[]int64]("[]int64"),
			decoderOf[map[string]any]("map[string]any"),
			decoderOf[map[any]any]("map[any]any"),
		} {
			var err error
			before := heap()
			err = d.decode(src)
			if heap()-before > bound {
				emptyPools()
				if grew := allocatedBy(func() { err = d.decode(src) }); grew > bound {
					t.Fatalf("decoding %d bytes as %s allocated %d bytes, over the bound of %d",
						len(src), d.name, grew, bound)
				}
			}
			if err != nil && !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Fatalf("a decode failure that is not corrupt data: %v", err)
			}
		}

		// A value this package accepted is a value it can write again and
		// accept again. That is what stops the check and the decoder from
		// drifting apart: anything one of them will read, both of them will.
		v, err := msgpack.Codec[any]().Decode(src)
		if err != nil {
			return
		}
		encoded, err := msgpack.Codec[any]().Encode(nil, v)
		if err != nil {
			t.Fatalf("a value this package decoded could not be encoded: %v", err)
		}
		if _, err := msgpack.Codec[any]().Decode(encoded); err != nil {
			t.Fatalf("a value this package encoded could not be decoded: %v", err)
		}
	})
}
