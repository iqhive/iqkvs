package proto_test

import (
	"bytes"
	"errors"
	"runtime"
	"strconv"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/iqhive/iqkvs"
	kvproto "github.com/iqhive/iqkvs/codec/proto"
	"github.com/iqhive/iqkvs/memory"
)

// The messages here are the well-known types, which are generated from the
// schemas the protocol buffer runtime ships. They stand in for a caller's own
// generated types and save this module a code generator it would otherwise need
// only for its tests.

func record(t *testing.T, fields map[string]any) *structpb.Struct {
	t.Helper()
	s, err := structpb.NewStruct(fields)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestEncodingRefusesAMessageNestedPastTheRecursionLimit is a value this
// package wrote and refused. The library reads messages nested at most 10,000
// deep, without counting map-entry wrappers, and writes them nested as deep as
// they are, so a deeper message was stored and then refused on every read.
// Encode now refuses one as an invalid argument, and at every depth near the
// limit it refuses exactly what the library would not read: two chains, one of
// lists and one of maps, whose levels count differently.
func TestEncodingRefusesAMessageNestedPastTheRecursionLimit(t *testing.T) {
	// A Value holding a list holding the Value before: two levels a link.
	lists := func(n int) *structpb.Value {
		v := structpb.NewNumberValue(1)
		for range n {
			v = structpb.NewListValue(&structpb.ListValue{Values: []*structpb.Value{v}})
		}
		return v
	}
	// A Value holding a struct holding a map entry holding the Value before:
	// two decoder levels a link in the pinned runtime.
	maps := func(n int) *structpb.Value {
		v := structpb.NewNumberValue(1)
		for range n {
			v = structpb.NewStructValue(&structpb.Struct{Fields: map[string]*structpb.Value{"k": v}})
		}
		return v
	}

	c := kvproto.Codec[*structpb.Value]()
	for name, chain := range map[string]struct {
		build    func(int) *structpb.Value
		from, to int
	}{
		"lists": {lists, 4_997, 5_002},
		"maps":  {maps, 4_997, 5_002},
	} {
		for n := chain.from; n <= chain.to; n++ {
			v := chain.build(n)
			raw, err := proto.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			readable := proto.Unmarshal(raw, &structpb.Value{}) == nil

			kept := []byte("kept")
			out, err := c.Encode(kept, v)
			switch {
			case readable && err != nil:
				t.Errorf("%s: %d links, which the library reads, were refused: %v", name, n, err)
			case !readable && !errors.Is(err, iqkvs.ErrInvalidArgument):
				t.Errorf("%s: %d links, which the library does not read, were written with err=%v", name, n, err)
			case !readable && !bytes.Equal(out, kept):
				t.Errorf("%s: the refused Encode returned %d bytes where it was given %d", name, len(out), len(kept))
			}
		}
	}
}

func TestValuesRoundTrip(t *testing.T) {
	c := kvproto.Codec[*structpb.Struct]()
	for name, want := range map[string]*structpb.Struct{
		"empty":    {},
		"typical":  record(t, map[string]any{"user": "ada", "hits": 3.0, "enabled": true}),
		"nested":   record(t, map[string]any{"a": map[string]any{"b": []any{1.0, "two", nil}}}),
		"unicode":  record(t, map[string]any{"日本語": "\u0000 emoji 🙂"}),
		"one long": record(t, map[string]any{"x": string(bytes.Repeat([]byte("x"), 70000))}),
	} {
		t.Run(name, func(t *testing.T) {
			encoded, err := c.Encode(nil, want)
			if err != nil {
				t.Fatal(err)
			}
			got, err := c.Decode(encoded)
			if err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(got, want) {
				t.Errorf("the value came back as %v", got)
			}
		})
	}
}

// TestOtherMessageTypesRoundTrip is the same question asked of the shapes a
// struct does not reach: a scalar wrapper, a timestamp, and a message whose
// encoding is empty.
func TestOtherMessageTypesRoundTrip(t *testing.T) {
	t.Run("wrapper", func(t *testing.T) {
		c := kvproto.Codec[*wrapperspb.StringValue]()
		encoded, err := c.Encode(nil, wrapperspb.String("ada"))
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.Decode(encoded)
		if err != nil {
			t.Fatal(err)
		}
		if got.GetValue() != "ada" {
			t.Errorf("the value came back as %q", got.GetValue())
		}
	})

	t.Run("timestamp", func(t *testing.T) {
		c := kvproto.Codec[*timestamppb.Timestamp]()
		want := &timestamppb.Timestamp{Seconds: 1758240000, Nanos: 7}
		encoded, err := c.Encode(nil, want)
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.Decode(encoded)
		if err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(got, want) {
			t.Errorf("the value came back as %v", got)
		}
	})

	t.Run("a message that encodes to nothing", func(t *testing.T) {
		c := kvproto.Codec[*wrapperspb.StringValue]()
		encoded, err := c.Encode(nil, &wrapperspb.StringValue{})
		if err != nil {
			t.Fatal(err)
		}
		if len(encoded) != 0 {
			t.Fatalf("the empty message encoded to %x", encoded)
		}
		got, err := c.Decode(encoded)
		if err != nil {
			t.Fatal(err)
		}
		if got == nil {
			t.Fatal("an empty encoding decoded to a nil message, which a caller cannot tell from a miss")
		}
	})
}

func TestEncodingAppendsToTheCallersBuffer(t *testing.T) {
	c := kvproto.Codec[*wrapperspb.StringValue]()
	prefix := []byte("keep me")
	encoded, err := c.Encode(append([]byte(nil), prefix...), wrapperspb.String("ada"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(encoded, prefix) {
		t.Fatalf("the caller's bytes were overwritten: %q", encoded)
	}
	got, err := c.Decode(encoded[len(prefix):])
	if err != nil {
		t.Fatal(err)
	}
	if got.GetValue() != "ada" {
		t.Errorf("the value after the prefix decoded as %q", got.GetValue())
	}
}

// TestAllocationOfAnEncodingIsNone is the strongest form of
// this module's side of criterion 6: the protocol buffer runtime appends into a
// caller's buffer, so a re-used buffer makes encoding free of the heap.
func TestAllocationOfAnEncodingIsNone(t *testing.T) {
	c := kvproto.Codec[*wrapperspb.StringValue]()
	v := wrapperspb.String("a session identifier of a realistic length")

	buf := make([]byte, 0, 4096)
	allocs := testing.AllocsPerRun(200, func() {
		var err error
		buf, err = c.Encode(buf[:0], v)
		if err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Errorf("encoding into a buffer with room allocated %.0f times", allocs)
	}
}

// TestMarshallingIsDeterministic pins what Encode's documentation promises and
// the package documentation bounds: one build, one message, the same bytes,
// including for the map field a struct is built on.
func TestMarshallingIsDeterministic(t *testing.T) {
	fields := map[string]any{}
	for i := range 40 {
		fields[strconv.Itoa(i)] = float64(i)
	}
	c := kvproto.Codec[*structpb.Struct]()

	want, err := c.Encode(nil, record(t, fields))
	if err != nil {
		t.Fatal(err)
	}
	for range 20 {
		got, err := c.Encode(nil, record(t, fields))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("two encodings of one message differ at byte %d", firstDifference(got, want))
		}
	}
}

func firstDifference(a, b []byte) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return i
		}
	}
	return min(len(a), len(b))
}

func TestDecodingRefusesWhatItCannotRead(t *testing.T) {
	c := kvproto.Codec[*structpb.Struct]()
	for name, src := range map[string][]byte{
		"a truncated field":       {0x0a, 0x05, 'a', 'b'},
		"a field number of zero":  {0x00, 0x01},
		"a wire type that is not": {0x0f},
		"text":                    []byte("this was never a message"),
		"a length past the end":   {0x0a, 0xff, 0xff, 0xff, 0x7f},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := c.Decode(src); !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("decoded with err=%v", err)
			}
		})
	}
}

// TestALengthIsCheckedAgainstTheInput is the claim the package documentation
// makes about this encoding, held to a measurement rather than to the library's
// reputation: a handful of bytes announcing two gigabytes allocates nothing.
func TestALengthIsCheckedAgainstTheInput(t *testing.T) {
	c := kvproto.Codec[*structpb.Struct]()
	claims := map[string][]byte{
		"a field of two gigabytes":  {0x0a, 0xff, 0xff, 0xff, 0xff, 0x07},
		"a nested pair of claims":   {0x0a, 0x06, 0x0a, 0xff, 0xff, 0xff, 0x7f},
		"a repeated field far past": {0x12, 0xff, 0xff, 0xff, 0x7f},
	}

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for name, src := range claims {
		if _, err := c.Decode(src); !errors.Is(err, iqkvs.ErrCorrupt) {
			t.Errorf("%s decoded with err=%v", name, err)
		}
	}
	runtime.ReadMemStats(&after)

	if grew := after.TotalAlloc - before.TotalAlloc; grew > 1<<20 {
		t.Errorf("refusing %d values that announce more than they carry allocated %d bytes", len(claims), grew)
	}
}

// TestTheInterfaceIsRefusedAtConstruction holds the panic the package
// documentation promises, which is the only way a caller learns at once rather
// than at the first read.
func TestTheInterfaceIsRefusedAtConstruction(t *testing.T) {
	defer func() {
		switch r := recover().(type) {
		case nil:
			t.Error("the interface was accepted as a message type")
		case string:
			if !bytes.Contains([]byte(r), []byte("generated message type")) {
				t.Errorf("the panic says %q, which does not say what to pass instead", r)
			}
		default:
			t.Errorf("the panic carries %T", r)
		}
	}()
	kvproto.Codec[proto.Message]()
}

// TestThisIsNotAnIdentityCodec is the claim the codec contract attaches consequences to,
// so it is tested rather than assumed.
func TestThisIsNotAnIdentityCodec(t *testing.T) {
	if _, ok := any(kvproto.Codec[*structpb.Struct]()).(iqkvs.IdentityCodec); ok {
		t.Fatal("this codec claims to pass bytes through unchanged")
	}

	store := memory.NewReadMostly(memory.Config{})
	defer func() {
		if err := iqkvs.Close(store); err != nil {
			t.Error(err)
		}
	}()

	under := store.Descriptor().Capabilities
	typed := iqkvs.Typed(store, kvproto.Codec[*structpb.Struct]()).Descriptor().Capabilities
	for _, c := range []struct {
		name string
		cap  iqkvs.Capability
	}{
		{"counters", iqkvs.CapCounter},
		{"value compare-and-swap", iqkvs.CapValueCAS},
		{"borrowed reads", iqkvs.CapView},
		{"images", iqkvs.CapImage},
	} {
		if under.Has(c.cap) && typed.Has(c.cap) {
			t.Errorf("a store typed over this still claims %s", c.name)
		}
	}
}

// TestAStringThatIsNotUTF8IsRefused records where this encoding sits on the
// question the three modules answer differently. A protocol buffer string field
// is defined as UTF-8 and the runtime enforces it, so a value carrying anything
// else is refused at the write rather than stored and puzzled over later.
func TestAStringThatIsNotUTF8IsRefused(t *testing.T) {
	prefix := []byte("keep me")
	got, err := kvproto.Codec[*wrapperspb.StringValue]().Encode(prefix, wrapperspb.String("\xff\xfe"))
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("encoding gave err=%v", err)
	}
	if !bytes.Equal(got, prefix) {
		t.Errorf("the caller's buffer came back as %q", got)
	}
}
