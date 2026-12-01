//go:build goexperiment.jsonv2 && go1.27

package codec_test

import (
	"bytes"
	"errors"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
)

// jsonValue is the shape the two JSON codecs are compared over.
type jsonValue struct {
	User    string            `json:"user"`
	Hits    int64             `json:"hits"`
	Tags    []string          `json:"tags"`
	Meta    map[string]string `json:"meta"`
	Enabled bool              `json:"enabled"`
}

func TestJSONv2RoundTrips(t *testing.T) {
	c := codec.JSONv2[jsonValue]()
	for name, want := range map[string]jsonValue{
		"zero":              {},
		"typical":           {User: "ada", Hits: 3, Tags: []string{"a", "b"}, Meta: map[string]string{"k": "v"}, Enabled: true},
		"empty collections": {Tags: []string{}, Meta: map[string]string{}},
		"unicode":           {User: "日本語 emoji 🙂"},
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
			if got.User != want.User || got.Hits != want.Hits || got.Enabled != want.Enabled ||
				len(got.Tags) != len(want.Tags) || len(got.Meta) != len(want.Meta) {
				t.Errorf("the value came back as %+v", got)
			}
		})
	}
}

// TestJSONv2AgreesWithJSONWhereNothingIsNil is half of the claim a caller cares
// about most: the two encodings are the same bytes for the values most programs
// store, so the differences the documentation lists are the whole list.
func TestJSONv2AgreesWithJSONWhereNothingIsNil(t *testing.T) {
	v1, v2 := codec.JSON[jsonValue](), codec.JSONv2[jsonValue]()
	for name, v := range map[string]jsonValue{
		"empty collections": {Tags: []string{}, Meta: map[string]string{}},
		"typical":           {User: "ada", Hits: 3, Tags: []string{"a", "b"}, Meta: map[string]string{"k": "v"}, Enabled: true},
		"unicode":           {User: "日本語 emoji 🙂", Tags: []string{}, Meta: map[string]string{}},
		"escapes":           {User: "quote \" backslash \\ newline \n", Tags: []string{}, Meta: map[string]string{}},
	} {
		t.Run(name, func(t *testing.T) {
			first, err := v1.Encode(nil, v)
			if err != nil {
				t.Fatal(err)
			}
			second, err := v2.Encode(nil, v)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(first, second) {
				t.Errorf("the two codecs disagree:\n v1: %s\n v2: %s", first, second)
			}
		})
	}
}

// TestJSONv2WritesAnEmptyCollectionWhereJSONWritesNull is the other half, and
// the difference the documentation calls the one most likely to change what a
// program does. A value stored as nil comes back empty.
func TestJSONv2WritesAnEmptyCollectionWhereJSONWritesNull(t *testing.T) {
	v := jsonValue{User: "ada"} // Tags and Meta are nil

	first, err := codec.JSON[jsonValue]().Encode(nil, v)
	if err != nil {
		t.Fatal(err)
	}
	second, err := codec.JSONv2[jsonValue]().Encode(nil, v)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(first, []byte(`"tags":null`)) {
		t.Errorf("the v1 codec wrote %s, so this is not the difference the documentation claims", first)
	}
	if !bytes.Contains(second, []byte(`"tags":[]`)) || !bytes.Contains(second, []byte(`"meta":{}`)) {
		t.Errorf("this codec wrote %s", second)
	}

	got, err := codec.JSONv2[jsonValue]().Decode(second)
	if err != nil {
		t.Fatal(err)
	}
	if got.Tags == nil || got.Meta == nil {
		t.Errorf("a nil collection came back nil, so the round trip does not lose it after all: %+v", got)
	}
}

// TestJSONv2RefusesWhatJSONResolves pins the difference the documentation calls
// a migration rather than a swap. Each of these is a value the v1 codec reads
// and this one does not.
func TestJSONv2RefusesWhatJSONResolves(t *testing.T) {
	for name, src := range map[string][]byte{
		"a duplicate object name": []byte(`{"user":"ada","user":"bob"}`),
		"invalid UTF-8":           append(append([]byte(`{"user":"`), 0xff), []byte(`"}`)...),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := codec.JSON[jsonValue]().Decode(src); err != nil {
				t.Fatalf("the v1 codec refused it too, so this is not a difference: %v", err)
			}
			if _, err := codec.JSONv2[jsonValue]().Decode(src); !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("decoded with err=%v", err)
			}
		})
	}
}

// TestJSONv2RefusesToWriteWhatJSONSilentlyChanges is the same difference on the
// other side of the round trip, and the one that costs a caller a value rather
// than a read: JSON writes a string that is not valid UTF-8 with each bad byte
// replaced, and this refuses to write it at all.
func TestJSONv2RefusesToWriteWhatJSONSilentlyChanges(t *testing.T) {
	v := jsonValue{User: "\xff\xfe"}

	written, err := codec.JSON[jsonValue]().Encode(nil, v)
	if err != nil {
		t.Fatalf("the v1 codec refused it too, so this is not a difference: %v", err)
	}
	if bytes.Contains(written, []byte("\xff")) {
		t.Errorf("the v1 codec wrote the bytes unchanged, so this is not the difference the documentation claims")
	}

	prefix := []byte("keep me")
	got, err := codec.JSONv2[jsonValue]().Encode(append([]byte(nil), prefix...), v)
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("this codec wrote it with err=%v", err)
	}
	if !bytes.Equal(got, prefix) {
		t.Errorf("the caller's buffer came back as %q", got)
	}
}

// TestJSONv2LeavesTheBufferAsItWasWhenItRefusesPartWayThrough is
// [TestAnEncodingThatFailsLeavesTheBufferAsItWas] for this codec, which
// encodes into the caller's buffer as it goes: a value it refuses only after
// writing sixty-four kibibytes of it must still leave that buffer as it was.
func TestJSONv2LeavesTheBufferAsItWasWhenItRefusesPartWayThrough(t *testing.T) {
	type refusedLate struct {
		Written []string
		Refused string
	}
	v := refusedLate{Written: []string{strings.Repeat("x", 64<<10)}, Refused: "\xff"}
	got, err := codec.JSONv2[refusedLate]().Encode([]byte("kept"), v)
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("the encoding returned %d bytes and err=%v, want a refusal", len(got), err)
	}
	if string(got) != "kept" {
		t.Errorf("the buffer came back as %d bytes, want the %q it was given", len(got), "kept")
	}
}

// TestJSONv2MatchesNamesExactly is the third difference the documentation
// lists, and the one a caller is least likely to expect.
func TestJSONv2MatchesNamesExactly(t *testing.T) {
	src := []byte(`{"USER":"ada"}`)

	loose, err := codec.JSON[jsonValue]().Decode(src)
	if err != nil {
		t.Fatal(err)
	}
	strict, err := codec.JSONv2[jsonValue]().Decode(src)
	if err != nil {
		t.Fatal(err)
	}
	if loose.User != "ada" {
		t.Errorf("the v1 codec read %q, so this is not the difference the documentation claims", loose.User)
	}
	if strict.User != "" {
		t.Errorf("this codec matched a name that differs in case: %q", strict.User)
	}
}

func TestJSONv2DecodingRefusesWhatItCannotRead(t *testing.T) {
	for name, src := range map[string][]byte{
		"empty":      {},
		"truncated":  []byte(`{"user":`),
		"text":       []byte("this was never JSON"),
		"a number":   []byte(`3`),
		"an array":   []byte(`["user"]`),
		"a trailing": []byte(`{} {}`),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := codec.JSONv2[jsonValue]().Decode(src); !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("decoded with err=%v", err)
			}
		})
	}
}

func TestJSONv2EncodingAppendsToTheCallersBuffer(t *testing.T) {
	prefix := []byte("keep me")
	encoded, err := codec.JSONv2[jsonValue]().Encode(append([]byte(nil), prefix...), jsonValue{User: "ada"})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(encoded, prefix) {
		t.Fatalf("the caller's bytes were overwritten: %q", encoded)
	}
}

// TestAllocationOfAJSONv2EncodingDoesNotGrowWithTheValue holds this codec to
// the same standard as the ones in the modules: what the encoder costs per call
// is a fixed handful of bytes, and what it must not cost is the value.
//
// Bytes rather than a count of allocations, because the question is whether the
// encoding lands in the caller's buffer and a count does not answer it: an
// encoder that marshals into a fresh slice and copies may allocate the same
// number of times and a value's worth more bytes each time.
func TestAllocationOfAJSONv2EncodingDoesNotGrowWithTheValue(t *testing.T) {
	const grown = 4096

	if codecRaceDetector {
		t.Skip("under the race detector the bytes charged to an operation are the detector's bookkeeping " +
			"as much as the program's; make gates runs this in a plain build")
	}

	// The encoder's buffer is pooled, and a pool is emptied by the collector,
	// so a measurement this short would otherwise report a collection that
	// happened to land inside it. What the pool is for is the steady state.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))

	c := codec.JSONv2[jsonValue]()
	v := jsonValue{User: "ada", Hits: 3, Tags: []string{"a", "b"}, Meta: map[string]string{"k": "v"}}
	buf := make([]byte, 0, 4*grown)
	encode := func() {
		var err error
		if buf, err = c.Encode(buf[:0], v); err != nil {
			t.Fatal(err)
		}
	}

	encode()
	small := allocatedBytes(200, encode)

	v.User = string(bytes.Repeat([]byte("x"), grown))
	encode()
	large := allocatedBytes(200, encode)

	if large-small > grown/4 {
		t.Errorf("a value %d bytes larger cost %.0f more bytes per encode, %.0f against %.0f: the encoding is not going into the caller's buffer",
			grown, large-small, large, small)
	}
	t.Logf("bytes allocated per encode: %.0f for the small value, %.0f for the one %d bytes larger", small, large, grown)
}

// allocatedBytes reports the heap bytes one call of f allocates, averaged over
// runs of it.
func allocatedBytes(runs int, f func()) float64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for range runs {
		f()
	}
	runtime.ReadMemStats(&after)
	return float64(after.TotalAlloc-before.TotalAlloc) / float64(runs)
}

// TestJSONv2IsNotAnIdentityCodec is the claim the codec contract attaches consequences
// to, so it is tested rather than assumed.
func TestJSONv2IsNotAnIdentityCodec(t *testing.T) {
	if _, ok := any(codec.JSONv2[[]byte]()).(iqkvs.IdentityCodec); ok {
		t.Fatal("this codec claims to pass bytes through unchanged")
	}
}
