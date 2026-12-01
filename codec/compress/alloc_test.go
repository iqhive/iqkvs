package compress_test

import (
	"bytes"
	"testing"

	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/codec/compress"
)

// A codec in this library appends to the caller's buffer so that a hot loop
// encoding and storing values allocates nothing per operation, which is the
// whole of why candidate (a) of criterion 6 was chosen over a Marshal-shaped one.
//
// codec.Chain broke that for everything built on it: it encoded into a fresh
// buffer on every call and reversed into a second one, so a module over it
// published the wrapper's allocation behaviour rather than its own. This is the
// first module over Chain, so it is where that is decided, and it is decided by
// counting allocations rather than by reading a benchmark.
func TestAllocationOfAChainedEncodingIntoACallerBufferIsNone(t *testing.T) {
	if compressRaceDetector {
		t.Skip("the race detector's sync.Pool drops a quarter of what it is given, so a pooled buffer is counted as allocated; make gates runs this in the plain build")
	}
	transform, err := compress.Snappy()
	if err != nil {
		t.Fatal(err)
	}
	chained := codec.Chain(codec.Bytes(), transform)
	value := bytes.Repeat([]byte("session data, which compresses well "), 16)

	buf := make([]byte, 0, 4096)
	if allocs := testing.AllocsPerRun(200, func() {
		out, eerr := chained.Encode(buf[:0], value)
		if eerr != nil || len(out) == 0 {
			t.Fatalf("out=%d err=%v", len(out), eerr)
		}
	}); allocs > 0 {
		t.Errorf("encoding into a reused buffer allocated %v times per call", allocs)
	}

	// And what it produced still round-trips, so the buffer being reused is not
	// the buffer being wrong.
	encoded, err := chained.Encode(buf[:0], value)
	if err != nil {
		t.Fatal(err)
	}
	back, err := chained.Decode(encoded)
	if err != nil || !bytes.Equal(back, value) {
		t.Fatalf("the round trip through a reused buffer: err=%v", err)
	}
}

// Decoding is the other half. It reverses into a buffer the chain keeps, and a
// caller decoding in a loop pays for the value they asked for and nothing else.
func TestAllocationOfAChainedDecodingIsOnlyTheValue(t *testing.T) {
	if compressRaceDetector {
		t.Skip("the race detector's sync.Pool drops a quarter of what it is given, so a pooled buffer is counted as allocated; make gates runs this in the plain build")
	}
	transform, err := compress.Snappy()
	if err != nil {
		t.Fatal(err)
	}
	chained := codec.Chain(codec.Bytes(), transform)

	value := bytes.Repeat([]byte("ab"), 512)
	encoded, err := chained.Encode(nil, value)
	if err != nil {
		t.Fatal(err)
	}

	// One allocation: the value handed back, which belongs to the caller. The
	// reversal buffer is the chain's and is not one of them.
	if allocs := testing.AllocsPerRun(200, func() {
		if _, derr := chained.Decode(encoded); derr != nil {
			t.Fatal(derr)
		}
	}); allocs > 1 {
		t.Errorf("decoding allocated %v times per call, and the value itself is one", allocs)
	}
}
