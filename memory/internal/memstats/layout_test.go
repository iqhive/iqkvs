package memstats

import (
	"runtime"
	"testing"
	"unsafe"
)

// The stripes exist for exactly one reason: two processors counting at the same
// moment must write to different cache lines. If a stripe is not a whole number
// of lines then neighbouring stripes share one, and every increment moves that
// line between cores, which is the contention striping was added to remove. The
// failure is silent and shows up only as a benchmark that does not scale, so it
// is pinned here instead.
func TestStripeOccupiesWholeCacheLines(t *testing.T) {
	size := unsafe.Sizeof(stripe{})
	if size%cacheLine != 0 {
		t.Errorf("a stripe is %d bytes, which is not a multiple of %d: two stripes will share a line",
			size, cacheLine)
	}
	if size != cacheLine {
		t.Errorf("a stripe is %d bytes; %d counters fit in one %d-byte line, so growing past it should be a deliberate decision",
			size, stripeWords, cacheLine)
	}
}

// The counters must sit in the line the padding reserves, in the order the
// padding arithmetic assumes. A field reordered or inserted here changes the
// offsets, and this test says so before a benchmark has to.
func TestStripeFieldOffsets(t *testing.T) {
	var s stripe
	for _, c := range []struct {
		name string
		off  uintptr
		want uintptr
	}{
		{"hits", unsafe.Offsetof(s.hits), 0},
		{"misses", unsafe.Offsetof(s.misses), 8},
		{"batches", unsafe.Offsetof(s.batches), 16},
		{"batchKeys", unsafe.Offsetof(s.batchKeys), 24},
	} {
		if c.off != c.want {
			t.Errorf("%s is at offset %d, want %d", c.name, c.off, c.want)
		}
		if c.off/cacheLine != 0 {
			t.Errorf("%s at offset %d has left the stripe's first cache line", c.name, c.off)
		}
	}
	if stripeWords != 4 {
		t.Errorf("stripeWords is %d and the four offsets above are what the padding is computed from", stripeWords)
	}

	// An atomic 64-bit counter must be 8-byte aligned to be atomic at all on a
	// 32-bit platform, and atomic.Uint64 carries the alignment marker that
	// guarantees it. Asserting it here means a change of counter type that
	// dropped the guarantee would fail a test rather than misbehave on one
	// architecture.
	if got := unsafe.Alignof(s.hits); got < 8 {
		t.Errorf("a counter is aligned to %d bytes, which is not enough for a 64-bit atomic", got)
	}
}

// Padding a stripe is pointless if the array of stripes does not itself start on
// a cache line, because then every stripe straddles two lines and neighbours
// share both. The allocator gives this for free only because the array is a
// power-of-two count of 64-byte stripes and therefore lands in a size class that
// is a multiple of a line; this test is what notices if that stops being true.
func TestStripeArrayIsCacheLineAligned(t *testing.T) {
	for _, n := range []int{0, 1, 2, 8, 64, 1024} {
		e := NewExact(Config{Stripes: n})
		for i := range e.stripes {
			addr := uintptr(unsafe.Pointer(&e.stripes[i]))
			if addr%cacheLine != 0 {
				t.Fatalf("stripes=%d: stripe %d starts at %#x, which is not on a %d-byte boundary",
					n, i, addr, cacheLine)
			}
		}
	}
}

// The stripe index is masked rather than divided, which is only correct when the
// count is a power of two. A count that was not would fold high stripes onto low
// ones and quietly halve the striping.
func TestStripeCountIsAPowerOfTwo(t *testing.T) {
	for _, n := range []int{0, 1, 2, 3, 5, 17, 64, 1000} {
		e := NewExact(Config{Stripes: n})
		got := e.Stripes()
		if got&(got-1) != 0 || got < 1 {
			t.Errorf("stripes=%d gave %d stripes, which is not a power of two", n, got)
		}
		if got > maxStripes {
			t.Errorf("stripes=%d gave %d stripes, above the cap of %d", n, got, maxStripes)
		}
		if uint64(got-1) != e.mask {
			t.Errorf("stripes=%d: mask %#x does not select %d stripes", n, e.mask, got)
		}
	}

	// Zero means one per processor, which is the whole intent of "per-processor
	// striped": fewer stripes than processors guarantees sharing.
	want := min(runtime.GOMAXPROCS(0), maxStripes)
	if got := NewExact(Config{}).Stripes(); got < want {
		t.Errorf("the default gave %d stripes on a %d-processor machine", got, want)
	}
}
