package arena

import (
	"bytes"
	"errors"
	"strconv"
	"strings"
	"testing"
	"unsafe"

	"github.com/iqhive/iqkvs"
)

// A reference is a packed pair of numbers, and the pack must be exactly
// reversible for every value either field can hold. If it were not, an entry
// would resolve to bytes next to the ones it was given, which is a corruption
// no test of the table above it would attribute to this line.
func TestRefRoundTripsEveryEncodableOffsetAndLength(t *testing.T) {
	cases := []struct {
		offset uint64
		length int
	}{
		{0, 0},
		{1, 0},
		{1, 1},
		{2, MaxLen},
		{MaxOffset, 0},
		{MaxOffset, MaxLen},
		{1 << 39, 1 << 23},
		{123456789, 65535},
	}
	for _, c := range cases {
		ref, err := NewRef(c.offset, c.length)
		if err != nil {
			t.Fatalf("NewRef(%d, %d): %v", c.offset, c.length, err)
		}
		if got := ref.Offset(); got != c.offset {
			t.Errorf("NewRef(%d, %d).Offset() = %d", c.offset, c.length, got)
		}
		if got := ref.Len(); got != c.length {
			t.Errorf("NewRef(%d, %d).Len() = %d", c.offset, c.length, got)
		}
	}
}

// The sentinel is the only encoding that must not name a value, so the packing
// has to produce it for offset zero length zero and for nothing else.
func TestOnlyOffsetZeroLengthZeroIsTheSentinel(t *testing.T) {
	zero, err := NewRef(0, 0)
	if err != nil {
		t.Fatalf("NewRef(0, 0): %v", err)
	}
	if !zero.IsZero() {
		t.Error("offset 0 length 0 did not pack to the sentinel")
	}
	for _, c := range []struct {
		offset uint64
		length int
	}{{0, 1}, {1, 0}, {MaxOffset, MaxLen}} {
		ref, err := NewRef(c.offset, c.length)
		if err != nil {
			t.Fatalf("NewRef(%d, %d): %v", c.offset, c.length, err)
		}
		if ref.IsZero() {
			t.Errorf("NewRef(%d, %d) packed to the sentinel", c.offset, c.length)
		}
	}
}

// An offset or a length that does not fit must fail at the moment of packing.
// A truncated reference is indistinguishable from a valid one, so it would be
// discovered as wrong data returned by a read, arbitrarily far from the append
// that caused it.
func TestNewRefRefusesWhatItCannotEncode(t *testing.T) {
	cases := []struct {
		name   string
		offset uint64
		length int
		want   error
	}{
		{"offset one past the addressable range", MaxOffset + 1, 0, iqkvs.ErrCapacity},
		{"a very large offset", 1 << 63, 1, iqkvs.ErrCapacity},
		{"length one past the encodable range", 0, MaxLen + 1, iqkvs.ErrValueTooLarge},
		{"a negative length", 1, -1, iqkvs.ErrValueTooLarge},
	}
	for _, c := range cases {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				ref, err := NewRef(c.offset, c.length)
				if err == nil {
					t.Fatalf("NewRef(%d, %d) = %#016x, want an error", c.offset, c.length, uint64(ref))
				}
				if !errors.Is(err, c.want) {
					t.Errorf("error is %v, want one wrapping %v", err, c.want)
				}
				if ref != 0 {
					t.Errorf("a refused NewRef returned %#016x; a caller ignoring the error must not get a usable reference", uint64(ref))
				}
			})
		}
	}
}

// The padding byte is the entire guarantee that the sentinel cannot collide
// with a real value. If a builder ever handed back the zero reference, an entry
// holding it would read as absent and the value would be lost.
func TestBuilderNeverReturnsTheSentinel(t *testing.T) {
	b := NewBuilder(0)
	first, err := b.Append(nil)
	if err != nil {
		t.Fatalf("Append(nil): %v", err)
	}
	if first.IsZero() {
		t.Fatal("the first append, of an empty value, returned the sentinel")
	}
	if first.Offset() != 1 {
		t.Errorf("the first value starts at offset %d, want 1: the padding byte is missing", first.Offset())
	}

	for remaining := 100; remaining > 0; remaining-- {

		ref, err := b.Append([]byte{})
		if err != nil {
			t.Fatalf("Append: %v", err)
		}
		if ref.IsZero() {
			t.Fatal("an empty append returned the sentinel")
		}

	}

}

// Appended values must come back exactly, whichever door they went in by, and
// they must be independent of the caller's buffer.
func TestArenaReturnsWhatWasAppended(t *testing.T) {
	b := NewBuilder(16)
	vals := []string{"", "a", "hello", strings.Repeat("x", 1000), "\x00\xff\x00"}
	refs := make([]Ref, 0, 2*len(vals))
	want := make([]string, 0, 2*len(vals))
	for _, v := range vals {
		mutable := []byte(v)
		ref, err := b.Append(mutable)
		if err != nil {
			t.Fatalf("Append(%q): %v", v, err)
		}
		for i := range mutable {
			mutable[i] = '!' // the arena must have copied, not aliased
		}
		refs, want = append(refs, ref), append(want, v)

		sref, err := b.AppendString(v)
		if err != nil {
			t.Fatalf("AppendString(%q): %v", v, err)
		}
		refs, want = append(refs, sref), append(want, v)
	}

	a := b.Build()
	for i, ref := range refs {
		got, err := a.Bytes(ref)
		if err != nil {
			t.Fatalf("Bytes(%#016x): %v", uint64(ref), err)
		}
		if string(got) != want[i] {
			t.Errorf("value %d is %q, want %q", i, got, want[i])
		}
		s, err := a.String(ref)
		if err != nil {
			t.Fatalf("String(%#016x): %v", uint64(ref), err)
		}
		if s != want[i] {
			t.Errorf("String of value %d is %q, want %q", i, s, want[i])
		}
	}
}

// Resolving a reference must not copy. Copying would be correct and would
// silently cost an allocation per read, which is the cost the whole layout
// exists to avoid, so the property is asserted on the addresses rather than
// left to a benchmark to notice.
func TestArenaResolvesWithoutCopying(t *testing.T) {
	b := NewBuilder(0)
	ref, err := b.Append([]byte("payload"))
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	a := b.Build()
	got, err := a.Bytes(ref)
	if err != nil {
		t.Fatalf("Bytes: %v", err)
	}
	if unsafe.SliceData(got) != unsafe.SliceData(a.buf[ref.Offset():]) {
		t.Error("Bytes returned a copy; a read now allocates per value")
	}
}

// A resolved value must not be able to grow into the value stored after it.
// The arena is published as immutable and shared with any number of readers
// without a lock, so a result whose capacity ran past its length would let one
// careless caller's append rewrite another reader's value in place. The value
// under test is deliberately not the last one in the arena: the last value ends
// where the buffer ends, so its capacity equals its length whether the clamp is
// there or not, and a test that used it would pass with the clamp deleted.
//
// The suffix appended is short enough to fit in the bytes that follow the
// value, which is what makes the neighbour worth reading afterwards. An append
// too long for the spare capacity reallocates whether the clamp is there or
// not, so the neighbour survives either way and the assertion the test is
// named for asserts nothing. That is what this test did with a ten-byte
// suffix and six spare bytes: deleting the clamp left it passing on every
// line but the capacity one.
func TestAppendingToAResolvedValueCannotReachItsNeighbour(t *testing.T) {
	b := NewBuilder(0)
	first, err := b.Append([]byte("first"))
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	second, err := b.Append([]byte("second"))
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	a := b.Build()

	got, err := a.Bytes(first)
	if err != nil {
		t.Fatalf("Bytes: %v", err)
	}
	if cap(got) != len(got) {
		t.Errorf("the result has capacity %d for length %d: an append by a caller would overwrite the next value",
			cap(got), len(got))
	}
	spare := a.Size() - int(first.Offset()) - first.Len()
	if spare < 3 {
		t.Fatalf("only %d bytes follow the value under test, so an append cannot reach its neighbour whatever Bytes returns", spare)
	}
	grown := append(got, "!!!"...) //nolint:gocritic // appending to a resolved value is the hazard under test, so the result is deliberately a different slice
	if string(grown) != "first!!!" {
		t.Errorf("appending to a resolved value gave %q", grown)
	}
	neighbour, err := a.Bytes(second)
	if err != nil {
		t.Fatalf("Bytes: %v", err)
	}
	if string(neighbour) != "second" {
		t.Errorf("the value after the one appended to now reads %q; the append wrote into the published arena", neighbour)
	}
}

// Expiry is the only arithmetic on the read path, and both of its comparisons
// carry a whole behaviour. An expiry of zero means the entry never expires, so
// losing that guard reports every entry written without a time to live as
// expired and turns every live read into a miss. The boundary is inclusive, so
// an entry whose expiry is exactly now must already be absent rather than
// present for one more nanosecond, which is what makes an expiry the instant
// the entry goes away rather than the instant after it.
func TestEntryExpiry(t *testing.T) {
	for _, c := range []struct {
		name string
		exp  int64
		now  int64
		want bool
	}{
		{"no expiry, at the epoch", 0, 0, false},
		{"no expiry, long afterwards", 0, 1 << 62, false},
		{"no expiry, before the epoch", 0, -1, false},
		{"a nanosecond before the expiry", 100, 99, false},
		{"exactly at the expiry", 100, 100, true},
		{"a nanosecond after the expiry", 100, 101, true},
		{"long before the expiry", 1 << 62, 0, false},
		{"an expiry before the epoch has passed", -5, 0, true},
	} {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				e := Entry{Key: 1, Val: 2, Ver: 3, Exp: c.exp}
				if got := e.Expired(c.now); got != c.want {
					t.Errorf("Entry{Exp: %d}.Expired(%d) = %v, want %v", c.exp, c.now, got, c.want)
				}
			})
		}
	}
}

// A reference that names bytes the arena does not have must be refused. Reading
// it would either return a neighbour's bytes or read past the buffer, and the
// index that produced it is damaged either way.
func TestArenaRefusesAReferenceBeyondItsBytes(t *testing.T) {
	b := NewBuilder(0)
	if _, err := b.Append([]byte("abc")); err != nil {
		t.Fatalf("Append: %v", err)
	}
	a := b.Build()

	size := uint64(a.Size())
	for _, c := range []struct {
		name   string
		offset uint64
		length int
	}{
		{"one byte past the end", size, 1},
		{"a length that runs off the end", 1, int(size)},
		{"an offset far outside", MaxOffset, 1},
		{"the last byte plus one", size - 1, 2},
	} {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				ref, err := NewRef(c.offset, c.length)
				if err != nil {
					t.Fatalf("NewRef: %v", err)
				}
				got, err := a.Bytes(ref)
				if err == nil {
					t.Fatalf("Bytes returned %q for a reference outside the arena", got)
				}
				if !errors.Is(err, iqkvs.ErrCorrupt) {
					t.Errorf("error is %v, want one wrapping %v", err, iqkvs.ErrCorrupt)
				}
			})
		}
	}
}

// The sentinel names no value, so resolving it is a bug in the caller rather
// than an empty result. Returning an empty slice instead would let an entry
// that was never filled in look like an entry holding the empty value.
func TestArenaRefusesTheSentinel(t *testing.T) {
	a := NewBuilder(0).Build()
	if _, err := a.Bytes(0); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("Bytes(0) error is %v, want one wrapping %v", err, iqkvs.ErrCorrupt)
	}
	if _, err := a.String(0); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("String(0) error is %v, want one wrapping %v", err, iqkvs.ErrCorrupt)
	}
}

// A builder kept alive after it has published its arena must not be able to
// write into the bytes that arena's readers are holding. This is the data race
// the capacity clamp in Build and the fresh buffer in Reset exist to prevent,
// and it would otherwise appear only when the spare capacity happened to be
// there.
func TestBuilderCannotDisturbAPublishedArena(t *testing.T) {
	b := NewBuilder(4096)
	ref, err := b.Append([]byte("original"))
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	a := b.Build()

	if _, err := b.Append(bytes.Repeat([]byte{'!'}, 2048)); err != nil {
		t.Fatalf("Append after Build: %v", err)
	}
	// The two must no longer share an array at all. These bytes happened to
	// land beyond the arena's length, so the published value survives either
	// way; a builder still writing into the published array is one shorter
	// append away from landing inside it, and no test would find that until it
	// did.
	if unsafe.SliceData(b.buf) == unsafe.SliceData(a.buf) {
		t.Error("after publication the builder is still appending into the array the arena hands to its readers")
	}
	b.Reset()
	if _, err := b.Append(bytes.Repeat([]byte{'?'}, 2048)); err != nil {
		t.Fatalf("Append after Reset: %v", err)
	}

	got, err := a.Bytes(ref)
	if err != nil {
		t.Fatalf("Bytes: %v", err)
	}
	if string(got) != "original" {
		t.Errorf("the published value is now %q; the builder wrote into the arena's bytes", got)
	}
	if a.Size() != len("original")+1 {
		t.Errorf("the published arena is %d bytes; it grew after publication", a.Size())
	}
}

// Reset must hand the builder a fresh array rather than truncate the one it
// holds, because an arena published out of that array is still being read from
// it. The generation here is published and reset with no append in between,
// and the next generation is smaller than the one published, which is the shape
// in which a truncating reset writes the new generation straight over bytes a
// reader is holding. That shape is ordinary: a generation shrinks whenever a
// rebuild drops deleted keys.
func TestResetDoesNotReuseAPublishedArray(t *testing.T) {
	b := NewBuilder(0)
	original := bytes.Repeat([]byte{'o'}, 4096)
	ref, err := b.Append(original)
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	a := b.Build()

	b.Reset()
	if _, err := b.Append(bytes.Repeat([]byte{'?'}, 2048)); err != nil {
		t.Fatalf("Append after Reset: %v", err)
	}

	got, err := a.Bytes(ref)
	if err != nil {
		t.Fatalf("Bytes: %v", err)
	}
	if !bytes.Equal(got, original) {
		t.Errorf("the published value now begins %q; the next generation was written over it", got[:min(len(got), 16)])
	}
}

// Reset restores the builder to a state where the sentinel is still safe. A
// reset that forgot the padding byte would hand the first value of the next
// generation offset zero and length zero.
func TestResetKeepsThePaddingByte(t *testing.T) {
	b := NewBuilder(0)
	if _, err := b.Append([]byte("first generation")); err != nil {
		t.Fatalf("Append: %v", err)
	}
	b.Reset()
	if b.Len() != 1 {
		t.Errorf("a reset builder holds %d bytes, want 1", b.Len())
	}
	ref, err := b.Append(nil)
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	if ref.IsZero() {
		t.Error("the first append after Reset returned the sentinel")
	}
}

// A builder must hold the capacity it was asked for. A caller sizes a builder
// from the bytes of the generation it is about to append, so if the padding
// byte came out of that request the last append of every rebuild would grow and
// copy the whole arena, which is the copy the layout exists to avoid, and
// nothing but an allocation count would report it.
func TestBuilderHoldsTheCapacityItWasAskedFor(t *testing.T) {
	for _, capacity := range []int{0, 1, 7, 1024, 4096} {
		capacity := capacity
		{
			t.Run(strconv.Itoa(capacity), func(t *testing.T) {
				b := NewBuilder(capacity)
				array := unsafe.SliceData(b.buf)
				if _, err := b.Append(make([]byte, capacity)); err != nil {
					t.Fatalf("Append of %d bytes: %v", capacity, err)
				}
				if unsafe.SliceData(b.buf) != array {
					t.Errorf("a builder asked for %d bytes grew while taking exactly that many", capacity)
				}
				if b.Len() != capacity+1 {
					t.Errorf("the builder holds %d bytes, want %d: the padding byte and %d appended",
						b.Len(), capacity+1, capacity)
				}
			})
		}
	}
	// A capacity no allocation could honour is a caller's mistake, not a
	// reason to panic before the arena has a padding byte to its name.
	if b := NewBuilder(-1); b.Len() != 1 {
		t.Errorf("a builder made with a negative capacity holds %d bytes, want its padding byte", b.Len())
	}
}

// New is where untrusted bytes become an arena, so it has to refuse the two
// shapes no builder could have produced.
func TestNewRefusesBytesNoBuilderCouldHaveProduced(t *testing.T) {
	if _, err := New(nil); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("New(nil) error is %v, want one wrapping %v", err, iqkvs.ErrCorrupt)
	}
	if _, err := New([]byte{}); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("New(empty) error is %v, want one wrapping %v", err, iqkvs.ErrCorrupt)
	}
	a, err := New([]byte{0, 'a', 'b'})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ref, err := NewRef(1, 2)
	if err != nil {
		t.Fatalf("NewRef: %v", err)
	}
	got, err := a.Bytes(ref)
	if err != nil {
		t.Fatalf("Bytes: %v", err)
	}
	if string(got) != "ab" {
		t.Errorf("Bytes = %q, want %q", got, "ab")
	}
}

// The builder must refuse a value the reference encoding cannot name, and it
// must refuse it without having copied it, so that the caller can abandon the
// generation rather than carry a buffer holding bytes nothing points at.
func TestBuilderRefusesAValueTooLargeToReference(t *testing.T) {
	b := NewBuilder(0)
	before := b.Len()
	_, err := b.Append(make([]byte, MaxLen+1))
	if !errors.Is(err, iqkvs.ErrValueTooLarge) {
		t.Fatalf("error is %v, want one wrapping %v", err, iqkvs.ErrValueTooLarge)
	}
	if b.Len() != before {
		t.Errorf("the builder grew by %d bytes on a refused append", b.Len()-before)
	}
}

// Build clips the builder's own buffer as well as the arena's, which is what
// stops a later append from writing into the array the arena has handed to its
// readers, and it hands back every byte of spare capacity the builder was
// holding along with it. A builder that keeps appending after publication
// therefore grows from the published length rather than from the capacity it
// was made with, and it reallocates its way back up: this measures that cost
// rather than repeating a claim about it, because the comment on Build said
// for one round that publication cost the next append a single grow and copy,
// and a builder published with room to spare pays far more than that.
//
// The bounds are deliberately loose, since the growth factor belongs to the
// runtime rather than to this package. What the test protects is that the
// comment on Build is not describing a single reallocation, so it fails if the
// measurement ever collapses to one and the comment becomes the thing to fix.
func TestPublishingCostsTheBuilderItsSpareCapacity(t *testing.T) {
	const room = 64 << 10
	value := make([]byte, 64)

	b := NewBuilder(room)
	for b.Len() < room/4 {
		if _, err := b.Append(value); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	published, publishedAt := b.Build(), b.Len()
	if spare := cap(b.buf) - len(b.buf); spare != 0 {
		t.Fatalf("Build left the builder %d bytes of spare capacity, which are the arena's bytes", spare)
	}

	grows, copied, held := 0, 0, cap(b.buf)
	for b.Len() < room {
		if _, err := b.Append(value); err != nil {
			t.Fatalf("Append after Build: %v", err)
		}
		if cap(b.buf) != held {
			grows++
			copied += held
			held = cap(b.buf)
		}
	}
	t.Logf("a builder made with %d bytes of room and published at %d bytes reallocated %d times and copied %d bytes filling back to %d",
		room, publishedAt, grows, copied, room)

	if grows < 2 {
		t.Errorf("refilling the builder after publication reallocated %d times; Build's comment describes the cost as more than one grow and no longer matches", grows)
	}
	if copied <= room {
		t.Errorf("refilling copied %d bytes, no more than the %d the buffer holds; Build's comment describes repeated copying and no longer matches", copied, room)
	}
	if published.Size() != publishedAt {
		t.Errorf("the published arena is %d bytes where it was published at %d: the builder is still writing into it", published.Size(), publishedAt)
	}
}
