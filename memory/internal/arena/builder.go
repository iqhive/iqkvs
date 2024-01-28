package arena

import (
	"fmt"
	"math"
	"slices"

	"github.com/iqhive/iqkvs"
)

// Builder accumulates values into a buffer and hands back a reference to each.
//
// It is not safe for concurrent use. That is not a limitation worth fixing: an
// arena is built by whichever goroutine is rebuilding a generation, published
// once, and then read by everyone, and a lock on the build path would only
// slow down the one writer that exists.
type Builder struct {
	// buf is the arena under construction. Values are appended to it and never
	// moved, so a reference handed out earlier stays correct however much is
	// appended afterwards.
	buf []byte
}

// NewBuilder returns a builder with room for capacity bytes of values before it
// must grow.
//
// It writes one padding byte before anything else, and that byte is the whole
// mechanism behind the zero [Ref] sentinel. Since the first value therefore
// starts at offset one, no value ever has offset zero, so no value can ever
// pack to the reference zero, so a table can use zero to mean "no value"
// without a separate presence bit per entry. The byte costs one byte per
// generation, which is the cheapest sentinel available.
//
// The padding byte is allocated on top of capacity rather than taken out of
// it, because a caller sizes a builder from the bytes it is about to append.
// Taking the byte out of the request would make the last append of every
// generation grow and copy the whole arena, which is exactly the copy this
// layout exists to avoid.
func NewBuilder(capacity int) *Builder {
	room := max(capacity, 0)
	// A capacity within one byte of the largest int is left as it is. No
	// allocation of that size can succeed, so the failure has to come from the
	// allocator rather than from arithmetic that wrapped to a negative
	// capacity on the way there.
	if room < math.MaxInt {
		room++
	}
	return &Builder{buf: make([]byte, 1, room)}
}

// Len returns the number of bytes appended so far, the padding byte included.
func (b *Builder) Len() int { return len(b.buf) }

// Append copies v into the arena and returns a reference to it.
//
// The reference is computed and checked before anything is copied, so a value
// this arena cannot represent leaves the builder exactly as it was and the
// caller can start a new generation instead of holding a half-written one.
func (b *Builder) Append(v []byte) (Ref, error) {
	ref, err := b.next(len(v))
	if err != nil {
		return 0, err
	}
	b.buf = append(b.buf, v...)
	return ref, nil
}

// AppendString copies s into the arena and returns a reference to it.
//
// Stored values are held as strings by some of the engines, and this saves the
// conversion to a byte slice that would otherwise allocate a copy of every
// value on the way into a buffer that is about to copy it again.
func (b *Builder) AppendString(s string) (Ref, error) {
	ref, err := b.next(len(s))
	if err != nil {
		return 0, err
	}
	b.buf = append(b.buf, s...)
	return ref, nil
}

// next validates the append that is about to happen and returns the reference
// it will produce, without touching the buffer.
func (b *Builder) next(n int) (Ref, error) {
	start := uint64(len(b.buf))
	// The end is checked as well as the start, so that the last value in a full
	// arena cannot be one whose tail sits at an offset no reference could name.
	if start+uint64(n) > maxArenaBytes { //nolint:gosec // n is a slice or string length, so it is never negative
		return 0, fmt.Errorf("%w: arena: %d bytes at offset %d would exceed the %d a reference can address",
			iqkvs.ErrCapacity, n, start, maxArenaBytes)
	}
	return NewRef(start, n)
}

// Build publishes the arena.
//
// The builder's own slice is clamped to its length as well as the arena's, so
// a later append to this builder allocates a fresh array rather than writing
// into the array the arena has just handed to its readers. Clamping only the
// published copy would leave the builder holding the original capacity and
// still appending into that array: the appends land beyond the arena's length
// and so do no damage today, but the boundary between a mutable builder and an
// immutable arena would rest on arithmetic about lengths rather than on the
// two sides owning different memory.
//
// The clamp on the arena is what keeps that ownership after the fact, since an
// arena resolves references out of its own buffer and must never expose spare
// capacity that an append could reach.
//
// Publishing therefore costs the builder every byte of spare capacity it was
// holding, and a builder that keeps appending afterwards pays for that several
// times over rather than once. A clipped buffer grows from the length it was
// published at rather than from the capacity the builder was made with, so a
// builder that keeps appending reallocates its way back up: made with 64 KiB
// of room and published a quarter full, it reallocated five times and copied
// 165121 bytes on the way back to 64 KiB, where the original allocation would
// have carried it there without copying anything. The number of reallocations
// belongs to the runtime's growth factor rather than to this package, so
// TestPublishingCostsTheBuilderItsSpareCapacity measures it rather than
// asserting it; what does not change is that it is more than one.
//
// [Reset] is therefore the way to start the next generation. It allocates once
// and keeps the size the last generation needed, whereas appending to a
// published builder pays the whole climb again.
func (b *Builder) Build() *Arena {
	b.buf = slices.Clip(b.buf)
	return &Arena{buf: b.buf}
}

// Reset empties the builder for a new generation.
//
// It allocates a fresh buffer rather than truncating the old one, because an
// arena published by [Build] still refers to the old buffer's array: reusing it
// would overwrite values that live readers are in the middle of reading. The
// new buffer starts with the same capacity as the old one, so a builder used
// for generation after generation settles at the size it needs.
func (b *Builder) Reset() {
	b.buf = make([]byte, 1, max(cap(b.buf), 1))
}
