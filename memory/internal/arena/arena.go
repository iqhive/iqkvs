// Package arena stores keys and values as byte ranges in one large immutable
// buffer, so that a table of a million entries costs the garbage collector
// nothing to scan.
//
// The problem it solves is not allocation speed, it is the mark phase. A map of
// a million string keys to string values holds two million pointers, and every
// garbage collection walks all of them however little has changed; the pause is
// paid by whichever goroutine is unlucky, and it grows with the size of the
// table rather than with the work the program is doing. An arena replaces those
// pointers with integers: each entry names its key and its value by a byte
// range into a buffer the table already owns, so an entry contains no pointers
// at all and the collector has nothing to follow. One generation of one shard
// is one allocation, so a whole store is a few large byte slices rather than a
// few million small ones.
//
// The price is that an arena is append only and immutable once published.
// Nothing is ever freed individually, superseded bytes stay until the whole
// generation is rebuilt, and the rebuild is what reclaims them. That is the
// right trade for a read-dominated engine, whose generations are rebuilt in
// bulk anyway, and it is the wrong trade for a workload that overwrites one key
// in a loop, which is why the balanced engine does not use it.
//
// Because an arena is a flat byte buffer with no internal pointers, it is also
// the on-disk image format: saving is a write of a header followed by the
// buffer, and loading is a read into a buffer plus a bounds check. See
// [WriteImage] and [ReadImage].
//
// Retention hazard: a zero-copy result keeps the backing memory alive. With
// arena or struct-of-arrays layouts a 20-byte value may pin a multi-megabyte
// arena or a whole superseded table for as long as the result is referenced.
// Copy before long-term storage.
package arena

import (
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/unsafeutil"
)

// The shape of a reference. Forty bits of offset address a terabyte of arena,
// which is more than a process holding one in memory can use, and twenty-four
// bits of length hold a value of sixteen megabytes, which is far beyond the
// value size a table of millions of entries is built for. Together they fit one
// uint64, so an entry names a value in eight bytes instead of the twenty-four a
// slice header would cost, and it does so without a pointer.
const (
	offsetBits = 40
	lenBits    = 24

	// MaxOffset is the largest byte offset a [Ref] can name.
	MaxOffset = 1<<offsetBits - 1
	// MaxLen is the largest value length a [Ref] can name.
	MaxLen = 1<<lenBits - 1

	// lenMask selects the length field.
	lenMask = MaxLen

	// maxArenaBytes is the largest buffer whose every byte is addressable by a
	// reference. It is one more than the largest offset, because offsets count
	// from zero.
	maxArenaBytes uint64 = MaxOffset + 1
)

// Ref identifies a value: 40 bits of offset and 24 bits of length packed into
// one uint64, so an entry costs eight bytes rather than a slice header and
// holds no pointer for the collector to follow.
//
// The zero Ref means "no value". [Builder] guarantees that no value ever
// occupies offset zero with length zero, so the sentinel can never collide with
// a real reference; see [NewBuilder].
type Ref uint64

// NewRef packs an offset and a length into a reference.
//
// It reports an error rather than truncating, because a truncated reference is
// indistinguishable from a valid one and would resolve to the wrong bytes at
// some unrelated point later. An offset beyond the addressable range means the
// arena is full ([iqkvs.ErrCapacity]); a length beyond the encodable range
// means the value is too large for this layout ([iqkvs.ErrValueTooLarge]).
//
// The offset is a uint64 rather than an int because forty bits do not fit the
// int of a 32-bit build, and a reference must mean the same thing on every
// architecture that reads an image.
func NewRef(offset uint64, length int) (Ref, error) {
	if offset > MaxOffset {
		return 0, fmt.Errorf("%w: arena: offset %d exceeds the %d bytes a reference can address",
			iqkvs.ErrCapacity, offset, uint64(MaxOffset))
	}
	if length < 0 || length > MaxLen {
		return 0, fmt.Errorf("%w: arena: length %d is not in [0, %d]",
			iqkvs.ErrValueTooLarge, length, MaxLen)
	}
	return Ref(offset<<lenBits | uint64(length)), nil
}

// Offset returns the byte offset of the value within its arena.
func (r Ref) Offset() uint64 { return uint64(r) >> lenBits }

// Len returns the length of the value in bytes.
func (r Ref) Len() int { return int(uint64(r) & lenMask) }

// IsZero reports whether this is the sentinel, meaning no value.
func (r Ref) IsZero() bool { return r == 0 }

// Entry is one table entry in the pointer-free layout: two references, a
// revision and an expiry, and not one pointer between them.
//
// This is the type the whole package exists for. It is exactly thirty-two
// bytes, so two entries share a cache line and a probe that touches one entry
// usually pays for its neighbour anyway, and it contains no pointer, so a table
// of ten million entries is invisible to the mark phase. A layout test pins
// both properties, because either one is easy to lose by adding a field.
type Entry struct {
	// Key references the key's bytes in the arena.
	Key Ref
	// Val references the value's bytes in the arena.
	Val Ref
	// Ver is the entry's revision, increasing with every change to this key.
	Ver uint64
	// Exp is the expiry as nanoseconds since the Unix epoch, or zero for an
	// entry that does not expire. Testing it against zero before consulting a
	// clock is what makes a store with no expiring entries pay nothing for the
	// feature.
	Exp int64
}

// Expired reports whether the entry has reached its expiry at time now.
//
// An expiry of zero means the entry never expires, whatever the clock says.
// That guard is what makes a store holding no expiring entries pay nothing for
// the feature, and dropping it would report every entry written without a
// time to live as expired, so every live read would return a miss.
//
// The boundary is inclusive: an entry whose expiry is exactly now is expired,
// because an expiry is the first instant at which the entry is absent rather
// than the last at which it is present.
func (e Entry) Expired(now int64) bool { return e.Exp != 0 && now >= e.Exp }

// Arena resolves references to bytes.
//
// It is immutable. Nothing in this package writes to a published arena's
// buffer, which is what makes it safe to hand out subslices of it to any number
// of readers without a lock and without copying.
type Arena struct {
	// buf holds every value, back to back, starting with the padding byte that
	// keeps offset zero out of circulation.
	buf []byte
}

// New wraps an existing buffer, such as one read from an image or mapped from a
// file, as an arena.
//
// This is the boundary at which untrusted bytes become an arena, so it checks
// what it can: an arena always has at least the padding byte that [NewBuilder]
// writes, and it can never be larger than a reference can address. Neither
// failure is a caller mistake worth distinguishing from damage on disk, so both
// are [iqkvs.ErrCorrupt].
//
// The buffer must not be modified afterwards. The arena does not copy it.
func New(buf []byte) (*Arena, error) {
	if len(buf) == 0 {
		return nil, fmt.Errorf("%w: arena: an arena is never empty, it always holds its padding byte", iqkvs.ErrCorrupt)
	}
	if uint64(len(buf)) > maxArenaBytes {
		return nil, fmt.Errorf("%w: arena: %d bytes is beyond the %d a reference can address",
			iqkvs.ErrCorrupt, len(buf), maxArenaBytes)
	}
	return &Arena{buf: buf}, nil
}

// Size returns the arena's length in bytes, padding and superseded values
// included.
func (a *Arena) Size() int { return len(a.buf) }

// Bytes resolves a reference to the bytes it names, without copying.
//
// The result aliases the arena, so it stays valid for as long as the arena
// does and must not be modified. Its capacity is clamped to its length, so an
// append by a careless caller reallocates instead of overwriting the value
// stored next to this one.
//
// A reference the arena cannot resolve is refused rather than read. That
// includes the sentinel, which names no value at all: reaching here with it
// means an entry was never filled in. Every such failure is
// [iqkvs.ErrCorrupt], because an index that names bytes outside its own arena
// is damaged by definition.
//
// Retention hazard: a zero-copy result keeps the backing memory alive. With
// arena or struct-of-arrays layouts a 20-byte value may pin a multi-megabyte
// arena or a whole superseded table for as long as the result is referenced.
// Copy (Get/Append) before long-term storage.
func (a *Arena) Bytes(r Ref) ([]byte, error) {
	if r.IsZero() {
		return nil, fmt.Errorf("%w: arena: the zero reference names no value", iqkvs.ErrCorrupt)
	}
	off := r.Offset()
	// The length is taken from the reference's bits rather than through Len, so
	// that no conversion is involved and the sum is plainly unsigned. Neither
	// term can overflow: they are bounded by the forty and the twenty-four bits
	// of the reference, so the sum is at most 2^41.
	end := off + (uint64(r) & lenMask)
	if end > uint64(len(a.buf)) {
		return nil, fmt.Errorf("%w: arena: reference to [%d, %d) in an arena of %d bytes",
			iqkvs.ErrCorrupt, off, end, len(a.buf))
	}
	return a.buf[off:end:end], nil
}

// String resolves a reference to a string.
//
// In the zero-copy build the string aliases the arena, which is sound because
// an arena is never written to after it is published, and it is what lets a
// read return a string without allocating. In the copying build it is a copy,
// and the only difference a caller can observe is the retention hazard below.
//
// Retention hazard: a zero-copy result keeps the backing memory alive. With
// arena or struct-of-arrays layouts a 20-byte value may pin a multi-megabyte
// arena or a whole superseded table for as long as the result is referenced.
// Copy (Get/Append) before long-term storage.
func (a *Arena) String(r Ref) (string, error) {
	b, err := a.Bytes(r)
	if err != nil {
		return "", err
	}
	return unsafeutil.String(b), nil
}
