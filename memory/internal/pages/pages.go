// Package pages holds the copy-on-write payload vector of the RM-K table.
//
// RM-K splits an entry in two. An immutable index maps a key's fingerprint to
// a dense entry id, and the entry itself lives here, in a vector of fixed-size
// pages. Overwriting a value is then a payload-only write: it copies the one
// page the entry sits in and publishes a new vector that shares every other
// page. That is the difference between a write costing the size of a page and
// a write costing the size of a shard, which is the standing objection to the
// plain copy-on-write table.
//
// Entries carry no pointers. A key and its value live consecutively in an
// arena the table owns, and the entry says where, so ten million entries cost
// the garbage collector one walk of the page spine rather than ten million
// pointer traces.
//
// Page size is this design's one dial, and it trades write cost against read
// cost in the obvious direction. A page of 64 entries copies 2 KiB per write
// and leaves a spine of one pointer per 64 entries; a page of 512 copies
// 16 KiB per write and shortens the spine eightfold. The spine is itself
// copied on every write, so the smallest page is not free either: at a million
// entries it is 16384 pointers to copy per write against 2048 for the largest.
// Reads prefer the larger page, because consecutive ids then share pages and
// the pages are longer runs of contiguous cache lines. The crossover depends
// on the write mix, which is why the size is a parameter and not a constant.
package pages

import (
	"errors"
	"math"
	"slices"
)

// The page sizes a vector accepts.
//
// They are the powers of two the design names for RM-K. Restricting
// them to powers of two is what lets an id be split into a page and an offset
// with a shift and a mask; a general size puts a division on the read path,
// which is the one path this whole structure exists to keep short.
const (
	// MinPageSize is the smallest page, which copies least per write.
	MinPageSize = 64
	// MaxPageSize is the largest page, which copies least per read.
	MaxPageSize = 512
	// DefaultPageSize sits in the middle of the range, at 8 KiB copied per
	// payload write, and is the size to measure the others against.
	DefaultPageSize = 256
)

// MaxEntries is the largest number of entries a vector can hold.
//
// Ids are 32 bits because the index stores one per slot and a 64-bit id would
// double the index's footprint for a table nobody has. The limit is stated and
// enforced rather than assumed unreachable, because the arithmetic that would
// wrap past it addresses another key's payload.
const MaxEntries = math.MaxUint32

// minShift is the shift of the smallest legal page, and so the mark of a
// vector that came from [New] rather than from a zero value.
const minShift = 6

var (
	// ErrPageSize reports a page size that is not one of the four the
	// design names, or a vector that never came from [New].
	ErrPageSize = errors.New("iqkvs: pages: page size must be 64, 128, 256 or 512 entries")

	// ErrID reports an id that names no entry in this generation: the sentinel
	// zero, or an id past the end, which is what a stale index looks like.
	ErrID = errors.New("iqkvs: pages: id names no entry")

	// ErrFull reports that the space of ids is exhausted.
	ErrFull = errors.New("iqkvs: pages: vector is full")
)

// ID identifies one entry in a [Vector].
//
// Ids are dense and start at one. Zero is the sentinel for "no entry", so a
// zeroed index slot cannot be read as a reference to the first payload, and
// [Vector.Append] never returns it.
type ID uint32

// Entry is one payload slot.
//
// It is exactly 32 bytes and contains no pointers, which is the property the
// whole structure is built around: two entries share a cache line, and a page
// of them is memory the garbage collector's mark phase never enters. The
// layout is pinned by a test, because a field reordered into padding would
// grow it to 40 bytes and lose both.
//
// Neither the key nor the value is here. The pair lives consecutively in the
// arena, which is why one offset and two lengths describe both.
type Entry struct {
	// Off is the arena byte offset of the key. The value follows it.
	Off uint64
	// Ver is the entry's revision, increasing with every change to the key.
	Ver uint64
	// Exp is the expiry as nanoseconds since the Unix epoch, or zero for an
	// entry that does not expire, so that a table with nothing expiring in it
	// never consults a clock.
	Exp int64
	// KeyLen is the key's length in bytes.
	KeyLen uint32
	// ValLen is the value's length in bytes.
	ValLen uint32
}

// KeyBounds returns the half-open byte range of the key within the arena.
//
// It reports false rather than wrapping. An entry's offset arrives from an
// index somebody else wrote, and a wrapped range does not fail: it addresses
// somebody else's bytes and returns them as this key's.
func (e Entry) KeyBounds() (start, end uint64, ok bool) {
	end = e.Off + uint64(e.KeyLen)
	if end < e.Off {
		return 0, 0, false
	}
	return e.Off, end, true
}

// ValBounds returns the half-open byte range of the value within the arena,
// which begins where the key ends.
func (e Entry) ValBounds() (start, end uint64, ok bool) {
	_, start, ok = e.KeyBounds()
	if !ok {
		return 0, 0, false
	}
	end = start + uint64(e.ValLen)
	if end < start {
		return 0, 0, false
	}
	return start, end, true
}

// Fits reports whether both ranges lie inside an arena of arenaLen bytes.
//
// This is the check that turns a corrupt id into a refusal instead of a read
// of an unrelated key, so it belongs on the entry rather than in each caller.
func (e Entry) Fits(arenaLen uint64) bool {
	if _, _, ok := e.KeyBounds(); !ok {
		return false
	}
	_, end, ok := e.ValBounds()
	return ok && end <= arenaLen
}

// Vector is an immutable sequence of entries stored in pages. Every mutation
// returns a new Vector sharing the pages it did not touch, so a reader holding
// an older Vector keeps reading exactly what it read before, for as long as it
// holds it.
//
// Publish one with an atomic pointer and readers need no lock, no reference
// count and no write to shared memory. The cost of holding an old generation
// is the pages it does not share with the current one, which is what makes a
// long-lived reader a retention hazard rather than a correctness one.
//
// Writers are a different matter, and the type does nothing to make them safe.
// A mutation reads the generation it derives from, so two writers deriving
// from one generation each produce a result that lacks the other's change, and
// publishing both keeps only whichever store landed last. [Vector.Append] is
// worse than lossy: it assigns both writers the same id, and a caller that
// recorded that id in an index before losing the race has pointed its key at
// the winner's payload. Serialise writers, with a mutex or a single writer
// goroutine, so that the load, the mutation and the store are one critical
// section. Readers stay lock-free either way.
type Vector struct {
	// pages is the spine. It is copied on every mutation, because writing a
	// shared spine in place is the exact mutation this design exists to avoid.
	// Only the pointers are copied; the entries behind the untouched ones are
	// not.
	pages [][]Entry

	// n is the number of entries in use, and so the largest valid id. Slots
	// beyond it in the last page exist but name nothing.
	n uint32

	// shift and mask split an index into a page and an offset within it.
	// Holding both, rather than the size, keeps the read path to a shift and
	// an and.
	shift uint32
	mask  uint32
}

// New returns an empty vector whose pages hold pageSize entries each.
//
// The size is a switch rather than a computation because only four sizes are
// legal, and a switch refuses the rest by construction.
func New(pageSize int) (*Vector, error) {
	var shift uint32
	switch pageSize {
	case 64:
		shift = 6
	case 128:
		shift = 7
	case 256:
		shift = 8
	case 512:
		shift = 9
	default:
		return nil, ErrPageSize
	}
	return &Vector{shift: shift, mask: 1<<shift - 1}, nil
}

// PageSize returns the number of entries in one page, or zero for a vector
// that did not come from [New] and cannot be grown.
func (v *Vector) PageSize() int {
	if v == nil || v.shift < minShift {
		return 0
	}
	return 1 << v.shift
}

// Len returns the number of entries, which is also the largest valid id.
func (v *Vector) Len() int {
	if v == nil {
		return 0
	}
	return int(v.n)
}

// Pages returns the number of pages, which is the number of pointers a write
// copies and the number the garbage collector traces.
func (v *Vector) Pages() int {
	if v == nil {
		return 0
	}
	return len(v.pages)
}

// locate splits an id into the page holding it and the offset within that
// page, refusing an id that names no entry.
//
// Every id that arrives from outside the package becomes an address here, so
// this is the one place an id is checked before it is trusted. [Vector.Range]
// and [Vector.Compact] do not come through here, because they walk indices
// they derived from n themselves rather than ids a caller handed them; they
// take the same split from spineAt. The page this returns is within the spine
// because n counts only slots the vector has filled, and no exported operation
// raises n without extending the spine to match.
func locate(id ID, n, shift, mask uint32) (page, off uint32, err error) {
	if id == 0 || uint32(id) > n {
		return 0, 0, ErrID
	}
	idx := uint32(id) - 1
	return idx >> shift, idx & mask, nil
}

// spineAt returns the entry at zero-based index i, which the caller must
// already know is below n.
//
// It exists so that the split of an index into a page and an offset is written
// in one place. A walk that generates its own indices has nothing to validate
// and so does not want locate, but a change to how the spine is addressed
// still has to reach it.
func spineAt(spine [][]Entry, i, shift, mask uint32) Entry {
	return spine[i>>shift][i&mask]
}

// nextID returns the id an append assigns to a vector already holding n
// entries, refusing to wrap when the space of ids is exhausted.
//
// Wrapping here would hand out id 1 a second time, and two keys would then
// share a payload slot and overwrite each other's values.
func nextID(n uint32) (ID, error) {
	if n >= MaxEntries {
		return 0, ErrFull
	}
	return ID(n + 1), nil
}

// Get returns the entry an id names.
//
// A false result means the id names no entry in this generation: it is the
// sentinel, or it is past the end, which is what an id from a newer index read
// against an older vector looks like.
func (v *Vector) Get(id ID) (Entry, bool) {
	if v == nil {
		return Entry{}, false
	}
	page, off, err := locate(id, v.n, v.shift, v.mask)
	if err != nil {
		return Entry{}, false
	}
	return v.pages[page][off], true
}

// With returns a vector in which id names e, leaving v untouched.
//
// It copies the page the entry sits in and the spine, and shares every other
// page with v. Copying the page rather than writing it is the whole design: a
// page a reader can still see must never change under it.
func (v *Vector) With(id ID, e Entry) (*Vector, error) {
	if v == nil {
		return nil, ErrID
	}
	page, off, err := locate(id, v.n, v.shift, v.mask)
	if err != nil {
		return nil, err
	}
	next := &Vector{pages: slices.Clone(v.pages), n: v.n, shift: v.shift, mask: v.mask}
	fresh := slices.Clone(v.pages[page])
	fresh[off] = e
	next.pages[page] = fresh
	return next, nil
}

// Append returns a vector holding e as well, and the id that now names it.
//
// The id is never zero. Appending touches the last page only, so a vector
// being filled copies one page and the spine per entry, whatever it already
// holds.
//
// The id names e in the returned vector and in every vector derived from that
// one, and nowhere else. It is the receiver's length plus one, so two appends
// to a single generation are both told the same id and at most one of them can
// keep it. A caller must hold its writer lock across both the append and the
// publication of the result, and must discard the id whenever it discards the
// vector; [Vector] says what an index that does neither ends up pointing at.
func (v *Vector) Append(e Entry) (*Vector, ID, error) {
	if v == nil || v.shift < minShift {
		return nil, 0, ErrPageSize
	}
	id, err := nextID(v.n)
	if err != nil {
		return nil, 0, err
	}

	off := v.n & v.mask
	next := &Vector{pages: slices.Clone(v.pages), n: v.n + 1, shift: v.shift, mask: v.mask}
	if off == 0 {
		// The entry starts a page, so there is nothing to copy: a page nobody
		// has seen yet can be written in place.
		next.pages = append(next.pages, make([]Entry, uint32(1)<<v.shift))
	} else {
		last := len(next.pages) - 1
		next.pages[last] = slices.Clone(next.pages[last])
	}
	next.pages[len(next.pages)-1][off] = e
	return next, id, nil
}

// Range visits every entry in id order until fn returns false.
func (v *Vector) Range(fn func(id ID, e Entry) bool) {
	if v == nil {
		return
	}

	count := v.n
	for i := uint32(0); i < count; i++ {

		if !fn(ID(i+1), spineAt(v.pages, i, v.shift, v.mask)) {
			return
		}

	}

}

// Compact returns a vector holding only the entries keep accepts, together
// with a remapping from old id to new. A nil keep drops nothing, which repacks
// a vector without changing what it holds.
//
// Nothing is reclaimed until a caller asks. Dropping an entry the moment the
// table stopped referencing it would move every entry after it and invalidate
// every id in the index, so reclamation is a deliberate rebuild and the remap
// is what lets the caller rewrite its index in one pass over it.
//
// remap is indexed by the old id: remap[old] is the new id, or zero if the
// entry was dropped, and remap[0] is zero because zero names no entry. That
// holds for every vector, the nil one included: a caller rewriting its index
// reads remap[old] for every slot it holds, and a remap with no room for the
// sentinel would panic on the empty case rather than rewrite nothing. v is
// unchanged, and readers holding it are unaffected, which is what makes it
// safe to compact while they read.
func (v *Vector) Compact(keep func(id ID, e Entry) bool) (*Vector, []ID) {
	if v == nil {
		return nil, []ID{0}
	}

	next := &Vector{shift: v.shift, mask: v.mask}
	remap := make([]ID, uint64(v.n)+1)

	count2 := v.n
	for i := uint32(0); i < count2; i++ {

		id := ID(i + 1)
		e := spineAt(v.pages, i, v.shift, v.mask)
		if keep != nil && !keep(id, e) {
			continue
		}
		// The result can only be shorter than the source, so this arithmetic
		// cannot reach the limit that Append has to guard.
		if next.n&next.mask == 0 {
			next.pages = append(next.pages, make([]Entry, uint32(1)<<next.shift))
		}
		next.pages[next.n>>next.shift][next.n&next.mask] = e
		next.n++
		remap[id] = ID(next.n)

	}

	return next, remap
}
