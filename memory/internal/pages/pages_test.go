package pages_test

import (
	"errors"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/pages"
)

// entry builds a distinguishable entry, so that a test comparing what it read
// against what it wrote fails on the wrong page rather than on a zero value
// that half the vector shares.
func entry(seed uint64) pages.Entry {
	return pages.Entry{
		Off:    seed * 64,
		Ver:    seed,
		Exp:    int64(seed) * 1000,
		KeyLen: uint32(seed%17) + 1,
		ValLen: uint32(seed%251) + 1,
	}
}

func newVector(t *testing.T, pageSize int) *pages.Vector {
	t.Helper()
	v, err := pages.New(pageSize)
	if err != nil {
		t.Fatalf("New(%d): %v", pageSize, err)
	}
	return v
}

// fill appends n entries and returns the vector holding all of them.
func fill(t *testing.T, v *pages.Vector, n int) *pages.Vector {
	t.Helper()

	count := n
	for i := 0; i < count; i++ {

		next, id, err := v.Append(entry(uint64(i)))
		if err != nil {
			t.Fatalf("Append(%d): %v", i, err)
		}
		if want := pages.ID(i + 1); id != want {
			t.Fatalf("Append(%d) returned id %d, want %d: ids must be dense and start at one", i, id, want)
		}
		v = next

	}

	return v
}

// Only the four sizes the design names are legal, because the id split
// is a shift and a mask. A size that is not a power of two would silently
// corrupt that split rather than fail, so it has to be refused at the door.
func TestNewAcceptsOnlyTheFourPageSizes(t *testing.T) {
	for _, size := range []int{64, 128, 256, 512} {
		v, err := pages.New(size)
		if err != nil {
			t.Fatalf("New(%d): %v", size, err)
		}
		if v.PageSize() != size {
			t.Errorf("New(%d).PageSize() = %d", size, v.PageSize())
		}
	}
	if _, err := pages.New(pages.DefaultPageSize); err != nil {
		t.Errorf("New(DefaultPageSize): %v; the default must be one of the legal sizes", err)
	}
	for _, size := range []int{-64, 0, 1, 32, 63, 100, 1024, 1 << 20} {
		if _, err := pages.New(size); !errors.Is(err, pages.ErrPageSize) {
			t.Errorf("New(%d) returned %v, want ErrPageSize", size, err)
		}
	}
}

// Id zero is the sentinel an empty index slot holds. If it read as an entry,
// every unset slot in the index would appear to reference the first payload.
func TestSentinelIDNamesNothingAndIsNeverAssigned(t *testing.T) {
	v := fill(t, newVector(t, 64), 200)

	if _, ok := v.Get(0); ok {
		t.Error("Get(0) found an entry; zero is the sentinel for no entry")
	}
	if _, err := v.With(0, entry(1)); !errors.Is(err, pages.ErrID) {
		t.Errorf("With(0) returned %v, want ErrID", err)
	}

	next, id, err := v.Append(entry(999))
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	if id == 0 {
		t.Error("Append returned the sentinel id")
	}
	if got, ok := next.Get(id); !ok || got != entry(999) {
		t.Errorf("Get(%d) = %+v ok=%v, want the entry just appended", id, got, ok)
	}
}

// An id past the end is what a newer index looks like when it is read against
// an older vector. It must be refused, not resolved to whatever slot the
// arithmetic lands on.
func TestIDsPastTheEndAreRefused(t *testing.T) {
	v := fill(t, newVector(t, 64), 65)

	for _, id := range []pages.ID{66, 67, 128, 1 << 20, pages.MaxEntries} {
		if _, ok := v.Get(id); ok {
			t.Errorf("Get(%d) found an entry in a vector of %d", id, v.Len())
		}
		if _, err := v.With(id, entry(1)); !errors.Is(err, pages.ErrID) {
			t.Errorf("With(%d) returned %v, want ErrID", id, err)
		}
	}
}

// Reads must cross page boundaries correctly. A vector filled past several
// pages and read back in full is the cheapest check that the shift and the
// mask agree with the order Append writes in.
func TestEveryAppendedEntryReadsBack(t *testing.T) {
	for _, size := range []int{64, 128, 256, 512} {
		v := fill(t, newVector(t, size), 3*size+7)

		if v.Len() != 3*size+7 {
			t.Fatalf("page size %d: Len = %d, want %d", size, v.Len(), 3*size+7)
		}
		if want := 4; v.Pages() != want {
			t.Errorf("page size %d: Pages = %d, want %d", size, v.Pages(), want)
		}

		count2 := v.Len()
		for i := 0; i < count2; i++ {

			got, ok := v.Get(pages.ID(i + 1))
			if !ok || got != entry(uint64(i)) {
				t.Fatalf("page size %d: Get(%d) = %+v ok=%v, want %+v", size, i+1, got, ok, entry(uint64(i)))
			}

		}

	}
}

// This is the property the design rests on: a write copies the page it touches
// so that the generation somebody else is reading cannot change under them.
func TestWithLeavesTheOlderGenerationUntouched(t *testing.T) {
	const n = 500
	old := fill(t, newVector(t, 64), n)

	current := old

	count3 := n
	for i := 0; i < count3; i++ {

		next, err := current.With(pages.ID(i+1), entry(uint64(i)+1_000_000))
		if err != nil {
			t.Fatalf("With(%d): %v", i+1, err)
		}
		current = next

	}

	count4 := n
	for i := 0; i < count4; i++ {

		got, ok := old.Get(pages.ID(i + 1))
		if !ok || got != entry(uint64(i)) {
			t.Fatalf("the old generation's entry %d changed to %+v; a shared page was written", i+1, got)
		}
		got, ok = current.Get(pages.ID(i + 1))
		if !ok || got != entry(uint64(i)+1_000_000) {
			t.Fatalf("the new generation's entry %d is %+v; the write did not land", i+1, got)
		}

	}

	if old.Len() != n || current.Len() != n {
		t.Errorf("With changed the length: old %d, new %d", old.Len(), current.Len())
	}
}

// Append must not disturb the generation it was derived from either, which is
// the same property seen from the growing end of the vector.
func TestAppendLeavesTheOlderGenerationUntouched(t *testing.T) {
	old := fill(t, newVector(t, 64), 64)

	current := old

	count5 := 64
	for i := 0; i < count5; i++ {

		next, _, err := current.Append(entry(uint64(i) + 500))
		if err != nil {
			t.Fatalf("Append: %v", err)
		}
		current = next

	}

	if old.Len() != 64 {
		t.Errorf("the old generation grew to %d entries", old.Len())
	}
	if _, ok := old.Get(65); ok {
		t.Error("the old generation can see an entry appended after it was published")
	}

	count6 := 64
	for i := 0; i < count6; i++ {

		if got, _ := old.Get(pages.ID(i + 1)); got != entry(uint64(i)) {
			t.Fatalf("the old generation's entry %d changed to %+v", i+1, got)
		}

	}

}

// Compact is how a table reclaims slots it no longer references. The remap is
// the only thing that lets it rewrite its index, so it has to describe the
// result exactly, including the dropped entries it maps to the sentinel.
func TestCompactDropsUnreferencedEntriesAndRemapsTheRest(t *testing.T) {
	const n = 300
	v := fill(t, newVector(t, 64), n)

	keep := func(id pages.ID, _ pages.Entry) bool { return id%3 == 0 }
	compacted, remap := v.Compact(keep)

	if len(remap) != n+1 {
		t.Fatalf("remap has %d entries, want %d: it is indexed by the old id", len(remap), n+1)
	}
	if remap[0] != 0 {
		t.Errorf("remap[0] = %d, want 0: zero names no entry", remap[0])
	}

	var wantLen int

	count7 := n
	for i := 0; i < count7; i++ {

		old := pages.ID(i + 1)
		if !keep(old, pages.Entry{}) {
			if remap[old] != 0 {
				t.Errorf("dropped id %d maps to %d, want the sentinel", old, remap[old])
			}
			continue
		}
		wantLen++
		if remap[old] != pages.ID(wantLen) {
			t.Fatalf("id %d maps to %d, want %d: survivors keep their order", old, remap[old], wantLen)
		}
		got, ok := compacted.Get(remap[old])
		if !ok || got != entry(uint64(i)) {
			t.Fatalf("compacted entry %d is %+v ok=%v, want %+v", remap[old], got, ok, entry(uint64(i)))
		}

	}

	if compacted.Len() != wantLen {
		t.Errorf("compacted vector holds %d entries, want %d", compacted.Len(), wantLen)
	}
	if v.Len() != n {
		t.Errorf("Compact changed the vector it read: %d entries, want %d", v.Len(), n)
	}
	if _, ok := compacted.Get(pages.ID(wantLen + 1)); ok {
		t.Error("the compacted vector reads past its own end")
	}
}

// A nil predicate is the repack case, and it must be a faithful copy rather
// than a subtly different vector.
func TestCompactWithNoPredicateKeepsEverything(t *testing.T) {
	v := fill(t, newVector(t, 128), 400)

	compacted, remap := v.Compact(nil)
	if compacted.Len() != v.Len() {
		t.Fatalf("repacking changed the length from %d to %d", v.Len(), compacted.Len())
	}

	count8 := v.Len()
	for i := 0; i < count8; i++ {

		id := pages.ID(i + 1)
		if remap[id] != id {
			t.Fatalf("repacking moved id %d to %d", id, remap[id])
		}
		if got, _ := compacted.Get(id); got != entry(uint64(i)) {
			t.Fatalf("repacked entry %d is %+v", id, got)
		}

	}

}

// Compacting everything away leaves a vector that is empty rather than one
// that is broken, and it must still be usable afterwards.
func TestCompactCanDropEverything(t *testing.T) {
	v := fill(t, newVector(t, 64), 70)

	compacted, remap := v.Compact(func(pages.ID, pages.Entry) bool { return false })
	if compacted.Len() != 0 {
		t.Fatalf("dropping everything left %d entries", compacted.Len())
	}
	if compacted.Pages() != 0 {
		t.Errorf("dropping everything left %d pages allocated", compacted.Pages())
	}
	for _, id := range remap {
		if id != 0 {
			t.Errorf("a dropped entry maps to %d", id)
		}
	}

	grown, id, err := compacted.Append(entry(7))
	if err != nil || id != 1 {
		t.Fatalf("Append after a total compaction returned id %d: %v", id, err)
	}
	if got, ok := grown.Get(1); !ok || got != entry(7) {
		t.Errorf("Get(1) = %+v ok=%v after appending to a compacted vector", got, ok)
	}
}

// Range is the only way a caller can walk the vector to decide what Compact
// should keep, so it has to visit every id, in order, and stop when asked.
func TestRangeVisitsEveryEntryInOrder(t *testing.T) {
	v := fill(t, newVector(t, 64), 130)

	var seen int
	v.Range(func(id pages.ID, e pages.Entry) bool {
		seen++
		if id != pages.ID(seen) {
			t.Fatalf("Range visited id %d at position %d", id, seen)
		}
		if e != entry(uint64(seen-1)) {
			t.Fatalf("Range gave %+v for id %d", e, id)
		}
		return true
	})
	if seen != 130 {
		t.Errorf("Range visited %d entries, want 130", seen)
	}

	seen = 0
	v.Range(func(pages.ID, pages.Entry) bool { seen++; return seen < 5 })
	if seen != 5 {
		t.Errorf("Range visited %d entries after being told to stop at 5", seen)
	}
}

// A zero Vector is not a usable one. It must refuse to grow rather than
// quietly build itself pages of one entry.
func TestTheZeroVectorRefusesToGrow(t *testing.T) {
	var v pages.Vector

	if _, _, err := v.Append(entry(1)); !errors.Is(err, pages.ErrPageSize) {
		t.Errorf("Append on a zero vector returned %v, want ErrPageSize", err)
	}
	if v.Len() != 0 || v.PageSize() != 0 || v.Pages() != 0 {
		t.Error("a zero vector claims to hold something")
	}
	if _, ok := v.Get(1); ok {
		t.Error("a zero vector read an entry")
	}
}

// A nil vector is the empty vector spelled with a pointer, and Compact's remap
// contract has to hold for it. A caller reclaiming space walks its index and
// rewrites each slot through remap[old], so a remap with no room even for the
// sentinel panics on the one index the documentation guarantees is there,
// rather than rewriting nothing.
func TestCompactOfANilVectorStillHonoursTheRemapContract(t *testing.T) {
	var nilVector *pages.Vector
	var zeroVector pages.Vector

	for _, tc := range []struct {
		name string
		v    *pages.Vector
	}{
		{"a nil vector", nilVector},
		{"the zero vector", &zeroVector},
	} {
		for _, keep := range []func(pages.ID, pages.Entry) bool{
			nil,
			func(pages.ID, pages.Entry) bool { return true },
			func(pages.ID, pages.Entry) bool { return false },
		} {
			next, remap := tc.v.Compact(keep)
			if want := tc.v.Len() + 1; len(remap) != want {
				t.Fatalf("%s: Compact returned a remap of %d entries, want %d: it is indexed by the old id and remap[0] is the sentinel",
					tc.name, len(remap), want)
			}
			if remap[0] != 0 {
				t.Errorf("%s: remap[0] = %d, want 0: zero names no entry", tc.name, remap[0])
			}
			if next.Len() != 0 {
				t.Errorf("%s: compacting nothing produced %d entries", tc.name, next.Len())
			}
		}
	}
}

// Range and Compact address the spine themselves rather than through locate,
// which is the one place an id is turned into an address and checked. Nothing
// but this keeps the two views in step, and they must not drift: the entry
// Compact shows its predicate is the entry the caller is deciding about, and
// the entry that survives has to be the one Get reports for the id the remap
// gives back.
func TestRangeAndCompactSeeExactlyWhatGetSees(t *testing.T) {
	for _, size := range []int{64, 512} {
		size := size
		{
			v := fill(t, newVector(t, size), 2*size+5)

			// Rewrite a scattering of entries first, so that the vector is spread
			// over pages of several ages rather than the run of pages Append made.
			for id := pages.ID(1); int(id) <= v.Len(); id += 7 {
				next, err := v.With(id, entry(uint64(id)+700_000))
				if err != nil {
					t.Fatalf("page size %d: With(%d): %v", size, id, err)
				}
				v = next
			}

			var seen int
			v.Range(func(id pages.ID, e pages.Entry) bool {
				seen++
				if id != pages.ID(seen) {
					t.Fatalf("page size %d: Range visited id %d at position %d", size, id, seen)
				}
				if got, ok := v.Get(id); !ok || got != e {
					t.Fatalf("page size %d: Range gives %+v for id %d, but Get gives %+v ok=%v",
						size, e, id, got, ok)
				}
				return true
			})
			if seen != v.Len() {
				t.Fatalf("page size %d: Range visited %d of %d entries", size, seen, v.Len())
			}

			compacted, remap := v.Compact(func(id pages.ID, e pages.Entry) bool {
				if got, ok := v.Get(id); !ok || got != e {
					t.Fatalf("page size %d: Compact shows %+v for id %d, but Get gives %+v ok=%v",
						size, e, id, got, ok)
				}
				return id%2 == 1
			})
			for id := pages.ID(1); int(id) <= v.Len(); id++ {
				if remap[id] == 0 {
					continue
				}
				want, _ := v.Get(id)
				if got, ok := compacted.Get(remap[id]); !ok || got != want {
					t.Fatalf("page size %d: id %d became %d, which reads %+v ok=%v, want %+v",
						size, id, remap[id], got, ok, want)
				}
			}
		}
	}
}
