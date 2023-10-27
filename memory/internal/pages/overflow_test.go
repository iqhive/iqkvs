package pages

import (
	"errors"
	"math"
	"testing"
)

// A vector is addressed by numbers that come from an index somebody else
// wrote. Arithmetic that wraps here does not fail: it resolves to a slot that
// belongs to another key and returns that key's payload as this one's. These
// tests exercise the arithmetic at the ends of its range, where a vector large
// enough to reach them cannot be built.

// nextID is the guard that stops the id space wrapping round to one and
// handing two keys the same slot.
func TestNextIDRefusesToWrapAtTheEndOfTheIDSpace(t *testing.T) {
	for _, n := range []uint32{0, 1, 100, MaxEntries - 2, MaxEntries - 1} {
		id, err := nextID(n)
		if err != nil {
			t.Fatalf("nextID(%d): %v", n, err)
		}
		if id != ID(n)+1 {
			t.Errorf("nextID(%d) = %d, want %d", n, id, n+1)
		}
		if id == 0 {
			t.Errorf("nextID(%d) returned the sentinel", n)
		}
	}

	if _, err := nextID(MaxEntries); !errors.Is(err, ErrFull) {
		t.Errorf("nextID(MaxEntries) returned %v, want ErrFull", err)
	}
	if MaxEntries != math.MaxUint32 {
		t.Errorf("MaxEntries is %d; ids are 32 bits and the limit must say so", uint64(MaxEntries))
	}
}

// A full vector must refuse to grow rather than reissue id one. The vector is
// forged because four billion entries cannot be allocated to reach the case,
// and the guard runs before anything is indexed.
func TestAppendOnAFullVectorRefuses(t *testing.T) {
	v := &Vector{shift: 6, mask: 63, n: MaxEntries}

	next, id, err := v.Append(Entry{Ver: 1})
	if !errors.Is(err, ErrFull) {
		t.Fatalf("Append on a full vector returned %v, want ErrFull", err)
	}
	if next != nil || id != 0 {
		t.Errorf("Append refused but returned id %d and vector %v", id, next)
	}
}

// locate is the one place an id becomes an address. Every id outside one to n
// must come back as an error rather than as the page the arithmetic happens to
// land on.
func TestLocateRefusesIDsThatNameNoEntry(t *testing.T) {
	for _, tc := range []struct {
		name string
		id   ID
		n    uint32
	}{
		{"the sentinel", 0, 10},
		{"one past the end", 11, 10},
		{"far past the end", math.MaxUint32, 10},
		{"any id in an empty vector", 1, 0},
		{"the sentinel in an empty vector", 0, 0},
	} {
		if _, _, err := locate(tc.id, tc.n, 6, 63); !errors.Is(err, ErrID) {
			t.Errorf("locate(%s: id %d, n %d) returned %v, want ErrID", tc.name, tc.id, tc.n, err)
		}
	}
}

// The split of an id into a page and an offset has to hold at the top of the
// id space as well as at the bottom, because that is where a 32-bit
// intermediate would wrap.
func TestLocateSplitsIDsAtBothEndsOfTheRange(t *testing.T) {
	const (
		shift = 6
		mask  = 63
	)

	for _, tc := range []struct {
		id       ID
		n        uint32
		wantPage uint32
		wantOff  uint32
	}{
		{1, 1, 0, 0},
		{64, 64, 0, 63},
		{65, 65, 1, 0},
		{MaxEntries, MaxEntries, (MaxEntries - 1) >> shift, (MaxEntries - 1) & mask},
		{MaxEntries - 1, MaxEntries, (MaxEntries - 2) >> shift, (MaxEntries - 2) & mask},
	} {
		page, off, err := locate(tc.id, tc.n, shift, mask)
		if err != nil {
			t.Fatalf("locate(%d, %d): %v", tc.id, tc.n, err)
		}
		if page != tc.wantPage || off != tc.wantOff {
			t.Errorf("locate(%d, %d) = page %d off %d, want page %d off %d",
				tc.id, tc.n, page, off, tc.wantPage, tc.wantOff)
		}
		if off > mask {
			t.Errorf("locate(%d, %d) returned offset %d, which is off the end of a page", tc.id, tc.n, off)
		}
	}
}

// An entry's offset and lengths come from the same untrusted place as its id.
// A range that wraps past the top of the address space would be accepted by a
// naive bounds check and would read whatever lies at the start of the arena.
func TestEntryBoundsRefuseToWrap(t *testing.T) {
	for _, tc := range []struct {
		name string
		e    Entry
	}{
		{"the key wraps", Entry{Off: math.MaxUint64 - 3, KeyLen: 8}},
		{"the key ends exactly at the top and the value wraps", Entry{Off: math.MaxUint64 - 8, KeyLen: 8, ValLen: 1}},
		{"both lengths are maximal", Entry{Off: math.MaxUint64 - 1, KeyLen: math.MaxUint32, ValLen: math.MaxUint32}},
	} {
		if tc.e.Fits(math.MaxUint64) {
			t.Errorf("%s: Fits reported true", tc.name)
		}
	}

	wrapping := Entry{Off: math.MaxUint64 - 3, KeyLen: 8}
	if _, _, ok := wrapping.KeyBounds(); ok {
		t.Error("KeyBounds accepted a range that wraps")
	}
	if _, _, ok := wrapping.ValBounds(); ok {
		t.Error("ValBounds accepted a key range that wraps")
	}

	valueWraps := Entry{Off: math.MaxUint64 - 8, KeyLen: 8, ValLen: 1}
	if _, _, ok := valueWraps.KeyBounds(); !ok {
		t.Error("KeyBounds rejected a range that ends exactly at the top of the space")
	}
	if _, _, ok := valueWraps.ValBounds(); ok {
		t.Error("ValBounds accepted a value range that wraps")
	}
}

// The ordinary case must still work, and the value must begin exactly where
// the key ends: that adjacency is what lets one offset describe both.
func TestEntryBoundsDescribeAdjacentRanges(t *testing.T) {
	e := Entry{Off: 1000, KeyLen: 12, ValLen: 40}

	keyStart, keyEnd, ok := e.KeyBounds()
	if !ok || keyStart != 1000 || keyEnd != 1012 {
		t.Fatalf("KeyBounds = %d..%d ok=%v, want 1000..1012", keyStart, keyEnd, ok)
	}
	valStart, valEnd, ok := e.ValBounds()
	if !ok || valStart != keyEnd || valEnd != 1052 {
		t.Fatalf("ValBounds = %d..%d ok=%v, want %d..1052", valStart, valEnd, ok, keyEnd)
	}

	if !e.Fits(1052) {
		t.Error("Fits rejected an entry that ends exactly at the end of the arena")
	}
	if e.Fits(1051) {
		t.Error("Fits accepted an entry that runs one byte past the arena")
	}
	if !(Entry{}).Fits(0) {
		t.Error("Fits rejected the empty entry in an empty arena")
	}
}
