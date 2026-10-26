package rmk

import (
	"bytes"
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/pages"
)

// The ordered walk, which is what [Config.Ordered] buys.
//
// A shard keeps the identifier of every entry its index names sorted by key, in
// [generation.ord], and maintains that on the writes that change the set of
// keys. A walk therefore sorts nothing: it merges the shards' already sorted
// runs. That is the whole trade this option makes, and it is made here rather
// than in the front end because a front end that sorted what a scan collected
// would sort every scan, while a table that keeps its keys in order pays only
// when the keys change.
//
// The run holds what the shard holds and the walk offers what an operation can
// see, and the two differ by exactly the entries whose expiry has passed and
// which no sweep has reached. That split is deliberate and [generation.ord] says
// why: the run is addressed by identifier by a delete and copied wholesale by a
// compaction, so it must match the index, and it is [ordCursor.advance] that
// applies the expiry.
//
// The order is exact and it is exact across shards. It is the CONTENT of a
// walk that is not one instant: the generations are loaded one per shard, so a
// key written into a shard the merge has already loaded is not in the result,
// exactly as it is not in an unordered walk. Ordering and consistency are two
// promises and this option makes only the first, which is why
// Traits.RangeIsConsistent stays false.

// compareKeys orders a stored key against a key the caller supplied, bytewise.
//
// It compares the arena's bytes against the string in place. Converting either
// side to the other's type would copy a key on every step of a binary search,
// which is a copy per comparison on the one path this option adds to a write.
func compareKeys(stored []byte, key string) int {
	n := min(len(stored), len(key))
	for i := range n {
		if stored[i] != key[i] {
			if stored[i] < key[i] {
				return -1
			}
			return 1
		}
	}
	switch {
	case len(stored) < len(key):
		return -1
	case len(stored) > len(key):
		return 1
	default:
		return 0
	}
}

// keyOf resolves the key of the payload an identifier names.
//
// It reports false rather than guessing, because every caller here is deciding
// where a key belongs in an order, and an order built from a key that is not
// the entry's key is a walk that silently omits entries.
func (g *generation) keyOf(id uint32) ([]byte, bool) {
	e, ok := g.vec.Get(pages.ID(id))
	if !ok {
		return nil, false
	}
	return g.keyBytes(e)
}

// searchOrd returns the position at which key belongs among the ordered
// identifiers, which is the position of the key itself when it is already
// there.
//
// The search costs a logarithmic number of key resolutions, each of them the
// two dependent loads a read pays, against the linear copy the splice that
// follows pays anyway. Walking the run instead would make an insertion linear
// in comparisons as well as in bytes moved.
func (g *generation) searchOrd(key string) (int, error) {
	lo, hi := 0, len(g.ord)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		stored, ok := g.keyOf(g.ord[mid])
		if !ok {
			return 0, fmt.Errorf("%w: rmk: the ordered index names payload %d, whose key is not in the arena",
				iqkvs.ErrCorrupt, g.ord[mid])
		}
		switch {
		case compareKeys(stored, key) < 0:
			lo = mid + 1
		default:
			hi = mid
		}
	}
	return lo, nil
}

// insertOrd returns the ordered identifiers with a newly inserted key's
// identifier in its place.
//
// A fresh slice, because the one it derives from belongs to a published
// generation a reader may be walking.
func (g *generation) insertOrd(key string, id uint32) ([]uint32, error) {
	pos, err := g.searchOrd(key)
	if err != nil {
		return nil, err
	}
	ord := make([]uint32, len(g.ord)+1)
	copy(ord, g.ord[:pos])
	ord[pos] = id
	copy(ord[pos+1:], g.ord[pos:])
	return ord, nil
}

// withoutOrd returns the ordered identifiers with one of them gone.
//
// It filters rather than searching for the key, because the copy is linear
// whatever finds the position, and filtering cannot be misled by an entry
// whose key the arena no longer resolves.
func (g *generation) withoutOrd(id uint32) ([]uint32, error) {
	ord := make([]uint32, 0, len(g.ord))
	for _, cur := range g.ord {
		if cur != id {
			ord = append(ord, cur)
		}
	}
	if len(ord) != len(g.ord)-1 {
		return nil, fmt.Errorf("%w: rmk: the ordered index does not name payload %d, which the index does",
			iqkvs.ErrCorrupt, id)
	}
	return ord, nil
}

// withoutOrdSet returns the ordered identifiers with a set of them gone, which
// is what one sweep of a shard removes.
//
// One pass for the whole sweep, rather than one pass per expired entry, for
// the same reason the sweep rebuilds the index once.
func (g *generation) withoutOrdSet(drop map[uint32]struct{}) []uint32 {
	ord := make([]uint32, 0, len(g.ord))
	for _, cur := range g.ord {
		if _, gone := drop[cur]; !gone {
			ord = append(ord, cur)
		}
	}
	return ord
}

// ordCursor is one generation's position in an ordered walk: the entry it is
// offering and the key that decides when it is offered.
type ordCursor struct {
	g *generation
	// i is the next position in the generation's ordered identifiers.
	i int
	// e is the entry this cursor is offering, valid once advance has reported
	// true.
	e pages.Entry
	// key is that entry's key, resolved once so that the merge compares bytes
	// it already has rather than following the arena on every comparison.
	key []byte
}

// advance moves the cursor to the next entry a walk can see, reporting whether
// there was one.
//
// It skips an entry whose expiry has passed, because such an entry is absent
// to every operation whatever the sweeper has yet to do, and one the arena
// cannot resolve, because there is nothing to hand a caller.
func (c *ordCursor) advance(now int64) bool {
	for c.i < len(c.g.ord) {
		id := c.g.ord[c.i]
		c.i++
		e, ok := c.g.vec.Get(pages.ID(id))
		if !ok || expired(e, now) {
			continue
		}
		key, ok := c.g.keyBytes(e)
		if !ok {
			continue
		}
		c.e, c.key = e, key
		return true
	}
	return false
}

// mergeOrdered visits every live entry of the generations in bytewise key
// order, until fn returns false.
//
// Each generation's identifiers are already sorted, so this is a merge and not
// a sort: it costs one comparison per entry per level of a heap over the
// shards, which grows with the logarithm of the shard count, and nothing is
// buffered. Taking the minimum by scanning the cursors instead would cost a
// comparison per shard per entry, which grows with the shard count itself, and
// the shard count is the first thing a bake-off sweeps.
//
// No two generations hold the same key, because a key belongs to one shard, so
// the merge needs no rule for a tie.
func mergeOrdered(gens []*generation, now int64, fn func(string, engine.Record) bool) {
	heap := make([]ordCursor, 0, len(gens))
	for _, g := range gens {
		c := ordCursor{g: g}
		if c.advance(now) {
			heap = append(heap, c)
		}
	}
	for i := len(heap)/2 - 1; i >= 0; i-- {
		siftDownOrd(heap, i)
	}

	for len(heap) > 0 {
		c := &heap[0]
		key, keyOK := c.g.keyString(c.e)
		r, recOK := c.g.record(c.e)
		if keyOK && recOK && !fn(key, r) {
			return
		}
		if c.advance(now) {
			siftDownOrd(heap, 0)
			continue
		}
		heap[0] = heap[len(heap)-1]
		heap = heap[:len(heap)-1]
		siftDownOrd(heap, 0)
	}
}

// siftDownOrd restores the heap order below position i, which is the least key
// at the root.
func siftDownOrd(heap []ordCursor, i int) {
	for {
		left := 2*i + 1
		if left >= len(heap) {
			return
		}
		least := left
		if right := left + 1; right < len(heap) && bytes.Compare(heap[right].key, heap[left].key) < 0 {
			least = right
		}
		if bytes.Compare(heap[least].key, heap[i].key) >= 0 {
			return
		}
		heap[i], heap[least] = heap[least], heap[i]
		i = least
	}
}
