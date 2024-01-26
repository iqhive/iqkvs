package swisslock

import (
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/swiss"
)

// slotsOf returns how many slots a table has.
//
// The table reports the bytes its index occupies rather than its slot count,
// and a group is a fixed number of bytes holding a fixed number of slots, so
// the division is exact. It is one field read and two constant operations,
// which is what makes it affordable on the write path where the load bound is
// checked.
func slotsOf(tbl *swiss.Table[engine.Record]) int64 {
	return tbl.IndexBytes() / swiss.GroupBytes * swiss.GroupSize
}

// ownedLimit returns how many live entries a table may hold under a strategy
// that owns its own growth.
//
// It is half of what the table would allow itself, and the halving is the
// arithmetic the whole resize protocol rests on. The swiss table rebuilds when
// the slots in use pass seven eighths of capacity, and it doubles rather than
// rebuilding in place when the live entries alone are past half of that bound.
// Insert only while the live entries plus one are at most half the bound and
// the doubling condition is unreachable: twice a number that is at most half of
// the bound is at most the bound. What is left is the in-place rebuild that
// reclaims deletion markers, which changes no size and so cannot pull a table
// out from under a migration.
//
// The price is memory. A strategy that owns its growth runs the table at about
// seven sixteenths occupancy rather than seven eighths, so it holds roughly
// twice the index for the same entries. That is what [StopTheShard] is cheaper
// than the others by, and it is stated here because the bake-off ranks on it.
func ownedLimit(tbl *swiss.Table[engine.Record]) int64 {
	slots := slotsOf(tbl)
	return (slots - slots/8) / 2
}

// hintOf narrows a wanted entry count to the sizing hint the table takes.
//
// The clamp is what makes the sizing loop terminate: past this the table cannot
// address another slot, so asking for more would loop for ever rather than
// fail.
func hintOf(n int64) int {
	if n > swiss.MaxEntries {
		return swiss.MaxEntries
	}
	if n < 1 {
		return 1
	}
	return int(n)
}

// newTable returns an empty table that can hold want entries under this
// strategy's own bound.
//
// The doubled hint is not a guess. A hint of twice the wanted entries lands on
// a table whose seven-eighths bound is at least twice want, and so whose halved
// bound is at least want; the loop confirms it rather than trusting the
// arithmetic, because the sizing rule belongs to the table and not to this
// package.
func (t *Table) newTable(want int64) *swiss.Table[engine.Record] {
	want = max(want, 1)
	if t.strategy == StopTheShard {
		// Nothing here owns the growth, so the table is sized the way the table
		// itself would size it and left to grow when it decides to.
		return swiss.New[engine.Record](hintOf(want))
	}
	for hint := 2*want + 1; ; hint *= 2 {
		h := hintOf(hint)
		tbl := swiss.New[engine.Record](h)
		if ownedLimit(tbl) >= want || h == swiss.MaxEntries {
			return tbl
		}
	}
}

// ensureRoom makes room in a shard for need more entries.
//
// The caller holds the write lock, and must call this before looking anything
// up or must be asking about a key that is in neither table: making room can
// replace both of them, and an answer taken before it is stale afterwards.
func (t *Table) ensureRoom(s *shard, need int64) error {
	if t.strategy == StopTheShard {
		// The table grows itself, inside the Put, under this same lock. There
		// is nothing to decide here and no bound to check, which is why it is
		// the only strategy that runs the table at the occupancy it was
		// designed for.
		return nil
	}
	// The entries being drained are counted too, because every one of them is
	// on its way into the live table and the bound is what the live table will
	// eventually hold.
	if int64(s.entryCount())+need <= s.limit {
		return nil
	}
	if t.strategy == Fixed {
		return iqkvs.ErrCapacity
	}
	t.startResize(s, need)
	return nil
}

// startResize puts a larger table in front and leaves the old one to be
// drained.
//
// A resize beginning while one is already in flight is the one case this
// protocol cannot express, because a key must live in exactly one table for a
// walk to be able to collect both. It is not reachable by ordinary writes: the
// new table's bound is twice the old one's, and a migration finishes in the old
// table's entries divided by the budget writes, so far fewer insertions than
// the headroom can happen before it does. A batch reserving room for many keys
// at once can reach it, and there the migration is finished on the spot. That
// is a pause of the shape [Incremental] exists to avoid, so it is counted as a
// rebuild rather than hidden.
func (t *Table) startResize(s *shard, need int64) {
	if s.old != nil {
		t.drain(s)
		s.rebuilds++
	}
	want := max(s.limit+1, int64(s.cur.Len())+need)

	nt := t.newTable(want)
	s.old = s.cur
	s.cur = nt
	s.limit = ownedLimit(nt)
	s.resizes++
	// A shard that was empty has nothing to migrate, and leaving an empty table
	// in place would make every read of that shard probe twice for nothing.
	s.retire()
}

// drain finishes a migration at once.
func (t *Table) drain(s *shard) {
	for t.moveOne(s) {
	}
}

// advance moves the strategy's budget worth of entries, which is what makes an
// incremental resize incremental.
//
// It is called after every update that took the write lock, whatever that
// update decided to do, because taking the lock is the expensive part of a move
// and this one has already been paid for.
func (t *Table) advance(s *shard) {
	if s.old == nil {
		return
	}

	for remaining := t.budget; remaining > 0; remaining-- { // moveOne moves a single entry from the table being drained into the live one,
		// and reports whether it moved anything.
		//
		// The key is hashed again. The table caches every key's hash and rebuilds
		// itself without touching one, but it hands entries back through Range without
		// them, so an entry crossing between two tables pays a hash. That is the cost
		// the incremental strategies carry and the stop-the-shard one does not.

		if !t.moveOne(s) {
			return
		}

	}

}

func (t *Table) moveOne(s *shard) bool {
	if s.old == nil {
		return false
	}
	key, rec, ok := firstEntry(s.old)
	if !ok {
		s.old = nil
		return false
	}

	h := t.hasher.String(key)
	// Removed before it is inserted, so that at no instant between two lock
	// holds is the key in both tables. It is in exactly one throughout, because
	// both steps are inside this one critical section.
	s.old.Delete(h, key)
	s.insert(h, key, rec)
	s.retire()
	return true
}

// firstEntry returns any one entry of a table, in constant time.
//
// The table walks its dense entry vector from the front, and removing an entry
// swaps the last one into the hole, so repeatedly taking the first entry and
// removing it walks the whole table without a cursor. That is the only
// interface the table offers for taking entries out one at a time, and it is
// enough.
func firstEntry(tbl *swiss.Table[engine.Record]) (key string, rec engine.Record, ok bool) {
	tbl.Range(func(k string, r engine.Record) bool {
		key, rec, ok = k, r, true
		return false
	})
	return key, rec, ok
}
